"""Comparative benchmark: vykar vs restic, rustic, borg and kopia.

Every round runs each tool once, in an order rotated per round (the host
drifts ~10% between sweeps, so tools are only compared side by side). Per
tool and round the selected workloads run as a chain on a fresh repository,
all backing up the stable `live/` path of a generated corpus (`--corpus`,
see `store`): by default `full` (timed backup of gen-0 into the empty
repository), `incremental` (timed backup of gen-1 on top of it) and
`restore` (timed restore of the latest snapshot with the tool's cache
wiped); each backup runs once per chain. Before every timed step storage is
settled (sync, fstrim, nvme flush, 20 s cooldown) and the page cache dropped.

`--backend local` keeps repositories under `<REPO_ROOT>/bench/<run-id>/`;
`--backend s3` uses MinIO on loopback (one bucket, a prefix per tool and
round) with netem latency on the endpoint port only (default 20 ms each way,
40 ms RTT). borg 1.4 has no S3 support and is skipped there. `--backend rest`
uses vykar-server on loopback, shaped the same way; only vykar speaks its
protocol, so it runs alone. vykar-server serves one repository, so the server
must be empty (or `--rest-stash-existing`, see `backends.RestBackend`); each
chain's repository is deleted before the next one starts.

Outputs (`$RUNTIME_ROOT/benchmarks/<stamp>/`): results.json (every run, tool
versions and exact commands), summary.txt (medians + round-paired deltas vs
vykar), commands.txt, repo-sizes.txt and <tool>.stats.txt (taken before the
repositories are removed), per-run logs under runs/, and reports/ from
`bench-report all`. A `--tool` run's reports fill in the other tools from the
newest earlier run under the same conditions (`--backfill-from`,
`--no-backfill`; see `bench_report.apply_backfill`).
"""

from __future__ import annotations

import argparse
import contextlib
import os
import shutil
import sys
import time
from dataclasses import dataclass
from pathlib import Path

from . import backends as bk
from . import bench_report as report
from . import config as cfg
from . import host
from . import store
from . import sweep as sw
from . import tools as tl
from .workloads import Dataset, Workload, parse_workloads

TOOLS = tl.TOOL_NAMES
BACKENDS = ("local", "s3", "rest")
DEFAULT_WORKLOADS = {b: "full,incremental,restore" for b in BACKENDS}
DEFAULT_NET_DELAY_MS = 20.0
RESTART_HINTS = {
    "s3": "restart MinIO (it sizes its sockets at startup): systemctl --user restart minio.service",
    "rest": "restart vykar-server so it picks up the new limits",
}
DEFAULT_BUCKET = "vykar-bench"
NAMESPACE = "bench"


class ConfigError(ValueError):
    """Raised when benchmark configuration is invalid."""


@dataclass(frozen=True)
class BenchmarkConfig:
    runs: int
    corpus: str
    selected_tools: tuple[str, ...]
    selected_tool_arg: str | None
    backend: str
    workloads: tuple[Workload, ...]
    delay_ms: float
    rate: str | None
    s3_bucket: str
    rest_stash_existing: bool
    keep_netem: bool
    drop_caches: bool
    settle: bool
    run_id: str
    out_root: Path
    work_root: Path
    defaults: cfg.Defaults
    backfill_roots: tuple[str, ...] = ()

    @property
    def restore_dest(self) -> Path:
        return self.out_root / "restore"

    @property
    def rtt_ms(self) -> float:
        return 2 * self.delay_ms

    @property
    def networked(self) -> bool:
        """Whether the backend is reached over a (shaped) loopback port."""
        return self.backend != "local"


def resolve_selected_tools(tool: str | None, backend: str) -> tuple[str, ...]:
    if tool is not None:
        if tool not in TOOLS:
            raise ConfigError(f"--tool must be one of: {', '.join(TOOLS)}")
        if not tl.make_tool(tool).supports(backend):
            raise ConfigError(f"{tool} does not support the {backend} backend")
        return (tool,)
    selected = tuple(t for t in TOOLS if tl.make_tool(t).supports(backend))
    for t in TOOLS:
        if t not in selected:
            print(f"[config] skipping {t}: no {backend} backend support", file=sys.stderr)
    return selected


def ensure_required_commands(selected_tools: tuple[str, ...]) -> None:
    for tool in selected_tools:
        if shutil.which(tool) is None:
            raise ConfigError(f"missing required command: {tool}")


def build_config(
    *,
    runs: int,
    tool: str | None,
    corpus: str = store.DEFAULT_CORPUS,
    backend: str = "local",
    workload: str | None = None,
    delay_ms: float | None = None,
    rate: str | None = None,
    s3_bucket: str = DEFAULT_BUCKET,
    rest_stash_existing: bool = False,
    keep_netem: bool = False,
    drop_caches: bool = True,
    settle: bool = True,
    out: str | None = None,
    backfill_from: list[str] | None = None,
    backfill: bool = True,
) -> BenchmarkConfig:
    if runs <= 0:
        raise ConfigError("--runs must be a positive integer")
    if backend not in BACKENDS:
        raise ConfigError(f"--backend must be one of: {', '.join(BACKENDS)}")
    try:
        workloads = tuple(parse_workloads(workload or DEFAULT_WORKLOADS[backend]))
    except ValueError as exc:
        raise ConfigError(str(exc)) from None
    if delay_ms is None:
        delay_ms = DEFAULT_NET_DELAY_MS if backend != "local" else 0.0
    if delay_ms < 0:
        raise ConfigError("--delay-ms must be >= 0")
    if backend == "local" and (delay_ms or rate):
        raise ConfigError("--delay-ms/--rate shape the backend endpoint; the local backend has no network")
    if rest_stash_existing and backend != "rest":
        raise ConfigError("--rest-stash-existing only applies to --backend rest")
    if backfill_from and tool is None:
        raise ConfigError("--backfill-from fills the tools a --tool run leaves out; it needs --tool")
    if backfill_from and not backfill:
        raise ConfigError("--backfill-from and --no-backfill contradict each other")
    for path in backfill_from or []:
        if not Path(path).expanduser().is_dir():
            raise ConfigError(f"--backfill-from: no such directory: {path}")

    try:
        name, spec = store.load_spec(corpus)
    except store.CorpusError as exc:
        raise ConfigError(str(exc)) from None
    need = max(w.max_gen for w in workloads)
    if need > spec["generations"]:
        raise ConfigError(f"corpus {name} has no gen-{need}, which the selected workloads need")

    selected_tools = resolve_selected_tools(tool, backend)
    ensure_required_commands(selected_tools)

    defaults = cfg.load_defaults()
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    run_id = f"{stamp}-{os.getpid()}"
    out_root = Path(out).expanduser().resolve() if out else \
        Path(defaults.runtime_root).expanduser().resolve() / "benchmarks" / stamp
    work_root = Path(defaults.repo_root) / NAMESPACE / run_id
    backfill_roots: tuple[str, ...] = ()
    if tool is not None and backfill:
        backfill_roots = tuple(str(Path(p).expanduser().resolve()) for p in backfill_from or []) or \
            (str(Path(defaults.runtime_root).expanduser().resolve() / "benchmarks"),)
    return BenchmarkConfig(
        runs=runs, corpus=corpus, selected_tools=selected_tools, selected_tool_arg=tool,
        backend=backend, workloads=workloads, delay_ms=delay_ms, rate=rate, s3_bucket=s3_bucket,
        rest_stash_existing=rest_stash_existing, keep_netem=keep_netem, drop_caches=drop_caches, settle=settle, run_id=run_id, out_root=out_root,
        work_root=work_root, defaults=defaults, backfill_roots=backfill_roots,
    )


def make_backend(config: BenchmarkConfig) -> bk.Backend:
    return bk.make_backend(config.backend, defaults=config.defaults, run_id=config.run_id, namespace=NAMESPACE,
                           local_root=str(config.work_root / "repos"), s3_bucket=config.s3_bucket,
                           rest_stash_existing=config.rest_stash_existing)


def make_subjects(config: BenchmarkConfig) -> list[sw.Subject]:
    return [sw.Subject(t, tl.make_tool(t, config.defaults)) for t in config.selected_tools]


def socket_buffer_problem(config: BenchmarkConfig, limits: dict[str, int | None] | None = None) -> str:
    """The hard-error message when latency is on and socket buffers would cap throughput."""
    if not config.networked or config.delay_ms <= 0:
        return ""
    return host.socket_buffer_error(limits if limits is not None else host.socket_buffer_limits(), config.rtt_ms,
                                    restart_hint=RESTART_HINTS[config.backend])


def _write_commands(config: BenchmarkConfig, meta: dict) -> None:
    lines = [f"backend: {meta['backend_location']}",
             "workflow per round: tools in rotated order; per tool a fresh repository running the workloads as a chain:"]
    for w in meta["workloads"]:
        lines.append(f"  {w['name']}: {w['description']}")
    lines.append("before every timed step: " + ", ".join(
        [*(["storage settle (sync/fstrim/nvme flush + 20s)"] if config.settle else []),
         *(["drop caches"] if config.drop_caches else [])]) if (config.settle or config.drop_caches) else
        "before every timed step: nothing (--no-settle --no-drop-caches)")
    for s in meta["subjects"]:
        lines.append("")
        lines.append(f"[{s['name']}] {s['version']}")
        for c in s["commands"]["init"]:
            lines.append(f"  init:    {c}")
        lines.append(f"  backup:  {s['commands']['backup']}")
        if "restore" in s["commands"]:
            lines.append(f"  restore: {s['commands']['restore']}")
    (config.out_root / "commands.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_readme(config: BenchmarkConfig, meta: dict) -> None:
    (config.out_root / "README.txt").write_text("\n".join([
        f"Benchmark run: {config.out_root.name} (run id {config.run_id})",
        f"Corpus: {meta['corpus']['name']} ({meta['corpus']['path']}), gen-0 {meta['dataset_files']} files / "
        f"{meta['dataset_bytes'] / 2**30:.2f} GiB",
        f"Backend: {config.backend}" + (f", {config.rtt_ms:g} ms RTT" if config.networked else "")
        + (f", rate {config.rate}" if config.rate else ""),
        f"Rounds: {config.runs}; tools: {', '.join(config.selected_tools)}",
        f"Workloads: {', '.join(w.name for w in config.workloads)}",
        "",
        "Outputs:",
        "- results.json: every run (wall, user/sys CPU, peak RSS, /proc peaks, repo bytes, wire bytes),",
        "  tool versions and exact commands; results.tsv: the same, flat",
        "- summary.txt: medians and round-paired deltas vs the first tool",
        "- commands.txt, repo-sizes.txt, <tool>.stats.txt (collected before cleanup)",
        "- runs/<workload>.r<N>.<tool>.{log,timeline.tsv}, runs/r<N>.<tool>.setup.log",
        "- reports/summary.{tsv,md,json}, reports/benchmark.summary.png",
        "",
    ]), encoding="utf-8")


def run_benchmarks(config: BenchmarkConfig) -> int:
    problem = socket_buffer_problem(config)
    if problem:
        print(f"error: {problem}", file=sys.stderr)
        return 2
    backend = make_backend(config)
    endpoint = backend.endpoint()
    if endpoint is not None and not host.is_ipv4_loopback(endpoint[0]):
        print(f"error: {config.backend} endpoint {endpoint[0]} is not an IPv4 loopback address; only lo is shaped", file=sys.stderr)
        return 2
    settle = None
    if config.settle:
        paths = [str(config.defaults.repo_root), str(config.out_root)]
        if config.backend == "rest" and config.defaults.rest_data_dir:
            paths.append(config.defaults.rest_data_dir)  # the server writes the repository there
        mounts, devices = host.storage_settle_targets(paths)

        def settle_storage(log_path: str) -> None:
            host.storage_settle(log_path, mounts, devices)

        settle = settle_storage

    host.install_exit_signals()
    sweep: sw.Sweep | None = None
    try:
        with host.host_locks(), contextlib.ExitStack() as stack:
            corpus = stack.enter_context(store.open_corpus(config.corpus))
            host.check_disjoint(str(config.restore_dest), [corpus.dir], "restore destination")
            dataset = Dataset.of_corpus(corpus)
            gen0 = corpus.stats(0)
            meta = {"kind": "benchmark", "run_id": config.run_id, "dataset_bytes": gen0["bytes"],
                    "dataset_files": gen0["files"], "delay_ms": config.delay_ms if config.networked else None,
                    "rtt_ms": config.rtt_ms if config.networked else None, "rate": config.rate,
                    "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            runs_dir = config.out_root / "runs"
            runs_dir.mkdir(parents=True, exist_ok=True)
            _write_readme(config, {**meta, "corpus": dataset.info})
            print(f"[config] corpus={corpus.name} ({corpus.live_path}) rounds={config.runs} "
                  f"tools={','.join(config.selected_tools)} backend={config.backend} "
                  f"workloads={','.join(w.name for w in config.workloads)}")
            backend.preflight(str(config.out_root))
            stack.callback(backend.finish)
            if config.networked:
                stack.enter_context(host.shaped(host.Shaping((endpoint[1],), config.delay_ms, config.rate),
                                                keep=config.keep_netem))
            state_root = config.work_root / "state"
            state_root.mkdir(parents=True, exist_ok=True)
            stack.callback(shutil.rmtree, str(config.work_root), True)
            sweep = sw.Sweep(
                subjects=make_subjects(config), workloads=list(config.workloads), rounds=config.runs,
                backend=backend, dataset=dataset, out_dir=str(config.out_root), log_dir=str(runs_dir),
                state_root=str(state_root), passphrase=config.defaults.passphrase,
                restore_dest=str(config.restore_dest), meta=meta, cold_restore=True, collect_stats=True,
                drop_caches=config.drop_caches, settle=settle,
                wire_counter=host.leaf_bytes if config.networked else None,
                poll_interval=0.1 if config.networked else host.POLL_INTERVAL_S)
            _write_commands(config, sweep.meta)
            sw.write_results(str(config.out_root), sweep.meta, [])
            sweep.run(on_record=lambda _r: sw.write_results(str(config.out_root), sweep.meta, sweep.records))
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        shutil.rmtree(config.restore_dest, ignore_errors=True)
        if sweep is not None:
            sw.write_results(str(config.out_root), sweep.meta, sweep.records)

    records = sweep.records
    summary = sw.summarize(records, [s.name for s in sweep.subjects], [w.name for w in config.workloads],
                           sw.BENCH_COLUMNS, sw.BENCH_DELTAS, sw.BENCH_NOTES)
    (config.out_root / "summary.txt").write_text(summary + "\n", encoding="utf-8")
    print()
    print(summary)
    rc = report.main(report_argv(config))
    failed = sum(1 for r in records if r.get("rc") != 0)
    if failed:
        print(f"WARNING: {failed} run(s) failed; see results.json", file=sys.stderr)
    if rc == 0:
        print(f"OK: results in {config.out_root}")
    return rc if rc else (1 if failed else 0)


def report_argv(config: BenchmarkConfig) -> list[str]:
    """`bench-report all` for this run; a --tool run fills the other tools from earlier matching runs."""
    argv = ["all", str(config.out_root), "--out-dir", str(config.out_root / "reports")]
    if config.selected_tool_arg is not None and config.backfill_roots:
        for root in config.backfill_roots:
            argv += ["--backfill-root", root]
        argv += ["--backfill-mode", "nonselected", "--selected-tool", config.selected_tool_arg]
    return argv


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="benchmark",
        description="Interleaved benchmark of vykar vs restic vs rustic vs borg vs kopia, on local disk or "
                    "S3 (MinIO) or REST (vykar-server, vykar only) over a netem-shaped loopback port.",
    )
    parser.add_argument("--runs", type=int, required=True, help="rounds: timed runs per tool and workload")
    parser.add_argument("--tool", choices=TOOLS, default=None, help="limit to a single tool")
    parser.add_argument("--corpus", default=store.DEFAULT_CORPUS,
                        help=f"generated corpus to back up: a spec name in scripts/corpora/ or a spec YAML "
                             f"(default: {store.DEFAULT_CORPUS}; built under $CORPUS_ROOT if missing)")
    parser.add_argument("--backend", choices=BACKENDS, default="local",
                        help="local repositories under <REPO_ROOT>/bench/<run-id>, s3 = MinIO, or rest = vykar-server "
                             "(vykar only; the server must be empty) (default: local)")
    parser.add_argument("--workload", default=None,
                        help="comma-separated, of full, incremental, unchanged, restore "
                             "(default: full,incremental,restore)")
    parser.add_argument("--delay-ms", type=float, default=None,
                        help="s3/rest: one-way delay on the endpoint port (RTT = 2x; default 20 = 40 ms RTT); "
                             "0 = count-only, no delay")
    parser.add_argument("--rate", default=None, help="s3/rest: optional netem rate, e.g. 1gbit")
    parser.add_argument("--s3-bucket", default=DEFAULT_BUCKET,
                        help=f"s3: bucket (default {DEFAULT_BUCKET}; created if missing, removed at the end if "
                             "created by this run and empty)")
    parser.add_argument("--keep-netem", action="store_true", help="s3/rest: leave the shaping in place on exit")
    parser.add_argument("--rest-stash-existing", action="store_true",
                        help="rest: save a small repository already on the server under the out dir, and put it "
                             "back afterwards")
    parser.add_argument("--no-drop-caches", action="store_true", help="do not drop the page cache before timed steps")
    parser.add_argument("--no-settle", action="store_true",
                        help="skip the storage settle (sync/fstrim/nvme flush + 20 s cooldown) before timed steps")
    parser.add_argument("--out", default=None, help="results directory (default: $RUNTIME_ROOT/benchmarks/<stamp>)")
    parser.add_argument("--backfill-from", action="append", default=[], metavar="DIR",
                        help="with --tool: report the other tools from the newest earlier run at or below DIR "
                             "under the same conditions (backend, corpus, RTT, rate, cache/settle settings); "
                             "repeatable (default: $RUNTIME_ROOT/benchmarks)")
    parser.add_argument("--no-backfill", action="store_true",
                        help="with --tool: report only the selected tool")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = build_config(runs=args.runs, tool=args.tool, corpus=args.corpus, backend=args.backend,
                              workload=args.workload, delay_ms=args.delay_ms, rate=args.rate,
                              s3_bucket=args.s3_bucket, rest_stash_existing=args.rest_stash_existing,
                              keep_netem=args.keep_netem,
                              drop_caches=not args.no_drop_caches, settle=not args.no_settle, out=args.out,
                              backfill_from=args.backfill_from, backfill=not args.no_backfill)
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return run_benchmarks(config)

"""The sweep engine: subjects x workloads x rounds, interleaved.

A subject is a tool adapter under a name (a tool in `benchmark`, a vykar
binary/limits variant in `mem-ab` / `net-ab`, a profiler wrapper in
`profile`). Every round runs each subject once, in an order rotated by one
per round (`round_order`), because this host drifts ~10% between sweeps:
only measurements taken side by side in the same sweep are comparable.

Per (round, subject) the engine runs the selected workloads as a chain on one
repository: before each workload it runs the untimed setup (init + setup
backups) unless the workload `reuses` the repository the previous one left;
then it settles storage / drops caches as asked and measures the timed step
with `host.measure`. Before every backup the dataset's stable path is
switched to the step's corpus generation (`Dataset.activate`). Repository
sizes and per-tool stats are collected before the repository is cleaned up. Every record goes to one results.json
schema (`write_results`); `summarize` renders per-workload medians and
round-paired deltas against the first subject.
"""

from __future__ import annotations

import json
import os
import shutil
import statistics
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from . import host
from . import tools as tl
from .backends import Backend
from .workloads import Dataset, Step, Workload, resolve_gen

RESULTS_SCHEMA = "vykar-testbench-results/1"
TSV_FIELDS = ("subject", "tool", "workload", "round", "slot", "rc", "wall_s", "user_s", "sys_s", "maxrss_kb",
              "peak_vmrss_kb", "peak_anon_kb", "peak_file_kb", "peak_shmem_kb", "peak_threads", "repo_bytes",
              "net_bytes")


@dataclass
class Subject:
    name: str
    tool: tl.Tool
    wrapper: tuple[str, ...] = ()  # prefix for the timed step only (heaptrack, perf, ...)
    meta: dict = field(default_factory=dict)


def round_order(items: list, round_index: int) -> list:
    """Rotate the order so each subject runs first equally often (`round_index` is 0-based)."""
    if not items:
        return []
    shift = round_index % len(items)
    return items[shift:] + items[:shift]


@dataclass
class Chain:
    """One (round, subject) repository and what the workloads so far left in it."""

    rnd: int
    slot: int
    subject: Subject
    tag: str
    ctx: tl.RepoContext
    setup_log: str
    latest: int | None = None  # corpus generation of the latest backup
    used: bool = False  # initialised (so a fresh workload must recreate it)
    broken: bool = False  # a step failed; the next workload starts over
    setup_s: float = 0.0
    setup_rc: int = 0
    reused: bool = False


class Repos:
    """How a sweep obtains the repository for each (round, subject) chain."""

    def meta_context(self, sweep: Sweep, subject: Subject) -> tl.RepoContext:
        """A representative context for recording a subject's exact commands."""
        tag = f"r1.{subject.name}"
        return tl.RepoContext(sweep.backend.target(tag), os.path.join(sweep.state_root, f"{tag}.state"),
                              sweep.passphrase)

    def open(self, sweep: Sweep, rnd: int, slot: int, subject: Subject) -> Chain:
        raise NotImplementedError

    def prepare(self, sweep: Sweep, chain: Chain, workload: Workload) -> bool:
        raise NotImplementedError

    def repo_bytes(self, sweep: Sweep, chain: Chain) -> int | None:
        return None

    def close(self, sweep: Sweep, chain: Chain, last_round: bool) -> None:
        pass


class FreshRepos(Repos):
    """A new repository on the backend per chain, removed (only it) afterwards."""

    def open(self, sweep: Sweep, rnd: int, slot: int, subject: Subject) -> Chain:
        tag = f"r{rnd}.{subject.name}"
        ctx = tl.RepoContext(sweep.backend.target(tag), host.checked_child(sweep.state_root, f"{tag}.state"),
                             sweep.passphrase)
        chain = Chain(rnd, slot, subject, tag, ctx, os.path.join(sweep.log_dir, f"r{rnd}.{subject.name}.setup.log"))
        self._create(sweep, chain)
        return chain

    def _create(self, sweep: Sweep, chain: Chain) -> None:
        sweep.backend.prepare(chain.tag)
        host.reset_dir(chain.ctx.state_dir)
        chain.subject.tool.prepare(chain.ctx)
        chain.used = False
        chain.latest = None
        chain.broken = False

    def _teardown(self, sweep: Sweep, chain: Chain) -> None:
        tool = chain.subject.tool
        delete = tool.delete(chain.ctx)

        def delete_repo() -> None:
            sweep.run_untimed(chain, delete, chain.setup_log)

        sweep.backend.cleanup(chain.tag, delete_repo if delete is not None else None)
        shutil.rmtree(chain.ctx.state_dir, ignore_errors=True)

    def prepare(self, sweep: Sweep, chain: Chain, workload: Workload) -> bool:
        chain.reused = False
        chain.setup_s = 0.0
        if not chain.broken and workload.accepts(chain.latest):
            chain.reused = True
            return True
        if chain.used or chain.broken:
            self._teardown(sweep, chain)
            self._create(sweep, chain)
        start = time.monotonic()
        tool = chain.subject.tool
        chain.used = True
        for cmd in tool.init(chain.ctx):
            if not sweep.run_untimed(chain, cmd, chain.setup_log, f"init ({workload.name})"):
                chain.broken = True
                return False
        for step in workload.setup:
            if not sweep.run_setup_step(chain, step, workload):
                chain.broken = True
                return False
        chain.setup_s = time.monotonic() - start
        return True

    def repo_bytes(self, sweep: Sweep, chain: Chain) -> int | None:
        return sweep.backend.repo_bytes(chain.tag)

    def close(self, sweep: Sweep, chain: Chain, last_round: bool) -> None:
        if last_round and chain.used and sweep.collect_stats:
            sweep.collect_tool_stats(chain, self.repo_bytes(sweep, chain))
        self._teardown(sweep, chain)


class Sweep:
    def __init__(
        self,
        *,
        subjects: list[Subject],
        workloads: list[Workload],
        rounds: int,
        backend: Backend,
        dataset: Dataset,
        out_dir: str,
        state_root: str,
        passphrase: str,
        restore_dest: str | None = None,
        log_dir: str | None = None,
        repos: Repos | None = None,
        meta: dict | None = None,
        cold_restore: bool = True,
        collect_repo_bytes: bool = True,
        collect_stats: bool = False,
        drop_caches: bool = False,
        settle: Callable[[str], None] | None = None,
        wire_counter: Callable[[], int | None] | None = None,
        poll_interval: float = host.POLL_INTERVAL_S,
        timeout: float | None = None,
        summary: Callable[[list[dict]], str] | None = None,
    ) -> None:
        if not subjects:
            raise ValueError("no subjects")
        if rounds < 1:
            raise ValueError("rounds must be >= 1")
        if len({s.name for s in subjects}) != len(subjects):
            raise ValueError("subject names must be unique")
        if any(w.timed.op == "restore" for w in workloads) and not restore_dest:
            raise ValueError("a restore workload needs a restore destination")
        for s in subjects:
            if not s.tool.supports(backend.name):
                raise ValueError(f"{s.name}: {s.tool.name} does not support the {backend.name} backend")
        self.subjects = subjects
        self.workloads = workloads
        self.rounds = rounds
        self.backend = backend
        self.dataset = dataset
        self.out_dir = out_dir
        self.log_dir = log_dir or out_dir
        self.state_root = state_root
        self.passphrase = passphrase
        self.restore_dest = restore_dest
        self.repos = repos or FreshRepos()
        self.cold_restore = cold_restore
        self.collect_repo_bytes = collect_repo_bytes
        self.collect_stats = collect_stats
        self.drop_caches = drop_caches
        self.settle = settle
        self.wire_counter = wire_counter
        self.poll_interval = poll_interval
        self.timeout = timeout
        self.records: list[dict] = []
        self.base_env = {k: v for k, v in os.environ.items() if k != "VYKAR_HTTP_TRACE"}
        self.meta = {**(meta or {}), **self._meta()}

    # -- metadata ------------------------------------------------------------

    def _meta(self) -> dict:
        subjects = []
        for s in self.subjects:
            ctx = self.repos.meta_context(self, s)
            ctx.last_source, ctx.last_name = self.dataset.root, "full"
            env = s.tool.env(ctx)
            commands = {"init": [c.display(env) for c in s.tool.init(ctx)]}
            commands["backup"] = s.tool.backup(ctx, self.dataset.root, "full").display(env)
            if self.restore_dest:
                commands["restore"] = s.tool.restore(ctx, self.restore_dest).display(env)
            subjects.append({"name": s.name, "tool": s.tool.name, "binary": s.tool.binary,
                             "version": s.tool.version(), "wrapper": list(s.wrapper), "commands": commands,
                             **s.meta})
        return {
            "backend": self.backend.name,
            "backend_location": self.backend.describe(),
            "dataset": self.dataset.root,
            "corpus": self.dataset.info,
            "rounds": self.rounds,
            "workloads": [{"name": w.name, "description": w.description} for w in self.workloads],
            "subjects": subjects,
            "order": "per round every subject once, order rotated by one each round; workloads chained per subject",
            "cold_restore": self.cold_restore,
            "drop_caches": self.drop_caches,
            "storage_settle": self.settle is not None,
        }

    # -- running commands ----------------------------------------------------

    def env_for(self, chain: Chain, cmd: tl.Command, extra: dict[str, str] | None = None) -> dict[str, str]:
        return {**self.base_env, **chain.subject.tool.env(chain.ctx), **cmd.env, **(extra or {})}

    def run_untimed(self, chain: Chain, cmd: tl.Command, log_path: str, what: str = "") -> bool:
        if what:
            with open(log_path, "a") as f:
                f.write(f"[setup] {what}\n")
        m = host.run_logged(cmd.argv, log_path, env=self.env_for(chain, cmd), cwd=cmd.cwd, timeout=self.timeout)
        if m.returncode != 0:
            chain.setup_rc = m.returncode
            host.log(f"  !! {chain.subject.name}: {what or cmd.argv[0]} failed (rc={m.returncode}), see {log_path}")
        return m.returncode == 0

    def command_for(self, chain: Chain, step: Step) -> tl.Command:
        """The step's command; a backup's generation is made live first."""
        tool, ctx = chain.subject.tool, chain.ctx
        if step.op == "backup":
            self.dataset.activate(resolve_gen(step, chain.latest))
            return tool.backup(ctx, self.dataset.root, step.name)
        if step.op == "restore":
            return tool.restore(ctx, self.restore_dest)
        if step.op == "vykar":
            if not isinstance(tool, tl.VykarTool):
                raise ValueError(f"{step.args[0]} is a vykar-only step")
            args = []
            for a in step.args:
                if a == "{label}":
                    a = tool.repo_label
                elif a.startswith("{snapshot:") and a.endswith("}"):
                    name = a[len("{snapshot:"):-1]
                    if name not in ctx.snapshots:
                        raise RuntimeError(f"no snapshot id recorded for the {name!r} backup")
                    a = ctx.snapshots[name]
                args.append(a)
            return tool.command(ctx, *args)
        raise ValueError(f"unknown step op: {step.op}")

    def run_setup_step(self, chain: Chain, step: Step, workload: Workload) -> bool:
        detail = f"gen-{resolve_gen(step, chain.latest)}" if step.op == "backup" else " ".join(step.args)
        what = f"{step.op} {detail} ({workload.name})"
        try:
            cmd = self.command_for(chain, step)
        except (RuntimeError, ValueError) as exc:
            host.log(f"  !! {chain.subject.name}: {what}: {exc}")
            chain.setup_rc = 1
            return False
        offset = os.path.getsize(chain.setup_log) if os.path.exists(chain.setup_log) else 0
        if step.op == "restore":
            host.reset_dir(self.restore_dest)
        ok = self.run_untimed(chain, cmd, chain.setup_log, what)
        if ok and step.op == "backup":
            with open(chain.setup_log, errors="replace") as f:
                f.seek(offset)
                output = f.read()
            chain.subject.tool.after_backup(chain.ctx, self.dataset.root, step.name, output)
            chain.latest = resolve_gen(step, chain.latest)
        return ok

    # -- the sweep -----------------------------------------------------------

    def run(self, on_record: Callable[[dict], None] | None = None) -> list[dict]:
        for rnd in range(1, self.rounds + 1):
            for slot, subject in enumerate(round_order(self.subjects, rnd - 1)):
                chain = self.repos.open(self, rnd, slot, subject)
                try:
                    for workload in self.workloads:
                        rec = self.run_workload(chain, workload)
                        self.records.append(rec)
                        if on_record:
                            on_record(rec)
                finally:
                    with host.shielded():
                        self.repos.close(self, chain, last_round=rnd == self.rounds)
        return self.records

    def run_workload(self, chain: Chain, workload: Workload) -> dict:
        subject, rnd = chain.subject, chain.rnd
        rec: dict = {"subject": subject.name, "tool": subject.tool.name, "workload": workload.name,
                     "round": rnd, "slot": chain.slot}
        chain.setup_rc = 0
        if not self.repos.prepare(self, chain, workload):
            rec.update({"rc": chain.setup_rc or 1, "failed_step": "setup", "log": chain.setup_log})
            host.log(f"[{workload.name} r{rnd}] {subject.name:<16} setup FAILED, see {chain.setup_log}")
            return rec
        rec["setup_s"] = round(chain.setup_s, 2)
        rec["setup_reused"] = chain.reused
        stem = os.path.join(self.log_dir, f"{workload.name}.r{rnd}.{subject.name}")
        step = workload.timed
        if step.op == "restore":
            if self.cold_restore:
                for d in subject.tool.cache_dirs(chain.ctx):
                    if os.path.exists(d):
                        host.reset_dir(d)
            host.reset_dir(self.restore_dest)
        if step.op == "backup":
            rec["gen"] = resolve_gen(step, chain.latest)
        try:
            cmd = self.command_for(chain, step)
        except (RuntimeError, ValueError) as exc:
            chain.broken = True
            rec.update({"rc": 1, "failed_step": "timed", "error": str(exc)})
            return rec
        subprocess.run(["sync"], check=False)
        if self.settle is not None:
            self.settle(chain.setup_log)
        if self.drop_caches:
            host.drop_caches(chain.setup_log)
        env = self.env_for(chain, cmd, subject.tool.measure_env(stem))
        argv = [*subject.wrapper, *cmd.argv]
        wire = self.wire_counter
        before = wire() if wire else None
        m = host.measure(argv, log_path=stem + ".log", env=env, cwd=cmd.cwd, timeout=self.timeout,
                         timeline_path=stem + ".timeline.tsv", interval=self.poll_interval,
                         extra=(lambda: {"net_bytes": wire() or 0}) if wire else None,
                         extra_fields=("net_bytes",) if wire else ())
        after = wire() if wire else None
        if step.op == "restore":
            shutil.rmtree(self.restore_dest, ignore_errors=True)
        rec.update(measurement_fields(m))
        rec["failed_step"] = None if m.returncode == 0 else "timed"
        rec["command"] = tl.Command(argv, cmd.env, cmd.cwd).display(subject.tool.env(chain.ctx))
        rec["log"] = m.log_path
        if wire:
            stats, series = host.bw_stats([(s["t_ms"] / 1000, s["net_bytes"]) for s in m.samples])
            rec.update({k: round(v, 3) for k, v in stats.items()})
            if before is not None and after is not None:
                rec["net_bytes"] = after - before
                rec["avg_mibs"] = round((after - before) / 2**20 / m.wall_s, 1) if m.wall_s else None
            if series:
                with open(stem + ".bw.tsv", "w") as f:
                    f.write("t_s\tmibs\n" + "".join(f"{t:.2f}\t{v:.1f}\n" for t, v in series))
        rec.update(subject.tool.measure_extras(stem))
        if m.returncode == 0:
            if step.op == "backup":
                subject.tool.after_backup(chain.ctx, self.dataset.root, step.name, m.output())
            chain.latest = workload.latest_after(chain.latest)
        else:
            chain.broken = True
        if self.collect_repo_bytes:
            rec["repo_bytes"] = self.repos.repo_bytes(self, chain)
        host.log(run_line(rec))
        return rec

    def collect_tool_stats(self, chain: Chain, repo_bytes: int | None) -> None:
        """Per-tool stats and the repository size, taken before the repository is removed."""
        stats_path = os.path.join(self.out_dir, f"{chain.subject.name}.stats.txt")
        with open(stats_path, "w") as f:
            f.write(f"# {chain.subject.name} ({chain.subject.tool.name}), round {chain.rnd}, {chain.ctx.target.url}\n")
        for cmd in chain.subject.tool.stats(chain.ctx):
            host.run_logged(cmd.argv, stats_path, env=self.env_for(chain, cmd), cwd=cmd.cwd, timeout=600)
        with open(os.path.join(self.out_dir, "repo-sizes.txt"), "a") as f:
            f.write(f"{repo_bytes if repo_bytes is not None else 'NA'}\t{chain.subject.name}\t{chain.ctx.target.url}\n")


def measurement_fields(m: host.Measurement) -> dict:
    return {
        "rc": m.returncode,
        "timed_out": m.timed_out,
        "wall_s": round(m.wall_s, 3),
        "user_s": round(m.user_s, 3),
        "sys_s": round(m.sys_s, 3),
        "cpu_s": round(m.cpu_s, 3),
        "maxrss_kb": m.maxrss_kb,
        "peak_vmrss_kb": m.peaks.get("VmRSS", 0),
        "peak_anon_kb": m.peaks.get("RssAnon", 0),
        "peak_file_kb": m.peaks.get("RssFile", 0),
        "peak_shmem_kb": m.peaks.get("RssShmem", 0),
        "peak_threads": m.peaks.get("Threads", 0),
        "voluntary_ctx_switches": m.voluntary_ctx_switches,
        "involuntary_ctx_switches": m.involuntary_ctx_switches,
        "fs_in": m.fs_in,
        "fs_out": m.fs_out,
    }


def run_line(rec: dict) -> str:
    parts = [f"[{rec['workload']} r{rec['round']}] {rec['subject']:<16}"]
    if rec.get("wall_s") is not None:
        parts.append(f"wall={rec['wall_s']:.2f}s cpu={rec['cpu_s']:.1f}s rss={rec['maxrss_kb'] / 1024:.1f}MiB "
                     f"anon={rec['peak_anon_kb'] / 1024:.1f}MiB")
    if rec.get("repo_bytes") is not None:
        parts.append(f"repo={rec['repo_bytes'] / 2**20:.1f}MiB")
    if rec.get("net_bytes") is not None:
        parts.append(f"net={rec['net_bytes'] / 2**20:.1f}MiB avg={rec.get('avg_mibs', '-')}MiB/s "
                     f"p10={rec.get('p10_mibs', '-')} cv={rec.get('cv', '-')}")
    if rec.get("setup_reused"):
        parts.append("(repo reused)")
    if rec["rc"] != 0:
        parts.append(f"FAILED rc={rec['rc']}, see {rec.get('log')}")
    return " ".join(parts)


# ---------------------------------------------------------------------------
# Results files
# ---------------------------------------------------------------------------


def write_results(out_dir: str, meta: dict, records: list[dict]) -> str:
    """results.json (the one schema) plus a flat results.tsv; returns the json path."""
    path = os.path.join(out_dir, "results.json")
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"schema": RESULTS_SCHEMA, "meta": meta, "runs": records}, f, indent=1, default=str)
    os.replace(tmp, path)
    with open(os.path.join(out_dir, "results.tsv"), "w") as f:
        f.write("\t".join(TSV_FIELDS) + "\n")
        for r in records:
            f.write("\t".join("" if r.get(k) is None else str(r.get(k)) for k in TSV_FIELDS) + "\n")
    return path


def load_results(path: str) -> tuple[dict, list[dict]]:
    with open(path) as f:
        data = json.load(f)
    if not isinstance(data, dict) or data.get("schema") != RESULTS_SCHEMA:
        raise ValueError(f"{path} is not a {RESULTS_SCHEMA} results file")
    return data.get("meta", {}), data.get("runs", [])


# ---------------------------------------------------------------------------
# Summary: medians and round-paired deltas against the first subject
# ---------------------------------------------------------------------------

Value = Callable[[dict], float | None]


def field_value(key: str, scale: float = 1.0) -> Value:
    def get(r: dict) -> float | None:
        v = r.get(key)
        return None if v is None else v / scale
    return get


@dataclass(frozen=True)
class Column:
    header: str
    value: Value
    width: int
    prec: int
    agg: str = "median"  # median | min | max


@dataclass(frozen=True)
class Delta:
    """Median over rounds of (subject - first subject) in the same round."""

    header: str
    value: Value
    width: int
    relative: bool  # percent change; else the absolute difference
    prec: int = 1
    count_header: str = ""  # also show how many rounds the subject was lower
    count_width: int = 7


def _agg(values: list[float], how: str) -> float:
    return {"median": statistics.median, "min": min, "max": max}[how](values)


def summarize(records: list[dict], subjects: list[str], workloads: list[str], columns: list[Column],
              deltas: list[Delta], notes: list[str] = ()) -> str:
    """Per-workload tables. Failed runs (rc != 0) are excluded."""
    lines: list[str] = []
    for workload in workloads:
        rows = [r for r in records if r["workload"] == workload and r.get("rc") == 0]
        if not rows:
            continue
        lines.append(f"== {workload} ==")
        header = f"{'subject':<16}{'n':>3}" + "".join(f"{c.header:>{c.width}}" for c in columns)
        for d in deltas:
            header += f"{d.header:>{d.width}}" + (f"{d.count_header:>{d.count_width}}" if d.count_header else "")
        lines.append(header)
        base_by_round = {r["round"]: r for r in rows if r["subject"] == subjects[0]}
        for name in subjects:
            mine = [r for r in rows if r["subject"] == name]
            if not mine:
                continue
            line = f"{name:<16}{len(mine):>3}"
            for c in columns:
                vals = [v for v in (c.value(r) for r in mine) if v is not None]
                line += f"{'-':>{c.width}}" if not vals else f"{_agg(vals, c.agg):>{c.width}.{c.prec}f}"
            for d in deltas:
                diffs = []
                if name != subjects[0]:
                    for r in mine:
                        b = base_by_round.get(r["round"])
                        if b is None:
                            continue
                        v, bv = d.value(r), d.value(b)
                        if v is None or bv is None or (d.relative and not bv):
                            continue
                        diffs.append(100 * (v / bv - 1) if d.relative else v - bv)
                if diffs:
                    line += f"{statistics.median(diffs):>+{d.width}.{d.prec}f}"
                    if d.count_header:
                        line += f"{f'{sum(1 for x in diffs if x < 0)}/{len(diffs)}':>{d.count_width}}"
                else:
                    line += f"{'-':>{d.width}}" + (f"{'-':>{d.count_width}}" if d.count_header else "")
            lines.append(line)
        lines.append("")
    lines.extend(notes)
    return "\n".join(lines)


def _anon_mib(r: dict) -> float | None:
    return None if r.get("peak_anon_kb") is None else r["peak_anon_kb"] / 1024


def _file_shmem_mib(r: dict) -> float | None:
    if r.get("peak_file_kb") is None:
        return None
    return (r["peak_file_kb"] + r.get("peak_shmem_kb", 0)) / 1024


RSS_MIB = field_value("maxrss_kb", 1024)
WALL = field_value("wall_s")
CPU = field_value("cpu_s")

MEM_COLUMNS = [
    Column("rss med", RSS_MIB, 9, 1), Column("rss min", RSS_MIB, 9, 1, "min"), Column("rss max", RSS_MIB, 9, 1, "max"),
    Column("wall med", WALL, 9, 2), Column("cpu med", CPU, 8, 1),
    Column("anon med", _anon_mib, 9, 1), Column("file med", _file_shmem_mib, 9, 1),
]
MEM_DELTAS = [Delta("d rss med", RSS_MIB, 10, False, count_header="lower"), Delta("d wall%", WALL, 8, True)]
MEM_NOTES = [
    "rss in MiB, wall/cpu in seconds; d = round-paired median delta vs the first subject",
    "anon/file = peak RssAnon and peak RssFile+RssShmem from the /proc poller (sampled, MiB)",
]

NET_COLUMNS = [
    Column("wall_s", WALL, 9, 2), Column("cpu_s", CPU, 8, 1), Column("rss_MiB", RSS_MIB, 9, 1),
    Column("anon_MiB", _anon_mib, 9, 1), Column("bw_mean", field_value("mean_mibs"), 9, 1),
    Column("bw_p10", field_value("p10_mibs"), 8, 1), Column("bw_max", field_value("max_mibs"), 8, 1),
    Column("cv", field_value("cv"), 6, 2), Column("idle", field_value("idle_frac"), 6, 2),
]
NET_DELTAS = [Delta("d_wall%", WALL, 9, True, count_header="faster"), Delta("d_rss%", RSS_MIB, 8, True)]
NET_NOTES = [
    "wall/cpu in s, rss/anon in MiB (polled VmHWM / peak RssAnon); "
    "bw_* in MiB/s over 250 ms buckets of the shaped port's byte counter (both directions)",
    "d_wall%/d_rss% = median round-paired delta vs the first subject; faster = rounds with lower wall",
]

BENCH_COLUMNS = [
    Column("wall_s", WALL, 9, 2), Column("cpu_s", CPU, 9, 1), Column("rss_MiB", RSS_MIB, 9, 1),
    Column("repo_GiB", field_value("repo_bytes", 2**30), 9, 3), Column("net_MiB", field_value("net_bytes", 2**20), 9, 1),
]
BENCH_DELTAS = [Delta("d_wall%", WALL, 9, True, count_header="faster"), Delta("d_rss%", RSS_MIB, 8, True)]
BENCH_NOTES = [
    "medians over rounds; wall/cpu in s, rss = peak RSS (VmHWM) in MiB, repo = repository size after the run, "
    "net = bytes through the shaped port (both directions)",
    "d_wall%/d_rss% = median round-paired delta vs the first subject; faster = rounds with lower wall",
]

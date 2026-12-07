"""Profile one vykar command with heaptrack and/or perf.

One subject per profiler: the profiler wraps only the timed step of the
workload (`sweep.Subject.wrapper`), and every profiler gets a fresh
repository with the workload's untimed setup, so e.g. `perf record` of
`backup` profiles the same backup as heaptrack did. Repositories live in
the shared backends: local under the run dir, `rest` on vykar-server (which
must be empty), `s3` under `vykar-profile/profile/<run-id>/` (only that
prefix is removed afterwards).

The data is a generated corpus (`--corpus`, see `store`). Modes: `backup`
(the `full` workload: gen-0 into an empty repository), `backup-incremental`
(gen-1 on top of a gen-0 backup), `backup-unchanged` (no-change backup),
`restore`, and the vykar-only `compact`, `prune` and `check`.
"""

import argparse
import contextlib
import glob
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone

from . import backends as bk
from . import config as cfg
from . import host
from . import store
from . import sweep as sw
from . import tools as tl
from .workloads import FULL, INCREMENTAL, RESTORE, UNCHANGED, Dataset, vykar_maintenance

MODES = ("backup", "backup-incremental", "backup-unchanged", "restore", "compact", "prune", "check")
MODE_WORKLOADS = {"backup": FULL, "backup-incremental": INCREMENTAL, "backup-unchanged": UNCHANGED, "restore": RESTORE}
PERF_RECORD_FREQ = 99
COST_TYPE = "peak"


def _need(cmd: str) -> None:
    if shutil.which(cmd) is None:
        host.die(f"missing required command: {cmd}")


def mode_workload(mode: str, args: argparse.Namespace):
    if mode in MODE_WORKLOADS:
        return MODE_WORKLOADS[mode]
    return vykar_maintenance(mode, compact_threshold=args.compact_threshold, dry_run=args.dry_run,
                             verify_data=args.verify_data)


def profiler_subjects(profiler: str, tool: tl.VykarTool, run_dir: str, stamp: str,
                      perf_events: str = "") -> list[sw.Subject]:
    """heaptrack, perf stat and perf record as wrappers around the timed step."""
    subjects = []
    if profiler in ("heaptrack", "both"):
        template = os.path.join(run_dir, f"heaptrack.vykar.{stamp}.%p.gz")
        subjects.append(sw.Subject("heaptrack", tool, ("heaptrack", "-o", template)))
    if profiler in ("perf", "both"):
        stat = ["perf", "stat", "-d", "-r", "1", "-o", os.path.join(run_dir, "perf.stat.txt")]
        if perf_events:
            stat += ["-e", perf_events]
        subjects.append(sw.Subject("perf-stat", tool, (*stat, "--")))
        subjects.append(sw.Subject("perf-record", tool, ("perf", "record", "-F", str(PERF_RECORD_FREQ), "-g",
                                                         "--output", os.path.join(run_dir, "perf.data"))))
    return subjects


def resolve_heaptrack_data_file(run_dir: str, stamp: str) -> str:
    for pattern in (f"heaptrack.vykar.{stamp}.*.gz.zst", f"heaptrack.vykar.{stamp}.*.gz"):
        files = sorted(glob.glob(os.path.join(run_dir, pattern)), key=os.path.getmtime, reverse=True)
        if files:
            return files[0]
    host.die(f"could not find heaptrack output in: {run_dir}")
    return ""  # unreachable


def render_heaptrack_reports(run_dir: str, stamp: str, mode: str) -> str:
    heaptrack_file = resolve_heaptrack_data_file(run_dir, stamp)
    analysis_txt = os.path.join(run_dir, "heaptrack.analysis.txt")
    stacks_txt = os.path.join(run_dir, "heaptrack.stacks.txt")
    flamegraph_svg = os.path.join(run_dir, "heaptrack.flamegraph.svg")
    host.log("[report] heaptrack text analysis and stacks")
    with open(analysis_txt, "w") as f:
        subprocess.run(["heaptrack_print", "-f", heaptrack_file], stdout=f, check=True)
    subprocess.run(["heaptrack_print", "-f", heaptrack_file, "--flamegraph-cost-type", COST_TYPE, "-F", stacks_txt],
                   stdout=subprocess.DEVNULL, check=True)
    flamegraph_pl = shutil.which("flamegraph.pl")
    if not flamegraph_pl:
        fg_dir = "/tmp/FlameGraph"
        flamegraph_pl = os.path.join(fg_dir, "flamegraph.pl")
        if not os.path.isfile(flamegraph_pl):
            if os.path.exists(fg_dir):
                shutil.rmtree(fg_dir)
            subprocess.run(["git", "clone", "--depth", "1", "https://github.com/brendangregg/FlameGraph.git", fg_dir],
                           capture_output=True, check=True)
    host.log("[report] flamegraph SVG")
    with open(stacks_txt) as stacks_in, open(flamegraph_svg, "w") as svg_out:
        subprocess.run(["perl", flamegraph_pl, "--title", f"heaptrack: {COST_TYPE} (vykar-cli profiling, mode={mode})",
                        "--colors", "mem", "--countname", COST_TYPE], stdin=stacks_in, stdout=svg_out, check=True)
    return heaptrack_file


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="profile",
        description="Build vykar with the profiling profile and run heaptrack/perf around one workload's timed step.",
    )
    parser.add_argument("--mode", required=True, choices=MODES,
                        help="profiling mode: backup = gen-0 into an empty repository, backup-incremental = gen-1 "
                             "after gen-0, backup-unchanged = a no-change backup")
    parser.add_argument("--backend", choices=["local", "rest", "s3"], default="local",
                        help="storage backend (default: local)")
    parser.add_argument("--corpus", default=store.DEFAULT_CORPUS,
                        help=f"generated corpus to back up: a spec name in scripts/corpora/ or a spec YAML "
                             f"(default: {store.DEFAULT_CORPUS}; built under $CORPUS_ROOT if missing)")
    parser.add_argument("--profiler", choices=["heaptrack", "perf", "both"], default="heaptrack",
                        help="profiler to use (default: heaptrack)")
    parser.add_argument("--skip-build", action="store_true", help="skip cargo build")
    parser.add_argument("--vykar-bin", default=None,
                        help="profile this binary instead of target/profiling/vykar (implies --skip-build)")
    parser.add_argument("--no-drop-caches", action="store_true", help="do not drop caches before profiling")
    parser.add_argument("--dry-run", action="store_true", help="enable dry-run for compact/prune")
    parser.add_argument("--verify-data", action="store_true", help="include --verify-data for check")
    parser.add_argument("--compact-threshold", default="10", help="compact threshold percentage (default: 10)")
    args = parser.parse_args()

    defaults = cfg.load_defaults()
    workload = mode_workload(args.mode, args)

    # vykar_testbench/ -> testbench/ -> scripts/ -> repository root
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    skip_build = args.skip_build or args.vykar_bin is not None
    if not skip_build:
        _need("cargo")
    _need("perl")
    _need("git")
    if args.profiler in ("heaptrack", "both"):
        _need("heaptrack")
        _need("heaptrack_print")
    if args.profiler in ("perf", "both"):
        _need("perf")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_id = f"{stamp}-{os.getpid()}"
    run_dir = os.path.join(defaults.runtime_root, "heaptrack", "reports", stamp, args.mode)
    os.makedirs(run_dir, exist_ok=True)
    work_dir = os.path.join(run_dir, "work")
    vykar_bin = os.path.abspath(args.vykar_bin) if args.vykar_bin else os.path.join(repo_root, "target", "profiling", "vykar")

    if not skip_build:
        host.log("[build] vykar-cli with the profiling profile")
        subprocess.run(["cargo", "build", "-p", "vykar-cli", "--profile", "profiling"], cwd=repo_root, check=True)
    else:
        host.log("[build] skipped")
    if not os.path.isfile(vykar_bin):
        host.die(f"vykar binary not found: {vykar_bin}")

    backend = bk.make_backend(args.backend, defaults=defaults, run_id=run_id, namespace="profile",
                              local_root=os.path.join(work_dir, "repos"), s3_bucket="vykar-profile")
    tool = tl.VykarTool(vykar_bin, defaults=defaults, repo_label=f"profile-{args.backend}",
                        snapshot_label="corpus-profile", minimal_config=False)
    subjects = profiler_subjects(args.profiler, tool, run_dir, stamp, os.environ.get("PERF_EVENTS", ""))

    host.install_exit_signals()
    os.makedirs(work_dir, exist_ok=True)
    sweep = None
    held = contextlib.ExitStack()
    try:
        corpus = held.enter_context(store.open_corpus(args.corpus))
        source_path = corpus.live_path
        if workload.max_gen >= corpus.generations:
            raise RuntimeError(f"corpus {corpus.name} has no gen-{workload.max_gen}; mode {args.mode} needs it")
        backend.preflight(run_dir)
        sweep = sw.Sweep(subjects=subjects, workloads=[workload], rounds=1, backend=backend,
                         dataset=Dataset.of_corpus(corpus),
                         out_dir=run_dir, state_root=work_dir, passphrase=defaults.passphrase,
                         restore_dest=os.path.join(run_dir, "restore-target"),
                         meta={"kind": "profile", "mode": args.mode, "profiler": args.profiler},
                         cold_restore=False, collect_repo_bytes=False, drop_caches=not args.no_drop_caches)
        sweep.run()
    except RuntimeError as exc:
        host.die(str(exc))
    finally:
        with host.shielded():
            if sweep is not None:
                sw.write_results(run_dir, sweep.meta, sweep.records)
            try:
                backend.finish()
            except Exception as exc:  # noqa: BLE001
                host.warn(f"backend cleanup failed: {exc}")
            shutil.rmtree(work_dir, ignore_errors=True)
            held.close()

    failed = [r for r in sweep.records if r.get("rc") != 0]
    for r in failed:
        host.warn(f"{r['subject']}: {r.get('failed_step')} step failed (rc={r.get('rc')}), see {r.get('log')}")
    heaptrack_file = ""
    by_subject = {r["subject"]: r for r in sweep.records}
    if "heaptrack" in by_subject and by_subject["heaptrack"].get("rc") == 0:
        heaptrack_file = render_heaptrack_reports(run_dir, stamp, args.mode)
    perf_data = os.path.join(run_dir, "perf.data")
    if os.path.exists(perf_data):
        host.log("[report] perf report")
        with open(os.path.join(run_dir, "perf.report.txt"), "w") as f:
            subprocess.run(["perf", "report", "--stdio", "--input", perf_data], stdout=f,
                           stderr=subprocess.STDOUT, check=False)

    with open(os.path.join(run_dir, "meta.txt"), "w") as f:
        f.write(f"mode={args.mode}\nbackend={args.backend}\n")
        f.write(f"timestamp_utc={datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}\n")
        f.write(f"vykar_bin={vykar_bin}\nsource={source_path}\nprofiler={args.profiler}\n")
        f.write(f"skip_build={1 if skip_build else 0}\ndrop_caches={0 if args.no_drop_caches else 1}\n")
        f.write(f"workload={workload.name}: {workload.description}\n")
        for r in sweep.records:
            f.write(f"profile_cmd[{r['subject']}]={r.get('command', '')}\n")
        if heaptrack_file:
            f.write(f"heaptrack_data={heaptrack_file}\n")

    print()
    print("Run complete. Outputs:")
    print(f"  mode:      {args.mode}")
    print(f"  backend:   {args.backend}")
    print(f"  profiler:  {args.profiler}")
    print(f"  run_dir:   {run_dir}")
    if heaptrack_file:
        print(f"  flamegraph: {os.path.join(run_dir, 'heaptrack.flamegraph.svg')}")
    if args.profiler in ("perf", "both"):
        print(f"  perf_stat: {os.path.join(run_dir, 'perf.stat.txt')}")
        print(f"  perf_data: {perf_data}")
    print(f"  results:   {os.path.join(run_dir, 'results.json')}")
    if failed:
        sys.exit(1)

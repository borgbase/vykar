"""Autonomous vykar stress test: a repeat loop of correctness phases.

Every iteration runs `backup -> list -> restore + verify -> delete previous
snapshot -> compact -> prune` (plus a periodic `check` / `check
--verify-data`) through the same `phases.PhaseRunner` as `scenario`, on one
repository owned by this run (`backends`, namespace `stress`). Format v6
compact refuses to sweep a repository to empty (no snapshot listed while the
index holds chunks), so each iteration deletes the previous iteration's
snapshot and keeps the new one. The first failing phase stops the run and
preserves every artifact for debugging; a passing run removes them.

The data is a generated corpus (`--corpus`, see `store`): iteration i backs
up generation (i - 1) mod N of it through the same `live/` path, so every
iteration after the first backs up changed data (gen-N -> gen-0 included).
"""

import argparse
import os
import shutil
import sys
import time
from datetime import datetime, timezone

from . import backends as bk
from . import config as cfg
from . import host
from . import store
from . import tools as tl
from .phases import PhaseRunner


def _log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", file=sys.stderr, flush=True)


def iteration_phases(i: int, *, backend: str, check_every: int, verify_data_every: int) -> list[tuple[str, dict]]:
    """(log name, phase) for iteration `i` (1-based)."""
    backup: dict = {"action": "backup"}
    if backend == "rest":
        backup["args"] = ["--connections", "6"]
    phases: list[tuple[str, dict]] = [
        ("backup", backup),
        ("list", {"action": "list", "last": 20, "expect_latest": True}),
        ("restore", {"action": "verify"}),
        ("delete", {"action": "delete_snapshot", "snapshot": "previous"}),
        ("compact", {"action": "compact", "threshold": "0"}),
        ("prune", {"action": "prune"}),
    ]
    if check_every > 0 and i % check_every == 0:
        phases.append(("check", {"action": "check"}))
    if verify_data_every > 0 and i % verify_data_every == 0:
        phases.append(("check-data", {"action": "check", "verify_data": True}))
    return phases


def iteration_gen(i: int, generations: int) -> int:
    """The corpus generation iteration `i` (1-based) backs up."""
    return (i - 1) % generations


def counter_key(name: str, phase: dict, result: dict) -> str | None:
    """The summary counter a passed phase adds to (None for a skipped delete)."""
    if result.get("skipped"):
        return None
    return {"backup": "backups", "list": "lists", "restore": "restores", "delete": "deletes",
            "compact": "compacts", "prune": "prunes", "check": "checks", "check-data": "verify_checks"}.get(name)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="stress", description="Autonomous vykar stress test against a generated "
                                                                 "corpus, cycling through its generations.")
    parser.add_argument("--iterations", type=int, default=1000, help="loop count (default: 1000)")
    parser.add_argument("--check-every", type=int, default=50,
                        help="run 'check' every N iterations; 0 disables (default: 50)")
    parser.add_argument("--verify-data-every", type=int, default=0,
                        help="run 'check --verify-data' every N iters; 0 disables (default: 0)")
    parser.add_argument("--backend", choices=list(bk.BACKENDS), default="local", help="storage backend (default: local)")
    parser.add_argument("--drop-caches", action="store_true", help="drop OS file caches before backup and restore")
    parser.add_argument("--time-v", action="store_true",
                        help="write each step's wall/CPU/maxrss (wait4) next to its log and keep the logs")
    parser.add_argument("--vykar-bin", default=None, help="vykar binary (default: from PATH)")
    parser.add_argument("--corpus", default=store.DEFAULT_CORPUS,
                        help=f"generated corpus: a spec name in scripts/corpora/ or a spec YAML "
                             f"(default: {store.DEFAULT_CORPUS}; built under $CORPUS_ROOT if missing)")
    args = parser.parse_args(argv)
    vykar_bin = args.vykar_bin or shutil.which("vykar")
    if not vykar_bin or not os.path.isfile(vykar_bin):
        host.die("vykar binary not found on PATH; use --vykar-bin")
    with store.open_corpus(args.corpus) as corpus:
        run(args, corpus, os.path.abspath(vykar_bin))


def run(args: argparse.Namespace, corpus: store.Corpus, vykar_bin: str) -> None:
    defaults = cfg.load_defaults()
    corpus_dir = corpus.live_path

    stress_root = os.environ.get("STRESS_ROOT", os.path.join(defaults.runtime_root, "stress", args.backend))
    work_dir = os.path.join(stress_root, "work")
    log_dir = os.path.join(work_dir, "logs")
    host.reset_dir(work_dir)

    run_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{os.getpid()}"
    try:
        repos = bk.make_backend(args.backend, defaults=defaults, run_id=run_id, namespace="stress",
                                local_root=os.path.join(defaults.repo_root, "stress", run_id),
                                s3_bucket="vykar-stress")
        repos.preflight(work_dir)
    except (RuntimeError, ValueError) as exc:
        host.die(str(exc))
    tag = "repo"
    tool = tl.VykarTool(vykar_bin, defaults=defaults, repo_label=f"stress-{args.backend}", minimal_config=False,
                        source=corpus_dir)
    ctx = tl.RepoContext(repos.target(tag), os.path.join(work_dir, "state"), defaults.passphrase)
    runner = PhaseRunner(tool, ctx, corpus_dir, work_dir, log_dir, drop_caches=args.drop_caches,
                         write_timing=args.time_v, corpus=corpus)
    _log(f"Stress backend={args.backend} repo_url={ctx.target.url} corpus={corpus.name} "
         f"({corpus.generations} generations)")

    current = {"iteration": 0, "step": "startup"}

    def fail(msg: str) -> None:
        print("Failure context:", file=sys.stderr)
        print(f"  iteration:      {current['iteration']}", file=sys.stderr)
        print(f"  step:           {current['step']}", file=sys.stderr)
        print(f"  snapshot:       {runner.latest_snapshot or '<none>'}", file=sys.stderr)
        print(f"  repository_url: {ctx.target.url}", file=sys.stderr)
        print(f"  logs:           {log_dir}", file=sys.stderr)
        _log("Run failed; preserving artifacts for debugging")
        host.die(msg)

    def step(name: str, phase: dict, i: int) -> dict:
        current["step"] = name
        runner.log_prefix = f"iter-{i:06d}-"
        result = runner.run(phase, name)
        if not result["passed"]:
            fail(f"{name} failed at iteration {i}: {result['detail'][:2000]}")
        return result

    counts = dict.fromkeys(("backups", "lists", "restores", "deletes", "compacts", "prunes", "checks",
                            "verify_checks"), 0)
    repos.prepare(tag)
    tool.prepare(ctx)
    _log("Initializing repository")
    step("init", {"action": "init"}, 0)
    _log(f"Starting stress run iterations={args.iterations}")
    start_ts = time.time()
    for i in range(1, args.iterations + 1):
        current["iteration"] = i
        runner.activate(iteration_gen(i, corpus.generations))
        for name, phase in iteration_phases(i, backend=args.backend, check_every=args.check_every,
                                            verify_data_every=args.verify_data_every):
            _log(f"[{i}/{args.iterations}] {name}" + (f" gen-{runner.gen}" if name == "backup" else ""))
            result = step(name, phase, i)
            key = counter_key(name, phase, result)
            if key:
                counts[key] += 1
        _log(f"[{i}/{args.iterations}] done ({int(time.time() - start_ts)}s elapsed)")

    elapsed = int(time.time() - start_ts)
    _log("Stress run complete")
    print("Summary:")
    print(f"  iterations:          {args.iterations}")
    for key, label in (("backups", "backups"), ("lists", "lists"), ("restores", "restores"), ("deletes", "deletes"),
                       ("compacts", "compacts"), ("prunes", "prunes"), ("checks", "check"),
                       ("verify_checks", "check --verify-data")):
        print(f"  {label + ':':<21}{counts[key]}")
    print(f"  elapsed_sec:         {elapsed}")

    with host.shielded():
        repos.cleanup(tag, lambda: runner.delete_repo("cleanup-delete-repo"))
        repos.finish()
        if args.time_v:
            _log(f"Preserving logs (--time-v enabled): {log_dir}")
            for name in os.listdir(work_dir):
                if name != "logs":
                    shutil.rmtree(os.path.join(work_dir, name), ignore_errors=True)
        else:
            shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    main()

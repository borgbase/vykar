"""Scenario runner: YAML-driven end-to-end correctness testing for vykar.

Each run gets its own repository on the backend (`backends`, namespace
`scenario`) and executes the YAML's phases through the shared
`phases.PhaseRunner`; the repository is removed after every run.

The YAML's `corpus` (generator spec, see `corpus.normalize_spec`) and
`churn` sections define a corpus with one generation per `churn` phase.
By default it lives in the corpus store (`store`), keyed by the spec and
seed, so a repeated scenario reuses it; `--ephemeral` builds it with a
random seed in a temporary directory and deletes it afterwards. Every run
starts at gen-0; `churn` switches the backed-up path to the next
generation, and `verify` diffs the restore against the generation the
snapshot backed up.
"""

import argparse
import hashlib
import json
import os
import random
import re
import shutil
import statistics
import sys
import time
from datetime import datetime, timezone

import yaml

from . import backends as bk
from . import config as cfg
from . import corpus as gen
from . import host
from . import store
from . import tools as tl
from .phases import PhaseRunner


# ---------------------------------------------------------------------------
# Report helpers
# ---------------------------------------------------------------------------

_GIB = 1024 ** 3


def _compute_timing_stats(samples: list[float]) -> dict | None:
    if not samples:
        return None
    stdev = 0.0 if len(samples) == 1 else statistics.stdev(samples)
    return {
        "count": len(samples),
        "mean_sec": statistics.mean(samples),
        "stdev_sec": stdev,
        "min_sec": min(samples),
        "max_sec": max(samples),
    }


def _compute_normalized_stats(samples: list[float]) -> dict | None:
    if not samples:
        return None
    stdev = 0.0 if len(samples) == 1 else statistics.stdev(samples)
    mean_value = statistics.mean(samples)
    return {
        "normalized_sample_count": len(samples),
        "mean_sec_per_gib": mean_value,
        "stdev_sec_per_gib": stdev,
        "min_sec_per_gib": min(samples),
        "max_sec_per_gib": max(samples),
        "mean_gib_per_sec": 0.0 if mean_value == 0 else 1.0 / mean_value,
    }


def _phase_normalized_metric(phase: dict) -> tuple[str, float] | None:
    action = phase.get("action", "")
    duration = phase.get("duration_sec", 0.0)
    if duration <= 0:
        return None
    if action in {"backup", "verify"}:
        corpus_bytes = phase.get("corpus_bytes_at_phase_start", 0)
        if corpus_bytes <= 0:
            return None
        return "corpus_bytes_at_phase_start", duration / (corpus_bytes / _GIB)
    if action == "churn":
        added_bytes = phase.get("stats", {}).get("added_bytes", 0)
        if added_bytes <= 0:
            return None
        return "added_bytes", duration / (added_bytes / _GIB)
    return None


def build_summary(summaries: list[dict]) -> dict:
    """Build aggregate timing summary for runs and phases."""
    passed_runs = [s for s in summaries if s.get("passed", False)]
    run_samples = [s.get("duration_sec", 0.0) for s in passed_runs]
    run_totals = _compute_timing_stats(run_samples)
    if run_totals is None:
        run_totals = {
            "count": 0,
            "excluded_failed_runs": len(summaries),
            "mean_sec": 0.0,
            "stdev_sec": 0.0,
            "min_sec": 0.0,
            "max_sec": 0.0,
        }
    else:
        run_totals["excluded_failed_runs"] = len(summaries) - len(passed_runs)

    phase_buckets: dict[str, dict] = {}
    phase_order: list[str] = []
    for run in summaries:
        for phase in run.get("phases", []):
            action = phase.get("action", "")
            label = phase.get("label", "")
            key = action if not label else f"{action} ({label})"
            if key not in phase_buckets:
                phase_buckets[key] = {
                    "key": key,
                    "action": action,
                    "label": label,
                    "samples": [],
                    "normalized_samples": [],
                    "normalization": None,
                    "count": 0,
                    "passed_count": 0,
                    "failed_count": 0,
                }
                phase_order.append(key)
            bucket = phase_buckets[key]
            bucket["count"] += 1
            if phase.get("passed", False):
                bucket["passed_count"] += 1
                bucket["samples"].append(phase.get("duration_sec", 0.0))
                normalized = _phase_normalized_metric(phase)
                if normalized is not None:
                    normalization, value = normalized
                    bucket["normalization"] = normalization
                    bucket["normalized_samples"].append(value)
            else:
                bucket["failed_count"] += 1

    phases = []
    for key in phase_order:
        bucket = phase_buckets[key]
        stats = _compute_timing_stats(bucket.pop("samples"))
        normalized_stats = _compute_normalized_stats(bucket.pop("normalized_samples"))
        if stats is None:
            stats = {"mean_sec": 0.0, "stdev_sec": 0.0, "min_sec": 0.0, "max_sec": 0.0}
        if normalized_stats is None:
            normalized_stats = {
                "normalized_sample_count": 0,
                "mean_sec_per_gib": 0.0,
                "stdev_sec_per_gib": 0.0,
                "min_sec_per_gib": 0.0,
                "max_sec_per_gib": 0.0,
                "mean_gib_per_sec": 0.0,
            }
        phases.append({**bucket, **stats, **normalized_stats})

    return {
        "run_totals": run_totals,
        "note": "Every run backs up the same corpus generations; compare backup/verify/churn by normalized data "
                "size metrics.",
        "phases": phases,
    }


def write_run_summary(run_dir: str, phases: list[dict]) -> str:
    """Write summary.json for a single run. Returns path to the file."""
    os.makedirs(run_dir, exist_ok=True)
    path = os.path.join(run_dir, "summary.json")
    with open(path, "w") as f:
        json.dump({"phases": phases}, f, indent=2)
    return path


def write_aggregate_report(output_dir: str, summaries: list[dict]) -> str:
    """Write report.json aggregating all run summaries. Returns path."""
    path = os.path.join(output_dir, "report.json")
    total = len(summaries)
    passed = sum(1 for s in summaries if s.get("passed", False))
    summary = build_summary(summaries)
    with open(path, "w") as f:
        json.dump(
            {
                "total_runs": total,
                "passed": passed,
                "failed": total - passed,
                "summary": summary,
                "runs": summaries,
            },
            f,
            indent=2,
        )
    return path


def print_summary(summaries: list[dict]) -> None:
    """Print human-readable summary table to stdout."""
    total = len(summaries)
    passed = sum(1 for s in summaries if s.get("passed", False))
    failed = total - passed

    print(f"\n{'='*60}")
    print(f"  Scenario Results: {passed}/{total} runs passed")
    print(f"{'='*60}")

    summary = build_summary(summaries)
    run_totals = summary["run_totals"]
    print("  Performance Summary")
    print(
        "  total run: "
        f"samples={run_totals['count']} "
        f"avg={run_totals['mean_sec']:.2f}s "
        f"stdev={run_totals['stdev_sec']:.2f}s "
        f"min={run_totals['min_sec']:.2f}s "
        f"max={run_totals['max_sec']:.2f}s"
    )
    print(f"  note: {summary['note']}")
    for phase in summary["phases"]:
        if phase["action"] in {"backup", "verify", "churn"} and phase["normalized_sample_count"] > 0:
            unit = "sec/GiB-added" if phase["normalization"] == "added_bytes" else "sec/GiB"
            print(
                f"  {phase['key']}: "
                f"samples={phase['normalized_sample_count']} "
                f"avg={phase['mean_sec_per_gib']:.2f} {unit} "
                f"stdev={phase['stdev_sec_per_gib']:.2f} "
                f"min={phase['min_sec_per_gib']:.2f} "
                f"max={phase['max_sec_per_gib']:.2f} "
                f"(avg {phase['mean_gib_per_sec']:.2f} GiB/s)"
            )
        else:
            print(
                f"  {phase['key']}: "
                f"samples={phase['passed_count']} "
                f"avg={phase['mean_sec']:.2f}s "
                f"stdev={phase['stdev_sec']:.2f}s "
                f"min={phase['min_sec']:.2f}s "
                f"max={phase['max_sec']:.2f}s"
            )

    failed_runs = [s for s in summaries if not s.get("passed")]
    if failed_runs:
        print("  Failed Runs")
        for s in failed_runs:
            run_id = s.get("run_id", "?")
            phases_ok = s.get("phases_passed", 0)
            phases_total = s.get("phases_total", 0)
            print(f"  Run {run_id:>3}: phases={phases_ok}/{phases_total}")
            for p in s.get("failed_phases", []):
                print(f"           -> {p}")

    print(f"{'='*60}")
    if failed:
        print(f"  FAILED: {failed} run(s)")
    else:
        print(f"  All {total} run(s) passed")
    print()


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------


def _log(msg: str) -> None:
    print(f"[scenario] {msg}", file=sys.stderr, flush=True)


def make_backend(backend: str, defaults: cfg.Defaults, run_id: str) -> bk.Backend:
    """Scenario repositories: one per run, under the `scenario` namespace of each backend."""
    return bk.make_backend(backend, defaults=defaults, run_id=run_id, namespace="scenario",
                           local_root=os.path.join(defaults.repo_root, "scenario", run_id),
                           s3_bucket="vykar-scenario")


def scenario_spec(scenario: dict, seed: int | None) -> dict:
    """The normalized corpus spec of a scenario: its `corpus` and `churn` sections, one generation per churn
    phase, and `seed` (if given) over the spec's own."""
    raw = dict(scenario.get("corpus") or {})
    raw["churn"] = {**(raw.get("churn") or {}), **(scenario.get("churn") or {})}
    raw["generations"] = sum(1 for p in scenario.get("phases", []) if p.get("action") == "churn")
    if seed is not None:
        raw["seed"] = seed
    return gen.normalize_spec(raw)


def store_name(scenario: dict, spec: dict) -> str:
    """The store name of a scenario's corpus: one per (scenario, spec + seed)."""
    slug = re.sub(r"[^A-Za-z0-9._-]+", "-", str(scenario.get("name", "unnamed"))).strip("-") or "unnamed"
    return f"scenario-{slug}-{hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()[:10]}"


def run_scenario(
    scenario: dict,
    *,
    corpus: store.Corpus,
    backend: str,
    runs: int,
    output_dir: str,
    vykar_bin: str,
) -> bool:
    """Run a complete scenario on an open corpus. Returns True if all runs passed."""
    name = scenario.get("name", "unnamed")
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    work_dir = os.path.abspath(os.path.join(output_dir, name, timestamp))
    os.makedirs(work_dir, exist_ok=True)

    repo_label = f"scenario-{name}"
    phases = scenario.get("phases", [])

    all_summaries = []
    all_passed = True

    defaults = cfg.load_defaults()
    run_id = f"{timestamp}-{os.getpid()}"
    repos = make_backend(backend, defaults, run_id)
    repos.preflight(work_dir)
    _log(f"  repo: {repos.describe()}")
    _log(f"  corpus: {corpus.name} ({corpus.generations} generation(s)) at {corpus.live_path}")
    tool = tl.VykarTool(vykar_bin, defaults=defaults, repo_label=repo_label, minimal_config=False,
                        source=corpus.live_path)

    interrupted = False
    try:
        for run_idx in range(1, runs + 1):
            run_id_str = f"{run_idx:03d}"
            run_dir = os.path.join(work_dir, f"run-{run_id_str}")
            os.makedirs(run_dir, exist_ok=True)
            _log(f"Run {run_id_str}/{runs:03d}: from gen-0")

            tag = f"run-{run_id_str}"
            ctx = tl.RepoContext(repos.target(tag), os.path.join(run_dir, "state"), defaults.passphrase)
            runner = PhaseRunner(tool, ctx, corpus.live_path, work_dir, os.path.join(run_dir, "logs"), corpus=corpus)

            phase_results = []
            run_passed = True
            stop_scenario = False
            t0 = time.monotonic()

            try:
                runner.activate(0)
                repos.prepare(tag)
                tool.prepare(ctx)
                for i, phase in enumerate(phases):
                    action = phase["action"]
                    label = phase.get("label", "")
                    phase_desc = f"{action}" + (f" ({label})" if label else "")
                    _log(f"  [{run_id_str}] phase {i+1}/{len(phases)}: {phase_desc}")

                    pr = runner.run(phase, name=f"{i + 1:02d}-{action}")
                    phase_results.append(pr)

                    status = "ok" if pr["passed"] else "FAILED"
                    _log(f"  [{run_id_str}]   -> {status} ({pr['duration_sec']}s) {pr['detail'][:120]}")

                    if not pr["passed"]:
                        run_passed = False
                        if pr.get("stop_scenario"):
                            stop_scenario = True
                            _log(f"  [{run_id_str}] repeated verify diff mismatch; full diff follows")
                            print(pr["detail"], file=sys.stderr, flush=True)
                        break

            except KeyboardInterrupt:
                _log(f"  [{run_id_str}] interrupted — cleaning up")
                run_passed = False
                interrupted = True
            finally:
                # Every run's repository is removed (the YAML's `cleanup`
                # phase deletes it first via vykar on a passing run).
                with host.shielded():
                    try:
                        repos.cleanup(tag, lambda: runner.delete_repo("cleanup-delete-repo"))
                    except Exception as exc:  # noqa: BLE001 - report, keep going
                        _log(f"  [{run_id_str}] repository cleanup failed: {exc}")

            duration = round(time.monotonic() - t0, 2)
            failed_phases = [
                f"{p['action']}({p.get('label','')}): {p['detail'][:80]}"
                for p in phase_results
                if not p["passed"]
            ]

            run_summary = {
                "run_id": run_id_str,
                "passed": run_passed,
                "duration_sec": duration,
                "phases_passed": sum(1 for p in phase_results if p["passed"]),
                "phases_total": len(phase_results),
                "failed_phases": failed_phases,
                "phases": phase_results,
            }
            all_summaries.append(run_summary)
            write_run_summary(run_dir, phase_results)

            if not run_passed:
                all_passed = False

            _log(f"  Run {run_id_str}: {'PASS' if run_passed else 'FAIL'} ({duration}s)")
            if interrupted:
                _log(f"Stopping scenario after run {run_id_str}: interrupted")
                break
            if stop_scenario:
                _log(f"Stopping scenario after run {run_id_str} due to repeated verify diff mismatch")
                break
    finally:
        with host.shielded():
            try:
                repos.finish()
            except Exception as exc:  # noqa: BLE001
                _log(f"backend cleanup failed: {exc}")

    write_aggregate_report(work_dir, all_summaries)
    print_summary(all_summaries)

    _log(f"Report: {os.path.join(work_dir, 'report.json')}")
    return all_passed


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="scenario",
        description="YAML-driven scenario testing for vykar",
    )
    parser.add_argument("scenario", help="path to YAML scenario file")
    parser.add_argument(
        "--backend",
        choices=["local", "rest", "s3", "sftp"],
        default=None,
        help="storage backend (default: all)",
    )
    parser.add_argument("--runs", type=int, default=1, help="number of runs (default: 1)")
    parser.add_argument("--output-dir", default="./output", help="output directory (default: ./output)")
    parser.add_argument("--vykar-bin", default=None, help="path to vykar binary (default: from PATH)")
    parser.add_argument("--seed", type=int, default=None,
                        help="corpus seed (default: the YAML's corpus.seed, else 0; random with --ephemeral)")
    parser.add_argument("--ephemeral", action="store_true",
                        help="generate the corpus (random seed unless --seed) in a temporary directory under "
                             "$CORPUS_ROOT and delete it afterwards, instead of keeping it in the corpus store")
    parser.add_argument(
        "--corpus-gb",
        type=float,
        default=None,
        help="override the corpus size (gen-0) in GiB (default: scenario YAML)",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.corpus_gb is not None and args.corpus_gb <= 0:
        parser.error("--corpus-gb must be greater than 0")

    vykar_bin = args.vykar_bin
    if vykar_bin is None:
        vykar_bin = shutil.which("vykar")
        if vykar_bin is None:
            print("error: vykar binary not found on PATH; use --vykar-bin", file=sys.stderr)
            sys.exit(1)

    with open(args.scenario) as f:
        scenario = yaml.safe_load(f)
    if scenario is None:
        scenario = {}

    if args.corpus_gb is not None:
        scenario.setdefault("corpus", {})["size"] = f"{args.corpus_gb}gb"

    seed = args.seed
    if seed is None and args.ephemeral:
        seed = random.randint(0, 2**31)
    backends = [args.backend] if args.backend else ["local", "rest", "s3", "sftp"]
    all_passed = True

    try:
        spec = scenario_spec(scenario, seed)
        if args.ephemeral:
            _log(f"Ephemeral corpus, seed {spec['seed']}")
            held = store.ephemeral_corpus(spec, name=f"scenario-{spec['seed']}")
        else:
            held = store.open_corpus(spec=spec, name=store_name(scenario, spec))
        with held as corpus:
            for backend in backends:
                if len(backends) > 1:
                    print(f"\n{'='*60}", file=sys.stderr)
                    print(f"  Backend: {backend}", file=sys.stderr)
                    print(f"{'='*60}", file=sys.stderr, flush=True)

                try:
                    passed = run_scenario(
                        scenario,
                        corpus=corpus,
                        backend=backend,
                        runs=args.runs,
                        output_dir=args.output_dir,
                        vykar_bin=vykar_bin,
                    )
                except store.CorpusError:
                    raise
                except (RuntimeError, ValueError) as exc:
                    # A backend that is not set up (service down, root-owned
                    # /mnt/repos, a non-empty REST server) fails only itself.
                    print(f"error: {backend}: {exc}", file=sys.stderr)
                    passed = False
                if not passed:
                    all_passed = False
    except (store.CorpusError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        sys.exit(1)

    sys.exit(0 if all_passed else 1)

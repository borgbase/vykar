"""Interleaved A/B benchmark of `vykar backup` over a shaped loopback link (a thin frontend over `sweep`).

Backends: `s3` (MinIO), `rest` (vykar-server), `sftp` (sshd), plus `local` as
an unshaped reference (see `backends`).

Per sweep:
- takes the host-wide benchmark locks (`host.BENCH_LOCK_PATHS`), so it never
  runs concurrently with `mem-ab`, `benchmark` or `s3bench.py`;
- shapes only the backend's TCP port on `lo` with netem (`host.shaped`:
  delay applies per direction, so RTT = 2 x `--delay-ms`) and puts the
  previous `lo` state back on exit unless `--keep-netem` is given;
- per variant and round creates a fresh repository, runs `vykar init` and the
  selected workloads (`--workload`, default `full` = timed backup of gen-0
  of the generated corpus; `incremental` = timed backup of gen-1 on top of
  it; `unchanged` = timed no-change backup), and deletes the repository
  afterwards.

Per run it records wall, user/sys CPU and max RSS (wait4), peak RssAnon and
thread count (/proc poller), and samples the shaped band's byte counter every
100 ms for upload-rate stability (mean / p10 / p50 / p90 / max / cv / idle
fraction over 250 ms buckets). Binaries carrying the measurement-only http
trace patch write per-request timings to `$VYKAR_HTTP_TRACE`; a non-empty
trace is summarised, an empty or missing one is ignored (SFTP never has one).
"""

from __future__ import annotations

import argparse
import contextlib
import os
import shutil
import sys
import time

from . import backends as bk
from . import config as cfg
from . import host
from . import memab
from . import store
from . import sweep as sw
from .workloads import INCREMENTAL, Dataset, parse_workloads

REPO_LABEL = "net-ab"
NAMESPACE = "net-ab"
POLL_INTERVAL_S = 0.1


def parse_net_variants(
    specs: list[str],
    env_specs: list[str],
    conn_specs: list[str],
    thread_specs: list[str],
    connections: int | None,
    threads: int | None,
) -> list[memab.Variant]:
    """`memab.parse_variants` plus per-variant ``NAME=N`` limits overrides."""
    out = memab.parse_variants(specs, env_specs)
    for v in out:
        v.connections, v.threads = connections, threads
    by_name = {v.name: v for v in out}
    for flag, attr, items in (("--variant-conn", "connections", conn_specs), ("--variant-threads", "threads", thread_specs)):
        for spec in items:
            name, sep, n = spec.partition("=")
            if not sep or name not in by_name:
                raise ValueError(f"{flag} must be NAME=N for a known variant, got: {spec}")
            try:
                value = int(n)
            except ValueError:
                raise ValueError(f"{flag} value must be an integer, got: {spec}") from None
            if value < 1:
                raise ValueError(f"{flag} value must be >= 1, got: {spec}")
            setattr(by_name[name], attr, value)
    return out


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="net-ab",
        description="Interleaved A/B benchmark of `vykar backup` against s3/rest/sftp over a netem-shaped loopback "
                    "port (local = unshaped reference).",
    )
    parser.add_argument("--variant", action="append", default=[], metavar="NAME=BINARY",
                        help="a vykar binary to measure; repeat. The first is the baseline.")
    parser.add_argument("--variant-conn", action="append", default=[], metavar="NAME=N",
                        help="per-variant limits.connections; repeat")
    parser.add_argument("--variant-threads", action="append", default=[], metavar="NAME=N",
                        help="per-variant limits.threads; repeat")
    parser.add_argument("--variant-env", action="append", default=[], metavar="NAME:KEY=VALUE",
                        help="extra environment variable for one variant; repeat")
    parser.add_argument("--rounds", type=int, default=3, help="runs per variant (default: 3)")
    parser.add_argument("--backend", choices=bk.BACKENDS, default="s3")
    parser.add_argument("--corpus", default=store.DEFAULT_CORPUS,
                        help=f"generated corpus to back up: a spec name in scripts/corpora/ or a spec YAML "
                             f"(default: {store.DEFAULT_CORPUS}; built under $CORPUS_ROOT if missing)")
    parser.add_argument("--workload", default="full",
                        help="comma-separated, of full, incremental, unchanged, restore (default: full)")
    parser.add_argument("--connections", type=int, default=None, help="limits.connections (default: vykar's)")
    parser.add_argument("--threads", type=int, default=None, help="limits.threads (default: vykar's auto)")
    parser.add_argument("--incremental", action="store_true",
                        help="also run the incremental workload (timed backup of gen-1 after gen-0)")
    parser.add_argument("--delay-ms", type=float, default=20,
                        help="one-way delay on the backend port (RTT = 2x; default 20). 0 = no delay; the port is "
                             "still routed through a count-only pfifo so bandwidth is measured")
    parser.add_argument("--rate", default=None, help="optional netem rate, e.g. 200mbit")
    parser.add_argument("--keep-netem", action="store_true",
                        help="leave the shaping in place on exit instead of restoring the previous lo state")
    parser.add_argument("--out", default=None, help="results directory (default: $RUNTIME_ROOT/net-ab/<stamp>)")
    parser.add_argument("--work-dir", default=None,
                        help="scratch dir for caches and local repos (default: <REPO_ROOT>/net-ab)")
    parser.add_argument("--s3-bucket", default="vykar-net-ab", help="bucket for s3 repos (default: vykar-net-ab)")
    parser.add_argument("--rest-stash-existing", action="store_true",
                        help="rest only: save a repository already on the server, and put it back afterwards")
    return parser


def selected_workloads(spec: str, incremental: bool) -> list:
    workloads = parse_workloads(spec)
    if incremental and INCREMENTAL not in workloads:
        workloads.append(INCREMENTAL)
    return workloads


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    try:
        variants = parse_net_variants(args.variant, args.variant_env, args.variant_conn, args.variant_threads,
                                      args.connections, args.threads)
        workloads = selected_workloads(args.workload, args.incremental)
    except ValueError as exc:
        host.die(str(exc))
    for v in variants:
        if not (os.path.isfile(v.binary) and os.access(v.binary, os.X_OK)):
            host.die(f"not an executable for variant {v.name}: {v.binary}")
    if args.rounds < 1:
        host.die("--rounds must be >= 1")
    if args.delay_ms < 0:
        host.die("--delay-ms must be >= 0")

    defaults = cfg.load_defaults()
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    run_id = f"{stamp}-{os.getpid()}"
    out_dir = os.path.abspath(os.path.expanduser(args.out or os.path.join(defaults.runtime_root, "net-ab", stamp)))
    os.makedirs(out_dir, exist_ok=True)
    work = os.path.abspath(os.path.expanduser(args.work_dir or os.path.join(defaults.repo_root, "net-ab")))
    try:
        run_dir = host.checked_child(work, run_id)
        backend = bk.make_backend(args.backend, defaults=defaults, run_id=run_id, namespace=NAMESPACE,
                                  local_root=os.path.join(run_dir, "repos"), s3_bucket=args.s3_bucket,
                                  rest_stash_existing=args.rest_stash_existing)
        endpoint = backend.endpoint()
    except ValueError as exc:
        host.die(str(exc))
    want: host.Shaping | None = None
    if endpoint is not None:
        ep_host, port = endpoint
        if not host.is_ipv4_loopback(ep_host):
            host.die(f"{args.backend} endpoint {ep_host}:{port} is not an IPv4 loopback address; "
                     f"net-ab only shapes {host.DEV}")
        want = host.Shaping((port,), args.delay_ms, args.rate)
    elif args.delay_ms or args.rate:
        host.log("[netem] local backend: no network, no shaping")

    host.install_exit_signals()
    work_created = not os.path.exists(work)
    sweep: sw.Sweep | None = None
    with host.host_locks(), store.open_corpus(args.corpus) as corpus:
        host.log(f"locks acquired; out={out_dir}; corpus {corpus.name} ({corpus.live_path})")
        if max(w.max_gen for w in workloads) >= corpus.generations:
            host.die(f"corpus {corpus.name} has no gen-1; the incremental workload needs one")
        os.makedirs(run_dir)  # fails if it exists: everything under it is ours
        try:
            with contextlib.ExitStack() as stack:
                stack.callback(_finish_backend, backend)
                if want is not None:
                    stack.enter_context(host.shaped(want, keep=args.keep_netem))
                    rtt = 2 * args.delay_ms
                    for w in host.window_warnings(host.socket_buffer_limits(), rtt):
                        host.warn(w)
                    if args.backend == "sftp" and rtt > 0:
                        host.log("[netem] note: SFTP upload throughput is also bounded by the server's SSH channel "
                                 "window (OpenSSH: 2 MiB) / RTT per connection")
                backend.preflight(out_dir)
                subjects = memab.variant_subjects(variants, defaults, repo_label=REPO_LABEL, http_trace=True)
                state_root = os.path.join(run_dir, "state")
                os.makedirs(state_root)
                sweep = sw.Sweep(
                    subjects=subjects, workloads=workloads, rounds=args.rounds, backend=backend,
                    dataset=Dataset.of_corpus(corpus), out_dir=out_dir, state_root=state_root,
                    passphrase=defaults.passphrase, restore_dest=os.path.join(run_dir, "restore"),
                    meta={"kind": "net-ab", "run_id": run_id, "delay_ms": args.delay_ms,
                          "rtt_ms": 2 * args.delay_ms if want else None, "rate": args.rate, "endpoint": endpoint},
                    wire_counter=host.leaf_bytes if want is not None else None, poll_interval=POLL_INTERVAL_S)
                sweep.run(on_record=lambda _r: sw.write_results(out_dir, sweep.meta, sweep.records))
        except RuntimeError as exc:
            host.die(str(exc))
        finally:
            with host.shielded():
                if sweep is not None:
                    sw.write_results(out_dir, sweep.meta, sweep.records)
                shutil.rmtree(run_dir, ignore_errors=True)
                if work_created:
                    with contextlib.suppress(OSError):
                        os.rmdir(work)

    summary = sw.summarize(sweep.records, [v.name for v in variants], [w.name for w in sweep.workloads],
                           sw.NET_COLUMNS, sw.NET_DELTAS, sw.NET_NOTES)
    with open(os.path.join(out_dir, "summary.txt"), "w") as f:
        f.write(summary + "\n")
    print()
    print(summary)
    print(f"\nresults: {out_dir}/results.json")
    if any(r.get("rc") != 0 for r in sweep.records):
        sys.exit(1)


def _finish_backend(backend: bk.Backend) -> None:
    with host.shielded():
        try:
            backend.finish()
        except Exception as exc:  # noqa: BLE001 - must not mask the netem restore
            host.warn(f"backend cleanup at exit failed: {exc}")


if __name__ == "__main__":
    main()

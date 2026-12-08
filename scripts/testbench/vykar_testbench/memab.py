"""Interleaved A/B peak-RSS comparison of vykar binaries (a thin frontend over `sweep`).

Peak RSS on a single host drifts between sweeps and is bimodal within one, so
a candidate may only be compared against a baseline measured in the same
sweep. Every variant runs once per round in a rotated order, and before every
run the identical repository + cache snapshot is restored from a template
(`TemplateRepos`), then the sweep reports per-variant medians and
round-paired deltas against the first variant.

The data is a generated corpus (`--corpus`, see `store`); every backup reads
its stable `live/` path. Workloads (`--workload`, comma-separated):
- `full`: the repo is empty (initialised); the measured command backs up gen-0.
- `incremental`: the repo holds a backup of gen-0; the measured command backs
  up gen-1 (changed data, same path).
- `unchanged`: the repo holds a backup of gen-0; the measured command backs it
  up again (nothing changed).
- `both` (the default) = `full,incremental`.
- `restore` (alone): the repo holds one backup of gen-0; the measured command
  restores `latest` into an empty destination directory. Restore does not
  modify the repository, so the repo is seeded once (and can be reused across
  sweeps with `--reuse-work-dir`); only the cache directory is reset from a
  template, and the destination is recreated empty before and deleted after
  every run.

Besides the peak RSS (`maxrss_kb`), every run polls `/proc/<pid>/status` and records the
peaks of RssAnon / RssFile / RssShmem plus a per-run timeline file, since the
total alone cannot tell heap from file-backed (mmap'd) pages.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from dataclasses import dataclass, field

from . import config as cfg
from . import host
from . import store
from . import sweep as sw
from . import tools as tl
from .backends import LocalBackend, Target
from .workloads import FULL, INCREMENTAL, RESTORE, UNCHANGED, Dataset, Workload, parse_workloads

REPO_LABEL = "mem-ab"
SNAPSHOT_LABEL = "corpus"
DEFAULT_WORKLOAD = "both"
RESTORE_SEED_MARKER = "restore-seed.json"


@dataclass
class Variant:
    name: str
    binary: str
    env: dict[str, str] = field(default_factory=dict)
    connections: int | None = None
    threads: int | None = None


def parse_variants(specs: list[str], env_specs: list[str]) -> list[Variant]:
    """Parse ``NAME=BINARY`` and ``NAME:KEY=VALUE`` command-line specs."""
    variants: list[Variant] = []
    for spec in specs:
        name, sep, binary = spec.partition("=")
        if not sep or not name or not binary:
            raise ValueError(f"--variant must be NAME=BINARY, got: {spec}")
        if any(v.name == name for v in variants):
            raise ValueError(f"duplicate variant name: {name}")
        if "/" in name or name in (".", ".."):
            raise ValueError(f"variant name must not be path-like: {name}")
        variants.append(Variant(name=name, binary=os.path.abspath(os.path.expanduser(binary))))
    if len(variants) < 1:
        raise ValueError("at least one --variant is required")
    for spec in env_specs:
        name, sep, assignment = spec.partition(":")
        key, eq, value = assignment.partition("=")
        if not sep or not eq or not key:
            raise ValueError(f"--variant-env must be NAME:KEY=VALUE, got: {spec}")
        matches = [v for v in variants if v.name == name]
        if not matches:
            raise ValueError(f"--variant-env names unknown variant: {name}")
        matches[0].env[key] = value
    return variants


def variant_subjects(variants: list[Variant], defaults: cfg.Defaults, *, repo_label: str,
                     http_trace: bool = False) -> list[sw.Subject]:
    """One vykar adapter per variant: an A/B variant is just another vykar instance."""
    return [sw.Subject(v.name, tl.VykarTool(v.binary, defaults=defaults, repo_label=repo_label,
                                            snapshot_label=SNAPSHOT_LABEL, threads=v.threads,
                                            connections=v.connections, env=v.env, minimal_config=False,
                                            http_trace=http_trace),
                       meta={"env": v.env, "threads": v.threads, "connections": v.connections})
            for v in variants]


def selected_workloads(choice: str) -> list[Workload]:
    """`both` = full + incremental; otherwise a comma-separated list; `restore` only on its own."""
    workloads = [FULL, INCREMENTAL] if choice == "both" else parse_workloads(choice)
    if RESTORE in workloads and len(workloads) > 1:
        raise ValueError("--workload restore cannot be combined with backup workloads")
    return workloads


def check_restore_dest(dest: str, protected: list[str]) -> None:
    """The restore destination is deleted before and after every run."""
    host.check_disjoint(dest, protected, "restore destination")


class TemplateRepos(sw.Repos):
    """Every run restores the same repository + cache snapshot (made once, by the first variant).

    All variants run against one repository path (`<work>/run/repo`) and one
    cache path (`<work>/run/cache`), so the snapshot is used at the path it
    was created at; each variant only has its own config file. Templates:
    `full` = the initialised empty repository, `base` = it plus a backup of
    gen-0 (for `incremental` and `unchanged`), `restore` = the cache after
    that backup.
    """

    def __init__(self, work: str, workloads: list[Workload], out_dir: str, reuse: bool) -> None:
        self.work = work
        self.run_dir = os.path.join(work, "run")
        self.repo_dir = os.path.join(self.run_dir, "repo")
        self.cache_dir = os.path.join(self.run_dir, "cache")
        self.workloads = workloads
        self.setup_log = os.path.join(out_dir, "setup.log")
        self.reuse = reuse
        self.templates: dict[str, tuple[str, int | None]] = {}  # workload -> (template dir, latest generation)

    def context(self, sweep: sw.Sweep, name: str) -> tl.RepoContext:
        return tl.RepoContext(Target("local", self.repo_dir, path=self.repo_dir), os.path.join(self.work, "state", name),
                              sweep.passphrase, cache_dir=self.cache_dir)

    def meta_context(self, sweep: sw.Sweep, subject: sw.Subject) -> tl.RepoContext:
        return self.context(sweep, subject.name)

    def seed(self, sweep: sw.Sweep) -> None:
        """Create the templates with the first variant (restore: only if not reused)."""
        first = sweep.subjects[0]
        chain = sw.Chain(0, 0, first, "repo", self.context(sweep, first.name), self.setup_log)
        for s in sweep.subjects:
            s.tool.prepare(self.context(sweep, s.name))  # every variant's config, rewritten per sweep

        def run(cmd: tl.Command, what: str) -> None:
            host.log(f"[setup] {what}")
            if not sweep.run_untimed(chain, cmd, self.setup_log, what):
                raise RuntimeError(f"setup failed ({what}); see {self.setup_log}")

        def backup_gen0(what: str) -> None:
            sweep.dataset.activate(0)
            run(first.tool.backup(chain.ctx, sweep.dataset.root, "setup"), what)

        if self.workloads == [RESTORE]:
            self.templates["restore"] = (os.path.join(self.work, "template-restore-cache"), 0)
            if self.reuse:
                return
            os.makedirs(self.repo_dir)
            run(first.tool.init(chain.ctx)[0], "init repo")
            backup_gen0("backup of gen-0 (restore seed)")
            host.copy_tree(self.cache_dir, self.templates["restore"][0])
            return
        os.makedirs(self.repo_dir)
        run(first.tool.init(chain.ctx)[0], "init repo")
        if FULL in self.workloads:
            self.templates["full"] = (os.path.join(self.work, "template-full"), None)
            host.copy_tree(self.run_dir, self.templates["full"][0])
        if INCREMENTAL in self.workloads or UNCHANGED in self.workloads:
            backup_gen0("backup of gen-0 (base template)")
            base = (os.path.join(self.work, "template-base"), 0)
            host.copy_tree(self.run_dir, base[0])
            self.templates["incremental"] = self.templates["unchanged"] = base

    def open(self, sweep: sw.Sweep, rnd: int, slot: int, subject: sw.Subject) -> sw.Chain:
        return sw.Chain(rnd, slot, subject, "repo", self.context(sweep, subject.name), self.setup_log)

    def prepare(self, sweep: sw.Sweep, chain: sw.Chain, workload: Workload) -> bool:
        template, latest = self.templates[workload.name]
        host.copy_tree(template, self.cache_dir if workload.name == "restore" else self.run_dir)
        chain.latest = latest
        chain.ctx.last_source = sweep.dataset.root
        return True


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mem-ab",
        description="Interleaved A/B peak-RSS comparison of `vykar backup` / `vykar restore` between binaries.",
    )
    parser.add_argument("--variant", action="append", default=[], metavar="NAME=BINARY",
                        help="a vykar binary to measure; repeat. The first is the baseline.")
    parser.add_argument("--variant-env", action="append", default=[], metavar="NAME:KEY=VALUE",
                        help="extra environment variable for one variant; repeat")
    parser.add_argument("--workload", default=DEFAULT_WORKLOAD,
                        help="comma-separated, of full, incremental, unchanged; or restore alone; "
                             "both = full,incremental (default: both)")
    parser.add_argument("--rounds", type=int, default=8, help="runs per variant per workload (default: 8)")
    parser.add_argument("--corpus", default=store.DEFAULT_CORPUS,
                        help=f"generated corpus to back up: a spec name in scripts/corpora/ or a spec YAML "
                             f"(default: {store.DEFAULT_CORPUS}; built under $CORPUS_ROOT if missing)")
    parser.add_argument("--threads", type=int, default=None, help="limits.threads (default: vykar's auto)")
    parser.add_argument("--connections", type=int, default=None,
                        help="limits.connections (default: vykar's default; also the restore reader thread count)")
    parser.add_argument("--work-dir", default=None, help="scratch directory for repos (default: /mnt/repos/mem-ab)")
    parser.add_argument("--out-dir", default=None, help="where results are written (default: $RUNTIME_ROOT/mem-ab/<stamp>)")
    parser.add_argument("--drop-caches", action="store_true", help="drop the page cache before every measured run")
    parser.add_argument("--keep", action="store_true", help="keep the work directory afterwards")
    parser.add_argument("--reuse-work-dir", action="store_true",
                        help="restore only: reuse a work dir seeded by an earlier sweep (seed it if absent); implies --keep")
    parser.add_argument("--restore-dest", default=None,
                        help="restore only: destination directory, recreated per run "
                             "(default: $RUNTIME_ROOT/mem-ab-restore-dest, i.e. a different disk than /mnt/repos)")
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)

    try:
        variants = parse_variants(args.variant, args.variant_env)
        workloads = selected_workloads(args.workload)
    except ValueError as exc:
        host.die(str(exc))
    for v in variants:
        if not os.path.isfile(v.binary):
            host.die(f"binary not found for variant {v.name}: {v.binary}")
        v.threads, v.connections = args.threads, args.connections
    if args.rounds < 1:
        host.die("--rounds must be >= 1")
    restore_mode = workloads == [RESTORE]
    if args.reuse_work_dir and not restore_mode:
        host.die("--reuse-work-dir is only supported with --workload restore")
    keep = args.keep or args.reuse_work_dir

    defaults = cfg.load_defaults()
    work = os.path.abspath(args.work_dir or os.path.join(defaults.repo_root, "mem-ab"))
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    out_dir = os.path.abspath(args.out_dir or os.path.join(defaults.runtime_root, "mem-ab", stamp))
    restore_dest = os.path.abspath(os.path.expanduser(
        args.restore_dest or os.path.join(defaults.runtime_root, "mem-ab-restore-dest")))

    host.install_exit_signals()
    with host.host_locks((host.MEM_LOCK_PATH,)), store.open_corpus(args.corpus) as corpus:
        if max(w.max_gen for w in workloads) >= corpus.generations:
            host.die(f"corpus {corpus.name} has no gen-1 (generations: 0 in its spec); the incremental workload "
                     "needs one")
        source = corpus.dir
        os.makedirs(out_dir, exist_ok=True)
        try:
            host.check_disjoint(work, [source, out_dir, *defaults.service_data_dirs()], "work directory")
            if restore_mode:
                check_restore_dest(restore_dest, [source, work, out_dir])
        except ValueError as exc:
            host.die(str(exc))
        identity = {"corpus": corpus.name, "spec_hash": corpus.hash, "source": corpus.live_path}
        marker_path = os.path.join(work, RESTORE_SEED_MARKER)
        reuse = False
        if args.reuse_work_dir and os.path.isfile(marker_path):
            with open(marker_path) as f:
                marker = json.load(f)
            if {k: marker.get(k) for k in identity} != identity:
                host.die(f"{work} was seeded from corpus {marker.get('corpus')} (spec {marker.get('spec_hash')}), "
                         f"not {corpus.name} ({corpus.hash})")
            reuse = True
            host.log(f"[setup] reusing seeded work dir {work} (seeded {marker.get('seeded_at')})")
        else:
            if os.path.exists(work):
                shutil.rmtree(work)
            os.makedirs(work)

        repos = TemplateRepos(work, workloads, out_dir, reuse)
        backend = LocalBackend(os.path.join(work, "run"), defaults)
        subjects = variant_subjects(variants, defaults, repo_label=REPO_LABEL)
        sweep = sw.Sweep(subjects=subjects, workloads=workloads, rounds=args.rounds, backend=backend,
                         dataset=Dataset.of_corpus(corpus), out_dir=out_dir, state_root=os.path.join(work, "state"),
                         passphrase=defaults.passphrase, restore_dest=restore_dest, repos=repos,
                         meta={"kind": "mem-ab", "work_dir": work},
                         cold_restore=False, collect_repo_bytes=False, drop_caches=args.drop_caches)
        try:
            source_bytes = corpus.stats(0)["bytes"]
            if restore_mode and not reuse:
                # Repo ~ corpus size worst case (incompressible), destination = corpus size.
                shortfall = host.space_shortfall({work: source_bytes, restore_dest: source_bytes})
                if shortfall:
                    host.die(f"not enough free space: {shortfall}")
            repos.seed(sweep)
            if restore_mode:
                if not reuse:
                    with open(marker_path, "w") as f:
                        json.dump({**identity, "source_bytes": source_bytes, "seed_binary": variants[0].binary,
                                   "seeded_at": stamp}, f, indent=2)
                shutil.rmtree(restore_dest, ignore_errors=True)  # leftover of an aborted sweep
                shortfall = host.space_shortfall({restore_dest: source_bytes})
                if shortfall:
                    host.die(f"not enough free space: {shortfall}")
            sweep.run(on_record=lambda _r: sw.write_results(out_dir, sweep.meta, sweep.records))
        except RuntimeError as exc:
            host.die(str(exc))
        finally:
            sw.write_results(out_dir, sweep.meta, sweep.records)
            if restore_mode:
                shutil.rmtree(restore_dest, ignore_errors=True)
            if not keep:
                shutil.rmtree(work, ignore_errors=True)

    summary = sw.summarize(sweep.records, [v.name for v in variants], [w.name for w in workloads],
                           sw.MEM_COLUMNS, sw.MEM_DELTAS, sw.MEM_NOTES)
    with open(os.path.join(out_dir, "summary.txt"), "w") as f:
        f.write(summary + "\n")
    print()
    print(summary)
    print(f"\nresults: {out_dir}/results.json")
    if any(r.get("rc") != 0 for r in sweep.records):
        sys.exit(1)


if __name__ == "__main__":
    main()

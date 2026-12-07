"""The corpus store: generated corpora, materialised once and shared by every frontend.

A corpus is defined by a spec (`scripts/corpora/<name>.yaml`, or a scenario's
own corpus/churn section) and built by `corpus` (the generator) under the
corpus root (`$CORPUS_ROOT`, default `~/corpora`; never under /mnt/repos, so
the data and the repositories stay on separate disks):

    <root>/<name>.lock               flock: one run or `corpus` command at a time
    <root>/<name>/manifest.json      spec + hash, seed, generator version, per-generation stats and checksums
    <root>/<name>/listings/gen-<k>.tsv.gz   per directory and file: path, size, mtime, digest, kind, link source
    <root>/<name>/gen-<k>/           generation k at rest (gen-0 = base, gen-1..N = churn rounds)
    <root>/<name>/live/              the generation being backed up; its gen-<k> directory is then absent
    <root>/<name>/state.json         which generation is live, plus a switch in progress
    <root>/.<name>.build/            an unfinished build (removed by the next build)

Generations share unchanged files through hardlinks (same inode, same
mtime; nlink > 1), and a changed file is always a new file, so switching the
live generation never changes a file under a path a tool already saw.
Successive backups of `live/` are real incrementals: `activate(k)` moves the
live generation back to `gen-<j>/` and `gen-<k>/` to `live/`, two renames
bracketed by `state.json`, so an interrupted switch is detected and repaired
from the directories alone on the next open (or by `corpus repair`).

`open_corpus` is what frontends use: it takes the lock, builds a missing
corpus, refuses one whose manifest does not match its spec or the generator
version, repairs the live state and quick-verifies every generation.
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import gzip
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
import time
from collections.abc import Callable, Iterator

import yaml

from . import config as cfg
from . import corpus as gen
from . import host

MANIFEST_FORMAT = "vykar-testbench-corpus/1"
DEFAULT_CORPUS = "default"
# vykar_testbench/ -> testbench/ -> scripts/
SPEC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "corpora")
LIVE = "live"
SHARING = ("unchanged and renamed files are hardlinks of the previous generation's file (same inode, same mtime, "
           "nlink > 1); a changed file (append, insert, overwrite, truncate, touch) is always a new file with a new "
           "inode, never modified in place")
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
MAX_PROBLEMS = 20

Log = Callable[[str], None]


class CorpusError(RuntimeError):
    """A corpus that cannot be used as asked (missing, stale, damaged, in use)."""


def corpus_root(raw: str | None = None) -> str:
    """The corpus root; refuses one on /mnt/repos (repositories and data stay on separate disks)."""
    root = os.path.abspath(os.path.expanduser(raw or cfg.load_defaults().corpus_root))
    real, repos = os.path.realpath(root), os.path.realpath(cfg.LOCAL_REPO_ROOT)
    if real == repos or real.startswith(repos.rstrip("/") + "/"):
        raise CorpusError(f"corpus root {root} is under {cfg.LOCAL_REPO_ROOT}: corpora and repositories must stay "
                          "on separate disks (set CORPUS_ROOT)")
    return root


def available_specs() -> list[str]:
    if not os.path.isdir(SPEC_DIR):
        return []
    return sorted(f[:-5] for f in os.listdir(SPEC_DIR) if f.endswith(".yaml"))


def load_spec(ref: str) -> tuple[str, dict]:
    """(name, normalized spec) of a spec name in scripts/corpora/ or a path to a spec YAML."""
    path = ref if ref.endswith((".yaml", ".yml")) or "/" in ref else os.path.join(SPEC_DIR, f"{ref}.yaml")
    if not os.path.isfile(path):
        raise CorpusError(f"no corpus spec {ref!r} ({path} not found); available: {', '.join(available_specs())}")
    with open(path) as f:
        raw = yaml.safe_load(f) or {}
    name = str(raw.get("name") or os.path.splitext(os.path.basename(path))[0])
    try:
        return name, gen.normalize_spec(raw)
    except ValueError as exc:
        raise CorpusError(f"{path}: {exc}") from None


def spec_hash(spec: dict) -> str:
    return hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()


def _fmt_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return f"{n:.1f} GiB"


def _write_json(path: str, data: dict) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


class Corpus:
    """One corpus in the store. Every method except the path helpers needs the lock (`lock()`)."""

    def __init__(self, name: str, spec: dict, root: str) -> None:
        if not _NAME_RE.match(name):
            raise CorpusError(f"invalid corpus name {name!r}")
        self.name, self.spec, self.root = name, spec, root
        self.hash = spec_hash(spec)
        self.dir = os.path.join(root, name)
        self.lock_path = os.path.join(root, f"{name}.lock")
        self.build_dir = os.path.join(root, f".{name}.build")
        self.live_path = os.path.join(self.dir, LIVE)
        self.state_path = os.path.join(self.dir, "state.json")
        self.manifest_path = os.path.join(self.dir, "manifest.json")
        self.current: int | None = None
        self._lock_fd: int | None = None

    @property
    def generations(self) -> int:
        """Number of generations, gen-0 included."""
        return 1 + self.spec["generations"]

    def gen_dir(self, k: int, base: str | None = None) -> str:
        return os.path.join(base or self.dir, f"gen-{k}")

    def listing_path(self, k: int, base: str | None = None) -> str:
        return os.path.join(base or self.dir, "listings", f"gen-{k}.tsv.gz")

    # -- locking -------------------------------------------------------------

    def lock(self) -> None:
        os.makedirs(self.root, exist_ok=True)
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            holder = os.pread(fd, 64, 0).decode(errors="replace").strip() or "?"
            os.close(fd)
            raise CorpusError(f"corpus {self.name} is in use by another run (pid {holder}); "
                              "two runs must not switch its live generation concurrently") from None
        os.ftruncate(fd, 0)
        os.pwrite(fd, f"{os.getpid()}\n".encode(), 0)
        self._lock_fd = fd

    def unlock(self) -> None:
        if self._lock_fd is not None:
            os.close(self._lock_fd)
            self._lock_fd = None

    # -- manifest ------------------------------------------------------------

    def read_manifest(self) -> dict | None:
        try:
            with open(self.manifest_path) as f:
                return json.load(f)
        except FileNotFoundError:
            return None

    def is_built(self) -> bool:
        return os.path.isfile(self.manifest_path)

    def mismatch(self, manifest: dict | None = None) -> str:
        """Why the built corpus does not match this spec and generator ("" if it does)."""
        m = manifest if manifest is not None else self.read_manifest()
        if m is None:
            return "not built"
        if m.get("format") != MANIFEST_FORMAT:
            return f"manifest format {m.get('format')!r}, expected {MANIFEST_FORMAT!r}"
        if m.get("generator_version") != gen.GENERATOR_VERSION:
            return f"built by generator version {m.get('generator_version')}, this is version {gen.GENERATOR_VERSION}"
        if m.get("spec_hash") != self.hash:
            return "built from a different spec"
        return ""

    def check(self) -> dict:
        m = self.read_manifest()
        reason = self.mismatch(m)
        if reason:
            raise CorpusError(f"corpus {self.name} in {self.dir} cannot be used: {reason}; rebuild it with "
                              f"`corpus build {self.name} --force`")
        return m

    # -- build ---------------------------------------------------------------

    def build(self, force: bool = False, jobs: int = 0, log: Log = host.log) -> dict:
        if self.is_built() and not force:
            return self.check()
        if os.path.exists(self.build_dir):
            log(f"[corpus] {self.name}: removing an unfinished build {self.build_dir}")
            shutil.rmtree(self.build_dir)
        if os.path.exists(self.dir):
            log(f"[corpus] {self.name}: removing the old corpus {self.dir}")
            shutil.rmtree(self.dir)
        need = gen.estimate_bytes(self.spec)
        shortfall = host.space_shortfall({self.root: need}, margin=1.1)
        if shortfall:
            raise CorpusError(f"not enough free space to build corpus {self.name}: {shortfall}")
        log(f"[corpus] {self.name}: building {self.generations} generation(s) into {self.dir} "
            f"(gen-0 ~{_fmt_bytes(self.spec['size'])}, all generations ~{_fmt_bytes(need)} on disk at most)")
        t0 = time.monotonic()
        os.makedirs(os.path.join(self.build_dir, "listings"))
        gens: list[dict] = []
        plan: gen.Plan | None = None
        disk = 0
        for k in range(self.generations):
            tk = time.monotonic()
            prev_dir = self.gen_dir(k - 1, self.build_dir) if k else None
            plan = gen.plan_gen0(self.spec) if k == 0 else gen.plan_churn(self.spec, k, plan)

            def progress(done: int, total: int, k: int = k) -> None:
                log(f"[corpus] {self.name}: gen-{k}: {done}/{total} files written")

            gen.build_generation(plan, self.gen_dir(k, self.build_dir), prev_dir, self.spec["seed"], jobs, progress)
            self._write_listing(plan, self.listing_path(k, self.build_dir))
            g = self._gen_stats(plan)
            disk += g["new_bytes"]
            gens.append(g)
            log(f"[corpus] {self.name}: gen-{k}: {g['files']} files, {g['dirs']} dirs, {_fmt_bytes(g['bytes'])} "
                f"({g['new_files']} files / {_fmt_bytes(g['new_bytes'])} new) in {time.monotonic() - tk:.0f} s")
        manifest = {
            "format": MANIFEST_FORMAT, "name": self.name, "generator_version": gen.GENERATOR_VERSION,
            "spec_hash": self.hash, "seed": self.spec["seed"], "spec": self.spec, "sharing": SHARING,
            "live_dir": LIVE, "disk_bytes": disk, "build_seconds": round(time.monotonic() - t0, 1),
            "built_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "generations": gens,
        }
        _write_json(os.path.join(self.build_dir, "manifest.json"), manifest)
        _write_json(os.path.join(self.build_dir, "state.json"), {"live": None, "switching": None})
        os.rename(self.build_dir, self.dir)
        self.current = None
        log(f"[corpus] {self.name}: built in {manifest['build_seconds']:.0f} s, {_fmt_bytes(disk)} on disk")
        return manifest

    @staticmethod
    def _gen_stats(plan: gen.Plan) -> dict:
        quick, tree = gen.plan_checksums(plan)
        new = [e for e in plan.entries if not e.linked]
        kinds: dict[str, list[int]] = {}
        for e in plan.entries:
            k = kinds.setdefault(e.kind, [0, 0])
            k[0] += 1
            k[1] += e.size
        return {
            "gen": plan.gen, "files": len(plan.entries), "dirs": len(plan.dirs),
            "bytes": sum(e.size for e in plan.entries),
            "linked_files": len(plan.entries) - len(new), "linked_bytes": sum(e.size for e in plan.entries if e.linked),
            "new_files": len(new), "new_bytes": sum(e.size for e in new),
            "quick_checksum": quick, "tree_checksum": tree, "changes": plan.stats,
            "kinds": {k: {"files": v[0], "bytes": v[1]} for k, v in sorted(kinds.items())},
            "size_distribution": gen.size_distribution([e.size for e in plan.entries]),
        }

    @staticmethod
    def _write_listing(plan: gen.Plan, path: str) -> None:
        with open(path, "wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as f:
            for d in plan.dirs:
                f.write(f"D\t{d}\n".encode())
            for e in plan.entries:
                src = e.recipe[1] if e.linked else ""
                f.write(f"F\t{e.path}\t{e.size}\t{e.mtime}\t{e.digest}\t{e.kind}\t{'L' if e.large else ''}\t{src}\n"
                        .encode())

    def read_listing(self, k: int) -> tuple[list[str], dict[str, tuple[int, int, str, str]]]:
        """(dirs, {path: (size, mtime, digest, link source or "")})."""
        dirs: list[str] = []
        files: dict[str, tuple[int, int, str, str]] = {}
        with gzip.open(self.listing_path(k), "rt", encoding="utf-8") as f:
            for line in f:
                p = line.rstrip("\n").split("\t")
                if p[0] == "D":
                    dirs.append(p[1])
                else:
                    files[p[1]] = (int(p[2]), int(p[3]), p[4], p[7])
        return dirs, files

    # -- live generation -----------------------------------------------------

    def _read_state(self) -> dict:
        try:
            with open(self.state_path) as f:
                state = json.load(f)
            return state if isinstance(state, dict) else {}
        except (OSError, ValueError):
            return {}

    def repair(self, log: Log = host.log) -> int | None:
        """The live generation as the directories say, rewriting a stale or interrupted state marker."""
        present = [k for k in range(self.generations) if os.path.isdir(self.gen_dir(k))]
        missing = [k for k in range(self.generations) if k not in present]
        live = os.path.isdir(self.live_path)
        if live and len(missing) == 1:
            actual: int | None = missing[0]
        elif not live and not missing:
            actual = None
        else:
            raise CorpusError(f"corpus {self.name} in {self.dir} is damaged (live/ {'present' if live else 'absent'}, "
                              f"missing generations {missing}); rebuild it with `corpus build {self.name} --force`")
        state = self._read_state()
        if state.get("switching") or state.get("live", "?") != actual:
            what = (f"an interrupted switch {state['switching']}" if state.get("switching")
                    else f"a stale state {state or '(missing)'}")
            log(f"[corpus] {self.name}: repaired {what}; live is "
                f"{'gen-' + str(actual) if actual is not None else 'nothing'}")
            _write_json(self.state_path, {"live": actual, "switching": None})
        self.current = actual
        return actual

    def activate(self, k: int) -> str:
        """Make generation k the content of `live/`; returns the live path."""
        if not 0 <= k < self.generations:
            raise CorpusError(f"corpus {self.name} has generations 0..{self.generations - 1}, not {k}")
        cur = self.current
        if cur == k:
            return self.live_path
        with host.shielded():
            _write_json(self.state_path, {"live": cur, "switching": {"from": cur, "to": k}})
            if cur is not None:
                os.rename(self.live_path, self.gen_dir(cur))
            os.rename(self.gen_dir(k), self.live_path)
            _write_json(self.state_path, {"live": k, "switching": None})
        self.current = k
        return self.live_path

    def gen_path(self, k: int) -> str:
        """Where generation k is right now."""
        return self.live_path if self.current == k else self.gen_dir(k)

    # -- verify --------------------------------------------------------------

    def verify(self, full: bool = False, log: Log = host.log) -> list[str]:
        """Problems found comparing every generation with its listing (paths, sizes, mtimes, hardlink sharing;
        `full` also hashes contents). Works whichever generation is live."""
        problems: list[str] = []

        def problem(msg: str) -> None:
            if len(problems) < MAX_PROBLEMS:
                problems.append(msg)
            elif len(problems) == MAX_PROBLEMS:
                problems.append("... (more problems not shown)")

        m = self.read_manifest() or {}
        for k in range(self.generations):
            where = self.gen_path(k)
            exp_dirs, exp_files = self.read_listing(k)
            dirs, files = gen.scan_tree(where)
            for d in sorted(set(exp_dirs) ^ set(dirs)):
                problem(f"gen-{k}: directory {d!r} {'missing' if d in exp_dirs else 'unexpected'}")
            for path in sorted(set(files) - set(exp_files)):
                problem(f"gen-{k}: unexpected file {path!r}")
            prev = self.gen_path(k - 1) if k else None
            for path, (size, mtime, digest, src) in exp_files.items():
                st = files.get(path)
                if st is None:
                    problem(f"gen-{k}: missing file {path!r}")
                    continue
                if st.st_size != size or int(st.st_mtime) != mtime:
                    problem(f"gen-{k}: {path!r} has size {st.st_size} mtime {int(st.st_mtime)}, "
                            f"expected {size} / {mtime}")
                    continue
                if src and prev is not None:
                    try:
                        if os.lstat(os.path.join(prev, src)).st_ino != st.st_ino:
                            problem(f"gen-{k}: {path!r} is no longer a hardlink of gen-{k - 1}'s {src!r}")
                    except OSError:
                        problem(f"gen-{k}: link source {src!r} of {path!r} missing in gen-{k - 1}")
                if full and gen.file_digest(os.path.join(where, path)) != digest:
                    problem(f"gen-{k}: {path!r} content differs")
            if not full:
                log(f"[corpus] {self.name}: gen-{k}: {len(files)} files checked (paths, sizes, mtimes)")
            else:
                log(f"[corpus] {self.name}: gen-{k}: {len(files)} files checked (with contents)")
        gens = m.get("generations", [])
        if len(gens) != self.generations:
            problem(f"manifest lists {len(gens)} generations, the spec has {self.generations}")
        return problems

    def stats(self, k: int) -> dict:
        m = self.read_manifest() or {}
        return m.get("generations", [{}] * self.generations)[k]

    def describe(self) -> dict:
        """What results.json records about the corpus."""
        m = self.read_manifest() or {}
        return {"name": self.name, "path": self.live_path, "spec_hash": self.hash, "seed": self.spec["seed"],
                "generator_version": gen.GENERATOR_VERSION,
                "generations": [{k: g.get(k) for k in ("gen", "files", "dirs", "bytes", "new_files", "new_bytes",
                                                       "tree_checksum")} for g in m.get("generations", [])]}


@contextlib.contextmanager
def open_corpus(ref: str | None = None, *, spec: dict | None = None, name: str | None = None,
                root: str | None = None, build: bool = True, verify: bool = True, jobs: int = 0,
                log: Log = host.log) -> Iterator[Corpus]:
    """A locked, matching, quick-verified corpus (built first if missing and `build`)."""
    if spec is None:
        name, spec = load_spec(ref or DEFAULT_CORPUS)
    c = Corpus(name or "corpus", spec, corpus_root(root))
    c.lock()
    try:
        if not c.is_built():
            if not build:
                raise CorpusError(f"corpus {c.name} is not built; run `corpus build {c.name}`")
            c.build(jobs=jobs, log=log)
        c.check()
        c.repair(log)
        if verify:
            problems = c.verify(log=lambda _m: None)
            if problems:
                raise CorpusError(f"corpus {c.name} in {c.dir} differs from its manifest:\n  " + "\n  ".join(problems)
                                  + f"\nrebuild it with `corpus build {c.name} --force`")
        yield c
    finally:
        c.unlock()


@contextlib.contextmanager
def ephemeral_corpus(spec: dict, name: str = "ephemeral", root: str | None = None, jobs: int = 0,
                     log: Log = host.log) -> Iterator[Corpus]:
    """A corpus built in a fresh directory under the corpus root and deleted afterwards."""
    parent = corpus_root(root)
    os.makedirs(parent, exist_ok=True)
    tmp = tempfile.mkdtemp(prefix=".ephemeral-", dir=parent)
    try:
        with open_corpus(spec=spec, name=name, root=tmp, verify=False, jobs=jobs, log=log) as c:
            yield c
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _corpus(ref: str, root: str | None) -> Corpus:
    name, spec = load_spec(ref)
    return Corpus(name, spec, corpus_root(root))


def _cmd_build(args: argparse.Namespace) -> int:
    for ref in args.names or [DEFAULT_CORPUS]:
        c = _corpus(ref, args.root)
        c.lock()
        try:
            if c.is_built() and not args.force:
                reason = c.mismatch()
                if reason:
                    raise CorpusError(f"corpus {c.name} exists but {reason}; use --force to rebuild it")
                host.log(f"[corpus] {c.name}: already built in {c.dir} (--force rebuilds)")
                continue
            c.build(force=args.force, jobs=args.jobs)
        finally:
            c.unlock()
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    rc = 0
    for ref in args.names or [DEFAULT_CORPUS]:
        c = _corpus(ref, args.root)
        c.lock()
        try:
            c.check()
            c.repair()
            problems = c.verify(full=args.full)
        finally:
            c.unlock()
        if problems:
            rc = 1
            print(f"{c.name}: FAILED", *problems, sep="\n  ")
        else:
            print(f"{c.name}: OK ({'contents' if args.full else 'paths, sizes, mtimes, hardlinks'}; "
                  f"{c.generations} generations, live: {'gen-' + str(c.current) if c.current is not None else '-'})")
    return rc


def _cmd_repair(args: argparse.Namespace) -> int:
    for ref in args.names or [DEFAULT_CORPUS]:
        c = _corpus(ref, args.root)
        c.lock()
        try:
            if os.path.exists(c.build_dir):
                host.log(f"[corpus] {c.name}: removing an unfinished build {c.build_dir}")
                shutil.rmtree(c.build_dir)
            if not c.is_built():
                host.log(f"[corpus] {c.name}: not built")
                continue
            live = c.repair()
            if args.park and live is not None:
                with host.shielded():
                    _write_json(c.state_path, {"live": live, "switching": {"from": live, "to": None}})
                    os.rename(c.live_path, c.gen_dir(live))
                    _write_json(c.state_path, {"live": None, "switching": None})
                live = None
            print(f"{c.name}: consistent; live: {'gen-' + str(live) if live is not None else '-'}")
        finally:
            c.unlock()
    return 0


def _cmd_list(args: argparse.Namespace) -> int:
    root = corpus_root(args.root)
    names = set(available_specs())
    if os.path.isdir(root):
        names |= {n for n in os.listdir(root) if os.path.isfile(os.path.join(root, n, "manifest.json"))}
    print(f"corpus root: {root}  (specs: {SPEC_DIR})")
    print(f"{'name':<28}{'status':<34}{'gens':>5}{'live':>6}{'gen-0 files':>12}{'gen-0 size':>12}{'on disk':>11}")
    for name in sorted(names):
        manifest_path = os.path.join(root, name, "manifest.json")
        m = None
        if os.path.isfile(manifest_path):
            with open(manifest_path) as f:
                m = json.load(f)
        if name in available_specs():
            c = _corpus(name, args.root)
            status = "not built" if m is None else (c.mismatch(m) or "built")
        else:
            status = "built (no spec file)"
        g0 = (m or {}).get("generations", [{}])[0]
        state = {}
        with contextlib.suppress(OSError, ValueError):
            with open(os.path.join(root, name, "state.json")) as f:
                state = json.load(f)
        live = state.get("live")
        print(f"{name:<28}{status[:33]:<34}{len((m or {}).get('generations', [])) or '-':>5}"
              f"{'-' if live is None else live:>6}{g0.get('files', '-'):>12}"
              f"{_fmt_bytes(g0['bytes']) if 'bytes' in g0 else '-':>12}"
              f"{_fmt_bytes(m['disk_bytes']) if m else '-':>11}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="corpus",
        description="Build, verify, list and repair the generated corpora every testbench frontend backs up "
                    "(specs in scripts/corpora/, data under $CORPUS_ROOT, default ~/corpora).")
    parser.add_argument("--root", default=None, help="corpus root (default: $CORPUS_ROOT or ~/corpora)")
    sub = parser.add_subparsers(dest="command", required=True)
    b = sub.add_parser("build", help="build corpora that are missing (default: the default corpus)")
    b.add_argument("names", nargs="*", metavar="NAME", help="spec names in scripts/corpora/ or spec YAML paths")
    b.add_argument("--force", action="store_true", help="rebuild even if built (also a stale or damaged corpus)")
    b.add_argument("--jobs", type=int, default=0, help="writer processes (default: one per CPU)")
    v = sub.add_parser("verify", help="compare every generation with its manifest listing")
    v.add_argument("names", nargs="*", metavar="NAME")
    v.add_argument("--full", action="store_true", help="also hash every file's content")
    rp = sub.add_parser("repair", help="fix the live state after an interrupted run; remove an unfinished build")
    rp.add_argument("names", nargs="*", metavar="NAME")
    rp.add_argument("--park", action="store_true", help="also move the live generation back to its gen-<k> dir")
    sub.add_parser("list", help="specs and built corpora with their status")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        commands = {"build": _cmd_build, "verify": _cmd_verify, "repair": _cmd_repair, "list": _cmd_list}
        return commands[args.command](args)
    except CorpusError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

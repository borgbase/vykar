"""Workloads, defined once: untimed setup steps plus one timed step, on corpus generations.

Every backup step backs up the same stable path (a corpus's `live/`
directory, see `store`) after switching it to a generation, so successive
backups are real incrementals. A step's `gen` is a generation number, or
None for "the generation of the repository's latest backup" (gen-0 in an
empty repository).

A workload either needs a fresh repository, or (`reuses`) accepts one whose
latest backup is of the generation its setup would leave, so a chain like
`full -> incremental -> unchanged -> restore` runs each backup once.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True)
class Step:
    op: str  # "backup" | "restore" | "vykar" (a vykar-only command, see `args`)
    gen: int | None = None  # backup: the corpus generation; None = that of the latest backup (gen-0 if none)
    name: str = ""  # backup: snapshot/archive name
    args: tuple[str, ...] = ()  # vykar: arguments after `--config <cfg>`; "{label}" / "{snapshot:<name>}" expand


def resolve_gen(step: Step, latest: int | None) -> int:
    """The generation a backup step backs up on a repository whose latest backup is of `latest`."""
    if step.gen is not None:
        return step.gen
    return latest if latest is not None else 0


@dataclass(frozen=True)
class Workload:
    name: str
    description: str
    setup: tuple[Step, ...]
    timed: Step
    reuses: bool = False

    @property
    def max_gen(self) -> int:
        """The highest generation the workload backs up (the corpus needs at least this many churn rounds)."""
        return max((s.gen or 0 for s in (*self.setup, self.timed) if s.op == "backup"), default=0)

    def accepts(self, latest: int | None) -> bool:
        """Whether a repository whose latest backup is of generation `latest` can skip the setup."""
        if not self.reuses or latest is None:
            return False
        backups = [s for s in self.setup if s.op == "backup"]
        return not backups or backups[-1].gen is None or backups[-1].gen == latest

    def latest_after(self, before: int | None) -> int | None:
        """The generation of the latest backup after the timed step ran on a repository whose latest was `before`."""
        if self.timed.op == "backup":
            return resolve_gen(self.timed, before)
        return before


FULL = Workload("full", "timed backup of gen-0 into an empty repository", (), Step("backup", 0, "full"))
INCREMENTAL = Workload("incremental", "untimed backup of gen-0, then a timed backup of gen-1 (changed data, same path)",
                       (Step("backup", 0, "base"),), Step("backup", 1, "incremental"), reuses=True)
UNCHANGED = Workload("unchanged", "untimed backup, then a timed no-change backup of the same generation",
                     (Step("backup", None, "base"),), Step("backup", None, "unchanged"), reuses=True)
RESTORE = Workload("restore", "untimed backup, then a timed restore of the latest snapshot into an empty directory "
                   "(cold: the tool's local cache is wiped first unless the frontend says otherwise)",
                   (Step("backup", None, "base"),), Step("restore"), reuses=True)

WORKLOADS: dict[str, Workload] = {w.name: w for w in (FULL, INCREMENTAL, UNCHANGED, RESTORE)}


def parse_workloads(spec: str) -> list[Workload]:
    """Comma-separated workload names, in the order given (no duplicates)."""
    out: list[Workload] = []
    for name in (s.strip() for s in spec.split(",")):
        if not name:
            continue
        if name not in WORKLOADS:
            raise ValueError(f"unknown workload {name!r}; choose from {', '.join(WORKLOADS)}")
        if WORKLOADS[name] in out:
            raise ValueError(f"workload {name!r} given twice")
        out.append(WORKLOADS[name])
    if not out:
        raise ValueError("no workload selected")
    return out


def vykar_maintenance(mode: str, *, compact_threshold: str = "10", dry_run: bool = False,
                      verify_data: bool = False) -> Workload:
    """vykar-only workloads for `profile`: compact, prune and check."""
    base = Step("backup", 0, "base")
    if mode == "compact":
        args = ("compact", "-R", "{label}", "--threshold", compact_threshold, *(("-n",) if dry_run else ()))
        return Workload("compact", "untimed backups of gen-0 and gen-1, gen-0's snapshot deleted; timed compact",
                        (base, Step("backup", 1, "next"),
                         Step("vykar", args=("snapshot", "delete", "{snapshot:base}", "-R", "{label}"))),
                        Step("vykar", args=args))
    if mode == "prune":
        args = ("prune", "-R", "{label}", *(("-n",) if dry_run else ()))
        return Workload("prune", "untimed backup of gen-0; timed prune", (base,), Step("vykar", args=args))
    if mode == "check":
        args = ("check", "-R", "{label}", *(("--verify-data",) if verify_data else ()))
        return Workload("check", "untimed backup of gen-0; timed check", (base,), Step("vykar", args=args))
    raise ValueError(f"unknown maintenance workload: {mode}")


@dataclass(frozen=True)
class Dataset:
    """What a sweep backs up: one stable path whose content `switch(gen)` sets to a corpus generation."""

    root: str
    generations: int = 1
    switch: Callable[[int], object] | None = None
    info: dict | None = None  # recorded in results.json (corpus name, spec hash, per-generation stats)

    def activate(self, gen: int) -> str:
        if not 0 <= gen < self.generations:
            raise ValueError(f"the dataset has generations 0..{self.generations - 1}, not {gen}")
        if self.switch is not None:
            self.switch(gen)
        return self.root

    @classmethod
    def of_corpus(cls, corpus) -> Dataset:
        """The dataset of an open `store.Corpus`."""
        return cls(corpus.live_path, corpus.generations, corpus.activate, corpus.describe())

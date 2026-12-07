"""Correctness phases on one vykar repository, shared by `scenario` and `stress`.

A `PhaseRunner` binds the vykar adapter to one repository (a backend target
plus a state dir holding the config and cache) and runs phases: each a vykar
command run through `host.measure` into its own log, followed by an
assertion. Unlike `sweep`, nothing here is a benchmark: a phase passes or
fails, and the duration and rusage are recorded only as context.

Actions: init, backup, list, verify (restore + diff), check, prune, compact,
delete_snapshot (`snapshot: latest|previous`), churn (switch the corpus's
live path to its next generation), cleanup (`vykar delete`).

With a corpus (`store.Corpus`) the backed-up path is its `live/`
directory; every snapshot remembers the generation it saw, and `verify`
diffs a restore against that generation wherever it is right now.
"""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from . import host
from . import tools as tl

SHORT_TIMEOUT_SECONDS = 120
LONG_TIMEOUT_SECONDS = 3600


def timeout_for_args(args: list[str]) -> int:
    """The default timeout for a vykar subcommand."""
    if args and args[0] in {"backup", "restore", "check", "compact", "prune", "delete"}:
        return LONG_TIMEOUT_SECONDS
    return SHORT_TIMEOUT_SECONDS


def is_missing_repo_error(output: str) -> bool:
    return "no repository found at" in output.lower()


def build_diff_args(corpus_dir: str, restore_dir: str) -> list[str]:
    diff_args = ["diff", "-qr"]
    if platform.system() != "Darwin":
        diff_args.append("--no-dereference")
    return [*diff_args, corpus_dir, restore_dir]


def _run_diff(corpus_dir: str, restore_dir: str) -> subprocess.CompletedProcess:
    return subprocess.run(build_diff_args(corpus_dir, restore_dir), capture_output=True, text=True)


def _diff_output(diff_result: subprocess.CompletedProcess) -> str:
    output = diff_result.stdout.strip()
    if output:
        return output
    error_output = diff_result.stderr.strip()
    if error_output:
        return error_output
    return f"diff exited with rc={diff_result.returncode} and produced no output"


def diff_trees(corpus_dir: str, restore_dir: str) -> tuple[bool, str, bool]:
    """Compare a restore with its source, retrying once (a transient mismatch passes).

    Returns (passed, detail, stop): `stop` means the mismatch survived the retry.
    """
    first = _run_diff(corpus_dir, restore_dir)
    if first.returncode == 0:
        return True, "restore matches corpus", False
    retry = _run_diff(corpus_dir, restore_dir)
    if retry.returncode == 0:
        return True, "restore matches corpus after diff retry", False
    return False, f"diff mismatch after retry:\n{_diff_output(retry)}", True


@dataclass
class PhaseRunner:
    """vykar on one repository; every command logs to `log_dir/<prefix><name>.log`."""

    tool: tl.VykarTool
    ctx: tl.RepoContext
    corpus_dir: str
    work_dir: str
    log_dir: str
    env: dict[str, str] = field(default_factory=lambda: dict(os.environ))
    drop_caches: bool = False
    write_timing: bool = False  # also write <log>.time with the rusage figures
    log_prefix: str = ""
    latest_snapshot: str | None = None
    previous_snapshot: str | None = None
    corpus: object | None = None  # a store.Corpus whose live path is corpus_dir
    gen: int = 0  # the generation that is live
    snapshot_gens: dict[str, int] = field(default_factory=dict)
    _seq: int = 0

    def activate(self, gen: int) -> None:
        """Make corpus generation `gen` the content of the backed-up path."""
        if self.corpus is None:
            if gen:
                raise ValueError("no corpus generations: the source is a plain directory")
            return
        self.corpus.activate(gen)
        self.gen = gen

    def source_of(self, snapshot: str | None) -> str:
        """Where the data a snapshot backed up is now."""
        if self.corpus is None:
            return self.corpus_dir
        return self.corpus.gen_path(self.snapshot_gens.get(snapshot or "", self.gen))

    def _gen_bytes(self, path: str, gen: int) -> int:
        if self.corpus is not None:
            return self.corpus.stats(gen).get("bytes", 0)
        return host.du_bytes(path)

    def vykar(self, args: list[str], name: str, timeout: int | None = None) -> host.Measurement:
        self._seq += 1
        log_path = os.path.join(self.log_dir, f"{self.log_prefix}{name}.log")
        os.makedirs(self.log_dir, exist_ok=True)
        cmd = self.tool.command(self.ctx, *args)
        env = {**self.env, **self.tool.env(self.ctx)}
        m = host.measure(cmd.argv, log_path=log_path, env=env, timeout=timeout or timeout_for_args(args), poll=False)
        if self.write_timing:
            with open(log_path[: -len(".log")] + ".time", "w") as f:
                f.write(f"rc={m.returncode}\nwall_s={m.wall_s:.3f}\nuser_s={m.user_s:.3f}\nsys_s={m.sys_s:.3f}\n"
                        f"maxrss_kb={m.maxrss_kb}\nfs_in={m.fs_in}\nfs_out={m.fs_out}\n")
        return m

    def run(self, phase: dict, name: str | None = None) -> dict:
        """Execute one phase; returns its result dict (action, label, passed, detail, duration_sec, ...)."""
        action = phase["action"]
        label = phase.get("label", "")
        name = name or action
        t0 = time.monotonic()
        result: dict = {"action": action, "label": label, "passed": False, "detail": ""}
        if action in {"backup", "churn"}:
            result["corpus_bytes_at_phase_start"] = self._gen_bytes(self.corpus_dir, self.gen)
        elif action == "verify":
            gen = self.snapshot_gens.get(self.latest_snapshot or "", self.gen)
            result["corpus_bytes_at_phase_start"] = self._gen_bytes(self.source_of(self.latest_snapshot), gen)
        handler: Callable[[dict, dict, str], None] | None = getattr(self, f"_phase_{action}", None)
        if handler is None:
            result["detail"] = f"unknown action: {action}"
        else:
            handler(phase, result, name)
        result["duration_sec"] = round(time.monotonic() - t0, 2)
        return result

    @staticmethod
    def _simple(m: host.Measurement, result: dict, ok_detail: str = "ok") -> None:
        result["passed"] = m.returncode == 0
        result["detail"] = ok_detail if m.returncode == 0 else f"rc={m.returncode}: {m.tail()}"
        result["rusage"] = {"wall_s": round(m.wall_s, 3), "cpu_s": round(m.cpu_s, 3), "maxrss_kb": m.maxrss_kb}

    def _phase_init(self, phase: dict, result: dict, name: str) -> None:
        self._simple(self.vykar(["init", "-R", self.tool.repo_label], name), result)

    def _phase_backup(self, phase: dict, result: dict, name: str) -> None:
        if self.drop_caches:
            host.drop_caches()
        args = ["backup", "-R", self.tool.repo_label, *phase.get("args", [])]
        m = self.vykar(args, name)
        self._simple(m, result)
        snap = tl.extract_snapshot_id(m.output()) if m.returncode == 0 else None
        if snap:
            self.previous_snapshot, self.latest_snapshot = self.latest_snapshot, snap
            self.snapshot_gens[snap] = self.gen
            result["gen"] = self.gen
            result["detail"] = f"snapshot={snap}" + (f" gen-{self.gen}" if self.corpus is not None else "")
        elif m.returncode == 0:
            result["passed"] = False
            result["detail"] = "no snapshot ID parsed"

    def _phase_list(self, phase: dict, result: dict, name: str) -> None:
        m = self.vykar(["list", "-R", self.tool.repo_label, "--last", str(phase.get("last", 100))], name)
        self._simple(m, result)
        if m.returncode != 0:
            return
        out = m.output()
        lines = [line for line in out.splitlines() if line.strip()]
        result["detail"] = f"captured {len(lines)} list lines" if lines else "no snapshots listed"
        result["output"] = out
        if phase.get("expect_latest") and self.latest_snapshot and self.latest_snapshot not in out:
            result["passed"] = False
            result["detail"] = f"snapshot {self.latest_snapshot} missing from list output"

    def _phase_verify(self, phase: dict, result: dict, name: str) -> None:
        if not self.latest_snapshot:
            result["detail"] = "no snapshot to verify"
            return
        restore_dir = os.path.join(self.work_dir, "restore")
        host.reset_dir(restore_dir)
        try:
            if self.drop_caches:
                host.drop_caches()
            m = self.vykar(["restore", "-R", self.tool.repo_label, self.latest_snapshot, restore_dir], name)
            if m.returncode != 0:
                result["detail"] = f"restore failed (rc={m.returncode}): {m.tail()}"
                return
            passed, detail, stop = diff_trees(self.source_of(self.latest_snapshot), restore_dir)
        finally:
            shutil.rmtree(restore_dir, ignore_errors=True)
        result["passed"] = passed
        result["detail"] = detail
        if stop:
            result["stop_scenario"] = True

    def _phase_check(self, phase: dict, result: dict, name: str) -> None:
        args = ["check", "-R", self.tool.repo_label, *(["--verify-data"] if phase.get("verify_data") else [])]
        self._simple(self.vykar(args, name), result)

    def _phase_prune(self, phase: dict, result: dict, name: str) -> None:
        self._simple(self.vykar(["prune", "-R", self.tool.repo_label], name), result)

    def _phase_compact(self, phase: dict, result: dict, name: str) -> None:
        threshold = str(phase.get("threshold", "0"))
        self._simple(self.vykar(["compact", "-R", self.tool.repo_label, "--threshold", threshold], name), result)

    def _phase_delete_snapshot(self, phase: dict, result: dict, name: str) -> None:
        which = phase.get("snapshot", "latest")
        snap = self.previous_snapshot if which == "previous" else self.latest_snapshot
        if not snap:
            # Nothing older to delete yet (the first stress iteration) is fine;
            # a scenario asking to delete the latest snapshot without one is not.
            result["passed"] = which == "previous"
            result["detail"] = f"no {which} snapshot to delete"
            result["skipped"] = which == "previous"
            return
        m = self.vykar(["snapshot", "delete", snap, "-R", self.tool.repo_label], name)
        self._simple(m, result, f"deleted {snap}")
        if m.returncode == 0:
            if which == "previous":
                self.previous_snapshot = None
            else:
                self.latest_snapshot = None

    def _phase_churn(self, phase: dict, result: dict, name: str) -> None:
        if self.corpus is None:
            result["detail"] = "churn needs a corpus with generations"
            return
        nxt = self.gen + 1
        if nxt >= self.corpus.generations:
            result["detail"] = (f"corpus {self.corpus.name} has no gen-{nxt} "
                                f"(generations 0..{self.corpus.generations - 1})")
            return
        self.activate(nxt)
        g = self.corpus.stats(nxt)
        changes = g.get("changes", {})
        result["passed"] = True
        result["gen"] = nxt
        result["stats"] = {**changes, "added_bytes": g.get("new_bytes", 0), "new_files": g.get("new_files", 0),
                           "total_bytes_after": g.get("bytes", 0)}
        result["detail"] = f"gen-{nxt}: " + " ".join(f"{k}={v}" for k, v in changes.items()) + \
            f" new={g.get('new_files', 0)} files/{g.get('new_bytes', 0) / 2**20:.1f} MiB " \
            f"size={g.get('bytes', 0) / 2**20:.1f} MiB"

    def _phase_cleanup(self, phase: dict, result: dict, name: str) -> None:
        self.delete_repo(name)
        result["passed"] = True
        result["detail"] = "repo deleted"

    def delete_repo(self, name: str = "delete-repo") -> host.Measurement:
        """`vykar delete`; a missing repository is not an error."""
        m = self.vykar(["delete", "-R", self.tool.repo_label, "--yes-delete-this-repo"], name)
        if m.returncode != 0 and not is_missing_repo_error(m.output()):
            host.warn(f"vykar delete failed (rc={m.returncode}), see {m.log_path}")
        return m

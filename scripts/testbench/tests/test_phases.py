import os
import subprocess
import tempfile
import unittest
from unittest import mock

from vykar_testbench import backends, phases, tools


def runner(tmp: str, script: str = "", **kw) -> phases.PhaseRunner:
    """A PhaseRunner whose 'vykar' is a shell script (argv after --config <cfg> in $3..)."""
    fake = os.path.join(tmp, "vykar")
    with open(fake, "w") as f:
        f.write("#!/bin/sh\n" + script)
    os.chmod(fake, 0o755)
    tool = tools.VykarTool(fake, repo_label="scenario-simple")
    target = backends.Target("local", os.path.join(tmp, "repo"), path=os.path.join(tmp, "repo"))
    ctx = tools.RepoContext(target, os.path.join(tmp, "state"), "pw")
    os.makedirs(os.path.join(tmp, "corpus"), exist_ok=True)
    return phases.PhaseRunner(tool, ctx, os.path.join(tmp, "corpus"), tmp, os.path.join(tmp, "logs"), **kw)


class FakeCorpus:
    name = "fake"

    def __init__(self, tmp: str, generations: int) -> None:
        self.tmp = tmp
        self.generations = generations
        self.activated: list[int] = []
        self.current = 0

    def activate(self, gen: int) -> str:
        self.activated.append(gen)
        self.current = gen
        return os.path.join(self.tmp, "corpus")

    def gen_path(self, gen: int) -> str:
        return os.path.join(self.tmp, "corpus") if gen == self.current else os.path.join(self.tmp, f"gen-{gen}")

    def stats(self, gen: int) -> dict:
        return {"bytes": 100 * gen, "new_bytes": 7, "new_files": 2, "changes": {"added": 3, "deleted": 1}}


class TimeoutPolicyTests(unittest.TestCase):
    def test_long_running_commands(self) -> None:
        for cmd in ("backup", "restore", "check", "compact", "prune", "delete"):
            self.assertEqual(phases.timeout_for_args([cmd, "-R", "x"]), phases.LONG_TIMEOUT_SECONDS)
        self.assertEqual(phases.timeout_for_args(["list"]), phases.SHORT_TIMEOUT_SECONDS)
        self.assertEqual(phases.timeout_for_args([]), phases.SHORT_TIMEOUT_SECONDS)


class PhaseTests(unittest.TestCase):
    def setUp(self) -> None:
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.tmp = t.name

    def test_backup_uses_configured_sources_and_records_snapshots(self) -> None:
        r = runner(self.tmp, 'echo "$@" >> "$(dirname "$0")/argv"; echo "Snapshot created: snap-$$"\n')
        first = r.run({"action": "backup", "label": "baseline"}, "01-backup")
        second = r.run({"action": "backup"}, "02-backup")
        self.assertTrue(first["passed"] and second["passed"])
        argv = open(os.path.join(self.tmp, "argv")).read().splitlines()[0].split()
        self.assertEqual(argv[2:], ["backup", "-R", "scenario-simple"])  # no label/source: the config's sources
        self.assertTrue(first["detail"].startswith("snapshot=snap-"))
        self.assertEqual(r.previous_snapshot, first["detail"][len("snapshot="):])
        self.assertTrue(os.path.exists(os.path.join(self.tmp, "logs", "01-backup.log")))

    def test_backup_without_snapshot_id_fails(self) -> None:
        r = runner(self.tmp, "echo nothing\n")
        result = r.run({"action": "backup"})
        self.assertFalse(result["passed"])
        self.assertEqual(result["detail"], "no snapshot ID parsed")

    def test_list_captures_output_and_can_require_the_latest_snapshot(self) -> None:
        r = runner(self.tmp, 'printf "ID Host\\nabc123 host\\n"\n')
        result = r.run({"action": "list"})
        self.assertTrue(result["passed"])
        self.assertEqual(result["detail"], "captured 2 list lines")
        r.latest_snapshot = "zzz999"
        result = r.run({"action": "list", "expect_latest": True})
        self.assertFalse(result["passed"])
        self.assertIn("zzz999 missing", result["detail"])

    def test_delete_previous_is_skipped_without_one(self) -> None:
        r = runner(self.tmp, "exit 0\n")
        result = r.run({"action": "delete_snapshot", "snapshot": "previous"})
        self.assertTrue(result["passed"] and result["skipped"])
        result = r.run({"action": "delete_snapshot"})
        self.assertFalse(result["passed"])
        r.previous_snapshot = "old1"
        result = r.run({"action": "delete_snapshot", "snapshot": "previous"})
        self.assertEqual((result["passed"], result["detail"], r.previous_snapshot), (True, "deleted old1", None))

    def test_failure_detail_has_the_log_tail(self) -> None:
        r = runner(self.tmp, "echo boom >&2; exit 2\n")
        result = r.run({"action": "check", "verify_data": True})
        self.assertFalse(result["passed"])
        self.assertIn("rc=2", result["detail"])
        self.assertIn("boom", result["detail"])

    def test_delete_repo_tolerates_missing_repository(self) -> None:
        r = runner(self.tmp, "echo \"Error: no repository found at '/x'\" >&2; exit 1\n")
        with mock.patch("vykar_testbench.phases.host.warn") as warn:
            r.run({"action": "cleanup"})
        warn.assert_not_called()

    def test_time_files_when_asked(self) -> None:
        r = runner(self.tmp, "exit 0\n", write_timing=True)
        r.log_prefix = "iter-000001-"
        r.run({"action": "prune"}, "prune")
        text = open(os.path.join(self.tmp, "logs", "iter-000001-prune.time")).read()
        self.assertIn("maxrss_kb=", text)

    def test_unknown_action(self) -> None:
        result = runner(self.tmp).run({"action": "dance"})
        self.assertEqual((result["passed"], result["detail"]), (False, "unknown action: dance"))

    def test_churn_switches_to_the_next_generation(self) -> None:
        corpus = FakeCorpus(self.tmp, 2)
        r = runner(self.tmp, corpus=corpus)
        result = r.run({"action": "churn"})
        self.assertTrue(result["passed"], result["detail"])
        self.assertEqual((corpus.activated, r.gen, result["gen"]), ([1], 1, 1))
        self.assertEqual(result["stats"]["added_bytes"], 7)
        self.assertIn("gen-1: added=3", result["detail"])
        result = r.run({"action": "churn"})
        self.assertFalse(result["passed"])
        self.assertIn("no gen-2", result["detail"])

    def test_churn_needs_a_corpus(self) -> None:
        result = runner(self.tmp).run({"action": "churn"})
        self.assertFalse(result["passed"])

    def test_verify_diffs_against_the_generation_the_snapshot_saw(self) -> None:
        corpus = FakeCorpus(self.tmp, 3)
        r = runner(self.tmp, 'echo "Snapshot created: s-$(cat "$(dirname "$0")/n" 2>/dev/null)"\n', corpus=corpus)
        r.activate(1)
        with open(os.path.join(self.tmp, "n"), "w") as f:
            f.write("1")
        self.assertTrue(r.run({"action": "backup"})["passed"])
        r.activate(2)  # churn after the backup: the live path no longer holds what s-1 saw
        with mock.patch("vykar_testbench.phases.diff_trees", return_value=(True, "ok", False)) as diff, \
                mock.patch.object(r, "vykar", return_value=mock.Mock(returncode=0)):
            self.assertTrue(r.run({"action": "verify"})["passed"])
        self.assertEqual(diff.call_args.args[0], corpus.gen_path(1))
        self.assertEqual(r.snapshot_gens, {"s-1": 1})


class VerifyTests(unittest.TestCase):
    def test_diff_does_not_follow_symlinks(self) -> None:
        with mock.patch("platform.system", return_value="Linux"):
            self.assertIn("--no-dereference", phases.build_diff_args("/a", "/b"))

    def _diff(self, *codes_and_out):
        return [subprocess.CompletedProcess(args=["diff"], returncode=c, stdout=o, stderr="") for c, o in codes_and_out]

    def test_retry_passes_a_transient_mismatch(self) -> None:
        with mock.patch("vykar_testbench.phases.subprocess.run", side_effect=self._diff((1, "x"), (0, ""))) as run:
            self.assertEqual(phases.diff_trees("/a", "/b"), (True, "restore matches corpus after diff retry", False))
        self.assertEqual(run.call_count, 2)

    def test_persistent_mismatch_stops_with_the_full_diff(self) -> None:
        out = "Files /src/a and /restore/a differ\nOnly in /src: b\n"
        with mock.patch("vykar_testbench.phases.subprocess.run", side_effect=self._diff((1, "t"), (1, out))):
            passed, detail, stop = phases.diff_trees("/a", "/b")
        self.assertFalse(passed)
        self.assertTrue(stop)
        self.assertIn("Only in /src: b", detail)

    def test_verify_restores_latest_and_diffs_for_real(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # The fake restore copies the corpus into the restore target ($7).
            r = runner(tmp, 'cp -a "$(dirname "$0")/corpus/." "$7"\n')
            with open(os.path.join(r.corpus_dir, "f"), "w") as f:
                f.write("data")
            os.symlink("f", os.path.join(r.corpus_dir, "link"))
            r.latest_snapshot = "snap1"
            result = r.run({"action": "verify"})
            self.assertTrue(result["passed"], result["detail"])
            self.assertFalse(os.path.exists(os.path.join(tmp, "restore")))


if __name__ == "__main__":
    unittest.main()

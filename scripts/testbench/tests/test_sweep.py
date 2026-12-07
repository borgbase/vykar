import json
import os
import shutil
import tempfile
import unittest

from vykar_testbench import backends, tools
from vykar_testbench import sweep as sw
from vykar_testbench.workloads import (FULL, INCREMENTAL, RESTORE, UNCHANGED, Dataset, Step, parse_workloads,
                                       resolve_gen, vykar_maintenance)


class FakeBackend(backends.Backend):
    name = "local"

    def __init__(self, root: str, events: list) -> None:
        self.root = root
        self.events = events

    def target(self, tag: str) -> backends.Target:
        path = os.path.join(self.root, tag + ".repo")
        return backends.Target("local", path, path=path)

    def prepare(self, tag: str) -> None:
        self.events.append(("prepare", tag))
        os.makedirs(self.target(tag).path)

    def repo_bytes(self, tag: str) -> int:
        self.events.append(("repo_bytes", tag))
        return 42

    def cleanup(self, tag, delete_repo=None) -> None:
        self.events.append(("cleanup", tag))
        shutil.rmtree(self.target(tag).path, ignore_errors=True)


class FakeTool(tools.Tool):
    name = "fake"
    backends = frozenset({"local"})

    def __init__(self, events: list, fail: set | None = None) -> None:
        super().__init__("sh")
        self.events = events
        self.fail = fail or set()

    def version(self) -> str:
        return "fake 1"

    def _sh(self, what: str) -> tools.Command:
        return tools.Command(["sh", "-c", f"echo {what}; exit {1 if what in self.fail else 0}"])

    def init(self, ctx):
        self.events.append(("init", ctx.target.path))
        return [self._sh("init")]

    def backup(self, ctx, source, name):
        self.events.append(("backup", name))
        return self._sh(f"backup-{name}")

    def restore(self, ctx, dest):
        self.events.append(("restore", dest))
        return self._sh("restore")

    def stats(self, ctx):
        return [self._sh("stats")]


class SweepTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        self.events: list = []
        for d in ("out", "state", "repos", "data"):
            os.makedirs(os.path.join(self.tmp, d))

    def switch(self, gen: int) -> None:
        self.events.append(("activate", gen))

    def make(self, names=("a", "b", "c"), workloads=(FULL, INCREMENTAL, RESTORE), rounds=3, fail=None, **kw):
        tool = FakeTool(self.events, fail)
        s = sw.Sweep(
            subjects=[sw.Subject(n, tool) for n in names], workloads=list(workloads), rounds=rounds,
            backend=FakeBackend(os.path.join(self.tmp, "repos"), self.events),
            dataset=Dataset(os.path.join(self.tmp, "data"), 3, self.switch, {"name": "fake"}),
            out_dir=os.path.join(self.tmp, "out"),
            state_root=os.path.join(self.tmp, "state"), passphrase="pw",
            restore_dest=os.path.join(self.tmp, "restore"), **kw)
        self.events.clear()  # building the metadata renders sample commands
        return s

    def test_rounds_interleave_subjects_in_rotated_order(self) -> None:
        records = self.make().run()
        order = [(r["round"], r["subject"]) for r in records if r["workload"] == "full"]
        self.assertEqual(order, [(1, "a"), (1, "b"), (1, "c"), (2, "b"), (2, "c"), (2, "a"),
                                 (3, "c"), (3, "a"), (3, "b")])
        self.assertEqual([r["workload"] for r in records[:3]], ["full", "incremental", "restore"])
        self.assertTrue(all(r["rc"] == 0 for r in records))

    def test_chain_runs_each_backup_once_on_the_right_generation(self) -> None:
        records = self.make(names=("a",), workloads=(FULL, INCREMENTAL, UNCHANGED, RESTORE), rounds=1).run()
        self.assertEqual([e for e in self.events if e[0] in ("init", "backup", "restore", "prepare")][:1],
                         [("prepare", "r1.a")])
        steps = [e for e in self.events if e[0] in ("activate", "backup", "restore")]
        # full: gen-0; incremental reuses it and backs up gen-1; unchanged backs gen-1 up again; restore reuses.
        restore = ("restore", os.path.join(self.tmp, "restore"))
        self.assertEqual(steps, [("activate", 0), ("backup", "full"), ("activate", 1), ("backup", "incremental"),
                                 ("activate", 1), ("backup", "unchanged"), restore])
        self.assertEqual(sum(1 for e in self.events if e[0] == "init"), 1)
        self.assertEqual([r["setup_reused"] for r in records], [False, True, True, True])
        self.assertEqual([r.get("gen") for r in records], [0, 1, 1, None])

    def test_setup_backs_up_gen0_on_a_fresh_repository(self) -> None:
        records = self.make(names=("a",), workloads=(INCREMENTAL, RESTORE), rounds=1).run()
        steps = [e for e in self.events if e[0] in ("activate", "backup")]
        self.assertEqual(steps, [("activate", 0), ("backup", "base"), ("activate", 1), ("backup", "incremental")])
        self.assertEqual([r["setup_reused"] for r in records], [False, True])

    def test_unchanged_on_a_fresh_repository_uses_gen0(self) -> None:
        self.make(names=("a",), workloads=(UNCHANGED,), rounds=1).run()
        steps = [e for e in self.events if e[0] in ("activate", "backup")]
        self.assertEqual(steps, [("activate", 0), ("backup", "base"), ("activate", 0), ("backup", "unchanged")])

    def test_fresh_workload_after_a_used_repository_recreates_it(self) -> None:
        self.make(names=("a",), workloads=(INCREMENTAL, FULL), rounds=1).run()
        self.assertEqual([e for e in self.events if e[0] in ("prepare", "cleanup")],
                         [("prepare", "r1.a"), ("cleanup", "r1.a"), ("prepare", "r1.a"), ("cleanup", "r1.a")])

    def test_reuse_follows_the_latest_generation(self) -> None:
        # unchanged on a fresh repository leaves gen-0, which is what incremental's setup would leave.
        records = self.make(names=("a",), workloads=(UNCHANGED, INCREMENTAL), rounds=1).run()
        self.assertEqual([r["setup_reused"] for r in records], [False, True])

    def test_failed_timed_step_breaks_reuse(self) -> None:
        records = self.make(names=("a",), workloads=(FULL, INCREMENTAL), rounds=1, fail={"backup-full"}).run()
        self.assertEqual([r["rc"] for r in records], [1, 0])
        self.assertEqual(records[0]["failed_step"], "timed")
        self.assertFalse(records[1]["setup_reused"])
        self.assertEqual([e[1] for e in self.events if e[0] == "backup"], ["full", "base", "incremental"])

    def test_setup_failure_is_recorded(self) -> None:
        records = self.make(names=("a",), workloads=(INCREMENTAL,), rounds=1, fail={"backup-base"}).run()
        self.assertEqual((records[0]["rc"], records[0]["failed_step"]), (1, "setup"))
        self.assertNotIn("wall_s", records[0])

    def test_repo_sizes_and_stats_are_collected_before_cleanup(self) -> None:
        s = self.make(names=("a", "b"), workloads=(FULL,), rounds=2, collect_stats=True)
        s.run()
        for name in ("a", "b"):
            tag = f"r2.{name}"
            sizes = self.events.index(("repo_bytes", tag))
            self.assertLess(sizes, self.events.index(("cleanup", tag)))
            self.assertIn("$ sh -c 'echo stats", open(os.path.join(self.tmp, "out", f"{name}.stats.txt")).read())
        lines = open(os.path.join(self.tmp, "out", "repo-sizes.txt")).read().splitlines()
        self.assertEqual([line.split("\t")[:2] for line in lines], [["42", "b"], ["42", "a"]])

    def test_restore_dest_is_removed_and_cache_wiped(self) -> None:
        s = self.make(names=("a",), workloads=(RESTORE,), rounds=1)
        cache = os.path.join(self.tmp, "state", "r1.a.state", "cache")
        orig = s.repos.prepare

        def prepare(sweep, chain, workload):
            ok = orig(sweep, chain, workload)
            with open(os.path.join(cache, "stale"), "w") as f:
                f.write("x")
            return ok

        s.repos.prepare = prepare
        seen = []
        orig_measure = sw.host.measure

        def measure(argv, **kw):
            seen.append(os.listdir(cache))
            return orig_measure(argv, **kw)

        sw.host.measure = measure
        try:
            s.run()
        finally:
            sw.host.measure = orig_measure
        self.assertEqual(seen[-1], [])
        self.assertFalse(os.path.exists(os.path.join(self.tmp, "restore")))

    def test_results_schema_round_trip(self) -> None:
        s = self.make(names=("a",), workloads=(FULL,), rounds=1)
        records = s.run()
        path = sw.write_results(os.path.join(self.tmp, "out"), s.meta, records)
        meta, runs = sw.load_results(path)
        self.assertEqual(meta["subjects"][0]["version"], "fake 1")
        self.assertIn("backup", meta["subjects"][0]["commands"])
        self.assertEqual(meta["workloads"][0]["name"], "full")
        self.assertEqual(meta["corpus"], {"name": "fake"})
        run = runs[0]
        for key in ("subject", "tool", "workload", "round", "slot", "rc", "wall_s", "user_s", "sys_s", "cpu_s",
                    "maxrss_kb", "peak_anon_kb", "peak_threads", "repo_bytes", "command", "log"):
            self.assertIn(key, run)
        self.assertEqual(run["repo_bytes"], 42)
        tsv = open(os.path.join(self.tmp, "out", "results.tsv")).read().splitlines()
        self.assertEqual(tsv[0].split("\t"), list(sw.TSV_FIELDS))
        with open(path, "w") as f:
            json.dump([run], f)
        with self.assertRaises(ValueError):
            sw.load_results(path)

    def test_unsupported_backend_is_refused(self) -> None:
        class S3Only(FakeBackend):
            name = "s3"

        with self.assertRaisesRegex(ValueError, "does not support the s3 backend"):
            sw.Sweep(subjects=[sw.Subject("a", FakeTool(self.events))], workloads=[FULL], rounds=1,
                     backend=S3Only(self.tmp, self.events), dataset=Dataset(self.tmp), out_dir=self.tmp,
                     state_root=self.tmp, passphrase="pw")


class WorkloadTests(unittest.TestCase):
    def test_parse(self) -> None:
        self.assertEqual([w.name for w in parse_workloads("full, unchanged,restore")], ["full", "unchanged", "restore"])
        for bad in ("", "nope", "full,full", "seeded-full"):
            with self.assertRaises(ValueError):
                parse_workloads(bad)

    def test_definitions(self) -> None:
        self.assertFalse(FULL.reuses)
        self.assertEqual((FULL.max_gen, INCREMENTAL.max_gen, UNCHANGED.max_gen, RESTORE.max_gen), (0, 1, 0, 0))
        self.assertTrue(INCREMENTAL.accepts(0))
        self.assertFalse(INCREMENTAL.accepts(1) or INCREMENTAL.accepts(None) or FULL.accepts(0))
        self.assertTrue(UNCHANGED.accepts(2) and RESTORE.accepts(1))
        self.assertEqual(INCREMENTAL.latest_after(0), 1)
        self.assertEqual(UNCHANGED.latest_after(2), 2)
        self.assertEqual(RESTORE.latest_after(1), 1)
        self.assertEqual(resolve_gen(Step("backup"), None), 0)
        self.assertEqual(resolve_gen(Step("backup", 1), 3), 1)

    def test_maintenance_backs_up_generations(self) -> None:
        compact = vykar_maintenance("compact")
        self.assertEqual([s.gen for s in compact.setup if s.op == "backup"], [0, 1])
        self.assertEqual(compact.setup[-1].args[:3], ("snapshot", "delete", "{snapshot:base}"))
        self.assertEqual(compact.max_gen, 1)

    def test_dataset_refuses_missing_generations(self) -> None:
        seen = []
        d = Dataset("/x", 2, seen.append)
        self.assertEqual(d.activate(1), "/x")
        self.assertEqual(seen, [1])
        with self.assertRaises(ValueError):
            d.activate(2)
        with self.assertRaises(ValueError):
            Dataset("/x").activate(1)


if __name__ == "__main__":
    unittest.main()

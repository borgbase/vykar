import os
import tempfile
import unittest
from unittest import mock

from vykar_testbench import backends, scenarios


class FakeStore(backends.Backend):
    name = "local"

    def __init__(self, root: str) -> None:
        self.root = root
        self.calls: list = []

    def target(self, tag):
        return backends.Target("local", os.path.join(self.root, tag), path=os.path.join(self.root, tag))

    def preflight(self, out_dir):
        self.calls.append("preflight")

    def prepare(self, tag):
        self.calls.append(("prepare", tag))

    def cleanup(self, tag, delete_repo=None):
        self.calls.append(("cleanup", tag))

    def finish(self):
        self.calls.append("finish")


class FakeCorpus:
    name = "fake"
    generations = 3
    live_path = "/corpora/fake/live"

    def __init__(self) -> None:
        self.activated: list[int] = []

    def activate(self, gen: int) -> str:
        self.activated.append(gen)
        return self.live_path


class ScenarioRunnerTests(unittest.TestCase):
    def run_scenario(self, scenario: dict, results: list, runs: int = 2):
        with tempfile.TemporaryDirectory() as output_dir:
            store = FakeStore(output_dir)
            corpus = FakeCorpus()
            with mock.patch("vykar_testbench.scenarios.make_backend", return_value=store), \
                    mock.patch("vykar_testbench.scenarios.tl.VykarTool.prepare"), \
                    mock.patch("vykar_testbench.scenarios.PhaseRunner.run", side_effect=results) as run_phase, \
                    mock.patch("vykar_testbench.scenarios.write_aggregate_report"), \
                    mock.patch("vykar_testbench.scenarios.print_summary"):
                passed = scenarios.run_scenario(scenario, corpus=corpus, backend="local", runs=runs,
                                                output_dir=output_dir, vykar_bin="vykar")
        return passed, store, run_phase, corpus

    def test_stops_after_repeated_verify_diff_mismatch(self) -> None:
        scenario = {"name": "stop-on-diff", "phases": [{"action": "init"}, {"action": "verify"}]}
        results = [
            {"action": "init", "label": "", "passed": True, "detail": "ok", "duration_sec": 0.01},
            {"action": "verify", "label": "", "passed": False, "detail": "diff mismatch after retry:\nFiles differ",
             "duration_sec": 0.02, "stop_scenario": True},
        ]
        passed, store, run_phase, _ = self.run_scenario(scenario, results)
        self.assertFalse(passed)
        self.assertEqual(run_phase.call_count, 2)
        self.assertEqual(store.calls, ["preflight", ("prepare", "run-001"), ("cleanup", "run-001"), "finish"])

    def test_every_run_starts_at_gen0_on_its_own_repository(self) -> None:
        scenario = {"name": "reuse-corpus", "phases": [{"action": "init"}, {"action": "cleanup"}]}
        results = [
            {"action": "init", "label": "", "passed": True, "detail": "ok", "duration_sec": 0.01},
            {"action": "cleanup", "label": "", "passed": True, "detail": "repo deleted", "duration_sec": 0.01},
        ] * 2
        passed, store, _, corpus = self.run_scenario(scenario, results)
        self.assertTrue(passed)
        self.assertEqual(corpus.activated, [0, 0])
        self.assertEqual(store.calls, ["preflight", ("prepare", "run-001"), ("cleanup", "run-001"),
                                       ("prepare", "run-002"), ("cleanup", "run-002"), "finish"])

    def test_interrupt_cleans_up_and_stops(self) -> None:
        scenario = {"name": "interrupt", "phases": [{"action": "init"}]}
        passed, store, run_phase, _ = self.run_scenario(scenario, [KeyboardInterrupt()], runs=3)
        self.assertFalse(passed)
        self.assertEqual(run_phase.call_count, 1)
        self.assertEqual(store.calls, ["preflight", ("prepare", "run-001"), ("cleanup", "run-001"), "finish"])

    def test_scenario_spec_has_one_generation_per_churn_phase(self) -> None:
        scenario = {"name": "x y", "corpus": {"size": "5mb", "churn": {"add": 0.1}}, "churn": {"delete": 0.2},
                    "phases": [{"action": "init"}, {"action": "churn"}, {"action": "backup"}, {"action": "churn"}]}
        spec = scenarios.scenario_spec(scenario, None)
        self.assertEqual((spec["size"], spec["generations"], spec["seed"]), (5 * 2**20, 2, 0))
        self.assertEqual((spec["churn"]["add"], spec["churn"]["delete"]), (0.1, 0.2))
        seeded = scenarios.scenario_spec(scenario, 42)
        self.assertEqual(seeded["seed"], 42)
        name = scenarios.store_name(scenario, spec)
        self.assertTrue(name.startswith("scenario-x-y-"))
        self.assertEqual(name, scenarios.store_name(scenario, scenarios.scenario_spec(scenario, None)))
        self.assertNotEqual(name, scenarios.store_name(scenario, seeded))
        with self.assertRaises(ValueError):
            scenarios.scenario_spec({"corpus": {"size_gib": 1}}, None)

    def test_scenario_namespace(self) -> None:
        from vykar_testbench import config
        with mock.patch.dict("os.environ", {}, clear=True):
            d = config.load_defaults()
        b = scenarios.make_backend("local", d, "run1")
        self.assertEqual(b.target("run-001").path, "/mnt/repos/scenario/run1/run-001.repo")
        s3 = scenarios.make_backend("s3", d, "run1")
        self.assertEqual(s3.target("run-001").url, "s3+http://127.0.0.1:9000/vykar-scenario/scenario/run1/run-001")


if __name__ == "__main__":
    unittest.main()

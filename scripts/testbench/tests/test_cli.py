import io
import tempfile
import unittest
from contextlib import redirect_stderr
from unittest import mock

from vykar_testbench import scenarios
from vykar_testbench import store


class ScenarioCliTests(unittest.TestCase):
    def _write_scenario(self, content: str) -> str:
        tmp = tempfile.NamedTemporaryFile("w", delete=False, suffix=".yaml")
        tmp.write(content)
        tmp.flush()
        tmp.close()
        self.addCleanup(lambda: __import__("os").unlink(tmp.name))
        return tmp.name

    def test_corpus_gb_overrides_yaml_value(self) -> None:
        scenario_path = self._write_scenario("name: test\ncorpus:\n  size: 25mb\n")

        with mock.patch("vykar_testbench.scenarios.shutil.which", return_value="/usr/bin/vykar"), \
                mock.patch("vykar_testbench.scenarios.run_scenario", return_value=True) as run_scenario, \
                mock.patch("vykar_testbench.scenarios.store.open_corpus") as open_corpus, \
                mock.patch("sys.argv", [
                    "scenario",
                    scenario_path,
                    "--backend", "local",
                    "--corpus-gb", "3.5",
                ]):
            with self.assertRaises(SystemExit) as exc:
                scenarios.main()

        self.assertEqual(exc.exception.code, 0)
        scenario = run_scenario.call_args.args[0]
        self.assertEqual(scenario["corpus"]["size"], "3.5gb")
        self.assertEqual(open_corpus.call_args.kwargs["spec"]["size"], int(3.5 * 2**30))

    def test_corpus_gb_defaults_to_yaml_value(self) -> None:
        scenario_path = self._write_scenario("name: test\ncorpus:\n  size: 25mb\n")

        with mock.patch("vykar_testbench.scenarios.shutil.which", return_value="/usr/bin/vykar"), \
                mock.patch("vykar_testbench.scenarios.run_scenario", return_value=True) as run_scenario, \
                mock.patch("vykar_testbench.scenarios.store.open_corpus") as open_corpus, \
                mock.patch("sys.argv", [
                    "scenario",
                    scenario_path,
                    "--backend", "local",
                ]):
            with self.assertRaises(SystemExit) as exc:
                scenarios.main()

        self.assertEqual(exc.exception.code, 0)
        scenario = run_scenario.call_args.args[0]
        self.assertEqual(scenario["corpus"]["size"], "25mb")
        kw = open_corpus.call_args.kwargs
        self.assertEqual((kw["spec"]["size"], kw["spec"]["seed"]), (25 * 2**20, 0))
        self.assertTrue(kw["name"].startswith("scenario-test-"))

    def test_corpus_gb_creates_corpus_section_when_missing(self) -> None:
        scenario_path = self._write_scenario("name: test\n")

        with mock.patch("vykar_testbench.scenarios.shutil.which", return_value="/usr/bin/vykar"), \
                mock.patch("vykar_testbench.scenarios.run_scenario", return_value=True) as run_scenario, \
                mock.patch("vykar_testbench.scenarios.store.open_corpus") as open_corpus, \
                mock.patch("sys.argv", [
                    "scenario",
                    scenario_path,
                    "--backend", "local",
                    "--corpus-gb", "2",
                ]):
            with self.assertRaises(SystemExit) as exc:
                scenarios.main()

        self.assertEqual(exc.exception.code, 0)
        scenario = run_scenario.call_args.args[0]
        self.assertEqual(scenario["corpus"]["size"], "2.0gb")
        self.assertEqual(open_corpus.call_args.kwargs["spec"]["size"], 2 * 2**30)

    def test_corpus_gb_rejects_non_positive_values(self) -> None:
        scenario_path = self._write_scenario("name: test\n")

        for value in ("0", "-1"):
            with self.subTest(value=value):
                stderr = io.StringIO()
                with mock.patch("sys.argv", [
                    "scenario",
                    scenario_path,
                    "--corpus-gb", value,
                ]), redirect_stderr(stderr):
                    with self.assertRaises(SystemExit) as exc:
                        scenarios.main()

                self.assertEqual(exc.exception.code, 2)
                self.assertIn("--corpus-gb must be greater than 0", stderr.getvalue())

    def test_corpus_errors_are_reported_without_traceback(self) -> None:
        for content, side_effect, message in (
                ("name: test\ncorpus:\n  mix: {docx: 1}\n", None, "unknown file kind(s) in mix: docx"),
                ("name: test\n", store.CorpusError("corpus x is in use by another run"), "in use by another run")):
            with self.subTest(message=message):
                scenario_path = self._write_scenario(content)
                stderr = io.StringIO()
                with mock.patch("vykar_testbench.scenarios.shutil.which", return_value="/usr/bin/vykar"), \
                        mock.patch("vykar_testbench.scenarios.store.open_corpus", side_effect=side_effect), \
                        mock.patch("vykar_testbench.scenarios.run_scenario") as run_scenario, \
                        mock.patch("sys.argv", ["scenario", scenario_path]), \
                        redirect_stderr(stderr):
                    with self.assertRaises(SystemExit) as exc:
                        scenarios.main()
                self.assertEqual(exc.exception.code, 1)
                run_scenario.assert_not_called()
                self.assertIn(message, stderr.getvalue())
                self.assertNotIn("Traceback", stderr.getvalue())

    def test_ephemeral_uses_a_random_seed_and_a_temporary_corpus(self) -> None:
        scenario_path = self._write_scenario("name: test\nphases:\n  - action: churn\n  - action: churn\n")
        with mock.patch("vykar_testbench.scenarios.shutil.which", return_value="/usr/bin/vykar"), \
                mock.patch("vykar_testbench.scenarios.run_scenario", return_value=True), \
                mock.patch("vykar_testbench.scenarios.store.open_corpus") as open_corpus, \
                mock.patch("vykar_testbench.scenarios.store.ephemeral_corpus") as ephemeral, \
                mock.patch("sys.argv", ["scenario", scenario_path, "--backend", "local", "--ephemeral"]):
            with self.assertRaises(SystemExit) as exc:
                scenarios.main()
        self.assertEqual(exc.exception.code, 0)
        open_corpus.assert_not_called()
        spec = ephemeral.call_args.args[0]
        self.assertEqual(spec["generations"], 2)


class BenchmarkCliTests(unittest.TestCase):
    def test_runs_is_required(self) -> None:
        from vykar_testbench import benchmarks
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as exc:
                benchmarks.build_parser().parse_args([])
        self.assertEqual(exc.exception.code, 2)
        self.assertIn("--runs", stderr.getvalue())

    def test_default_corpus(self) -> None:
        from vykar_testbench import benchmarks
        self.assertEqual(benchmarks.build_parser().parse_args(["--runs", "1"]).corpus, store.DEFAULT_CORPUS)

    def test_main_reports_config_errors(self) -> None:
        from vykar_testbench import benchmarks
        stderr = io.StringIO()
        with mock.patch("vykar_testbench.benchmarks.build_config", side_effect=benchmarks.ConfigError("bad config")), \
                mock.patch("sys.argv", ["benchmark", "--runs", "1"]), \
                redirect_stderr(stderr):
            rc = benchmarks.main()
        self.assertEqual(rc, 2)
        self.assertIn("bad config", stderr.getvalue())

    def test_build_config_takes_a_corpus_name(self) -> None:
        from vykar_testbench.benchmarks import build_config
        with mock.patch("vykar_testbench.benchmarks.ensure_required_commands"):
            cfg = build_config(runs=1, tool="vykar", corpus="small")
        self.assertEqual(cfg.corpus, "small")
        self.assertEqual(cfg.selected_tools, ("vykar",))


if __name__ == "__main__":
    unittest.main()

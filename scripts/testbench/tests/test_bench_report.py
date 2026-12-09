import json
import math
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from vykar_testbench import bench_report as report
from vykar_testbench import sweep as sw


def run(subject: str, workload: str, rnd: int, wall: float, rc: int = 0, **kw) -> dict:
    rec = {"subject": subject, "tool": subject, "workload": workload, "round": rnd, "rc": rc}
    if rc == 0 or kw.pop("measured", False):
        rec.update({"wall_s": wall, "user_s": wall / 2, "sys_s": wall / 4, "cpu_s": wall * 0.75,
                    "maxrss_kb": 1000 * rnd, "voluntary_ctx_switches": 1, "involuntary_ctx_switches": 2,
                    "fs_in": 3, "fs_out": 4, "repo_bytes": 2**30, **kw})
    return rec


META = {"dataset_bytes": 100 * 2**20, "dataset_files": 1000, "backend": "s3", "rtt_ms": 40.0,
        "subjects": [{"name": "vykar"}, {"name": "restic"}],
        "workloads": [{"name": "full"}, {"name": "incremental"}, {"name": "restore"}]}
RUNS = [
    run("vykar", "full", 1, 10.0, net_bytes=200), run("vykar", "full", 2, 12.0, net_bytes=220),
    run("restic", "full", 1, 20.0), run("restic", "full", 2, 0, rc=1),
    run("vykar", "restore", 1, 5.0), run("vykar", "restore", 2, 5.0),
]


def write_root(tmp: str) -> Path:
    root = Path(tmp) / "20260101T000000Z"
    root.mkdir()
    sw.write_results(str(root), META, RUNS)
    return root


class RecordsTests(unittest.TestCase):
    def test_aggregates_per_tool_and_workload(self) -> None:
        records = report.records_from_results(META, RUNS)
        by_op = {r["op"]: r for r in records}
        self.assertEqual(list(by_op)[:3], ["vykar_backup", "vykar_incremental", "vykar_restore"])
        v = by_op["vykar_backup"]
        self.assertEqual((v["run_count"], v["failed_runs"], v["exit_status"]), (2, 0, 0))
        self.assertAlmostEqual(v["duration_s"], 11.0)
        self.assertAlmostEqual(v["throughput_mib_s"], (100 / 10 + 100 / 12) / 2)
        self.assertEqual(v["cpu_pct_raw"], "75.0%")
        self.assertEqual(v["net_bytes"], 210)
        self.assertEqual(v["repo_size"], "1.0G")
        r = by_op["restic_backup"]
        self.assertEqual((r["run_count"], r["failed_runs"], r["exit_status"]), (2, 1, 1))
        self.assertAlmostEqual(r["duration_s"], 20.0)  # failed runs do not count
        self.assertEqual(by_op["vykar_incremental"]["run_count"], 0)
        self.assertIsNone(by_op["vykar_incremental"]["exit_status"])

    def test_tables_keep_their_columns(self) -> None:
        records = report.records_from_results(META, RUNS)
        tsv = report.records_tsv(records).splitlines()
        header = tsv[0].split("\t")
        self.assertEqual(header[:4], ["op", "runs", "failed_runs", "duration_s"])
        self.assertIn("repo_size_bytes", header)
        self.assertIn("net_bytes", header)
        self.assertEqual(header[-1], "exit")
        self.assertTrue(all(len(line.split("\t")) == len(header) for line in tsv))
        md = report.records_markdown(records).splitlines()
        self.assertEqual(md[1].count("|"), len(header) + 1)

    def test_broken_axis_split_only_for_outliers(self) -> None:
        # S3 run 20261207T132430Z: kopia restore 722 s against everything else under 80 s.
        lower_cap, upper_min, upper_max = report.broken_axis_split([27, 50, 75, 49, 24, 33, 17, 722])
        self.assertGreater(lower_cap, 75)
        self.assertLess(upper_min, 722)
        self.assertGreater(upper_max, 722)
        self.assertGreater(upper_min, lower_cap)
        self.assertIsNone(report.broken_axis_split([27, 50, 75, 49, 24, 33, 17, 120]))
        self.assertIsNone(report.broken_axis_split([1, 1, 100, 100]))  # half the bars are not outliers
        self.assertIsNone(report.broken_axis_split([10, math.nan, 500]))

    def test_chart_only_shows_tools_with_data(self) -> None:
        records = report.records_from_results(META, RUNS)
        self.assertEqual(report.chart_tools(records), ["vykar", "restic"])
        self.assertEqual(report.chart_tools([]), report.TOOLS)
        self.assertIn("40 ms RTT", report.backend_label(META))
        self.assertEqual(report.backend_label({"backend": "local"}), "")


COND = {"kind": "benchmark", "backend": "s3", "rtt_ms": 40.0, "rate": None, "cold_restore": True,
        "drop_caches": True, "storage_settle": True, "corpus": {"spec_hash": "abc", "generator_version": 1}}


def write_run(base: Path, name: str, started: str, subjects: list, runs: list, **over) -> Path:
    root = base / name
    root.mkdir(parents=True)
    meta = {**META, **COND, "started_utc": started, "subjects": [{"name": s} for s in subjects], **over}
    sw.write_results(str(root), meta, runs)
    return root


class BackfillTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.current = write_run(self.base, "20260105T000000Z", "2026-01-05T00:00:00Z", ["vykar"],
                                 [run("vykar", "full", 1, 10.0), run("vykar", "restore", 1, 5.0)])
        self.meta, _ = sw.load_results(str(self.current / "results.json"))
        self.records = report.records_from_results(self.meta, sw.load_results(str(self.current / "results.json"))[1])

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def fill(self, mode: str = "nonselected", selected: str | None = "vykar"):
        return report.apply_backfill(self.records, self.meta, self.current, [str(self.base)], mode, selected)

    def test_fills_other_tools_from_newest_matching_earlier_run_only(self) -> None:
        nested = self.base / "overnight"
        write_run(nested, "s3", "2026-01-03T00:00:00Z", ["vykar", "restic"],
                  [run("vykar", "full", 1, 99.0), run("restic", "full", 1, 20.0), run("restic", "restore", 1, 7.0)])
        write_run(self.base, "20260101T000000Z", "2026-01-01T00:00:00Z", ["restic", "kopia"],
                  [run("restic", "full", 1, 50.0), run("kopia", "full", 1, 30.0)])
        write_run(self.base, "20260104T000000Z", "2026-01-04T00:00:00Z", ["restic"],
                  [run("restic", "full", 1, 1.0)], backend="local", rtt_ms=None)  # other conditions
        write_run(self.base, "20260106T000000Z", "2026-01-06T00:00:00Z", ["restic"],
                  [run("restic", "full", 1, 2.0)])  # started after the current run
        records, used, skipped = self.fill()
        by_op = {r["op"]: r for r in records}
        self.assertAlmostEqual(by_op["vykar_backup"]["duration_s"], 10.0)  # the selected tool is never filled
        self.assertAlmostEqual(by_op["restic_backup"]["duration_s"], 20.0)  # newest matching run wins
        self.assertEqual(by_op["restic_backup"]["backfill"]["root"], str((nested / "s3").resolve()))
        self.assertAlmostEqual(by_op["kopia_backup"]["duration_s"], 30.0)  # an older run fills what is left
        self.assertNotIn("restic_incremental", by_op)  # only this run's workloads
        self.assertEqual([r["tool"] for r in records], ["vykar"] * 3 + ["restic"] * 2 + ["kopia"])
        self.assertEqual([u["ops"] for u in used], [["restic_backup", "restic_restore"], ["kopia_backup"]])
        self.assertEqual(len(skipped), 1)
        self.assertIn("backend 'local' != 's3'", skipped[0])
        self.assertEqual(report.backfilled_tools(records), {"restic", "kopia"})
        note = report.backfill_note(records)
        self.assertTrue(note.startswith("* earlier run, same conditions: restic from "))
        self.assertIn("kopia from", note)

    def test_condition_mismatches(self) -> None:
        self.assertEqual(report.condition_mismatches(self.meta, self.meta), [])
        other = {**self.meta, "corpus": {"spec_hash": "zzz", "generator_version": 1}, "rtt_ms": 0.0}
        self.assertEqual(len(report.condition_mismatches(self.meta, other)), 2)

    def test_missing_mode_fills_the_selected_tool_too(self) -> None:
        write_run(self.base, "20260101T000000Z", "2026-01-01T00:00:00Z", ["vykar"],
                  [run("vykar", "full", 1, 99.0), run("vykar", "incremental", 1, 3.0)])
        by_op = {r["op"]: r for r in self.fill()[0]}
        self.assertNotIn("backfill", by_op["vykar_incremental"])
        by_op = {r["op"]: r for r in self.fill("missing", None)[0]}
        self.assertAlmostEqual(by_op["vykar_incremental"]["duration_s"], 3.0)
        self.assertAlmostEqual(by_op["vykar_backup"]["duration_s"], 10.0)  # data of this run is kept

    def test_nonselected_needs_a_tool(self) -> None:
        with self.assertRaises(ValueError):
            self.fill(selected=None)

    def test_cli_infers_the_selected_tool_and_writes_sources(self) -> None:
        write_run(self.base, "20260101T000000Z", "2026-01-01T00:00:00Z", ["restic"], [run("restic", "full", 1, 20.0)])
        with mock.patch("vykar_testbench.bench_report.generate_chart_with_deps", return_value=0), \
                mock.patch("sys.stdout"):
            rc = report.main(["all", str(self.current), "--backfill-root", str(self.base)])
        self.assertEqual(rc, 0)
        payload = json.loads((self.current / "reports" / "summary.json").read_text())
        self.assertEqual([u["ops"] for u in payload["backfill"]], [["restic_backup"]])
        self.assertIn("restic from", (self.current / "reports" / "summary.md").read_text())


class CliTests(unittest.TestCase):
    def test_main_defaults_chart_path_under_reports(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "reports").mkdir()
            with mock.patch("vykar_testbench.bench_report.build_records", return_value=([], None, None)), \
                    mock.patch("vykar_testbench.bench_report.generate_chart_with_deps", return_value=0) as generate_chart:
                rc = report.main(["chart", str(root)])
            out_file = generate_chart.call_args.args[1]
            self.assertEqual(out_file, root / "reports" / "benchmark.summary.png")
        self.assertEqual(rc, 0)

    def test_all_writes_summary_files_from_results_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = write_root(tmp)
            with mock.patch("vykar_testbench.bench_report.generate_chart_with_deps", return_value=0), \
                    mock.patch("sys.stdout"):
                rc = report.main(["all", str(root)])
            self.assertEqual(rc, 0)
            payload = json.loads((root / "reports" / "summary.json").read_text())
            self.assertEqual(payload["dataset_files"], 1000)
            self.assertEqual(payload["backend"], "s3")
            self.assertTrue((root / "reports" / "summary.md").exists())

    def test_missing_results_json_is_an_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp, mock.patch("sys.stderr"):
            self.assertEqual(report.main(["summary", tmp]), 2)

    def test_run_timestamp(self) -> None:
        self.assertEqual(report.infer_run_timestamp_utc(Path("/x/20260101T010203Z")), "2026-01-01T01:02:03Z")
        self.assertEqual(report.infer_run_timestamp_utc(Path("/x/out"), {"started_utc": "T"}), "T")


if __name__ == "__main__":
    unittest.main()

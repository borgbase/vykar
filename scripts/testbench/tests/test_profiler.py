import argparse
import unittest

from vykar_testbench import profiler, tools


class ProfilerTests(unittest.TestCase):
    def test_each_profiler_wraps_only_the_timed_step(self) -> None:
        tool = tools.VykarTool("/bin/vykar")
        subjects = profiler.profiler_subjects("both", tool, "/out", "STAMP", perf_events="cycles")
        self.assertEqual([s.name for s in subjects], ["heaptrack", "perf-stat", "perf-record"])
        self.assertEqual(subjects[0].wrapper, ("heaptrack", "-o", "/out/heaptrack.vykar.STAMP.%p.gz"))
        self.assertEqual(subjects[1].wrapper[-3:], ("-e", "cycles", "--"))
        self.assertIn("/out/perf.stat.txt", subjects[1].wrapper)
        self.assertEqual(subjects[2].wrapper[-2:], ("--output", "/out/perf.data"))
        self.assertTrue(all(s.tool is tool for s in subjects))
        self.assertEqual([s.name for s in profiler.profiler_subjects("heaptrack", tool, "/o", "S")], ["heaptrack"])

    def test_modes_map_to_shared_workloads(self) -> None:
        args = argparse.Namespace(compact_threshold="5", dry_run=True, verify_data=False)
        self.assertEqual(profiler.mode_workload("backup", args).name, "full")
        self.assertEqual(profiler.mode_workload("backup-incremental", args).name, "incremental")
        self.assertEqual(profiler.mode_workload("backup-unchanged", args).name, "unchanged")
        self.assertEqual(profiler.mode_workload("restore", args).name, "restore")
        compact = profiler.mode_workload("compact", args)
        self.assertEqual(compact.timed.args, ("compact", "-R", "{label}", "--threshold", "5", "-n"))
        self.assertEqual(compact.setup[-1].args[:3], ("snapshot", "delete", "{snapshot:base}"))
        self.assertEqual(compact.max_gen, 1)


if __name__ == "__main__":
    unittest.main()

import os
import tempfile
import time
import unittest

from vykar_testbench import host


class MeasureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.log = os.path.join(self.tmp.name, "cmd.log")

    def test_returncode_output_and_rusage(self) -> None:
        timeline = os.path.join(self.tmp.name, "t.tsv")
        m = host.measure(["sh", "-c", "echo out; echo err >&2; exit 3"], log_path=self.log, timeline_path=timeline)
        self.assertEqual(m.returncode, 3)
        self.assertIn("out", m.output())
        self.assertIn("err", m.output())
        self.assertGreater(m.maxrss_kb, 0)
        self.assertGreaterEqual(m.wall_s, 0)
        self.assertFalse(m.timed_out)
        with open(timeline) as f:
            self.assertTrue(f.readline().startswith("t_ms\tVmRSS"))

    def test_poller_sees_a_running_child(self) -> None:
        m = host.measure(["sleep", "0.3"], log_path=self.log, interval=0.02)
        self.assertEqual(m.returncode, 0)
        self.assertGreater(len(m.samples), 3)
        self.assertGreater(m.peaks.get("VmRSS", 0), 0)

    def test_maxrss_is_the_childs_own_peak_not_the_harness_rss(self) -> None:
        ballast = bytearray(os.urandom(1 << 20) * 256)  # 256 MiB resident in this process
        m = host.measure(["sleep", "0.3"], log_path=self.log, interval=0.02)
        self.assertEqual(m.maxrss_kb, m.peaks["VmHWM"])
        self.assertLess(m.maxrss_kb, 64 * 1024)
        unpolled = host.measure(["sleep", "0.1"], log_path=self.log, poll=False)
        self.assertGreater(unpolled.maxrss_kb, len(ballast) // 1024)  # ru_maxrss: inherited floor

    def test_timeout_kills_and_returns_124(self) -> None:
        start = time.monotonic()
        m = host.measure(["sleep", "30"], log_path=self.log, timeout=0.3)
        self.assertLess(time.monotonic() - start, 10)
        self.assertEqual(m.returncode, host.TIMEOUT_RC)
        self.assertTrue(m.timed_out)
        self.assertIn("timed out after 0.3 seconds", m.output())

    def test_missing_binary_is_rc_127(self) -> None:
        m = host.measure(["/nonexistent/binary"], log_path=self.log)
        self.assertEqual(m.returncode, 127)
        self.assertIn("cannot run", m.output())

    def test_run_logged_appends_with_command_lines(self) -> None:
        host.run_logged(["echo", "one"], self.log)
        host.run_logged(["echo", "two"], self.log)
        text = open(self.log).read()
        self.assertEqual(text, "$ echo one\none\n$ echo two\ntwo\n")


class ProcStatusTests(unittest.TestCase):
    STATUS = (
        "Name:\tvykar\nVmHWM:\t  300000 kB\nVmRSS:\t  250000 kB\nRssAnon:\t  200000 kB\n"
        "RssFile:\t   49000 kB\nRssShmem:\t    1000 kB\nVmSwap:\t       0 kB\nThreads:\t5\n"
    )

    def test_parses_sampled_fields_only(self) -> None:
        self.assertEqual(
            host.parse_proc_status(self.STATUS),
            {"VmHWM": 300000, "VmRSS": 250000, "RssAnon": 200000, "RssFile": 49000, "RssShmem": 1000, "Threads": 5},
        )
        # A zombie's status has no memory fields.
        self.assertEqual(host.parse_proc_status("Name:\tvykar\nState:\tZ (zombie)\n"), {})

    def test_peak_is_per_field_max_ignoring_time(self) -> None:
        samples = [{"t_ms": 0, "RssAnon": 5, "RssFile": 9}, {"t_ms": 50, "RssAnon": 7}, {"t_ms": 100, "RssAnon": 6, "RssFile": 1}]
        self.assertEqual(host.peak_of(samples), {"RssAnon": 7, "RssFile": 9})


class SocketBufferTests(unittest.TestCase):
    LOW = {"net.core.rmem_max": 212992, "net.core.wmem_max": 212992,
           "net.ipv4.tcp_rmem[max]": 6291456, "net.ipv4.tcp_wmem[max]": 4194304}

    def test_hard_error_names_the_fix_and_the_minio_restart(self) -> None:
        msg = host.socket_buffer_error(self.LOW, rtt_ms=40)
        self.assertIn("net.core.rmem_max=212992", msg)
        self.assertIn("sudo sysctl -w net.core.rmem_max=4194304 net.core.wmem_max=4194304", msg)
        self.assertNotIn("tcp_rmem=", msg.split("sudo sysctl")[1])
        self.assertIn("restart MinIO", msg)

    def test_no_error_without_latency_or_with_large_buffers(self) -> None:
        self.assertEqual(host.socket_buffer_error(self.LOW, rtt_ms=0), "")
        ok = dict.fromkeys(self.LOW, 4 * 2**20)
        self.assertEqual(host.socket_buffer_error(ok, rtt_ms=40), "")

    def test_tcp_triple_keeps_min_and_default(self) -> None:
        values = {"net.ipv4.tcp_wmem[max]": 4096}
        cmd = host.sysctl_fix_command(values)
        self.assertTrue(cmd.startswith("sudo sysctl -w net.ipv4.tcp_wmem='"))
        self.assertTrue(cmd.endswith(" 4194304'"))


class PathGuardTests(unittest.TestCase):
    def test_check_disjoint(self) -> None:
        for path in ("/mnt/repos/bench-vger", "/mnt/repos/bench-vger/minio-data/x", "/mnt/repos", "/"):
            with self.assertRaises(ValueError):
                host.check_disjoint(path, ["/mnt/repos/bench-vger/minio-data"])
        host.check_disjoint("/mnt/repos/bench/run1", ["/mnt/repos/bench-vger/minio-data", ""])


class StorageTargetsTests(unittest.TestCase):
    def test_nvme_namespace(self) -> None:
        self.assertEqual(host.nvme_namespace_for_source("/dev/nvme0n1p2"), "/dev/nvme0n1")
        self.assertEqual(host.nvme_namespace_for_source("/dev/nvme1n1"), "/dev/nvme1n1")
        self.assertIsNone(host.nvme_namespace_for_source("/dev/sda1"))
        self.assertIsNone(host.nvme_namespace_for_source(None))


if __name__ == "__main__":
    unittest.main()

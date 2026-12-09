import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

from vykar_testbench import benchmarks, host


class BuildConfigTests(unittest.TestCase):
    def build(self, **kw) -> benchmarks.BenchmarkConfig:
        with tempfile.TemporaryDirectory() as tmp:
            env = {"RUNTIME_ROOT": os.path.join(tmp, "runtime"), "REPO_ROOT": "/mnt/repos/custom-root"}
            with mock.patch.dict("os.environ", env), \
                    mock.patch("vykar_testbench.benchmarks.ensure_required_commands"), \
                    redirect_stderr(io.StringIO()):
                return benchmarks.build_config(runs=1, **{"tool": None, **kw})

    def test_local_defaults(self) -> None:
        cfg = self.build()
        self.assertEqual(cfg.selected_tools, ("vykar", "restic", "rustic", "borg", "kopia"))
        self.assertEqual([w.name for w in cfg.workloads], ["full", "incremental", "restore"])
        self.assertEqual(cfg.corpus, "default")
        self.assertEqual(cfg.delay_ms, 0)
        # Repositories live in a per-run namespace that cannot hold service data.
        self.assertEqual(cfg.work_root.parent, Path("/mnt/repos/custom-root/bench"))
        self.assertEqual(cfg.work_root.name, cfg.run_id)

    def test_s3_skips_borg_and_adds_latency(self) -> None:
        cfg = self.build(backend="s3")
        self.assertEqual(cfg.selected_tools, ("vykar", "restic", "rustic", "kopia"))
        self.assertEqual(cfg.delay_ms, 20)
        self.assertEqual(cfg.rtt_ms, 40)
        self.assertEqual([w.name for w in cfg.workloads], ["full", "incremental", "restore"])

    def test_rest_runs_vykar_alone_with_latency(self) -> None:
        cfg = self.build(backend="rest")
        self.assertEqual(cfg.selected_tools, ("vykar",))
        self.assertEqual(cfg.delay_ms, 20)
        self.assertTrue(cfg.networked)
        self.assertEqual([w.name for w in cfg.workloads], ["full", "incremental", "restore"])
        with self.assertRaisesRegex(benchmarks.ConfigError, "restic does not support the rest backend"):
            self.build(backend="rest", tool="restic")

    def test_rest_stash_needs_rest(self) -> None:
        self.assertTrue(self.build(backend="rest", rest_stash_existing=True).rest_stash_existing)
        with self.assertRaisesRegex(benchmarks.ConfigError, "--rest-stash-existing"):
            self.build(backend="s3", rest_stash_existing=True)

    def test_borg_on_s3_is_an_error(self) -> None:
        with self.assertRaisesRegex(benchmarks.ConfigError, "borg does not support the s3 backend"):
            self.build(backend="s3", tool="borg")

    def test_latency_flags_need_s3(self) -> None:
        with self.assertRaises(benchmarks.ConfigError):
            self.build(delay_ms=10)
        with self.assertRaises(benchmarks.ConfigError):
            self.build(workload="nope")

    def test_incremental_needs_a_corpus_with_gen1(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            spec = os.path.join(tmp, "flat.yaml")
            Path(spec).write_text("size: 1mb\ngenerations: 0\n")
            with mock.patch("vykar_testbench.benchmarks.ensure_required_commands"):
                cfg = benchmarks.build_config(runs=1, tool="vykar", corpus=spec, workload="full,unchanged,restore")
                self.assertEqual([w.name for w in cfg.workloads], ["full", "unchanged", "restore"])
                with self.assertRaisesRegex(benchmarks.ConfigError, "no gen-1"):
                    benchmarks.build_config(runs=1, tool="vykar", corpus=spec)
                with self.assertRaisesRegex(benchmarks.ConfigError, "no corpus spec"):
                    benchmarks.build_config(runs=1, tool="vykar", corpus="nope")


class S3LayoutTests(unittest.TestCase):
    def test_prefix_per_tool_and_round(self) -> None:
        with mock.patch("vykar_testbench.benchmarks.ensure_required_commands"), redirect_stderr(io.StringIO()):
            cfg = benchmarks.build_config(runs=2, tool=None, backend="s3")
        backend = benchmarks.make_backend(cfg)
        self.assertEqual(backend.bucket, "vykar-bench")
        self.assertEqual(backend.target("r2.kopia").s3.prefix, f"bench/{cfg.run_id}/r2.kopia")
        self.assertEqual(backend.endpoint(), ("127.0.0.1", 9000))


class RestLayoutTests(unittest.TestCase):
    def test_single_server_repository(self) -> None:
        with mock.patch.dict("os.environ", {"REST_URL": "http://127.0.0.1:8586"}), \
                mock.patch("vykar_testbench.benchmarks.ensure_required_commands"):
            cfg = benchmarks.build_config(runs=2, tool=None, backend="rest", rest_stash_existing=True)
            backend = benchmarks.make_backend(cfg)
        self.assertEqual(backend.name, "rest")
        self.assertTrue(backend.stash_existing)
        self.assertEqual(backend.target("r1.vykar").url, "http://127.0.0.1:8586")
        self.assertEqual(backend.endpoint(), ("127.0.0.1", 8586))


class SocketBufferGateTests(unittest.TestCase):
    LOW = {"net.core.rmem_max": 212992, "net.core.wmem_max": 212992,
           "net.ipv4.tcp_rmem[max]": 6291456, "net.ipv4.tcp_wmem[max]": 4194304}

    def config(self, **kw) -> benchmarks.BenchmarkConfig:
        with mock.patch("vykar_testbench.benchmarks.ensure_required_commands"), redirect_stderr(io.StringIO()):
            return benchmarks.build_config(runs=1, tool="vykar", **kw)

    def test_low_buffers_are_a_hard_error_with_latency(self) -> None:
        cfg = self.config(backend="s3")
        self.assertIn("sudo sysctl -w net.core.rmem_max=4194304", benchmarks.socket_buffer_problem(cfg, self.LOW))
        self.assertEqual(benchmarks.socket_buffer_problem(self.config(backend="s3", delay_ms=0), self.LOW), "")
        self.assertEqual(benchmarks.socket_buffer_problem(self.config(), self.LOW), "")
        rest = benchmarks.socket_buffer_problem(self.config(backend="rest"), self.LOW)
        self.assertIn("restart vykar-server", rest)
        self.assertNotIn("MinIO", rest)

    def test_run_refuses_before_touching_anything(self) -> None:
        cfg = self.config(backend="s3")
        stderr = io.StringIO()
        with mock.patch("vykar_testbench.benchmarks.host.socket_buffer_limits", return_value=self.LOW), \
                mock.patch("vykar_testbench.benchmarks.host.host_locks") as locks, \
                mock.patch("vykar_testbench.benchmarks.host.shaped") as shaped, \
                redirect_stderr(stderr):
            rc = benchmarks.run_benchmarks(cfg)
        self.assertEqual(rc, 2)
        locks.assert_not_called()
        shaped.assert_not_called()
        self.assertIn("restart MinIO", stderr.getvalue())
        self.assertFalse(cfg.out_root.exists())


class BackfillConfigTests(unittest.TestCase):
    def build(self, tmp: str, **kw) -> benchmarks.BenchmarkConfig:
        env = {"RUNTIME_ROOT": os.path.join(tmp, "runtime"), "REPO_ROOT": "/mnt/repos/custom-root"}
        with mock.patch.dict("os.environ", env), \
                mock.patch("vykar_testbench.benchmarks.ensure_required_commands"), \
                redirect_stderr(io.StringIO()):
            return benchmarks.build_config(runs=1, **{"tool": None, **kw})

    def test_tool_run_backfills_from_the_benchmarks_dir_by_default(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = self.build(tmp, tool="vykar")
            argv = benchmarks.report_argv(cfg)
            self.assertEqual(argv[argv.index("--backfill-root") + 1],
                             str(Path(tmp, "runtime", "benchmarks").resolve()))
            self.assertEqual(argv[argv.index("--selected-tool") + 1], "vykar")
            self.assertNotIn("--backfill-root", benchmarks.report_argv(self.build(tmp)))
            self.assertNotIn("--backfill-root", benchmarks.report_argv(self.build(tmp, tool="vykar", backfill=False)))

    def test_backfill_from_pins_the_sources(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp, "overnight")
            src.mkdir()
            argv = benchmarks.report_argv(self.build(tmp, tool="vykar", backfill_from=[str(src)]))
            self.assertEqual([argv[i + 1] for i, a in enumerate(argv) if a == "--backfill-root"], [str(src.resolve())])
            with self.assertRaises(benchmarks.ConfigError):
                self.build(tmp, backfill_from=[str(src)])  # needs --tool
            with self.assertRaises(benchmarks.ConfigError):
                self.build(tmp, tool="vykar", backfill_from=[str(Path(tmp, "nope"))])


class ParserTests(unittest.TestCase):
    def test_new_flags(self) -> None:
        args = benchmarks.build_parser().parse_args(
            ["--runs", "3", "--backend", "s3", "--delay-ms", "10", "--rate", "1gbit", "--workload", "restore",
             "--corpus", "small"])
        self.assertEqual((args.backend, args.delay_ms, args.rate, args.workload, args.corpus),
                         ("s3", 10.0, "1gbit", "restore", "small"))
        self.assertEqual(benchmarks.build_parser().parse_args(["--runs", "1"]).corpus, "default")
        args = benchmarks.build_parser().parse_args(["--runs", "1", "--backend", "rest", "--rest-stash-existing"])
        self.assertEqual((args.backend, args.rest_stash_existing), ("rest", True))
        self.assertEqual(host.SOCKET_BUFFER_MIN, 4 * 2**20)


if __name__ == "__main__":
    unittest.main()

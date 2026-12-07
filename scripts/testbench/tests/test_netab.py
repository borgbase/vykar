import unittest

from vykar_testbench import netab
from vykar_testbench import sweep as sw


def _row(rnd: int, subject: str, wall: float, rss_mib: float, workload: str = "full", rc: int = 0, **kw) -> dict:
    return {"round": rnd, "subject": subject, "workload": workload, "rc": rc, "wall_s": wall, "user_s": 1.0,
            "sys_s": 0.5, "cpu_s": 1.5, "maxrss_kb": rss_mib * 1024, "peak_anon_kb": rss_mib * 512, **kw}


def net_summary(results: list[dict], subjects: list[str]) -> str:
    return sw.summarize(results, subjects, ["full", "incremental"], sw.NET_COLUMNS, sw.NET_DELTAS, sw.NET_NOTES)


class SummarizeTests(unittest.TestCase):
    def test_paired_deltas_against_first_variant(self) -> None:
        results = [
            _row(1, "base", 100.0, 800.0, mean_mibs=50.0),
            _row(1, "cand", 80.0, 880.0, mean_mibs=60.0),
            _row(2, "base", 120.0, 800.0, mean_mibs=40.0),
            _row(2, "cand", 132.0, 800.0, mean_mibs=40.0),
            _row(3, "base", 110.0, 800.0, mean_mibs=45.0),
            _row(3, "cand", 99.0, 840.0, mean_mibs=50.0),
            _row(4, "cand", 1.0, 1.0, rc=1),  # failed: excluded
        ]
        text = net_summary(results, ["base", "cand"])
        lines = text.splitlines()
        self.assertEqual(lines[0], "== full ==")
        base = next(line for line in lines if line.startswith("base")).split()
        cand = next(line for line in lines if line.startswith("cand")).split()
        self.assertEqual(base[1], "3")
        self.assertEqual(base[-3:], ["-", "-", "-"])
        self.assertEqual(cand[1], "3")
        self.assertEqual(cand[2], "99.00")  # median wall
        self.assertEqual(cand[6], "50.0")  # median bw_mean
        self.assertEqual(cand[-3:], ["-10.0", "2/3", "+5.0"])  # d_wall% (-20,+10,-10), faster, d_rss% (10,0,5)
        self.assertNotIn("== incremental ==", text)

    def test_missing_bandwidth_renders_dashes_and_incremental_table(self) -> None:
        results = [_row(1, "base", 10.0, 100.0), _row(1, "base", 2.0, 90.0, workload="incremental")]
        text = net_summary(results, ["base"])
        self.assertIn("== incremental ==", text)
        base = next(line for line in text.splitlines() if line.startswith("base")).split()
        self.assertEqual(base[6:11], ["-", "-", "-", "-", "-"])


class VariantTests(unittest.TestCase):
    def test_per_variant_limits(self) -> None:
        vs = netab.parse_net_variants(["base=/bin/a", "cand=/bin/b"], ["cand:K=V"], ["cand=8"], ["base=2"], 4, None)
        self.assertEqual([(v.name, v.connections, v.threads, v.env) for v in vs],
                         [("base", 4, 2, {}), ("cand", 8, None, {"K": "V"})])

    def test_rejects_bad_limit_specs(self) -> None:
        for conn in (["nope=2"], ["cand"], ["cand=x"], ["cand=0"]):
            with self.assertRaises(ValueError):
                netab.parse_net_variants(["cand=/bin/b"], [], conn, [], None, None)

    def test_variants_become_vykar_subjects_with_trace(self) -> None:
        vs = netab.parse_net_variants(["base=/bin/a", "cand=/bin/b"], [], ["cand=8"], [], None, 3)
        from vykar_testbench import memab
        subjects = memab.variant_subjects(vs, memab.cfg.load_defaults(), repo_label="net-ab", http_trace=True)
        self.assertEqual([(s.name, s.tool.binary, s.tool.connections, s.tool.threads) for s in subjects],
                         [("base", "/bin/a", None, 3), ("cand", "/bin/b", 8, 3)])
        self.assertTrue(all(s.tool.http_trace for s in subjects))
        self.assertEqual(subjects[0].tool.measure_env("/x/full.r1.base"), {"VYKAR_HTTP_TRACE": "/x/full.r1.base.http.tsv"})


class ParserTests(unittest.TestCase):
    def test_flags_are_kept(self) -> None:
        args = netab.build_parser().parse_args(
            ["--variant", "a=/x", "--backend", "sftp", "--delay-ms", "5", "--rate", "1gbit", "--incremental",
             "--rest-stash-existing", "--keep-netem", "--s3-bucket", "b-x", "--variant-conn", "a=2",
             "--corpus", "small"])
        self.assertEqual((args.backend, args.delay_ms, args.rate, args.incremental, args.s3_bucket, args.corpus),
                         ("sftp", 5.0, "1gbit", True, "b-x", "small"))
        defaults = netab.build_parser().parse_args([])
        self.assertEqual((defaults.corpus, defaults.workload), ("default", "full"))

    def test_workloads(self) -> None:
        self.assertEqual([w.name for w in netab.selected_workloads("full", False)], ["full"])
        self.assertEqual([w.name for w in netab.selected_workloads("full", True)], ["full", "incremental"])
        self.assertEqual([w.name for w in netab.selected_workloads("full,incremental", True)], ["full", "incremental"])
        self.assertEqual([w.name for w in netab.selected_workloads("unchanged", False)], ["unchanged"])
        with self.assertRaises(ValueError):
            netab.selected_workloads("nope", False)


if __name__ == "__main__":
    unittest.main()

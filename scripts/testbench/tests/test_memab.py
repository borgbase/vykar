import unittest

from vykar_testbench import host, memab
from vykar_testbench import sweep as sw


class ParseVariantsTests(unittest.TestCase):
    def test_parses_binaries_and_env(self) -> None:
        variants = memab.parse_variants(["base=/bin/a", "cand=/bin/b"], ["cand:KNOB=1"])
        self.assertEqual([v.name for v in variants], ["base", "cand"])
        self.assertEqual(variants[0].binary, "/bin/a")
        self.assertEqual(variants[0].env, {})
        self.assertEqual(variants[1].env, {"KNOB": "1"})

    def test_rejects_malformed_specs(self) -> None:
        for specs, env in ([["nobinary"], []], [["a=/x", "a=/y"], []], [["a=/x"], ["b:K=V"]], [["a=/x"], ["a:KV"]],
                           [[], []], [["a/b=/x"], []]):
            with self.assertRaises(ValueError):
                memab.parse_variants(specs, env)


class RoundOrderTests(unittest.TestCase):
    def test_every_variant_runs_first_equally_often(self) -> None:
        variants = ["a", "b", "c"]
        firsts = [sw.round_order(variants, r)[0] for r in range(6)]
        self.assertEqual(firsts, ["a", "b", "c", "a", "b", "c"])
        self.assertEqual(sorted(sw.round_order(variants, 4)), ["a", "b", "c"])


def _rec(workload: str, rnd: int, subject: str, rss_mib: float, wall: float, rc: int = 0) -> dict:
    return {"workload": workload, "round": rnd, "subject": subject, "maxrss_kb": rss_mib * 1024, "wall_s": wall,
            "cpu_s": 9.0, "peak_anon_kb": 0, "peak_file_kb": 0, "peak_shmem_kb": 0, "rc": rc}


class SummarizeTests(unittest.TestCase):
    def test_reports_paired_delta_against_first_variant(self) -> None:
        results = [
            _rec("full", 0, "base", 400, 10.0),
            _rec("full", 0, "cand", 300, 11.0),
            _rec("full", 1, "base", 500, 10.0),
            _rec("full", 1, "cand", 320, 10.0),
            # Failed runs are excluded from the statistics.
            _rec("full", 2, "cand", 9999, 1.0, rc=1),
        ]
        text = sw.summarize(results, ["base", "cand"], ["full", "incremental"], sw.MEM_COLUMNS,
                            sw.MEM_DELTAS, sw.MEM_NOTES)
        cand = next(line for line in text.splitlines() if line.startswith("cand"))
        fields = cand.split()
        self.assertEqual(fields[1], "2")  # n
        self.assertEqual(fields[2], "310.0")  # median rss
        self.assertEqual(fields[9], "-140.0")  # paired median delta
        self.assertEqual(fields[10], "2/2")  # rounds lower than baseline
        self.assertEqual(fields[11], "+5.0")  # d wall% (+10, 0)
        self.assertNotIn("incremental", text)


class WorkloadSelectionTests(unittest.TestCase):
    def test_both_means_full_and_incremental(self) -> None:
        self.assertEqual([w.name for w in memab.selected_workloads("both")], ["full", "incremental"])
        self.assertEqual([w.name for w in memab.selected_workloads("full")], ["full"])
        self.assertEqual([w.name for w in memab.selected_workloads("unchanged,incremental")],
                         ["unchanged", "incremental"])
        self.assertEqual([w.name for w in memab.selected_workloads("restore")], ["restore"])
        for bad in ("restore,full", "seeded-full", ""):
            with self.assertRaises(ValueError):
                memab.selected_workloads(bad)

    def test_parser(self) -> None:
        args = memab.build_parser().parse_args(["--variant", "a=/x", "--corpus", "small", "--workload", "unchanged"])
        self.assertEqual((args.corpus, args.workload), ("small", "unchanged"))
        self.assertEqual(memab.build_parser().parse_args([]).corpus, "default")


class TemplateReposTests(unittest.TestCase):
    """Templates are seeded with gen-0 live and record the generation each workload starts from."""

    def test_templates_and_generations(self) -> None:
        import os
        import tempfile
        from unittest import mock

        from vykar_testbench.workloads import FULL, INCREMENTAL, UNCHANGED, Dataset

        with tempfile.TemporaryDirectory() as tmp:
            switched = []
            dataset = Dataset(os.path.join(tmp, "live"), 2, switched.append)
            repos = memab.TemplateRepos(os.path.join(tmp, "work"), [FULL, INCREMENTAL, UNCHANGED], tmp, False)
            subject = mock.Mock()
            subject.name = "a"
            subject.tool.init.return_value = [mock.Mock()]
            sweep = mock.Mock(dataset=dataset, passphrase="pw", subjects=[subject])
            sweep.run_untimed.return_value = True
            with mock.patch("vykar_testbench.memab.host.copy_tree") as copy:
                repos.seed(sweep)
                self.assertEqual(switched, [0])
                self.assertEqual([os.path.basename(c.args[1]) for c in copy.call_args_list],
                                 ["template-full", "template-base"])
                chain = mock.Mock()
                for w, latest in ((FULL, None), (INCREMENTAL, 0), (UNCHANGED, 0)):
                    repos.prepare(sweep, chain, w)
                    self.assertEqual(chain.latest, latest)
                    self.assertEqual(chain.ctx.last_source, dataset.root)


class RestoreDestTests(unittest.TestCase):
    def test_rejects_overlap_with_protected_dirs(self) -> None:
        for dest in ("/data/corpus", "/data/corpus/sub", "/data", "/"):
            with self.assertRaises(ValueError):
                memab.check_restore_dest(dest, ["/data/corpus", "/mnt/repos/w"])
        memab.check_restore_dest("/data/corpus-dest", ["/data/corpus", "/mnt/repos/w"])


class SpaceShortfallTests(unittest.TestCase):
    def test_needs_on_one_filesystem_add_up(self) -> None:
        free = {"a": 100, "b": 100}
        dev = {"/x/1": "a", "/x/2": "a", "/y": "b"}
        kw = dict(margin=1.0, free=lambda p: free[dev[p]], device=lambda p: dev[p])
        self.assertEqual(host.space_shortfall({"/x/1": 60, "/y": 60}, **kw), "")
        msg = host.space_shortfall({"/x/1": 60, "/x/2": 60}, **kw)
        self.assertIn("/x/1, /x/2", msg)


if __name__ == "__main__":
    unittest.main()

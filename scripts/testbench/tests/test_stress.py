import unittest

from vykar_testbench import stress


class IterationPhaseTests(unittest.TestCase):
    def test_order_and_keep_one_snapshot_rule(self) -> None:
        names = [n for n, _ in stress.iteration_phases(1, backend="local", check_every=50, verify_data_every=0)]
        self.assertEqual(names, ["backup", "list", "restore", "delete", "compact", "prune"])
        phases = dict(stress.iteration_phases(1, backend="local", check_every=50, verify_data_every=0))
        # Format v6 compact refuses to sweep a repository to empty: delete the PREVIOUS snapshot.
        self.assertEqual(phases["delete"], {"action": "delete_snapshot", "snapshot": "previous"})
        self.assertEqual(phases["compact"]["threshold"], "0")
        self.assertTrue(phases["list"]["expect_latest"])
        self.assertEqual(phases["restore"]["action"], "verify")

    def test_periodic_checks(self) -> None:
        def names(i: int) -> list[str]:
            return [n for n, _ in stress.iteration_phases(i, backend="local", check_every=2, verify_data_every=3)]

        self.assertNotIn("check", names(1))
        self.assertIn("check", names(2))
        self.assertIn("check-data", names(3))
        self.assertEqual(names(6)[-2:], ["check", "check-data"])
        self.assertNotIn("check", [n for n, _ in stress.iteration_phases(2, backend="local", check_every=0,
                                                                         verify_data_every=0)])

    def test_rest_backup_connections(self) -> None:
        phases = dict(stress.iteration_phases(1, backend="rest", check_every=0, verify_data_every=0))
        self.assertEqual(phases["backup"]["args"], ["--connections", "6"])

    def test_iterations_cycle_through_the_generations(self) -> None:
        self.assertEqual([stress.iteration_gen(i, 4) for i in range(1, 10)], [0, 1, 2, 3, 0, 1, 2, 3, 0])
        self.assertEqual([stress.iteration_gen(i, 1) for i in range(1, 4)], [0, 0, 0])

    def test_skipped_delete_is_not_counted(self) -> None:
        self.assertIsNone(stress.counter_key("delete", {}, {"passed": True, "skipped": True}))
        self.assertEqual(stress.counter_key("delete", {}, {"passed": True}), "deletes")
        self.assertEqual(stress.counter_key("check-data", {}, {"passed": True}), "verify_checks")


if __name__ == "__main__":
    unittest.main()

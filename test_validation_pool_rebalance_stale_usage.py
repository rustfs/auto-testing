"""Offline checks of the two-pool stale usage fixture and its movement assertions."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts.validation_pool import rebalance_stale_usage as probe


class RebalanceStaleUsageTests(unittest.TestCase):
    def test_snapshot_requires_complete_nonzero_destination_and_known_source(self):
        info = {"info": {"pools": {
            "0": {"0": {"objectsCount": 0, "usage": 0}},
            "1": {"0": {"objectsCount": 2, "usage": 2 * probe.OBJECT_SIZE}},
        }}}
        self.assertIsNotNone(probe.snapshot(info, (0, 2)))
        self.assertIsNone(probe.snapshot(info, (1, 2)))
        info["info"]["pools"]["0"]["0"]["usageError"] = "usage unavailable"
        self.assertIsNone(probe.snapshot(info, (0, 2)))
        del info["info"]["pools"]["0"]
        self.assertIsNone(probe.snapshot(info, (0, 2)))

    def test_placement_requires_exactly_one_complete_owner(self):
        with TemporaryDirectory() as tmp:
            drives = [Path(tmp) / str(i) for i in range(8)]
            for i, drive in enumerate(drives):
                obj = drive / "data" / probe.BUCKET / "key"
                obj.mkdir(parents=True)
                (obj / "xl.meta").touch()
                if i == 3:
                    self.assertEqual(probe.placement(drives, "key"), 0)
                else:
                    with self.assertRaisesRegex(AssertionError, "four-drive owner"):
                        probe.placement(drives, "key")

    def movement(self, source, moved):
        delta = moved if source == 0 else -moved
        return {
            "sources": [source],
            "movedFrom": [moved, 0] if source == 0 else [0, moved],
            "progressBytes": moved * probe.EC_SIZE,
            "usedBefore": [24 * probe.EC_SIZE, 12 * probe.EC_SIZE],
            "usedAfter": [(24 - delta) * probe.EC_SIZE, (12 + delta) * probe.EC_SIZE],
        }

    def test_rejects_no_op_with_equal_stale_counts(self):
        report = self.movement(0, 0)
        report["sources"] = []
        with self.assertRaisesRegex(AssertionError, "no participants"):
            probe.verify_movement(report)

    def test_deletes_fixture_only_removes_destination_objects(self):
        from unittest.mock import Mock

        cluster = Mock()
        inventory = {f"obj-{pool}-{index}": pool
                     for pool, count in enumerate(probe.SCENARIOS["deletes"]) for index in range(count)}
        probe.Cluster.populate(cluster, inventory, probe.FINAL_COUNTS)
        self.assertEqual([list(inventory.values()).count(i) for i in (0, 1)], [24, 12])
        self.assertEqual(cluster.request.call_count, 14)
        for method, path in (call.args for call in cluster.request.call_args_list):
            self.assertEqual(method, "DELETE")
            self.assertTrue(path.startswith(f"/{probe.BUCKET}/obj-1-"))

    def test_rejects_completed_in_wrong_direction(self):
        with self.assertRaisesRegex(AssertionError, "Wrong source"):
            probe.verify_movement(self.movement(1, 1))

    def test_rejects_overshoot_even_when_spread_improved(self):
        with self.assertRaisesRegex(AssertionError, "bytes moved"):
            probe.verify_movement(self.movement(0, 11))

    def test_accepts_equilibrium_and_single_object_rounding(self):
        for count in (6, 7):
            probe.verify_movement(self.movement(0, count))

    def test_requires_independent_physical_evidence(self):
        report = self.movement(0, 6)
        report["usedAfter"] = report["usedBefore"]
        with self.assertRaisesRegex(AssertionError, "Final drive usage"):
            probe.verify_movement(report)
        report = self.movement(0, 6)
        report["movedFrom"] = [1, 0]
        with self.assertRaisesRegex(AssertionError, "counters"):
            probe.verify_movement(report)


if __name__ == "__main__":
    unittest.main()

"""Replay Admin publication boundaries for rustfs/rustfs#10810 without a server."""

from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts.validation_scanner_usage import hot_bucket as probe
from scripts.validation_scanner_usage.client import ProbeError


COUNT, SIZE = 2048, 7
TARGET = ["--endpoint", "http://example.invalid:9000", "--results", "unused"]


def measured(count, cycle):
    return {"objects_count": count, "size": count * SIZE, "usage_value_state": "certified",
            "usage_certification": {"epoch": 5, "cycle": cycle,
                                    "certified_at": {"secs_since_epoch": cycle, "nanos_since_epoch": 0}}}


def live(cycle, count=None):
    if count is None:
        count = COUNT + cycle - 1
    completed = cycle * 1000 + 123
    observation = {"objects": count, "size": count * SIZE,
                   "completed_at": {"secs_since_epoch": cycle, "nanos_since_epoch": 123456789}}
    snapshot = {"snapshot_view": True, "scanner_epoch": 5, "scanner_cycle": cycle,
                "usage_snapshot_complete": True, "usage_snapshot_partial": False,
                "usage_snapshot_converged": False, "usage_snapshot_pending_buckets": ["hot"],
                "unmeasured_buckets": ["hot"], "observed_buckets": {"hot": observation},
                "buckets_usage": {"cold": measured(1, cycle)}, "objects_total_count": 1, "objects_total_size": SIZE}
    row = {"name": "hot", "initial_scan": True,
           "observed_usage": {"objects": count, "size": count * SIZE, "completed_at": completed},
           "scan_progress": {"stage": "scanning", "partial": True, "objects": 2, "updated_at": completed + 100}}
    return snapshot, row


def quiet():
    final = COUNT + 2
    snapshot = {"snapshot_view": True, "scanner_epoch": 5, "scanner_cycle": 3,
                "usage_snapshot_complete": True, "usage_snapshot_partial": False, "usage_snapshot_converged": True,
                "usage_snapshot_pending_buckets": [], "unmeasured_buckets": [],
                "objects_total_count": final + 1, "objects_total_size": (final + 1) * SIZE,
                "buckets_usage": {"hot": measured(final, 3), "cold": measured(1, 3)}}
    row = {"name": "hot", "initial_scan": False, "usage_value_state": "certified",
           "objects": final, "size": final * SIZE}
    return snapshot, row


class Store:
    hot, cold = "hot", "cold"
    appended = 0
    stopped = False

    def append(self, index, size):
        if (index, size) != (self.appended, SIZE):
            raise AssertionError("Expected a new key of the configured size")
        self.appended += 1

    def verify(self, count, appended, size):
        if (count, appended, size) != (COUNT, self.appended, SIZE):
            raise AssertionError("Inventory must include every acknowledged append")
        self.stopped = True
        return {"hot": {"count": count + appended, "size": (count + appended) * size},
                "cold": {"count": 1, "size": size}}


class Clock:
    now = 0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class HotBucketTests(unittest.TestCase):
    def setUp(self):
        self.options = probe.parse_args(["smoke", *TARGET, "--size", str(SIZE), "--live-timeout", "2",
                                         "--quiet-timeout", "1", "--write-interval", "1",
                                         "--poll-interval", "1", "--require-reset"])
        self.report = {}

    def exercise(self, first, second, settled=None):
        # One publication per virtual second, with the same snapshot on both
        # sides of each AccountInfo read. The third publication follows stop.
        clock, store = Clock(), Store()

        def read(path):
            snapshot, row = settled if store.stopped else (first, second)[int(clock.now)]
            if path == probe.USAGE:
                return snapshot
            self.assertEqual(path, probe.ACCOUNT)
            return {"buckets": [row]}

        with patch.object(probe, "time", clock), patch.object(probe, "Client", return_value=SimpleNamespace(admin=read)):
            probe.exercise(self.options, store, self.options.endpoint, self.report)

    def test_completed_observation_survives_smaller_progress_then_settles(self):
        self.exercise(live(1), live(2), quiet())
        self.assertEqual(self.report["distinct_cycles"], 2)
        self.assertEqual(self.report["acknowledged_appends"], 2)
        self.assertEqual(self.report["smaller_live_progress"]["progress"], 2)
        self.assertEqual(self.report["inventory"]["hot"]["count"], COUNT + 2)
        self.assertEqual(self.report["quiet_certificate"]["cycle"], 3)
        self.assertIsNone(self.report["first_mismatch"])

    def test_old_account_route_fails_even_after_exact_quiet_reconciliation(self):
        first, second = live(1), live(2)
        for _, row in (first, second):
            del row["observed_usage"]
        with self.assertRaisesRegex(ProbeError, "AccountInfo lost") as failure:
            self.exercise(first, second, quiet())
        self.assertEqual(failure.exception.verdict, "FAIL")
        self.assertEqual(self.report["first_mismatch"]["observed"]["objects"], COUNT)
        self.assertEqual(self.report["distinct_cycles"], 2)
        self.assertEqual(self.report["quiet_certificate"]["cycle"], 3)

    def test_completed_observation_must_not_disappear_or_regress(self):
        for case in ("missing", "time", "count"):
            with self.subTest(case=case):
                first = live(1)
                second, row = live(2)
                if case == "missing":
                    second["observed_buckets"].clear()
                elif case == "time":
                    second["observed_buckets"]["hot"]["completed_at"]["secs_since_epoch"] = 0
                    row["observed_usage"]["completed_at"] = 123
                else:
                    # Both counts fit the inventory independently. An append-only
                    # workload still cannot lose a key between complete sweeps.
                    first = live(1, COUNT + 1)
                    second, row = live(2, COUNT)
                with self.assertRaisesRegex(ProbeError, "disappeared|regressed"):
                    self.exercise(first, (second, row))
                self.assertEqual(self.report["distinct_cycles"], 1)

    def test_duplicate_cycle_or_no_intervening_write_cannot_pass(self):
        for case in ("same cycle", "no write", "same observation", "no reset", "cold pending", "partial"):
            with self.subTest(case=case):
                first, second = live(1), live(2)
                self.options.write_interval = 3 if case == "no write" else 1
                if case == "same cycle":
                    second[0]["scanner_cycle"] = 1
                if case == "same observation":
                    second[0]["observed_buckets"] = first[0]["observed_buckets"]
                    second[1]["observed_usage"] = first[1]["observed_usage"]
                if case == "no reset":
                    for _, row in (first, second):
                        del row["scan_progress"]
                if case == "cold pending":
                    second[0]["usage_snapshot_pending_buckets"].append("cold")
                if case == "partial":
                    second[0].update(usage_snapshot_complete=False, usage_snapshot_partial=True)
                with self.assertRaisesRegex(ProbeError, "Missing two distinct"):
                    self.exercise(first, second)
                self.assertEqual(self.report["distinct_cycles"], 2 if case == "no reset" else 1)

    def test_quiet_verification_rejects_stale_hot_or_cold_inventory_and_account(self):
        for bucket in ("hot", "cold", "account"):
            with self.subTest(bucket=bucket):
                snapshot, row = quiet()
                if bucket == "account":
                    row["objects"] -= 1
                else:
                    snapshot["buckets_usage"][bucket]["size"] -= 1
                with self.assertRaisesRegex(ProbeError, "settle exactly|post-write certificate"):
                    self.exercise(live(1), live(2), (snapshot, row))

    def test_torn_reads_are_discarded_even_if_only_the_observed_sidecar_changes(self):
        before, row = live(1)
        for field in ("scanner_cycle", "observed_buckets", "buckets_usage"):
            with self.subTest(field=field):
                after = dict(before)
                after[field] = quiet()[0][field] if field == "buckets_usage" else live(2)[0][field]
                replies = iter([before, {"buckets": [row]}, after])
                self.assertEqual(probe.sample(SimpleNamespace(admin=lambda _: next(replies)), "hot"), (None, None))

    def test_unmeasured_observations_never_promote_counters_or_change_totals(self):
        for field in ("objects_total_count", "objects_total_size", "objects", "size", "unmeasured_buckets"):
            with self.subTest(field=field):
                snapshot, row = live(1)
                if field in ("objects", "size"):
                    row[field] = row["observed_usage"][field]
                elif field == "unmeasured_buckets":
                    snapshot[field] = []
                else:
                    snapshot[field] += COUNT if field == "objects_total_count" else COUNT * SIZE
                with self.assertRaises(ProbeError) as failure:
                    probe.LiveChecks(Store(), COUNT, SIZE).observe(snapshot, row)
                self.assertEqual(failure.exception.verdict, "FAIL")

    def test_soak_million_uses_sustained_low_rate_and_full_sweep_deadlines(self):
        options = probe.parse_args(["soak-million", *TARGET])
        self.assertEqual(options.count, 1_000_000)
        self.assertEqual(options.write_interval, 20)
        self.assertGreaterEqual(options.live_timeout, 2 * 21600)
        self.assertGreaterEqual(options.quiet_timeout, 21600)
        self.assertLess(options.poll_interval, options.write_interval)


if __name__ == "__main__":
    unittest.main()

"""Regression tests for rustfs/rustfs#10949 MRF startup checkpoint retry."""

import unittest

from scripts.validation_heal import mrf_startup_retry as suite


class MrfStartupCheckpointRetry10949Tests(unittest.TestCase):
    def sample_fixture(self):
        events = [
            {
                "target": "rustfs::heal::mrf",
                "level": "WARN",
                "message": "MRF committed replay checkpoint could not be inspected",
                "error": "MRF checkpoint storage is unavailable: disk read timeout",
            },
            {
                "target": "rustfs::heal::mrf",
                "level": "INFO",
                "message": "MRF committed replay checkpoint recovered after startup retry",
                "attempts": 2,
                "replayed": 1,
            },
        ]
        summaries = [
            {"pid": 4242, "checkpointReadable": False, "checkpointSequence": None},
            {"pid": 4242, "checkpointReadable": True, "checkpointSequence": 8},
        ]
        admissions = [
            {"duringFault": True, "accepted": False, "error": "Persistence"},
            {"duringFault": False, "accepted": True, "error": None},
        ]
        prior = [
            {
                "bucket": "rv-heal-0123456789abcdef",
                "key": "objects/prior.bin",
                "versionId": "018f0000-0000-7000-8000-000000000001",
                "bucketIncarnationId": "11111111-2222-4333-8444-555555555555",
            }
        ]
        after = prior + [
            {
                "bucket": "rv-heal-0123456789abcdef",
                "key": "objects/post-recovery.bin",
                "versionId": "018f0000-0000-7000-8000-000000000002",
                "bucketIncarnationId": "11111111-2222-4333-8444-555555555555",
            }
        ]
        return events, summaries, admissions, prior, after

    def test_transient_startup_checkpoint_failure_recovers_in_place_without_restart(self):
        events, summaries, admissions, prior, after = self.sample_fixture()
        verdict = suite.verify_transient_startup_checkpoint_recovery(
            events, summaries, admissions, prior, after
        )
        self.assertTrue(verdict["recoveredWithoutRestart"])
        self.assertEqual(verdict["sameProcessPid"], 4242)
        self.assertEqual(verdict["priorObligationsRetained"], 1)
        self.assertEqual(verdict["totalObligationsAfterRecovery"], 2)

    def test_rejects_10949_wedged_latch_pid_restart_lost_legacy_obligation_and_corrupt_recovery(self):
        for case in (
            "wedged-unreadable-10949",
            "post-recovery-admission-still-disabled",
            "pid-restarted",
            "swallowed-legacy-error-no-fail-closed",
            "lost-prior-obligation",
            "false-ack-during-fault",
            "corrupt-crc-claimed-recovery",
            "missing-recovery-log",
        ):
            with self.subTest(case=case):
                events, summaries, admissions, prior, after = self.sample_fixture()
                if case == "wedged-unreadable-10949":
                    summaries[-1]["checkpointReadable"] = False
                elif case == "post-recovery-admission-still-disabled":
                    admissions[-1]["accepted"] = False
                elif case == "pid-restarted":
                    summaries[-1]["pid"] = 9999
                elif case == "swallowed-legacy-error-no-fail-closed":
                    summaries[0]["checkpointReadable"] = True
                elif case == "lost-prior-obligation":
                    after = after[1:]
                elif case == "false-ack-during-fault":
                    admissions[0]["accepted"] = True
                elif case == "corrupt-crc-claimed-recovery":
                    events[0]["error"] = "corrupt MRF checkpoint"
                elif case == "missing-recovery-log":
                    events = events[:1]
                with self.assertRaises(ValueError):
                    suite.verify_transient_startup_checkpoint_recovery(
                        events, summaries, admissions, prior, after
                    )


if __name__ == "__main__":
    unittest.main()

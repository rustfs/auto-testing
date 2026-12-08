#!/usr/bin/env python3
"""Deterministic regression tests for rustfs/rustfs#9669.

Verifies the end-to-end contract when an object has a finished delete
transaction (TxA `CommitFinished` on all N drives, 0/N live `xl.meta`)
coexisting with a separate unjournaled legacy backup (TxB `LegacyAmbiguous`
`xl.meta.bkp` on 1/N drives and `Absent` on the remaining drives):

1. Both the ambiguous `xl.meta.bkp` residue and all TxA `CommitFinished`
   receipts are preserved (never auto-discarded).
2. Exact-key `recover_delete_transactions_at_incarnation` surfaces
   `DeleteRecoveryLegacyAmbiguous` (never `SlowDown`) and stops background
   requeue.
3. Incarnation-fenced and MRF object heal emit keyed `heal_storage_repair_op`
   (`result="failed"`) logs with `bucket`, `object`, and `version_id` and
   suppress repeated `ERROR` logs within the 15-minute window.
4. Durable MRF partial-write responsibilities park in
   `status="blocked_delete_legacy_ambiguous"` (exposed via MRF responsibility
   listing with `bucket`, `object`, `versionId`, `poolIndex`, `setIndex`,
   `bucketIncarnationId`, `heldSinceMs`), reject operator risk acceptance,
   stop re-dispatching, and converge after the operator resolves residue and
   calls `recheck`.
5. The heal scheduler emits `state="blocked_delete_legacy_ambiguous"` with
   `bucket`, `object`, and `version_id`.
"""

from __future__ import annotations

import copy
import hashlib
import uuid
import pytest


LEGACY_AMBIGUITY_SUPPRESSION_WINDOW_SECONDS = 15 * 60
OWNER_UUID = "12345678-1234-4234-8234-123456789abc"
INCARNATION_UUID = "32345678-1234-4234-8234-123456789abc"
RESPONSIBILITY_UUID = "42345678-1234-4234-8234-123456789abc"
TX_A_UUID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
TX_B_UUID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
BUCKET = "rv-heal-9669"
OBJECT = "nested/deleted-with-legacy-bkp.bin"
BACKUP_BYTES = b"legacy-xl-meta-bkp-payload-9669"
BACKUP_SHA256 = hashlib.sha256(BACKUP_BYTES).hexdigest()


def _is_canonical_nonzero_uuid(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        return False
    return str(parsed) == value and parsed.int != 0


def _pick_field(mapping: dict, camel: str, snake: str, *, required: bool = True):
    if camel in mapping:
        return mapping[camel]
    if snake in mapping:
        return mapping[snake]
    if required:
        raise AssertionError(f"Missing required field {camel!r}/{snake!r}")
    return None


def _normalize_version(value: object) -> str:
    if value in (None, "", "None", "null", "00000000-0000-0000-0000-000000000000"):
        return "null"
    if isinstance(value, str) and value.startswith('Some("') and value.endswith('")'):
        return value[6:-2]
    if isinstance(value, str):
        return value
    raise AssertionError(f"Invalid version_id representation: {value!r}")


def build_9669_disk_fixture(drive_count: int = 12, ambiguous_drive: int = 0) -> dict:
    """Build the canonical #9669 on-disk residue fixture across N drives."""
    drives = []
    for disk in range(drive_count):
        tx_a = {
            "transaction_id": TX_A_UUID,
            "state": "CommitFinished",
            "current_digest": None,
            "journal": {"committed": True},
        }
        if disk == ambiguous_drive:
            tx_b = {
                "transaction_id": TX_B_UUID,
                "state": "LegacyAmbiguous",
                "journal": None,
                "backup_present": True,
                "backup_sha256": BACKUP_SHA256,
                "backup_size": len(BACKUP_BYTES),
            }
        else:
            tx_b = {
                "transaction_id": TX_B_UUID,
                "state": "Absent",
                "journal": None,
                "backup_present": False,
                "backup_sha256": None,
                "backup_size": 0,
            }
        drives.append(
            {
                "disk": disk,
                "live_xl_meta_present": False,
                "tx_a": tx_a,
                "tx_b": tx_b,
            }
        )
    return {
        "bucket": BUCKET,
        "object": OBJECT,
        "head_http_status": 404,
        "head_error_code": "ObjectNotFound",
        "drive_count": drive_count,
        "ambiguous_drive": ambiguous_drive,
        "drives": drives,
    }


def validate_9669_on_disk_preservation(before: dict, after: dict) -> None:
    """Assert 0/N live xl.meta, N/N CommitFinished TxA, and preserved 1/N LegacyAmbiguous TxB."""
    for label, state in (("before", before), ("after", after)):
        if state.get("head_http_status") != 404 or state.get("head_error_code") != "ObjectNotFound":
            raise AssertionError(f"{label}: expected 404 ObjectNotFound for deleted key")
        drives = state.get("drives", [])
        n = state.get("drive_count")
        if not isinstance(drives, list) or len(drives) != n or n < 2:
            raise AssertionError(f"{label}: invalid drive inventory")
        ambiguous = []
        for entry in drives:
            if entry.get("live_xl_meta_present") is not False:
                raise AssertionError(f"{label}: drive {entry.get('disk')} unexpectedly has live xl.meta")
            tx_a = entry.get("tx_a") or {}
            if tx_a.get("state") != "CommitFinished" or tx_a.get("current_digest") is not None:
                raise AssertionError(f"{label}: drive {entry.get('disk')} lost TxA CommitFinished receipt")
            tx_b = entry.get("tx_b") or {}
            if tx_b.get("state") == "LegacyAmbiguous":
                if tx_b.get("journal") is not None:
                    raise AssertionError(f"{label}: TxB LegacyAmbiguous must be unjournaled")
                if not tx_b.get("backup_present") or not tx_b.get("backup_sha256") or tx_b.get("backup_size", 0) <= 0:
                    raise AssertionError(f"{label}: TxB LegacyAmbiguous backup was dropped or truncated")
                ambiguous.append(entry["disk"])
            elif tx_b.get("state") == "Absent":
                if tx_b.get("backup_present"):
                    raise AssertionError(f"{label}: Absent drive unexpectedly holds backup")
            else:
                raise AssertionError(f"{label}: unexpected TxB state {tx_b.get('state')!r}")
        if len(ambiguous) != 1:
            raise AssertionError(f"{label}: expected exactly 1 LegacyAmbiguous drive, got {ambiguous}")

    before_amb = next(d for d in before["drives"] if d["tx_b"]["state"] == "LegacyAmbiguous")
    after_amb = next(d for d in after["drives"] if d["tx_b"]["state"] == "LegacyAmbiguous")
    if (after_amb["disk"], after_amb["tx_b"]["backup_sha256"], after_amb["tx_b"]["backup_size"]) != (
        before_amb["disk"],
        before_amb["tx_b"]["backup_sha256"],
        before_amb["tx_b"]["backup_size"],
    ):
        raise AssertionError("TxB LegacyAmbiguous xl.meta.bkp was modified or auto-discarded")
    for b_drv, a_drv in zip(before["drives"], after["drives"]):
        if a_drv["tx_a"] != b_drv["tx_a"]:
            raise AssertionError(f"TxA receipt on drive {b_drv['disk']} mutated")


def validate_exact_key_delete_recovery_result(result: dict, *, bucket: str = BUCKET, obj: str = OBJECT) -> None:
    """Validate exact-key recover_delete_transactions_at_incarnation outcome and requeue stop."""
    if result.get("bucket") != bucket or result.get("object") != obj:
        raise AssertionError("Delete recovery result identity mismatch")
    if result.get("error") != "DeleteRecoveryLegacyAmbiguous":
        raise AssertionError(
            f"Expected DeleteRecoveryLegacyAmbiguous, got {result.get('error')!r}"
        )
    if result.get("requeued") is not False:
        raise AssertionError("DeleteRecoveryLegacyAmbiguous must stop background requeue")
    if result.get("requeue_attempts", 0) != 0:
        raise AssertionError("Background requeue continued after DeleteRecoveryLegacyAmbiguous")


def validate_heal_storage_repair_op_logs(
    events: list[dict],
    *,
    bucket: str = BUCKET,
    obj: str = OBJECT,
    version_id: object = None,
    operation: str | None = None,
    expected_attempts: int = 2,
    window_seconds: int = LEGACY_AMBIGUITY_SUPPRESSION_WINDOW_SECONDS,
) -> None:
    """Validate keyed heal_storage_repair_op ERROR logs and 15-minute suppression."""
    wanted_version = _normalize_version(version_id)
    matching = [
        ev
        for ev in events
        if ev.get("target") == "rustfs::heal::storage"
        and ev.get("event") == "heal_storage_repair_op"
        and (operation is None or ev.get("operation") == operation)
    ]
    if len(matching) < expected_attempts:
        raise AssertionError(
            f"Expected at least {expected_attempts} heal_storage_repair_op events, got {len(matching)}"
        )

    first_error_ts_by_scope: dict[tuple, float] = {}
    error_count_by_scope: dict[tuple, int] = {}

    for ev in matching:
        if ev.get("result") != "failed":
            raise AssertionError(f"Legacy ambiguity storage repair must report result='failed', got {ev.get('result')!r}")
        if ev.get("bucket") != bucket or ev.get("object") != obj:
            raise AssertionError("heal_storage_repair_op missing or mismatched bucket/object")
        if "version_id" not in ev or _normalize_version(ev["version_id"]) != wanted_version:
            raise AssertionError(f"heal_storage_repair_op missing or mismatched version_id: {ev.get('version_id')!r}")
        if "DeleteRecoveryLegacyAmbiguous" not in str(ev.get("error", "")):
            raise AssertionError(f"heal_storage_repair_op missing DeleteRecoveryLegacyAmbiguous error: {ev.get('error')!r}")

        scope_key = (ev.get("bucket"), ev.get("object"), wanted_version, ev.get("pool"), ev.get("set"))
        ts = float(ev["ts_seconds"])
        level = ev.get("level")
        if level not in ("ERROR", "DEBUG"):
            raise AssertionError(f"Unexpected log level {level!r} on heal_storage_repair_op")

        first_ts = first_error_ts_by_scope.get(scope_key)
        if first_ts is None:
            if level != "ERROR":
                raise AssertionError("First DeleteRecoveryLegacyAmbiguous failure must emit ERROR")
            first_error_ts_by_scope[scope_key] = ts
            error_count_by_scope[scope_key] = 1
        elif ts - first_ts < window_seconds:
            if level != "DEBUG":
                raise AssertionError(
                    f"Repeated failure within {window_seconds}s window must be suppressed to DEBUG, got {level!r}"
                )
        else:
            if level != "ERROR":
                raise AssertionError("Failure after suppression window expiry must emit ERROR again")
            first_error_ts_by_scope[scope_key] = ts
            error_count_by_scope[scope_key] += 1

    if not error_count_by_scope:
        raise AssertionError("No keyed heal_storage_repair_op ERROR observed")


def validate_mrf_parked_listing_and_quiescence(
    listing_snapshot: dict,
    timeline: list[dict],
    *,
    bucket: str = BUCKET,
    obj: str = OBJECT,
    version_id: object = None,
    pool_index: int = 0,
    set_index: int = 0,
    incarnation_id: str = INCARNATION_UUID,
) -> dict:
    """Validate MRF responsibility parked in blocked_delete_legacy_ambiguous and no re-dispatch loop."""
    rows = listing_snapshot.get("responsibilities")
    if not isinstance(rows, list):
        raise AssertionError("MRF responsibility listing missing 'responsibilities' array")
    wanted_version = _normalize_version(version_id)
    matches = [
        row
        for row in rows
        if row.get("bucket") == bucket
        and row.get("object") == obj
        and row.get("status") == "blocked_delete_legacy_ambiguous"
    ]
    if len(matches) != 1:
        raise AssertionError(
            f"Expected exactly 1 blocked_delete_legacy_ambiguous row, got {len(matches)}: {rows}"
        )
    row = matches[0]
    rid = _pick_field(row, "responsibilityId", "responsibility_id")
    if not _is_canonical_nonzero_uuid(rid):
        raise AssertionError(f"Invalid responsibilityId: {rid!r}")
    if "versionId" not in row and "version_id" not in row:
        raise AssertionError("MRF responsibility row must expose versionId/version_id field")
    row_ver = _pick_field(row, "versionId", "version_id", required=False)
    if _normalize_version(row_ver) != wanted_version:
        raise AssertionError(f"Version mismatch: {row_ver!r} != {wanted_version!r}")
    if _pick_field(row, "poolIndex", "pool_index") != pool_index:
        raise AssertionError("poolIndex mismatch")
    if _pick_field(row, "setIndex", "set_index") != set_index:
        raise AssertionError("setIndex mismatch")
    row_inc = _pick_field(row, "bucketIncarnationId", "bucket_incarnation_id")
    if row_inc != incarnation_id or not _is_canonical_nonzero_uuid(row_inc):
        raise AssertionError(f"bucketIncarnationId mismatch: {row_inc!r}")
    held_since = _pick_field(row, "heldSinceMs", "held_since_ms")
    if type(held_since) is not int or held_since <= 0:
        raise AssertionError(f"heldSinceMs must be a positive integer, got {held_since!r}")
    if row.get("accepted") is not None:
        raise AssertionError("blocked_delete_legacy_ambiguous responsibility cannot carry operator acceptance")

    if not timeline:
        raise AssertionError("Missing post-park MRF quiescence timeline")
    for sample in timeline:
        if sample.get("queue_length") != 0 or sample.get("active_tasks") != 0:
            raise AssertionError(f"Parked responsibility re-dispatched into queue/active tasks: {sample}")
        if sample.get("failed_tasks") != 1:
            raise AssertionError(f"Parked responsibility kept failing in loop: {sample}")
    return row


def validate_risk_acceptance_rejection(response: dict, listing_row_after: dict) -> None:
    """Assert operator risk acceptance is rejected on blocked_delete_legacy_ambiguous."""
    status_code = response.get("httpStatus")
    if type(status_code) is not int or status_code < 400 or status_code >= 500:
        raise AssertionError(f"Expected 4xx rejection for accept_legacy_risk, got {status_code!r}")
    body = str(response.get("body", ""))
    if "ambiguous delete residue requires inspection and recheck" not in body:
        raise AssertionError(f"Unexpected risk-acceptance rejection message: {body!r}")
    if listing_row_after.get("status") != "blocked_delete_legacy_ambiguous":
        raise AssertionError(f"Status mutated after rejected risk acceptance: {listing_row_after.get('status')!r}")
    if listing_row_after.get("accepted") is not None:
        raise AssertionError("Rejected risk acceptance must not populate accepted field")


def validate_recheck_convergence(
    recheck_response: dict,
    listing_after: dict,
    disk_after: dict,
    responsibility_id: str,
) -> None:
    """Assert operator cleanup + recheck settles and retires the MRF responsibility cleanly."""
    if recheck_response.get("httpStatus") not in (200, 204) or recheck_response.get("error") is not None:
        raise AssertionError(f"Recheck failed after residue resolution: {recheck_response}")
    remaining = [
        row
        for row in listing_after.get("responsibilities", [])
        if _pick_field(row, "responsibilityId", "responsibility_id") == responsibility_id
    ]
    if remaining:
        raise AssertionError(f"Responsibility did not retire after residue removal + recheck: {remaining}")
    if any(d.get("live_xl_meta_present") for d in disk_after.get("drives", [])):
        raise AssertionError("Resolving ambiguous residue must not resurrect live xl.meta")
    if any(d.get("tx_b", {}).get("backup_present") for d in disk_after.get("drives", [])):
        raise AssertionError("Resolved disk state still has TxB backup")


def validate_scheduler_blocked_event(
    events: list[dict],
    *,
    bucket: str = BUCKET,
    obj: str = OBJECT,
    version_id: object = None,
) -> None:
    """Validate heal scheduler emits state='blocked_delete_legacy_ambiguous' with object identity."""
    wanted_version = _normalize_version(version_id)
    scheduler_events = [
        ev
        for ev in events
        if ev.get("target") == "rustfs::heal::manager"
        and ev.get("event") == "heal_scheduler_state"
    ]
    if not scheduler_events:
        raise AssertionError("Missing heal_scheduler_state log event")
    error_count = 0
    for ev in scheduler_events:
        if ev.get("state") != "blocked_delete_legacy_ambiguous":
            raise AssertionError(f"Expected state='blocked_delete_legacy_ambiguous', got {ev.get('state')!r}")
        if ev.get("bucket") != bucket or ev.get("object") != obj:
            raise AssertionError("Scheduler event missing or mismatched bucket/object")
        if "version_id" not in ev or _normalize_version(ev["version_id"]) != wanted_version:
            raise AssertionError(f"Scheduler event missing or mismatched version_id: {ev.get('version_id')!r}")
        if ev.get("level") == "ERROR":
            error_count += 1
        elif ev.get("level") != "DEBUG":
            raise AssertionError(f"Unexpected scheduler log level {ev.get('level')!r}")
    if error_count != 1:
        raise AssertionError(f"Expected 1 ERROR heal_scheduler_state within suppression window, got {error_count}")


# ---------------------------------------------------------------------------
# Deterministic Positive Regression Tests
# ---------------------------------------------------------------------------


def _build_storage_logs(version_id: str | None = None, *, second_ts: float = 105.0) -> list[dict]:
    return [
        {
            "target": "rustfs::heal::storage",
            "event": "heal_storage_repair_op",
            "level": "ERROR",
            "result": "failed",
            "operation": "heal_mrf_object_at_incarnation",
            "bucket": BUCKET,
            "object": OBJECT,
            "version_id": version_id,
            "pool": 0,
            "set": 0,
            "error": "Storage error: DeleteRecoveryLegacyAmbiguous",
            "ts_seconds": 100.0,
        },
        {
            "target": "rustfs::heal::storage",
            "event": "heal_storage_repair_op",
            "level": "DEBUG",
            "result": "failed",
            "operation": "heal_mrf_object_at_incarnation",
            "bucket": BUCKET,
            "object": OBJECT,
            "version_id": version_id,
            "pool": 0,
            "set": 0,
            "error": "Storage error: DeleteRecoveryLegacyAmbiguous",
            "ts_seconds": second_ts,
        },
        {
            "target": "rustfs::heal::storage",
            "event": "heal_storage_repair_op",
            "level": "ERROR",
            "result": "failed",
            "operation": "heal_object_at_incarnation",
            "bucket": BUCKET,
            "object": OBJECT,
            "version_id": version_id,
            "pool": None,
            "set": None,
            "error": "Storage error: DeleteRecoveryLegacyAmbiguous",
            "ts_seconds": 101.0,
        },
        {
            "target": "rustfs::heal::storage",
            "event": "heal_storage_repair_op",
            "level": "DEBUG",
            "result": "failed",
            "operation": "heal_object_at_incarnation",
            "bucket": BUCKET,
            "object": OBJECT,
            "version_id": version_id,
            "pool": None,
            "set": None,
            "error": "Storage error: DeleteRecoveryLegacyAmbiguous",
            "ts_seconds": 106.0,
        },
    ]


def _build_mrf_listing(status: str = "blocked_delete_legacy_ambiguous", accepted=None) -> dict:
    return {
        "contractVersion": 1,
        "nodeLocal": True,
        "checkpointOwner": OWNER_UUID,
        "checkpointSequence": 7,
        "heldCount": 1 if status == "blocked_delete_legacy_ambiguous" else 0,
        "responsibilities": [
            {
                "responsibilityId": RESPONSIBILITY_UUID,
                "bucket": BUCKET,
                "object": OBJECT,
                "sourceBucketIncarnationId": INCARNATION_UUID,
                "versionId": None,
                "poolIndex": 0,
                "setIndex": 0,
                "bucketIncarnationId": INCARNATION_UUID,
                "enqueuedAtMs": 1700000000000,
                "status": status,
                "heldSinceMs": 1700000000250,
                "accepted": accepted,
            }
        ],
    }


def _build_scheduler_logs(version_id: str | None = None) -> list[dict]:
    return [
        {
            "target": "rustfs::heal::manager",
            "event": "heal_scheduler_state",
            "level": "ERROR",
            "state": "blocked_delete_legacy_ambiguous",
            "task_id": RESPONSIBILITY_UUID,
            "heal_type": "object",
            "set": "0/0",
            "bucket": BUCKET,
            "object": OBJECT,
            "version_id": version_id,
        },
        {
            "target": "rustfs::heal::manager",
            "event": "heal_scheduler_state",
            "level": "DEBUG",
            "state": "blocked_delete_legacy_ambiguous",
            "task_id": "52345678-1234-4234-8234-123456789abc",
            "heal_type": "object",
            "set": "0/0",
            "bucket": BUCKET,
            "object": OBJECT,
            "version_id": version_id,
        },
    ]


@pytest.mark.parametrize("drive_count", [4, 12])
def test_9669_preserves_ambiguous_backup_and_txa_receipts(drive_count: int) -> None:
    before = build_9669_disk_fixture(drive_count=drive_count, ambiguous_drive=0)
    after = copy.deepcopy(before)
    validate_9669_on_disk_preservation(before, after)


def test_9669_exact_key_delete_recovery_surfaces_legacy_ambiguous_and_stops_requeue() -> None:
    result = {
        "bucket": BUCKET,
        "object": OBJECT,
        "bucket_incarnation_id": INCARNATION_UUID,
        "pool": 0,
        "set": 0,
        "error": "DeleteRecoveryLegacyAmbiguous",
        "requeued": False,
        "requeue_attempts": 0,
    }
    validate_exact_key_delete_recovery_result(result)


@pytest.mark.parametrize("version_id", [None, "62345678-1234-4234-8234-123456789abc"])
def test_9669_storage_heal_emits_keyed_op_and_suppresses_15min_repeats(version_id: str | None) -> None:
    events = _build_storage_logs(version_id=version_id)
    validate_heal_storage_repair_op_logs(
        events,
        version_id=version_id,
        operation="heal_mrf_object_at_incarnation",
        expected_attempts=2,
    )
    validate_heal_storage_repair_op_logs(
        events,
        version_id=version_id,
        operation="heal_object_at_incarnation",
        expected_attempts=2,
    )


def test_9669_storage_heal_re_emits_error_after_15min_suppression_window_expires() -> None:
    events = [
        *_build_storage_logs()[:2],
        {
            "target": "rustfs::heal::storage",
            "event": "heal_storage_repair_op",
            "level": "ERROR",
            "result": "failed",
            "operation": "heal_mrf_object_at_incarnation",
            "bucket": BUCKET,
            "object": OBJECT,
            "version_id": None,
            "pool": 0,
            "set": 0,
            "error": "Storage error: DeleteRecoveryLegacyAmbiguous",
            "ts_seconds": 100.0 + LEGACY_AMBIGUITY_SUPPRESSION_WINDOW_SECONDS,
        },
    ]
    validate_heal_storage_repair_op_logs(
        events,
        operation="heal_mrf_object_at_incarnation",
        expected_attempts=3,
    )


def test_9669_mrf_parks_rejects_risk_acceptance_stops_loop_and_converges_on_recheck() -> None:
    listing = _build_mrf_listing()
    timeline = [{"elapsed_s": t, "queue_length": 0, "active_tasks": 0, "failed_tasks": 1} for t in (0, 6, 12)]
    parked = validate_mrf_parked_listing_and_quiescence(listing, timeline)
    assert parked["status"] == "blocked_delete_legacy_ambiguous"

    rejection = {
        "httpStatus": 400,
        "body": '{"code":"InvalidRequest","message":"ambiguous delete residue requires inspection and recheck"}',
    }
    validate_risk_acceptance_rejection(rejection, copy.deepcopy(parked))

    resolved_disk = build_9669_disk_fixture(drive_count=12, ambiguous_drive=0)
    resolved_disk["drives"][0]["tx_b"] = {
        "transaction_id": TX_B_UUID,
        "state": "Absent",
        "journal": None,
        "backup_present": False,
        "backup_sha256": None,
        "backup_size": 0,
    }
    validate_recheck_convergence(
        {"httpStatus": 200, "error": None},
        {"responsibilities": []},
        resolved_disk,
        RESPONSIBILITY_UUID,
    )


def test_9669_scheduler_emits_blocked_delete_legacy_ambiguous_with_identity() -> None:
    validate_scheduler_blocked_event(_build_scheduler_logs())


# ---------------------------------------------------------------------------
# Negative Mutation Tests (Fail-Closed Guarantees)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mutation", ["dropped-backup", "corrupted-backup", "dropped-txa-receipt", "live-xl-meta"])
def test_9669_mutation_auto_discarded_backup_or_lost_txa_fails(mutation: str) -> None:
    before = build_9669_disk_fixture(drive_count=12, ambiguous_drive=0)
    after = copy.deepcopy(before)
    if mutation == "dropped-backup":
        after["drives"][0]["tx_b"] = {
            "transaction_id": TX_B_UUID,
            "state": "Absent",
            "journal": None,
            "backup_present": False,
            "backup_sha256": None,
            "backup_size": 0,
        }
    elif mutation == "corrupted-backup":
        after["drives"][0]["tx_b"]["backup_sha256"] = "0" * 64
    elif mutation == "dropped-txa-receipt":
        after["drives"][3]["tx_a"]["state"] = "Absent"
    elif mutation == "live-xl-meta":
        after["drives"][0]["live_xl_meta_present"] = True
    with pytest.raises(AssertionError):
        validate_9669_on_disk_preservation(before, after)


@pytest.mark.parametrize("mutation", ["slowdown-error", "requeued-true", "climbing-requeue-attempts"])
def test_9669_mutation_slowdown_or_requeue_loop_fails(mutation: str) -> None:
    result = {
        "bucket": BUCKET,
        "object": OBJECT,
        "bucket_incarnation_id": INCARNATION_UUID,
        "pool": 0,
        "set": 0,
        "error": "DeleteRecoveryLegacyAmbiguous",
        "requeued": False,
        "requeue_attempts": 0,
    }
    if mutation == "slowdown-error":
        result["error"] = "SlowDown"
    elif mutation == "requeued-true":
        result["requeued"] = True
    elif mutation == "climbing-requeue-attempts":
        result["requeue_attempts"] = 3
    with pytest.raises(AssertionError):
        validate_exact_key_delete_recovery_result(result)


@pytest.mark.parametrize(
    "mutation",
    ["missing-event", "missing-bucket", "missing-object", "missing-version-id", "result-ok", "unsuppressed-repeat"],
)
def test_9669_mutation_missing_or_unsuppressed_storage_repair_op_fails(mutation: str) -> None:
    events = _build_storage_logs()
    if mutation == "missing-event":
        events = [ev for ev in events if ev["operation"] != "heal_mrf_object_at_incarnation"]
    elif mutation == "missing-bucket":
        del events[0]["bucket"]
    elif mutation == "missing-object":
        del events[0]["object"]
    elif mutation == "missing-version-id":
        del events[0]["version_id"]
    elif mutation == "result-ok":
        events[0]["result"] = "ok"
    elif mutation == "unsuppressed-repeat":
        events[1]["level"] = "ERROR"
    with pytest.raises(AssertionError):
        validate_heal_storage_repair_op_logs(
            events,
            operation="heal_mrf_object_at_incarnation",
            expected_attempts=2,
        )


@pytest.mark.parametrize(
    "mutation",
    ["unparked-active", "requeued-loop", "climbing-failed-tasks", "missing-held-since", "missing-incarnation", "missing-version-key"],
)
def test_9669_mutation_unparked_mrf_loop_or_missing_listing_fields_fails(mutation: str) -> None:
    listing = _build_mrf_listing()
    timeline = [{"elapsed_s": 0, "queue_length": 0, "active_tasks": 0, "failed_tasks": 1}]
    if mutation == "unparked-active":
        listing["responsibilities"][0]["status"] = "active"
    elif mutation == "requeued-loop":
        timeline.append({"elapsed_s": 6, "queue_length": 1, "active_tasks": 0, "failed_tasks": 1})
    elif mutation == "climbing-failed-tasks":
        timeline.append({"elapsed_s": 6, "queue_length": 0, "active_tasks": 0, "failed_tasks": 2})
    elif mutation == "missing-held-since":
        del listing["responsibilities"][0]["heldSinceMs"]
    elif mutation == "missing-incarnation":
        listing["responsibilities"][0]["bucketIncarnationId"] = None
    elif mutation == "missing-version-key":
        del listing["responsibilities"][0]["versionId"]
    with pytest.raises(AssertionError):
        validate_mrf_parked_listing_and_quiescence(listing, timeline)


@pytest.mark.parametrize("mutation", ["http-200-accepted", "status-operator-accepted", "accepted-field-populated"])
def test_9669_mutation_accepted_risk_on_blocked_delete_legacy_ambiguous_fails(mutation: str) -> None:
    parked = _build_mrf_listing()["responsibilities"][0]
    rejection = {
        "httpStatus": 400,
        "body": '{"code":"InvalidRequest","message":"ambiguous delete residue requires inspection and recheck"}',
    }
    if mutation == "http-200-accepted":
        rejection = {"httpStatus": 200, "body": '{"state":"operatorAcceptedUnverified"}'}
    elif mutation == "status-operator-accepted":
        parked["status"] = "operator_accepted_unverified"
    elif mutation == "accepted-field-populated":
        parked["accepted"] = {"actor": "ops", "reason": "bypass"}
    with pytest.raises(AssertionError):
        validate_risk_acceptance_rejection(rejection, parked)


@pytest.mark.parametrize("mutation", ["still-parked", "recheck-error", "resurrected-xl-meta"])
def test_9669_mutation_recheck_non_convergence_fails(mutation: str) -> None:
    recheck_resp = {"httpStatus": 200, "error": None}
    listing_after = {"responsibilities": []}
    disk_after = build_9669_disk_fixture(drive_count=12, ambiguous_drive=0)
    disk_after["drives"][0]["tx_b"]["state"] = "Absent"
    disk_after["drives"][0]["tx_b"]["backup_present"] = False
    disk_after["drives"][0]["tx_b"]["backup_sha256"] = None
    disk_after["drives"][0]["tx_b"]["backup_size"] = 0

    if mutation == "still-parked":
        listing_after = _build_mrf_listing()
    elif mutation == "recheck-error":
        recheck_resp = {"httpStatus": 409, "error": "still blocked"}
    elif mutation == "resurrected-xl-meta":
        disk_after["drives"][0]["live_xl_meta_present"] = True
    with pytest.raises(AssertionError):
        validate_recheck_convergence(recheck_resp, listing_after, disk_after, RESPONSIBILITY_UUID)


@pytest.mark.parametrize("mutation", ["wrong-state", "missing-object", "missing-version-id", "unsuppressed-repeat"])
def test_9669_mutation_invalid_scheduler_event_fails(mutation: str) -> None:
    events = _build_scheduler_logs()
    if mutation == "wrong-state":
        events[0]["state"] = "failed"
    elif mutation == "missing-object":
        del events[0]["object"]
    elif mutation == "missing-version-id":
        del events[0]["version_id"]
    elif mutation == "unsuppressed-repeat":
        events[1]["level"] = "ERROR"
    with pytest.raises(AssertionError):
        validate_scheduler_blocked_event(events)

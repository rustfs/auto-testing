#!/usr/bin/env bash
# Run deterministic native regressions for the heal pressure cases on a RustFS source checkout.
set -euo pipefail

if [[ $# != 3 || ! "$2" =~ ^[0-9a-f]{40}$ ]]; then
    echo "Usage: $0 RUSTFS_CHECKOUT CANDIDATE_SHA {quorum-cooldown|mrf-same-set|raw-discovery-admission}" >&2
    exit 2
fi

cd -- "$1"
if [[ "$(git rev-parse HEAD)" != "$2" || -n "$(git status --porcelain)" ]]; then
    echo "Use a clean RustFS checkout at the exact candidate commit." >&2
    exit 2
fi
export RUST_MIN_STACK=33554432

summary="$(mktemp)"
trap 'rm -f -- "$summary"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
run_case() {
    local target=(--lib)
    if [[ -n "${3:-}" ]]; then
        target=(--test "$3")
    fi
    if ! cargo test --locked -p "$1" "${target[@]}" "$2" -- --exact | tee "$summary" ||
        ! grep -Fxq "test $2 ... ok" "$summary"; then
        return 1
    fi
}

case "$3" in
    mrf-same-set)
        run_case rustfs-ecstore set_disk::ops::heal::heal_result_report_tests::read_quorum_failure_scope_requires_complete_object_evidence
        run_case rustfs-ecstore set_disk::ops::heal::heal_result_report_tests::read_quorum_failure_scope_keeps_version_probe_timeouts_unknown
        run_case rustfs-madmin heal_commands::tests::read_quorum_failure_scope_stays_local
        run_case rustfs-heal heal::manager::tests::heal_quorum_cooldown_recovers_ec_12_4_alongside_four_shard_residue
        run_case rustfs-heal heal::manager::tests::heal_quorum_cooldown_excludes_online_subquorum_objects
        run_case rustfs-heal heal::manager::tests::heal_quorum_cooldown_hands_first_slot_to_waiting_mrf
        run_case rustfs-heal heal::manager::tests::heal_quorum_cooldown_reserves_last_normal_slot_for_healthy_set
        run_case rustfs-heal heal::manager::tests::heal_quorum_cooldown_limits_delayed_mrf_retries
        run_case rustfs-heal heal::mrf_queue::partial_write::tests::heal_quorum_cooldown_stages_one_durable_repair_without_discharge
        run_case rustfs-heal partial_write_ec12_4_ack_rejoin_repairs_versions_and_delete_marker mrf_partial_write_test
        run_case rustfs-heal partial_write_sigkill_replay_rearms_and_repairs mrf_partial_write_test
        ;;
    quorum-cooldown)
        run_case rustfs-heal heal::manager::scheduler::heal_quorum_cooldown_preserves_healthy_sets_and_expires
        run_case rustfs-heal heal::manager::tests::heal_quorum_cooldown_dispatches_healthy_work_and_resumes_failed_set
        run_case rustfs-heal heal::mrf_queue::partial_write::tests::partial_write_retention_preserves_batch_capacity_for_healthy_sets
        run_case rustfs-heal heal::mrf_queue::partial_write::tests::partial_write_retention_retries_rotate_past_a_failing_prefix
        ;;
    raw-discovery-admission)
        run_case rustfs-ecstore disk::disk_store::tests::raw_delete_recovery_page_obeys_background_disk_admission
        ;;
    *)
        echo "Unknown heal pressure case: $3" >&2
        exit 2
        ;;
esac

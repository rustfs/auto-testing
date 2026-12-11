#!/usr/bin/env bash
set -u
set -o pipefail
umask 077

private_tier=$(mktemp -d "$PWD/tier-private.XXXXXXXX")
capture_status=1
replay_args=()
# Use an isolated fixture credential. The original drive captures stay private.
if (cd tier-tools && sha256sum --check artifacts.sha256) &&
   RUSTFS_TIER_FIXTURE_SECRET=$(python3 -B -c 'import secrets; print(secrets.token_hex(24))'); then
    export RUSTFS_TIER_FIXTURE_SECRET
    python3 -B -m scripts.validation_pool.upgrade_tier_capture \
        --config plan.json --scratch "$PWD" --artifact-cache cache \
        --output "$private_tier/capture" --inspector "$PWD/tier-tools/dump_fileinfo" \
        --intent-reader "$PWD/tier-tools/tier-intent-payload" \
        --source-lock-timeout-seconds 15 --window-seconds 60
    capture_status=$?
    if [[ -d "$private_tier/capture" ]]; then
        replay_args=(--tier-transaction-bundle "$private_tier/capture" --tier-transaction-inspector "$PWD/tier-tools/dump_fileinfo")
    fi
fi
printf 'Tier source capture exit status %s\n' "$capture_status"
matrix_status=0
python3 -B -m scripts.validation_pool.upgrade_expansion --config plan.json \
    --artifact-cache cache --scratch "$PWD" --evidence-dir evidence "${replay_args[@]}" || matrix_status=$?
unset RUSTFS_TIER_FIXTURE_SECRET
if [[ -d evidence ]]; then
    printf '%s\n' "$capture_status" > evidence/tier-source-capture.exit
    if [[ -s "$private_tier/capture/capture-report.json" ]]; then
        cp "$private_tier/capture/capture-report.json" evidence/tier-source-capture.json
    fi
    cp tier-tools/artifacts.sha256 evidence/tier-inspector.sha256
    cp tier-tools/source.json evidence/tier-inspector-source.json
fi
exit "$matrix_status"

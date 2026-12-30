#!/usr/bin/env bash
# rustfs/rustfs#11037: clients stop at Content-Length, before a subsequent EOF check.
set -euo pipefail

# shellcheck source=scripts/lib/codec_streaming.sh
source "$(dirname "$0")/lib/codec_streaming.sh" "${1:?Usage: codec_streaming_integrity.sh /path/to/rustfs}"

# The local summary flushes once a second. Wait for positive evidence that
# the expected reader decoded data during this server run.
expect_reader() {
    local rollout=$1 stages=$2 expected='codec_streaming_(legacy|rustfs)_engine'
    if [[ $rollout == off ]]; then expected=legacy_duplex; fi
    for _ in {1..50}; do
        if [[ -s $stages ]] && grep -Eq "[=;]${expected}[|]decode[|]" "$stages"; then
            return 0
        fi
        sleep 0.1
    done
    echo "rollout=$rollout expected a decode from $expected" >&2
    return 1
}

mkdir "$work"/d{1..4}
mib=$((1024 * 1024))
frame=$((mib / 2 + 32))
key="$url/codec-integrity/large.bin"
head -c "$((64 * mib))" /dev/urandom >"$work/payload"
start RUSTFS_SHARD_INTEGRITY_WRITE=false RUSTFS_OBJECT_DATA_CACHE_ENABLE=false
s3 -X PUT "$url/codec-integrity"
s3 -T "$work/payload" "$key"
s3 -o "$work/body" "$key"
cmp "$work/payload" "$work/body"
stop

# Identify both systematic shards by content. Disk numbers are not coding indices.
head -c 64 "$work/payload" >"$work/first"
dd if="$work/payload" of="$work/second" bs=64 skip=$((mib / 128)) count=1 2>/dev/null
parity=()
first=
second=
for shard in "$work"/d*/codec-integrity/large.bin/*/part.1; do
    [[ $(wc -c <"$shard") -eq $((64 * frame)) ]] || { echo "Unexpected shard layout" >&2; exit 1; }
    dd if="$shard" of="$work/sample" bs=32 skip=1 count=2 2>/dev/null
    if cmp -s "$work/sample" "$work/first"; then
        first=$shard
    elif cmp -s "$work/sample" "$work/second"; then
        second=$shard
    else
        parity+=("$shard")
    fi
done
[[ -n "$first" && -n "$second" && ${#parity[@]} -eq 2 ]] || { echo "Expected EC 2+2" >&2; exit 1; }

# All readers open. At 32 MiB both parity checks fail and one data frame
# contains earlier bytes with a matching local checksum.
dd if="$first" of="$work/frame" bs="$frame" count=1 2>/dev/null
dd if="$work/frame" of="$first" bs="$frame" seek=32 conv=notrunc 2>/dev/null
for shard in "${parity[@]}"; do
    dd if="$work/frame" of="$shard" bs=32 count=1 seek="$frame" conv=notrunc 2>/dev/null
done

for rollout in auto off; do
    stages="$work/$rollout.stages"
    start RUSTFS_GET_CODEC_STREAMING_ROLLOUT="$rollout" RUSTFS_OBJECT_DATA_CACHE_ENABLE=false \
        RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_ENABLED=true RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE=1 \
        RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_INTERVAL_SECS=1 RUSTFS_OBS_GET_STAGE_LOCAL_SUMMARY_FILE="$stages"
    rc=0
    # curl may leave the previous output untouched if the response ends before byte one.
    : >"$work/body"
    status=$(s3 -o "$work/body" -w '%{http_code}' "$key" 2>"$work/read.log") || rc=$?
    received=$(wc -c <"$work/body")
    echo "rollout=$rollout http=$status curl=$rc received=$received"
    [[ $status == 200 && ( $rc == 18 || $rc == 56 ) && $received -ge $((32 * mib)) && $received -lt $((64 * mib)) ]] ||
        { echo "Expected a failed GET after its healthy prefix" >&2; exit 1; }
    head -c "$((32 * mib))" "$work/body" >"$work/prefix"
    head -c "$((32 * mib))" "$work/payload" | cmp "$work/prefix" -
    expect_reader "$rollout" "$stages"
    s3 -o /dev/null "$url/"
    stop
done

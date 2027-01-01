#!/usr/bin/env bash
# rustfs/rustfs#10777: exercise full GET on a fresh 12+4 set.
set -euo pipefail

# shellcheck source=scripts/lib/codec_streaming.sh
source "$(dirname "$0")/lib/codec_streaming.sh" "${1:?Usage: codec_streaming_padding.sh /path/to/rustfs}"

start_padding() {
    start RUSTFS_STORAGE_CLASS_STANDARD=EC:4 \
        RUSTFS_GET_CODEC_STREAMING_ENABLE=true RUSTFS_OBJECT_LOCK_OPTIMIZATION_ENABLE=true \
        RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED=true RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED=true \
        RUSTFS_GET_CODEC_STREAMING_ROLLOUT="$1" RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT=100
}

mkdir "$work"/d{1..16}
head -c 4194431 /dev/urandom >"$work/input"
object="$url/codec-padding/multiblock"
start_padding off
s3 -X PUT "$url/codec-padding"
s3 -T "$work/input" "$object"
s3 -o "$work/body" "$object"
cmp "$work/input" "$work/body"
stop
marker="Created duplex pipe for object data transfer"
grep -Fq "$marker" "$work/server.log" || { echo "Legacy GET path was not observed" >&2; exit 1; }
start_padding on
s3 -o "$work/body" "$object"
cmp "$work/input" "$work/body"
stop
if grep -Fq "$marker" "$work/server.log"; then
    echo "Streaming GET fell back to the legacy reader" >&2
    exit 1
fi
echo "Codec streaming GET matched all 4194431 bytes"

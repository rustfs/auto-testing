#!/usr/bin/env bash
# rustfs/rustfs#10777: exercise full GET on a fresh 12+4 set.
set -euo pipefail

bin=${1:?Usage: codec_streaming_padding.sh /path/to/rustfs [--4x4]}
[[ -x "$bin" ]] || { echo "Expected an executable RustFS binary" >&2; exit 2; }
case "${2:-}" in
    "") nodes=1 ;;
    --4x4) nodes=4 ;;
    *) echo "Expected --4x4 or no topology flag" >&2; exit 2 ;;
esac
work=$(mktemp -d)
port=$((20000 + RANDOM))
export RUSTFS_ACCESS_KEY="codec$RANDOM$RANDOM"
RUSTFS_SECRET_KEY=$(openssl rand -hex 16)
export RUSTFS_SECRET_KEY
rpc_secret=$(openssl rand -hex 32)
pids=()
stop() {
    if ((${#pids[@]})); then
        kill "${pids[@]}" 2>/dev/null || true
        for pid in "${pids[@]}"; do wait "$pid" || true; done
        pids=()
    fi
}
trap 'stop; rm -rf "$work"' EXIT
trap 'exit 1' INT TERM

urls=()
volumes=()
for ((i=0; i<nodes; i++)); do
    urls+=("http://127.0.0.1:$((port + i))")
    for ((d=0; d<16/nodes; d++)); do
        dir="$work/node$i/d$d"
        mkdir -p "$dir"
        if ((nodes == 1)); then
            volumes+=("$dir")
        else
            volumes+=("${urls[i]}$dir")
        fi
    done
done

s3() {
    curl --noproxy '*' --silent --show-error --fail --max-time 30 --http1.1 \
        --aws-sigv4 aws:amz:us-east-1:s3 --user "$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY" -H 'Expect:' "$@"
}
start_node() {
    local i=$1 rollout=$2
    env -i RUST_LOG=rustfs=info,rustfs_ecstore=debug PATH="$PATH" HOME="$work" RUSTFS_ACCESS_KEY="$RUSTFS_ACCESS_KEY" RUSTFS_SECRET_KEY="$RUSTFS_SECRET_KEY" \
        RUSTFS_RPC_SECRET="$rpc_secret" \
        RUSTFS_GET_CODEC_STREAMING_ENABLE=true RUSTFS_OBJECT_LOCK_OPTIMIZATION_ENABLE=true \
        RUSTFS_GET_CODEC_STREAMING_BODY_COMPAT_CONFIRMED=true RUSTFS_GET_CODEC_STREAMING_HEADER_COMPAT_CONFIRMED=true \
        RUSTFS_GET_CODEC_STREAMING_ROLLOUT="$rollout" RUSTFS_GET_CODEC_STREAMING_ROLLOUT_PCT=100 \
        RUSTFS_STORAGE_CLASS_STANDARD=EC:4 RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true \
        RUSTFS_CONSOLE_ENABLE=false "$bin" server --address "127.0.0.1:$((port + i))" \
        --console-address "127.0.0.1:$((port + nodes + i))" "${volumes[@]}" >"$work/node$i.log" 2>&1 &
    pids+=("$!")
}
start() {
    local i
    for i in "${!urls[@]}"; do start_node "$i" "$1"; done
    for i in "${!urls[@]}"; do
        for _ in {1..100}; do
            kill -0 "${pids[i]}" 2>/dev/null || break
            if s3 --max-time 2 -o /dev/null "${urls[i]}/" 2>/dev/null; then continue 2; fi
            sleep 0.2
        done
        echo "RustFS node $i did not become ready (rollout $1)" >&2
        return 1
    done
}

check_reads() {
    local i mismatch=0
    for i in "${!urls[@]}"; do
        s3 -o "$work/body" "${urls[i]}/codec-padding/multiblock"
        if ! cmp "$work/input" "$work/body"; then
            echo "GET mismatch on node $i (rollout $1)" >&2
            mismatch=1
        fi
    done
    stop
    for i in "${!urls[@]}"; do
        [[ -s "$work/node$i.log" ]] || { echo "Missing log for node $i" >&2; return 1; }
        if grep -Fq "Created duplex pipe for object data transfer" "$work/node$i.log"; then
            [[ $1 == off ]] || { echo "Streaming GET fell back to the legacy reader on node $i" >&2; return 1; }
        else
            [[ $1 == on ]] || { echo "Legacy GET path was not observed on node $i" >&2; return 1; }
        fi
    done
    return "$mismatch"
}

head -c 4194431 /dev/urandom >"$work/input"
start off
s3 -X PUT "${urls[0]}/codec-padding"
s3 -T "$work/input" "${urls[0]}/codec-padding/multiblock"
check_reads off
start on
check_reads on
echo "Codec streaming GET matched all 4194431 bytes on $nodes node(s)"

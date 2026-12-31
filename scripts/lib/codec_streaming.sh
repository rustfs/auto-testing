#!/usr/bin/env bash
# Disposable loopback server shared by the codec streaming probes.
bin=${1:?Expected a RustFS binary}
[[ -x "$bin" ]] || { echo "Expected an executable RustFS binary" >&2; exit 2; }
work=$(mktemp -d)
port=$((20000 + RANDOM))
url="http://127.0.0.1:$port"
export RUSTFS_ACCESS_KEY="codec$RANDOM$RANDOM"
RUSTFS_SECRET_KEY=$(openssl rand -hex 16)
export RUSTFS_SECRET_KEY
pid=
stop() {
    if [[ -n "$pid" ]]; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" || true
        pid=
    fi
}
trap 'stop; rm -rf "$work"' EXIT
trap 'exit 1' INT TERM

s3() {
    curl -q --noproxy '*' --silent --show-error --fail --max-time 30 --http1.1 \
        --aws-sigv4 aws:amz:us-east-1:s3 --user "$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY" -H 'Expect:' "$@"
}
start() {
    env -i RUST_LOG=rustfs=info,rustfs_ecstore=debug PATH="$PATH" HOME="$work" \
        RUSTFS_ACCESS_KEY="$RUSTFS_ACCESS_KEY" RUSTFS_SECRET_KEY="$RUSTFS_SECRET_KEY" \
        RUSTFS_CHECK_UPDATE=false \
        RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true RUSTFS_CONSOLE_ENABLE=false "$@" \
        "$bin" server --address "127.0.0.1:$port" \
        --console-address "127.0.0.1:$((port + 1))" "$work"/d[0-9]* >"$work/server.log" 2>&1 &
    pid=$!
    for _ in {1..100}; do
        kill -0 "$pid" 2>/dev/null || break
        if s3 -o /dev/null "$url/" 2>/dev/null; then return 0; fi
        sleep 0.2
    done
    echo "RustFS did not become ready" >&2
    return 1
}

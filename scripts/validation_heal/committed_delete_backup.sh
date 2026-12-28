#!/usr/bin/env bash
# Reproduce rustfs/rustfs#11012 on disposable drives with a real S3 delete.
# Usage: scripts/validation_heal/committed_delete_backup.sh <rustfs-binary>
# Requires Bash, OpenSSL and curl with --aws-sigv4 support.
set -euo pipefail
if [[ $# != 1 || ! -x $1 || ! -f $1 ]]; then
  echo "Usage: $0 <rustfs-binary>" >&2
  exit 2
fi
binary=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
root=$(mktemp -d)
echo "Evidence directory: $root"
cd "$root"
mkdir disk{1..8} logs
address="127.0.0.1:$((20000 + RANDOM))"
endpoint="http://$address"
key=backup-test/object
access=backup-fixture
secret=$(openssl rand -hex 24)
pid=

stop_server() {
  if [[ -n $pid ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" || true
    pid=
  fi
}
trap stop_server EXIT

start_server() {
  env -i PATH="$PATH" RUSTFS_ACCESS_KEY="$access" RUSTFS_SECRET_KEY="$secret" \
    RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true RUSTFS_CONSOLE_ENABLE=false \
    RUSTFS_SCANNER_ENABLED=false RUSTFS_STORAGE_CLASS_STANDARD=EC:4 \
    RUSTFS_OBS_LOG_DIRECTORY="$root/logs" RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE=false \
    "$binary" --address "$address" --region us-east-1 "$root"/disk{1..8} >>server.log 2>&1 &
  pid=$!
  local deadline=$((SECONDS + 90))
  until curl --noproxy '*' -fs --max-time 2 "$endpoint/health/ready" >/dev/null; do
    if ! kill -0 "$pid" || (( SECONDS >= deadline )); then
      echo "Startup failed, see server.log" >&2
      exit 1
    fi
    sleep 1
  done
}

request() {
  local expected=$1 path=$2 actual
  shift 2
  actual=$(curl --noproxy '*' -sS --max-time 60 --aws-sigv4 aws:amz:us-east-1:s3 \
    --user "$access:$secret" -o response -D headers -w '%{http_code}' "$@" "$endpoint/$path")
  if [[ $actual != "$expected" ]]; then
    echo "Expected HTTP $expected, got $actual for $path" >&2
    exit 1
  fi
}

start_server
request 200 backup-test -X PUT
dd if=/dev/zero of=payload bs=1048576 count=6 2>/dev/null
request 200 "$key" -T payload
request 200 "$key"
cmp payload response
stop_server

# Keep a rollback witness for this exact generation on one of eight drives.
# Only touch the disposable fixture while RustFS is stopped.
object=disk1/$key
parts=("$object"/*/part.1)
[[ ${#parts[@]} == 1 && -f ${parts[0]} ]] || exit 1
data=${parts[0]%/*}
[[ ! -e $data/xl.meta.bkp ]]
cp "$object/xl.meta" "$data/xl.meta.bkp"
start_server
request 200 "$key"
cmp payload response
[[ -f $data/xl.meta.bkp ]]
request 204 "$key" -X DELETE
stop_server

# A 404 alone cannot prove that shards and the transaction were reclaimed.
start_server
deadline=$((SECONDS + 120))
shopt -s nullglob dotglob
while :; do
  residue=(disk{1..8}/"$key"/*)
  (( ${#residue[@]} )) || break
  if (( SECONDS >= deadline )); then
    echo "Committed delete left residue after restart" >&2
    printf "%s\n" "${residue[@]}" >&2
    exit 1
  fi
  sleep 1
done
request 404 "$key" -I
request 404 "$key"
echo "HEAL-11012 passed"

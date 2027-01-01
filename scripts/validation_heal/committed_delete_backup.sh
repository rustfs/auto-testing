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
cd "$root"
mkdir disk{1..8} logs
address="127.0.0.1:$((20000 + RANDOM))"
endpoint="http://$address"
key=backup-test/object
recovery=backup-test/recovery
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
cleanup() {
  local result=$?
  stop_server
  if (( result == 0 )); then
    rm -rf -- "${root:?}"
  else
    echo "Evidence directory: $root" >&2
  fi
}
trap cleanup EXIT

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
# Install the backup while RustFS is stopped.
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

# The online delete must settle without any help from restart recovery.
shopt -s nullglob dotglob
residue=(disk{1..8}/"$key"/*)
if (( ${#residue[@]} )); then
  echo "Online delete left residue before restart" >&2
  printf "%s\n" "${residue[@]}" >&2
  exit 1
fi

start_server
request 404 "$key" -I
request 404 "$key"

# A metadata-only self-copy advances the modification time while retaining the same shard directory.
request 200 "$recovery" -T payload
object=disk1/$recovery
parts=("$object"/*/part.1)
[[ ${#parts[@]} == 1 && -s ${parts[0]} ]]
data=${parts[0]%/*}
cp "$object/xl.meta" older.meta
sleep 1
request 200 "$recovery" -X PUT -H "x-amz-copy-source: /$recovery" \
  -H "x-amz-metadata-directive: REPLACE" -H "x-amz-meta-fixture: updated"
request 200 "$recovery"
cmp payload response
cp "$object/xl.meta" current.meta
[[ -s older.meta && -s current.meta && -s $data/part.1 ]]
if cmp -s older.meta current.meta; then
  echo "Self-copy did not change the metadata" >&2
  exit 1
fi

# As in HEAL-9669, block one bucket so the online drives retain real
# quorum receipts. Keep the unfinished transaction intact.
mv disk8/backup-test held
touch disk8/backup-test
request 204 "$recovery" -X DELETE
stop_server
unlink disk8/backup-test
mv held disk8/backup-test
[[ -s disk8/$recovery/xl.meta ]]

receipts=("$object"/*/delete-quorum-committed)
[[ ${#receipts[@]} == 1 ]]
transaction=${receipts[0]%/*}
tx=${transaction##*/}
for disk in disk{1..7}; do
  [[ -s $disk/$recovery/$tx/delete-quorum-committed && ! -e $disk/$recovery/xl.meta ]]
done
# RustFS publishes an unfinished receipt by hard-linking delete-prepared.
# Reject both a replaced receipt and a separate completion marker.
[[ $transaction/delete-prepared -ef ${receipts[0]} && ! -e $transaction/delete-commit-finished ]]
[[ -s $data/part.1 && -f $data/recovery-delete-data.$tx && ! -e $data/xl.meta.bkp ]]
cmp current.meta "$transaction/xl.meta.bkp"
cp older.meta "$data/xl.meta.bkp"
echo "Restarting with an unfinished committed delete and a distinct shard backup"

start_server
deadline=$((SECONDS + 120))
while :; do
  residue=(disk{1..8}/"$recovery"/*)
  (( ${#residue[@]} )) || break
  if (( SECONDS >= deadline )); then
    echo "Committed delete left residue after restart" >&2
    printf "%s\n" "${residue[@]}" >&2
    exit 1
  fi
  sleep 1
done
request 404 "$recovery" -I
request 404 "$recovery"
echo "HEAL-11012 passed"

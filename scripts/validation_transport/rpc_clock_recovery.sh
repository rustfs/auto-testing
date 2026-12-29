#!/usr/bin/env bash
# rustfs/rustfs#11014: shift only RustFS wall time. Never change the host clock.
set -euo pipefail
export LC_ALL=C

if (( $# != 1 )); then
  echo "Usage: $0 <local glibc RustFS image with /opt/libfaketime.so.1>" >&2
  exit 2
fi
image=$(docker image inspect "$1" --format '{{.Id}}')
lab=$(mktemp -d "${TMPDIR:-/tmp}/rpc-clock.XXXXXXXX")
echo "Evidence directory: $lab"
network="rpc-clock-$(printf '%s' "${lab##*.}" | tr '[:upper:]' '[:lower:]')"
nodes=()
endpoints=()
access=clock-test
secret=$(openssl rand -hex 20)
rpc_secret=$(openssl rand -hex 20)
bucket=rpc-clock-recovery
mkdir "$lab/clock"
chmod 755 "$lab/clock"
echo '+0s' > "$lab/clock/offset"
chmod 644 "$lab/clock/offset"

cleanup() {
  local node
  if (( ${#nodes[@]} )); then
    for node in "${nodes[@]}"; do
      docker logs "$node" > "$lab/$node.log" 2>&1 || true
    done
    docker rm -fv "${nodes[@]}" >/dev/null
  fi
  docker network rm "$network" >/dev/null
}
docker network create --ipv6=false "$network" >/dev/null
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
for i in 1 2 3 4; do
  node=$(docker run --detach --tmpfs /data/disk:mode=1777 -e RUST_LOG=info --network "$network" --hostname "node$i" --network-alias "node$i" \
    -p 127.0.0.1::9000 -v "$lab/clock:/clock:ro" \
    -e LD_PRELOAD=/opt/libfaketime.so.1 -e FAKETIME_TIMESTAMP_FILE=/clock/offset \
    -e FAKETIME_DONT_FAKE_MONOTONIC=1 -e FAKETIME_NO_CACHE=1 -e NO_FAKE_STAT=1 \
    -e 'NO_PROXY=*' -e 'no_proxy=*' -e 'RUSTFS_VOLUMES=http://node{1...4}:9000/data/disk' \
    -e RUSTFS_ADDRESS=0.0.0.0:9000 -e RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true -e RUSTFS_CONSOLE_ENABLE=false \
    -e RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE=orchestrated -e RUSTFS_RPC_SECRET="$rpc_secret" \
    -e RUSTFS_ACCESS_KEY="$access" -e RUSTFS_SECRET_KEY="$secret" "$image")
  nodes+=("$node")
  address=$(docker port "$node" 9000/tcp)
  endpoints+=("http://$address")
done

# Check the injected clock independently of the server Date on rollback.
write_offset() {
  local offset=$1
  printf '+%ss\n' "$offset" > "$lab/clock/next"
  chmod 644 "$lab/clock/next"
  mv "$lab/clock/next" "$lab/clock/offset"
}

set_offset() {
  local offset=$1 deadline=$((SECONDS + 8)) endpoint stamp observed expected node
  write_offset "$offset"
  if (( offset == 0 )); then
    for node in "${nodes[@]}"; do
      observed=$(docker exec "$node" date +%s)
      expected=$(date +%s)
      if [[ ! $observed =~ ^[0-9]+$ ]] || (( observed < expected - 3 || observed > expected + 3 )); then
        echo "Clock correction failed on $node" >&2
        return 1
      fi
      echo "$node +0s $observed" >> "$lab/dates"
    done
  fi
  for endpoint in "${endpoints[@]}"; do
    while true; do
      stamp=$(curl --noproxy '*' -sS --max-time 2 -D - -o /dev/null "$endpoint/health/live" |
        awk 'tolower($1) == "date:" {sub(/^[^ ]+ /, ""); sub(/\r$/, ""); print}')
      [[ -n "$stamp" ]] || { echo "Missing Date from $endpoint" >&2; return 1; }
      observed=$(date -u -d "$stamp" +%s 2>/dev/null || date -ju -f '%a, %d %b %Y %T GMT' "$stamp" +%s)
      expected=$(( $(date +%s) + offset ))
      if (( observed >= expected - 3 && observed <= expected + 3 )); then break; fi
      if (( SECONDS >= deadline )); then
        echo "$endpoint did not reach offset +${offset}s (Date: $stamp)" >&2
        return 1
      fi
      sleep 0.2
    done
    echo "$endpoint +${offset}s $stamp" >> "$lab/dates"
  done
}

s3() {
  local status
  status=$(curl --noproxy '*' -sS --max-time 6 --retry 0 --aws-sigv4 aws:amz:us-east-1:s3 \
    --user "$access:$secret" -w '%{http_code}' -o "$lab/body" "$@")
  if [[ "$status" != 200 ]]; then
    echo "HTTP $status on ${*: -1}" >&2
    return 1
  fi
}

roundtrip() {
  local key=$1 stamp created now
  printf '%s\n' "$key" > "$lab/$key"
  s3 -T "$lab/$key" "${endpoints[0]}/$bucket/$key"
  s3 -D "$lab/headers" "${endpoints[1]}/$bucket/$key"
  cmp "$lab/$key" "$lab/body"
  if [[ $key == fresh-* ]]; then
    # A helper process alone cannot prove the server adopted the correction.
    stamp=$(awk 'tolower($1) == "last-modified:" {sub(/^[^ ]+ /, ""); sub(/\r$/, ""); print}' "$lab/headers")
    [[ -n $stamp ]] || { echo "Missing Last-Modified for $key" >&2; return 1; }
    created=$(date -u -d "$stamp" +%s 2>/dev/null || date -ju -f '%a, %d %b %Y %T GMT' "$stamp" +%s)
    now=$(date +%s)
    if (( created > now + 3 || created < now - 30 )); then
      echo "Unexpected creation time for $key: $stamp" >&2
      return 1
    fi
  fi
}

deadline=$((SECONDS + 120))
for endpoint in "${endpoints[@]}"; do
  until curl --noproxy '*' -fs --max-time 2 "$endpoint/health/ready" >/dev/null; do
    if (( SECONDS >= deadline )); then echo "Not ready: $endpoint" >&2; exit 1; fi
    sleep 1
  done
done
set_offset 0
s3 -X PUT "${endpoints[0]}/$bucket"
roundtrip baseline
for offset in 240 360; do
  set_offset "$offset"
  roundtrip "peak-$offset"
  # Finish well before the original +360s failure can heal by waiting 60s.
  started=$SECONDS
  set_offset 0
  roundtrip "fresh-$offset"
  s3 "${endpoints[2]}/$bucket/baseline"
  cmp "$lab/baseline" "$lab/body"
  s3 "${endpoints[3]}/$bucket/peak-$offset"
  cmp "$lab/peak-$offset" "$lab/body"
  if (( SECONDS - started >= 30 )); then echo "Late recovery for +${offset}s" >&2; exit 1; fi
done
# More than 601 distinct signed seconds in less than one confirmation window.
started=$SECONDS
for ((offset=100; offset<=810; offset++)); do
  write_offset "$offset"
  s3 -D "$lab/headers" -T "$lab/baseline" "${endpoints[0]}/$bucket/dense-$offset"
  awk 'tolower($1) == "date:" {print}' "$lab/headers" >> "$lab/sweep-dates"
done
if (( $(sort -u "$lab/sweep-dates" | wc -l) <= 601 )); then echo "Too few distinct server dates" >&2; exit 1; fi
if (( SECONDS - started >= 300 )); then echo "Clock sweep exceeded the transient window" >&2; exit 1; fi
set_offset 0
roundtrip fresh-dense
s3 "${endpoints[3]}/$bucket/dense-810"
cmp "$lab/baseline" "$lab/body"
echo 'PASS s3.rpc-clock-recovery'

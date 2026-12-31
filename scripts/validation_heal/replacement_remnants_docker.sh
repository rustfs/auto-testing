#!/usr/bin/env bash
# HEAL-10671: an old empty bucket and IAM shards on one source must not
# prevent a different blank drive from reaching verified replacement.
set -euo pipefail

verified_generation() {
  if jq -e 'has("name")' "$2" >/dev/null; then
    local slot
    slot=$(printf %s http://node1:9000/disk | openssl dgst -sha256 -r | awk '{print $1}')
    jq -e --argjson since "$1" --arg slot "$slot" '
      .name == "replacementRecovery" and .progress.state == "COMPLETED" and
      .progress.total == "1" and (.progress.lastError | not) and (.records | length == 1) and
      (.records[0] |
        .setDiskId == "pool_0_set_0" and .targetSlotDigests == [$slot] and
        (.generation | test("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")) and
        .generation != "00000000-0000-0000-0000-000000000000" and
        .state == "COMPLETED" and .hasReason == false and .healing != true and
        (.verifiedAt | sub("[.][0-9]+Z$"; "Z") | fromdateiso8601 | . >= $since and . <= now + 5))
    ' "$2" >/dev/null
    return
  fi
  # Previously captured V4 evidence.
  jq -e --argjson since "$1" '
    .contractVersion == 2 and .scope == "cluster_survivor_disks" and
    .cluster.definitive == true and (.cluster.records | length == 1) and
    (.cluster.records[0] |
      .setDiskId == "pool_0_set_0" and .targetSlots == ["http://node1:9000/disk"] and
      (.taskId | type == "string" and length > 0) and .generation == .taskId and
      .state == "completed" and .reason == null and .healing != true and
      (.verifiedAt | type == "number" and . >= $since and . <= now + 5))
  ' "$2" >/dev/null
}

if [[ ${BASH_SOURCE[0]} != "$0" ]]; then return; fi
if [[ $# != 1 ]]; then
  echo "Usage: $0 <locally available RustFS Docker image>" >&2
  exit 2
fi

image=$(docker image inspect "$1" --format '{{.Id}}')
# The internode client loads trust roots even for the initial HTTP format
# probe. Detect stripped-down images before waiting for three unready peers.
docker run --rm --pull never --network none --entrypoint sh "$image" -ec '
  command -v rustfs >/dev/null
  for bundle in "${SSL_CERT_FILE:-}" /etc/ssl/certs/ca-certificates.crt /etc/ssl/cert.pem /etc/pki/tls/certs/ca-bundle.crt; do
    if test -s "$bundle"; then exit 0; fi
  done
  echo "HEAL-10671 requires an image with ca-certificates or SSL_CERT_FILE" >&2
  exit 1
'
evidence=$(mktemp -d "${TMPDIR:-/tmp}/heal-10671.XXXXXXXX")
echo "Evidence directory: $evidence"
echo "$image" > "$evidence/image"
secret=$(openssl rand -hex 24)
access=heal10671
network_id=
nodes=()
urls=()
management=()
driver=$(cd "$(dirname "$0")/.." && pwd)/validation_v5.py

cleanup() {
  local id failed=0
  for id in "${nodes[@]-}"; do
    [[ -n $id ]] || continue
    docker logs "$id" > "$evidence/$id.log" 2>&1 || true
    docker rm -fv "$id" >/dev/null || failed=1
  done
  if [[ -n $network_id ]]; then
    docker network rm "$network_id" >/dev/null || failed=1
  fi
  if (( failed )); then
    echo "Check the disposable resources in $evidence/resources" >&2
    exit 1
  fi
}
trap cleanup EXIT

request() {
  local expected=$1 method=$2 url=$3 status
  shift 3
  status=$(curl --noproxy '*' -sS --max-time 15 --aws-sigv4 'aws:amz:us-east-1:s3' \
    --user "$access:$secret" -o "$evidence/response" -w '%{http_code}' -X "$method" "$@" "$url") || return 1
  if [[ $status != "$expected" ]]; then
    echo "$method $url expected HTTP $expected, got $status" >&2
    return 1
  fi
}

wait_for() {
  local deadline=$((SECONDS + $1))
  shift
  while (( SECONDS < deadline )); do
    if "$@" && (( SECONDS <= deadline )); then return; fi
    sleep 2
  done
  echo "Timed out waiting for $1" >&2
  return 1
}

ready() {
  local url
  for url in "${urls[@]}"; do
    curl --noproxy '*' --fail-with-body -s --max-time 3 "$url/health/ready" \
      -o "$evidence/ready-${url##*:}.json" || return 1
  done
}

admin_request() {
  local expected=$1 method=$2 target=$3
  RUSTFS_ACCESS_KEY="$access" RUSTFS_SECRET_KEY="$secret" RUSTFS_V5_ENDPOINT="$admin" RUSTFS_V5_TIMEOUT=15 \
    python3 "$driver" "$method" "$target" "" "$evidence/status" >"$evidence/response" < <(printf %s "${4:-}") || return 1
  [[ $(<"$evidence/status") == "$expected" ]]
}

create_user() {
  admin_request 200 POST "users?userId=$1" "{\"secretKey\":\"$(openssl rand -hex 20)\"}"
}

completed() {
  admin_request 200 GET "replacementRecovery?view=DETAIL" &&
    cp "$evidence/response" "$evidence/recovery.json" &&
    verified_generation "$earliest" "$evidence/recovery.json"
}

# Restore the actual pre-delete shards on just one source. This reproduces
# the durable post-delete scene without relying on a restart race.
scene() {
  docker exec "$1" sh -ec '
    cd /disk/.rustfs.sys/config/iam
    action=$1
    for path in users/staleuser/identity.json policydb/users/staleuser.json policies/stalepolicy/policy.json; do
      case "$action" in
        save)
          test -s "$path/xl.meta"
          mkdir -p "/tmp/old/${path%/*}"
          cp -R "$path" "/tmp/old/$path" ;;
        restore)
          test ! -e "$path/xl.meta"
          mkdir -p "$path"
          cp -R "/tmp/old/$path/." "$path/"
          test -s "$path/xl.meta" ;;
        absent) test ! -e "$path/xl.meta" ;;
      esac
    done
    if [ "$action" = restore ]; then mkdir /disk/stalebucket; fi
    if [ "$action" = absent ]; then test ! -e /disk/stalebucket; fi
  ' sh "$2"
}

network_id=$(docker network create "heal-10671-${evidence##*.}")
echo "$network_id" > "$evidence/resources"
for slot in 1 2 3; do
  # Each restart replaces exactly this container's tmpfs with a blank mount.
  id=$(docker run --pull never -d --network "$network_id" --network-alias "node$slot" \
    --hostname "node$slot" -p 127.0.0.1::9000 -p 127.0.0.1::9001 --tmpfs /disk:size=2g,mode=1777 \
    -e 'NO_PROXY=*' -e 'no_proxy=*' -e RUSTFS_ADDRESS=0.0.0.0:9000 \
    -e RUSTFS_ADMIN_LEGACY_ON_S3=false -e RUSTFS_CONSOLE_ENABLE=true -e RUSTFS_CONSOLE_ADDRESS=0.0.0.0:9001 \
    -e RUSTFS_ACCESS_KEY="$access" -e RUSTFS_SECRET_KEY="$secret" -e RUSTFS_STORAGE_CLASS_STANDARD=EC:1 \
    -e RUSTFS_HEAL_ENABLED=true -e RUSTFS_HEAL_INTERVAL_SECS=5 -e RUSTFS_SCANNER_ENABLED=false \
    -e RUSTFS_HEAL_REPLACEMENT_MOUNT_ROOTS=/disk -e RUSTFS_UNSAFE_BYPASS_DISK_CHECK=false -e MINIO_CI=false \
    --entrypoint sh "$image" -ec 'test ! -e /disk/.rustfs.sys && exec rustfs "http://node{1...3}:9000/disk"')
  nodes+=("$id")
  echo "$id" >> "$evidence/resources"
  management+=("http://$(docker port "$id" 9001/tcp)")
  urls+=("http://$(docker port "$id" 9000/tcp)")
done

wait_for 120 ready
observer=${urls[1]}
admin=${management[1]}
request 200 PUT "$observer/livebucket"
dd if=/dev/zero of="$evidence/control" bs=65536 count=1 2>/dev/null
request 200 PUT "$observer/livebucket/control" --data-binary "@$evidence/control"
request 200 PUT "$observer/stalebucket"
create_user staleuser
admin_request 200 POST 'policies?policyId=stalepolicy' \
  '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::livebucket/*"]}]}'
binding='{"user":"staleuser","policies":["stalepolicy"]}'
admin_request 200 POST policyBindings:attach "$binding"
scene "${nodes[2]}" save

request 204 DELETE "$observer/stalebucket"
admin_request 200 POST policyBindings:detach "$binding"
admin_request 200 DELETE users/staleuser
admin_request 200 DELETE policies/stalepolicy
for id in "${nodes[@]}"; do scene "$id" absent; done
scene "${nodes[2]}" restore

earliest=$(date +%s)
echo "$earliest" > "$evidence/replacement-start"
docker restart -t 5 "${nodes[0]}" >/dev/null
urls[0]="http://$(docker port "${nodes[0]}" 9000/tcp)"
management[0]="http://$(docker port "${nodes[0]}" 9001/tcp)"
wait_for 180 completed
wait_for 120 ready

# Check the replacement disk before any GET can trigger read repair.
scene "${nodes[0]}" absent
docker exec "${nodes[0]}" sh -ec '
  test -s /disk/livebucket/control/xl.meta
  test -s /disk/.rustfs.sys/config/iam/format.json/xl.meta
'
for slot in "${!urls[@]}"; do
  url=${urls[slot]}
  admin=${management[slot]}
  request 200 GET "$url/livebucket/control"
  cmp "$evidence/control" "$evidence/response"
  request 404 HEAD "$url/stalebucket" --head
  for resource in users/staleuser policies/stalepolicy; do
    admin_request 404 GET "$resource"
    jq -e '.error.status == "NOT_FOUND"' "$evidence/response" >/dev/null
  done
done
admin=${management[0]}
create_user liveuser
echo 'HEAL-10671 passed'

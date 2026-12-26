#!/usr/bin/env bash
# Exercise a candidate's rendered S3 healthcheck and unmodified bootstrap entrypoint.
set -euo pipefail

source_dir=$(cd "${1:?usage: compose_readiness.sh RUSTFS_CHECKOUT [IMAGE]}" && pwd)
export TEST_IMAGE=${2:-rustfs/rustfs:1.1.0}
project="compose-ready-$(openssl rand -hex 6)"
work=$(mktemp -d "$PWD/.compose-ready.XXXXXXXX")
export TEST_FIXTURES="$work"
compose() {
    docker compose --project-name "$project" --env-file /dev/null \
        -f "$source_dir/docker-compose-simple.yml" -f "$work/override.yaml" "$@"
}
cleanup() {
    local status=$?
    if [[ -f "$work/started" ]]; then
        compose down --volumes --timeout 8 || status=1
    fi
    rm -rf "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

unset RUSTFS_TLS_PATH RUSTFS_HEALTHCHECK_HOST RUSTFS_HEALTHCHECK_CA
unset RUSTFS_S3_PORT RUSTFS_CONSOLE_PORT RUSTFS_MANAGEMENT_HOST_IP
RUSTFS_ACCESS_KEY=$(openssl rand -hex 8)
RUSTFS_SECRET_KEY=$(openssl rand -hex 16)
export RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY RUSTFS_CONSOLE_ENABLE=false
mkdir "$work/bootstrap"
cp "$source_dir/entrypoint.sh" "$work/entrypoint.sh"
cp "$source_dir/bootstrap/public-access-block.json" "$work/bootstrap/"
printf '["%s"]\n' "$project" >"$work/bootstrap/buckets.json"
cat >"$work/override.yaml" <<'YAML'
services:
  rustfs:
    image: ${TEST_IMAGE}
    container_name: ${COMPOSE_PROJECT_NAME}-app
    ports: !reset []
    restart: "no"
    environment:
      RUSTFS_BOOTSTRAP_ENDPOINT: http://127.0.0.1:9000
      RUSTFS_BOOTSTRAP_TIMEOUT: "40"
      RUSTFS_ADMIN_LEGACY_ON_S3: "false"
      NO_PROXY: "*"
      no_proxy: "*"
    volumes:
      - ${TEST_FIXTURES}/entrypoint.sh:/etc/rustfs/entrypoint.sh:ro
      - ${TEST_FIXTURES}/bootstrap:/etc/rustfs/bootstrap:ro
networks:
  rustfs-network:
    internal: true
YAML

# Compose escapes literal dollar signs when re-serializing a command.
probe=$(compose config --format json | jq -er '
    if any(.services[]; .network_mode == "host" or (.ports // [] | length) != 0) then error("host ports must stay unpublished")
    elif .services.rustfs.healthcheck.test[:3] != ["CMD","sh","-ec"] then error("unexpected healthcheck command")
    else .services.rustfs.healthcheck.test[3] end' | sed 's/\$\$/$/g')

# Keep the real shell, curl and jq. Only replace the two image binaries to observe writes.
cat >"$work/rustfs" <<'SH'
#!/bin/sh
while [ ! -f /tmp/done ]; do sleep 0.1; done
SH
cat >"$work/rc" <<'SH'
#!/bin/sh
[ "$3" = --help ] && exit 0
echo "$2" >> /tmp/calls
[ "$3" != set ] || touch /tmp/done
SH
cat >"$work/respond" <<'SH'
#!/bin/sh
read -r request
echo "$request" >> /tmp/requests
while read -r header && [ "${#header}" -gt 1 ]; do :; done
code='200 OK'
type=application/json
body='{"status":"ok","ready":true}'
case "$(cat /tmp/reply)" in
    redirect) code='302 Found'; extra='Location: /login' ;;
    html) type=text/html; body='<html>Log in</html>' ;;
    stale) extra='Age: 42' ;;
    pending) body='{"status":"ok","ready":false}' ;;
esac
printf 'HTTP/1.1 %s\r\nDate: %s\r\nContent-Type: %s\r\nConnection: close\r\n' \
    "$code" "$(date -u '+%a, %d %b %Y %H:%M:%S GMT')" "$type"
[ -z "$extra" ] || printf '%s\r\n' "$extra"
printf '\r\n%s' "$body"
SH
chmod 755 "$work" "$work/bootstrap" "$work/"{rustfs,rc,respond,entrypoint.sh}
chmod 644 "$work/bootstrap/"*.json
docker run --rm -i --network none --pull never --entrypoint sh \
    -e RUSTFS_ACCESS_KEY -e RUSTFS_SECRET_KEY -e RUSTFS_CONSOLE_ENABLE \
    -e RUSTFS_VOLUMES=/tmp/data -e RUSTFS_BOOTSTRAP_DIR=/fixture/bootstrap \
    -e RUSTFS_BOOTSTRAP_ENDPOINT=http://127.0.0.1:9000 -e RUSTFS_BOOTSTRAP_TIMEOUT=1 \
    -v "$work:/fixture:ro" -v "$work/rustfs:/usr/bin/rustfs:ro" -v "$work/rc:/usr/bin/rc:ro" \
    "$TEST_IMAGE" -se -- "$probe" <<'SH'
echo fresh >/tmp/reply
nc -lk -s 127.0.0.1 -p 9000 -e /fixture/respond &
curl -fsS --noproxy '*' --retry 2 --retry-connrefused --max-time 3 http://127.0.0.1:9000/health/ready >/dev/null
failed=0
for reply in redirect html stale pending fresh; do
    echo "$reply" >/tmp/reply
    rm -f /tmp/calls /tmp/done /tmp/requests
    if sh -ec "$1" >/dev/null 2>&1; then healthy=yes; else healthy=no; fi
    if timeout 8 /fixture/entrypoint.sh rustfs >/tmp/log 2>&1; then bootstrapped=yes; else bootstrapped=no; fi
    calls=$(paste -sd, /tmp/calls 2>/dev/null || true)
    echo "$reply healthy=$healthy bootstrapped=$bootstrapped writes=${calls:-none}"
    [ "$(wc -l </tmp/requests)" = 2 ] && [ "$(grep -c '^GET /health/ready ' /tmp/requests)" = 2 ] || failed=1
    if [ "$reply" = fresh ]; then
        [ "$healthy:$bootstrapped:$calls" = yes:yes:create,public-access-block ] || failed=1
    else
        [ "$healthy:$bootstrapped" = no:no ] && [ ! -e /tmp/calls ] && grep -q 'did not become ready' /tmp/log || failed=1
    fi
done
exit "$failed"
SH

touch "$work/started"
compose up -d --wait --wait-timeout 65 --no-build --pull never
docker inspect "$project-app" --format '{{json .State.Health}}' |
    jq -e '.Status == "healthy" and .FailingStreak == 0 and .Log[-1].ExitCode == 0' >/dev/null
compose exec -T rustfs sh -se -- "$project" <<'SH'
[ "$RUSTFS_CONSOLE_ENABLE" = false ] || { echo "Console must be disabled" >&2; exit 1; }
export RC_CONFIG_DIR=$(mktemp -d)
export RC_HOST_probe="http://$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY@127.0.0.1:9000"
# Docker health can turn green before the entrypoint finishes bootstrapping.
for attempt in 1 2 3 4 5; do
    if /usr/bin/rc bucket public-access-block get "probe/$1" --json >/tmp/readback.json &&
        jq -e --arg bucket "$1" '
            .status == "success" and .data.bucket == $bucket and .data.operation == "get" and .data.configuration == {
              block_public_acls: true, ignore_public_acls: true, block_public_policy: true, restrict_public_buckets: true
            }' /tmp/readback.json >/dev/null; then
        echo "PASS compose.readiness-bootstrap: healthy with Console disabled, all four public access blocks enabled"
        exit 0
    fi
    sleep 1
done
echo "Expected all four public access blocks on the bootstrap bucket" >&2
exit 1
SH

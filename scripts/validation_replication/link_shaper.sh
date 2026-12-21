#!/usr/bin/env bash
# Shape the traffic one node sends to the replication target port.
#
# Runs on a replication node, usually through `run_case.sh link`, which
# prepends the LINK_* assignments. It only ever adds or removes its own root
# qdisc (handle 5150:), so it never replaces shaping another tool installed.
# A bottleneck queues wire packets, but loopback hands the shaper 64 KiB ones:
# its MTU is 65536, and segmentation offload merges smaller segments. A queue
# of those starves single connections, so uploads fail that a real link of the
# same rate would carry. While the shaper is on lo, its MTU is 1500 and offload
# is limited to one segment; the original values are kept in LINK_STATE_DIR and
# restored on removal.
#
#   LINK_HOST     host name of the target site, resolved on this node
#   LINK_PORT     target TCP port; only packets to this port are shaped
#   LINK_ACTION   probe | shape | unshape | snapshot | events
#   LINK_RATE     shape: bytes per second
#   LINK_SINCE    events: journal start, seconds since the epoch
#   LINK_MATCH    events: text every counted line must contain (a bucket name)
#   LINK_SERVICE  events: systemd unit whose journal is read
#   LINK_STATE_DIR  where the original loopback settings are kept (default /run)
set -euo pipefail

SUDO=""
if [ "$(id -u)" -ne 0 ]; then SUDO="sudo -n"; fi
HANDLE="5150"
LOOPBACK_STATE="${LINK_STATE_DIR:-/run}/rustfs-link-shaper.lo"

fail() { printf 'link-shaper: %s\n' "$*" >&2; exit 1; }

require_tools() {
  local tool
  for tool in ip tc getent; do
    command -v "${tool}" >/dev/null 2>&1 || fail "missing ${tool}"
  done
}

# The device that carries packets to LINK_HOST: the loopback device when the
# target runs on this node, otherwise the uplink.
link_device() {
  local peer dev
  peer="$(getent ahostsv4 "${LINK_HOST:?}" | awk 'NR == 1 { print $1 }')"
  [ -n "${peer}" ] || fail "cannot resolve ${LINK_HOST}"
  dev="$(ip -o route get "${peer}" | sed -n 's/.* dev \([^ ]*\).*/\1/p')"
  [ -n "${dev}" ] || fail "no route to ${peer}"
  printf '%s\n' "${dev}"
}

root_handle() {
  tc qdisc show dev "$1" | awk '$0 ~ / root/ { print $3; exit }'
}

# The value that follows $1 in the details of the loopback device.
loopback_setting() {
  ip -d -o link show dev lo | sed -n "s/.* $1 \\([0-9][0-9]*\\).*/\\1/p"
}

use_wire_packets() {
  local mtu segments
  [ "$1" = lo ] || return 0
  mtu="$(loopback_setting mtu)"
  segments="$(loopback_setting gso_max_segs)"
  [ -n "${mtu}" ] && [ -n "${segments}" ] || return 1
  printf '%s %s\n' "${mtu}" "${segments}" | ${SUDO} tee "${LOOPBACK_STATE}" >/dev/null || return 1
  ${SUDO} ip link set dev lo mtu 1500 || return 1
  ${SUDO} ip link set dev lo gso_max_segs 1 || return 1
}

restore_loopback() {
  local mtu segments
  [ "$1" = lo ] || return 0
  ${SUDO} test -f "${LOOPBACK_STATE}" || return 0
  read -r mtu segments <<<"$(${SUDO} cat "${LOOPBACK_STATE}")"
  ${SUDO} ip link set dev lo mtu "${mtu}" || return 1
  ${SUDO} ip link set dev lo gso_max_segs "${segments}" || return 1
  ${SUDO} rm -f "${LOOPBACK_STATE}"
}

remove_own() {
  if [ "$(root_handle "$1")" = "${HANDLE}:" ]; then
    ${SUDO} tc qdisc del dev "$1" root handle "${HANDLE}:" || return 1
  fi
  restore_loopback "$1"
}

# rate: bytes per second. Only TCP packets to LINK_PORT enter class :10;
# everything else misses the filter and bypasses the shaper (default 99 has
# no class). The burst covers one 64 KiB GSO packet, and the FIFO holds about
# 0.16 s of queue at 1.6 MB/s, like a slow uplink.
install() {
  local dev="$1" rate="$2" burst=131072
  case "${rate}" in ''|*[!0-9]*) fail "invalid rate: ${rate}" ;; esac
  [ "${rate}" -gt 0 ] || fail "invalid rate: ${rate}"
  # Callers test the result, which disables errexit here: check every step.
  use_wire_packets "${dev}" || return 1
  ${SUDO} tc qdisc add dev "${dev}" root handle "${HANDLE}:" htb default 99 || return 1
  ${SUDO} tc class add dev "${dev}" parent "${HANDLE}:" classid "${HANDLE}:10" htb \
    rate "$((rate * 8))bit" ceil "$((rate * 8))bit" burst "${burst}" cburst "${burst}" || return 1
  ${SUDO} tc qdisc add dev "${dev}" parent "${HANDLE}:10" handle "$((HANDLE + 10)):" bfifo limit 262144 || return 1
  ${SUDO} tc filter add dev "${dev}" parent "${HANDLE}:" protocol ip prio 1 u32 \
    match ip protocol 6 0xff match ip dport "${LINK_PORT:?}" 0xffff flowid "${HANDLE}:10" || return 1
}

main() {
  local dev root
  case "${LINK_ACTION:?}" in
    probe)
      require_tools
      ${SUDO} true || fail "passwordless sudo unavailable"
      dev="$(link_device)"
      remove_own "${dev}"
      root="$(root_handle "${dev}")"
      case "${root}" in
        ''|0:) ;;
        *) fail "${dev} already has root qdisc ${root}; refusing to replace it" ;;
      esac
      # Install and remove the real shaper once: this proves htb, bfifo and
      # u32 are available before the case creates any load.
      if ! install "${dev}" 1000000; then
        remove_own "${dev}" || true
        fail "${dev} cannot install the htb/bfifo/u32 shaper"
      fi
      remove_own "${dev}"
      printf 'dev=%s probe=ok\n' "${dev}"
      ;;
    shape)
      require_tools
      dev="$(link_device)"
      remove_own "${dev}"
      if ! install "${dev}" "${LINK_RATE:?}"; then
        remove_own "${dev}" || true
        fail "${dev} could not install the shaper"
      fi
      printf 'dev=%s shaped=%s\n' "${dev}" "${LINK_RATE}"
      ;;
    unshape)
      if ! command -v tc >/dev/null 2>&1; then
        printf 'unshaped: tc unavailable, nothing installed\n'
        return 0
      fi
      dev="$(link_device)"
      remove_own "${dev}"
      [ "$(root_handle "${dev}")" != "${HANDLE}:" ] || fail "${dev} still has the shaper"
      ! ${SUDO} test -f "${LOOPBACK_STATE}" || fail "${dev} settings were not restored"
      printf 'dev=%s unshaped\n' "${dev}"
      ;;
    snapshot)
      dev="$(link_device)"
      printf 'dev=%s\n' "${dev}"
      tc -s qdisc show dev "${dev}"
      tc -s class show dev "${dev}"
      ;;
    events)
      local journal offline failed
      journal="$(${SUDO} journalctl -o cat -u "${LINK_SERVICE:?}" --since "@${LINK_SINCE:?}")"
      offline="$(awk -v m="${LINK_MATCH:?}" 'index($0, m) && index($0, "target_offline") { n++ } END { print n + 0 }' <<<"${journal}")"
      failed="$(awk -v m="${LINK_MATCH}" 'index($0, m) && (index($0, "replication_object_failed") || index($0, "replication_resync_target_operation_failed")) { n++ } END { print n + 0 }' <<<"${journal}")"
      printf '{"offline": %s, "failed": %s}\n' "${offline}" "${failed}"
      ;;
    *) fail "unknown action: ${LINK_ACTION}" ;;
  esac
}

main

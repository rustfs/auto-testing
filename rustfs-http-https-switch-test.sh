#!/usr/bin/env bash
# Copyright 2024 RustFS Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# rustfs-http-https-switch-test.sh
# Runner wrapper for test_http_https_protocol_switch.py supporting both:
# - Offline/hermetic pytest contract & lifecycle verification
# - Live distributed cluster verification via --live-config or --live-endpoints

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY_TEST="${SCRIPT_DIR}/test_http_https_protocol_switch.py"

resolve_python() {
  if [ -n "${RUSTFS_PYTHON:-}" ] && [ -x "${RUSTFS_PYTHON}" ]; then
    printf '%s\n' "${RUSTFS_PYTHON}"
    return 0
  fi
  local venv_py="/Users/kevin/.gemini/antigravity/scratch/rustfs-rsi-harness/.venv/bin/python"
  if [ -x "${venv_py}" ]; then
    printf '%s\n' "${venv_py}"
    return 0
  fi
  if command -v python3 >/dev/null 2>&1; then
    command -v python3
    return 0
  fi
  printf 'ERROR: no suitable python3 interpreter found\n' >&2
  return 1
}

usage() {
  cat <<'EOF'
Usage:
  ./rustfs-http-https-switch-test.sh [options]

Modes:
  (default)                   Run offline/hermetic pytest contract & lifecycle tests
  --unit                      Run offline/hermetic pytest suite explicitly
  --live-config <path>        Run live protocol-switch suite using JSON config file
  --live-endpoints <urls>     Run live verification against comma-separated endpoints
                              (forwards remaining CLI options to test_http_https_protocol_switch.py)
  -h, --help                  Show this help message
EOF
}

PYTHON_BIN="$(resolve_python)"
MODE="unit"
LIVE_CONFIG="${RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG:-}"
LIVE_ENDPOINTS=""
FORWARD_ARGS=()

while [ "$#" -gt 0 ]; do
  case "$1" in
    --unit|--offline)
      MODE="unit"
      shift
      ;;
    --live-config)
      [ "$#" -ge 2 ] || { echo "ERROR: --live-config requires a file path" >&2; exit 2; }
      MODE="live-config"
      LIVE_CONFIG="$2"
      shift 2
      ;;
    --live-endpoints)
      [ "$#" -ge 2 ] || { echo "ERROR: --live-endpoints requires comma-separated URLs" >&2; exit 2; }
      MODE="live-endpoints"
      LIVE_ENDPOINTS="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      FORWARD_ARGS+=("$1")
      shift
      ;;
  esac
done

case "${MODE}" in
  unit)
    exec "${PYTHON_BIN}" -m pytest -v "${PY_TEST}" "${FORWARD_ARGS[@]+"${FORWARD_ARGS[@]}"}"
    ;;
  live-config)
    export RUSTFS_LIVE_PROTOCOL_SWITCH_CONFIG="${LIVE_CONFIG}"
    exec "${PYTHON_BIN}" "${PY_TEST}" --live-config "${LIVE_CONFIG}" "${FORWARD_ARGS[@]+"${FORWARD_ARGS[@]}"}"
    ;;
  live-endpoints)
    exec "${PYTHON_BIN}" "${PY_TEST}" --live-endpoints "${LIVE_ENDPOINTS}" "${FORWARD_ARGS[@]+"${FORWARD_ARGS[@]}"}"
    ;;
  *)
    echo "ERROR: unknown mode ${MODE}" >&2
    exit 2
    ;;
esac

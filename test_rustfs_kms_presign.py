#!/usr/bin/env python3
"""Run the presigned KMS case against deterministic command fakes."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).with_name('rustfs-kms-test.sh').read_text()
CASE = SCRIPT[SCRIPT.index('test_kms317() {'):SCRIPT.index('\ntest_kms318() {')]


def shell_function(name):
    start = SCRIPT.index(f'\n{name}() {{') + 1
    return SCRIPT[start:SCRIPT.index('\n}\n', start) + 3]


HARNESS = r'''
set -uo pipefail
kid=k317
ENDPOINT=http://localhost:9000
REGION=us-east-1
kms_create_key() { KMS_KEY_ID=k317; }
new_bucket() { :; }
rm_bucket() { :; }
make_test_file() { printf test > "$1"; }
kms_sse_put() { :; }
kms_sse_get() { cp "${TEST_TMP}/kms-f1" "$3"; }
md5_of_file() { cksum < "$1"; }
assert_aws_ok() { return 0; }
assert_rc_ok() { [ "$RC_CODE" -eq 0 ]; }
aws() { printf 'http://localhost:9000/get-only'; }
rc_run() {
  [ "$*" = 'object share local/kms317-b1/up --upload --expire 5m --json' ] || return 1
  RC_CODE=0
  RC_OUT='{"url":"http://localhost:9000/put-only"}'
  if [ "$SCENARIO" = missing-url ]; then RC_OUT='{}'; fi
}
aws_run() {
  case "$2" in
    put-bucket-encryption)
      printf '%s' "${@: -1}" | jq -e '.Rules[0].ApplyServerSideEncryptionByDefault == {SSEAlgorithm:"aws:kms",KMSMasterKeyID:"k317"}' >/dev/null || return 1
      ;;
    head-object)
      AWS_OUT='{"ServerSideEncryption":"aws:kms","SSEKMSKeyId":"k317"}'
      if [ "$SCENARIO" = plaintext ]; then AWS_OUT='{}'; fi
      if [ "$SCENARIO" = wrong-key ]; then AWS_OUT='{"ServerSideEncryption":"aws:kms","SSEKMSKeyId":"other"}'; fi
      ;;
    *) return 1 ;;
  esac
}
curl() {
  if [[ " $* " == *' -X PUT '* ]]; then
    [ "${@: -1}" = http://localhost:9000/put-only ] || return 1
    if [ "$SCENARIO" = upload-failure ]; then return 22; fi
  else
    cp "${TEST_TMP}/kms-f1" "${@: -1}"
  fi
}
'''

class PresignCaseTest(unittest.TestCase):
    def run_case(self, scenario):
        with tempfile.TemporaryDirectory() as tmp:
            return subprocess.run(['bash', '-c', HARNESS + CASE + '\nif test_kms317; then exit 0; else exit 1; fi'], env={**os.environ, 'TEST_TMP': tmp, 'SCENARIO': scenario}, capture_output=True, text=True)

    def test_put_signature_and_kms_metadata(self):
        result = self.run_case('success')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_configure_failure_envelope_is_not_accepted(self):
        case = shell_function('kms_control_refused') + shell_function('test_kms109')
        harness = r'''
set -uo pipefail
KMS_BACKEND=vault-kv2
VAULT_ADDRESS=http://fixture:8200
VAULT_TOKEN=fixture
VAULT_KV_MOUNT=secret
VAULT_KEY_PATH_PREFIX=rustfs
KMS_DEFAULT_KEY_ID=default
admin_api() {
  if [[ "$*" == *Bogus* ]]; then
    printf 400 > "$TEST_TMP/code"; printf 'invalid backend'
  elif [ "$2" = apiCapabilities ]; then
    printf 200 > "$TEST_TMP/code"; printf '{"methods":["GetKms","ConfigureKms","StopKms"]}'
  elif [ "$2" = kms ]; then
    printf 200 > "$TEST_TMP/code"; printf '{"etag":"current"}'
  elif [ "$2" = kms:stop ]; then
    jq -e '.etag == "current" and (.requestId | length == 36)' <<< "$4" >/dev/null || return 1
    printf 200 > "$TEST_TMP/code"; printf '{"state":"CONFIGURED"}'
  elif [ "$2" = kms:configure ]; then
    printf 200 > "$TEST_TMP/code"
    printf '{"success":false,"message":"Cannot configure KMS while it is running"}'
  else
    printf 200 > "$TEST_TMP/code"; printf '{"backend_status":"healthy"}'
  fi
}
admin_api_code() { cat "$TEST_TMP/code"; }
rc_run() { RC_CODE=0; }
assert_rc_ok() { [ "$RC_CODE" -eq 0 ]; }
'''
        with tempfile.TemporaryDirectory() as tmp:
            result = subprocess.run(['bash', '-c', harness + case + '\nif test_kms109; then exit 0; else exit 1; fi'], env={**os.environ, 'TEST_TMP': tmp}, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn('configure accepted unreachable', result.stdout)
        self.assertEqual(result.stderr, '')

    def test_reject_invalid_uploads(self):
        for scenario in ('missing-url', 'plaintext', 'wrong-key', 'upload-failure'):
            with self.subTest(scenario=scenario):
                self.assertNotEqual(self.run_case(scenario).returncode, 0)


CONTROL_HARNESS = r'''
set -uo pipefail
KMS_BACKEND=vault-kv2
VAULT_ADDRESS=http://fixture:8200
VAULT_TOKEN=fixture
VAULT_KV_MOUNT=secret
VAULT_KEY_PATH_PREFIX=rustfs
KMS_DEFAULT_KEY_ID=default
NODES=(fixture)
REFUSAL='{"error":{"status":"FAILED_PRECONDITION"}}'
reply() { printf '%s' "$1" > "$TEST_TMP/code"; printf '%s' "$2"; }
admin_api() {
  printf '%s %s\n' "$1" "$2" >> "$TEST_TMP/calls"
  case "$1 $2" in
    'GET apiCapabilities')
      case "$SCENARIO" in
        empty-list) reply 200 '{"methods":[]}' ;;
        list-error) reply 503 '{}' ;;
        advertised) reply 200 '{"methods":["GetKms","ConfigureKms","StopKms"]}' ;;
        *) reply 200 '{"methods":["GetKms"]}' ;;
      esac ;;
    'GET kms')
      if [ "$SCENARIO" = stopped ]; then reply 200 '{"etag":"current","state":"CONFIGURED"}'
      else reply 200 '{"etag":"current","state":"RUNNING"}'; fi ;;
    'POST kms:configure'|'POST kms:stop')
      if [[ "${4:-}" == *Bogus* || "${4:-}" == *127.0.0.1:1* ]]; then reply 412 "$REFUSAL"; return; fi
      case "$SCENARIO" in
        accepted) reply 200 '{"name":"kms","state":"CONFIGURED","etag":"next"}' ;;
        server-error) reply 500 '{}' ;;
        other-412) reply 412 '{"error":{"status":"ABORTED"}}' ;;
        *) reply 412 "$REFUSAL" ;;
      esac ;;
    *) reply 200 '{"backend_status":"running"}' ;;
  esac
}
admin_api_code() { cat "$TEST_TMP/code"; }
sleep() { :; }
service_action() { :; }
wait_endpoint_ready() { :; }
rc_run() { RC_CODE=0; }
assert_rc_ok() { :; }
if [ "$SCENARIO" = body-failure ]; then kms_backend_configure_body() { return 1; }; fi
'''

class RefusedControlTest(unittest.TestCase):
    PASS, FAIL, UNSUPPORTED, ADVERTISED = 0, 1, 2, 3
    REFUSED = {'test_kms102': UNSUPPORTED, 'test_kms108': PASS, 'test_kms109': PASS, 'test_kms503': UNSUPPORTED}

    def run_function(self, name, scenario, arguments=''):
        with tempfile.TemporaryDirectory() as tmp:
            functions = ''.join(map(shell_function, dict.fromkeys(('kms_backend_configure_body', 'kms_control_refused', name))))
            script = functions + CONTROL_HARNESS + f'\nif {name} {arguments}; then exit 0; else exit $?; fi'
            result = subprocess.run(['bash', '-c', script], env={**os.environ, 'TEST_TMP': tmp, 'SCENARIO': scenario}, capture_output=True, text=True)
            calls = Path(tmp, 'calls')
            result.calls = calls.read_text().splitlines() if calls.exists() else []
        self.assertNotIn('command not found', result.stderr)
        return result

    def test_refusal_decides_the_verdict(self):
        for name, verdict in self.REFUSED.items():
            with self.subTest(case=name):
                result = self.run_function(name, 'refused')
                self.assertEqual(result.returncode, verdict, result.stdout + result.stderr)

    def test_contract_violation_fails_the_case(self):
        for name in self.REFUSED:
            for scenario in ('accepted', 'server-error', 'other-412', 'stopped', 'empty-list', 'list-error'):
                with self.subTest(case=name, scenario=scenario):
                    result = self.run_function(name, scenario)
                    self.assertEqual(result.returncode, self.FAIL, result.stdout + result.stderr)

    def test_unbuildable_request_fails_before_any_call(self):
        for name in ('test_kms102', 'test_kms108', 'test_kms503'):
            with self.subTest(case=name):
                result = self.run_function(name, 'body-failure')
                self.assertEqual((result.returncode, result.calls), (self.FAIL, []), result.stdout + result.stderr)

    def test_advertised_control_is_left_to_the_case(self):
        for method, resource in (('ConfigureKms', 'kms:configure'), ('StopKms', 'kms:stop')):
            with self.subTest(method=method):
                result = self.run_function('kms_control_refused', 'advertised', f'{method} {resource} {{}}')
                self.assertEqual((result.returncode, result.calls), (self.ADVERTISED, ['GET apiCapabilities']), result.stdout)


if __name__ == '__main__':
    unittest.main()

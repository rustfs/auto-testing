#!/usr/bin/env bash
# The AWS CLI can be standalone. Its presence does not imply Python can sign V5 requests.
set -euo pipefail

if python3 -c 'import boto3, botocore.auth, botocore.awsrequest' 2>/dev/null; then
  exit 0
fi
venv="$(mktemp -d "${RUNNER_TEMP}/validation-signer.XXXXXXXX")"
python3 -m venv --system-site-packages "${venv}"
"${venv}/bin/python" -m pip install -r scripts/validation_ilm/requirements.txt
"${venv}/bin/python" -c 'import boto3, botocore.auth, botocore.awsrequest'
printf '%s\n' "${venv}/bin" >> "${GITHUB_PATH}"

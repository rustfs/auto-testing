# Test report delivery

**Use this when:** changing when auto-testing functional or performance reports are published to `rustfs/performance`, receiving `formal-release-ready`, or configuring nightly report email.

## Publication rule

Reports are published to `rustfs/performance` only for a formal release. A formal release is a published GitHub Release whose tag is exactly `x.y.z`, such as `1.0.7` or `1.1.0`. A leading `v`, prereleases, drafts, and tags with a suffix such as `alpha`, `beta`, `rc`, `preview`, or `nightly` are not formal releases.

`scripts/test_report_delivery.py classify` is the detector. `scripts/publish_daily_report.py` publishes only when `REPORT_RELEASE_VERSION` is exactly `x.y.z`. Each published section records the release version, source commit, and package URL and SHA-256 when those values are present.

## Formal-release receiver

`.github/workflows/rustfs-functional-chain.yml` listens for `repository_dispatch` types `nightly-candidate-ready` and `formal-release-ready`.

`formal-release-ready` `client_payload` must contain exactly:

- `event_type`: `formal-release-ready`
- `source_repo`: `rustfs/rustfs`
- `version`: bare `x.y.z`
- `source_sha`: 40-character commit
- `package_url`: `https://github.com/rustfs/rustfs/releases/download/<version>/rustfs-linux-x86_64-gnu-v<version>.deb`
- `package_sha256`: SHA-256 of that Debian package

The receiver rejects any other payload. HTTP 204 from the upstream dispatch is only API acceptance. When `PF_TESTING_GH_TOKEN` is set, the receiver also checks that the GitHub Release is published, the tag commit matches `source_sha`, and the downloaded package matches `package_sha256`. A valid formal dispatch runs the same functional and performance suites as nightly, then publishes those reports.

## Nightly behavior

Nightly and other non-release runs still execute the tests. They do not push those reports to `rustfs/performance`. The rendered English reports are emailed instead.

Email delivery does not change the test verdict. The delivery steps use `continue-on-error`. A missing recipient list skips the send. A configured recipient list with missing SMTP settings, or an SMTP send failure, fails only the report-delivery step.

## Configuration

Set the recipient list as the GitHub Actions repository variable `TEST_REPORT_EMAIL_RECIPIENTS`. Use a comma-separated list of addresses. Do not hardcode personal addresses in workflow files.

Configure these repository secrets before expecting nightly email:

| Name | Purpose |
| --- | --- |
| `TEST_REPORT_SMTP_HOST` | SMTP server hostname |
| `TEST_REPORT_SMTP_PORT` | Optional. Defaults to `587` with STARTTLS. Use `465` for SMTPS |
| `TEST_REPORT_SMTP_USERNAME` | SMTP username |
| `TEST_REPORT_SMTP_PASSWORD` | SMTP password |
| `TEST_REPORT_EMAIL_FROM` | Envelope sender address |

Formal release publication still uses `PF_TESTING_GH_TOKEN` for `rustfs/performance`.

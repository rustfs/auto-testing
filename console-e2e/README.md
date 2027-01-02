# RustFS Console E2E Tests (Playwright)

Black-box browser tests against a live RustFS Console. The default management port is `9001`.

## Covered flows

| Case ID | Coverage |
| --- | --- |
| `CONSOLE-BKT-001` | Create a bucket and upload an object |
| `CONSOLE-BKT-002` | Reject a bucket name shorter than three characters |
| `CONSOLE-BKT-003` | Create a bucket with versioning enabled and verify the setting |
| `CONSOLE-BKT-004` | Sign in through the management listener and surface a failed V5 bucket listing without falling back to S3 |
| `CONSOLE-KV-001` | Create, list and remove an empty KV cache bucket using the management listener |
| `CONSOLE-BKT-10810` | Keep a completed estimate across progress resets and exclude it from measured totals |
| `CONSOLE-BKT-10810-V5` | Exclude unknown usage from measured totals and mark carried measurements as stale |
| `P0-BKT-001` | Preserve bucket policy input after a failed save |
| `CONSOLE-IAM-001` | Create an IAM user |
| `P0-IAM-001` | Keep the user form open and report a policy-binding failure |
| `CONSOLE-KMS-001` | Configure Local KMS, start the service, and create a key |
| `CONSOLE-OIDC-001` | Configure and validate a Keycloak OIDC provider through the Console |
| `CONSOLE-SITE-001` | Show the site replication setup state and validate required remote-site fields |
| `CONSOLE-SITE-002` | Add a remote site with ILM expiry replication enabled |
| `CONSOLE-SITE-003` | Show configured peers, health, replicated scope, and controls |
| `CONSOLE-SITE-004` | Validate and submit a peer endpoint change |
| `CONSOLE-SITE-005` | Confirm before removing a peer site |
| `CONSOLE-SITE-006` | Start resync for a remote peer |
| `CONSOLE-SITE-007` | Confirm before disabling group-wide ILM expiry replication |
| `CONSOLE-TIER-001` | Render the tier empty state and toolbar actions |
| `CONSOLE-TIER-002` | List tiers and refresh the configuration request |
| `CONSOLE-TIER-003` | Validate the tier name and create an S3 tier |
| `CONSOLE-TIER-004` | Create a GCS tier from the credentials JSON variant |
| `CONSOLE-TIER-005` | Keep the tier form open and show a backend creation error |
| `CONSOLE-TIER-006` | Validate and submit a tier key update |
| `CONSOLE-TIER-007` | Confirm before deleting a tier |
| `CONSOLE-TABLE-001` | Render the S3 Tables empty state when no buckets exist |
| `CONSOLE-TABLE-002` | Enable an existing bucket as a table bucket |
| `CONSOLE-TABLE-003` | Create a namespace in an enabled table bucket |
| `CONSOLE-TABLE-004` | Create a table in the selected namespace |
| `CONSOLE-TABLE-005` | Create a view in the selected namespace |
| `CONSOLE-TABLE-006` | Report a table catalog configuration failure |
| `CONSOLE-TABLE-007` | Confirm and drop a table from the detail view |

All cases use the `@console` and `@environment:local` Playwright tags. Each test
logs in through a shared fixture and uses unique test data.

The Keycloak settings case mocks OIDC validation and persistence responses, so it
checks the Console form and submitted configuration without requiring a live
Keycloak server. It follows the documented issuer URL, confidential client,
`openid,profile,email` scopes, callback URL, and flat `groups` claim setup; it
does not test the external Keycloak login and callback flow.

The site replication, tiered storage, and S3 Tables cases intercept the admin,
catalog, and S3 ListBuckets responses with Playwright routes. The CI runtime is
a single-node deployment with no remote peers, external tier targets, or
pre-created Iceberg catalog, so interception keeps multi-site, multi-tier, and
catalog states deterministic while the real console UI, routing, validation,
permission checks, and user feedback remain under test.

## Local usage

For the bundled compatibility suite, start a disposable RustFS 1.1.0 instance with `docker-compose-simple.yml` from the `rustfs/rustfs` checkout.

```bash
RUSTFS_ACCESS_KEY=rustfs@test RUSTFS_SECRET_KEY=rustfs@test \
  docker compose -f docker-compose-simple.yml up -d --wait
```

Run the compatibility tests from the root of this repository.

```bash
cd console-e2e
npm ci
npx playwright install --with-deps chromium
CONSOLE_URL=http://127.0.0.1:9001 \
RUSTFS_ACCESS_KEY=rustfs@test \
RUSTFS_SECRET_KEY=rustfs@test \
RUSTFS_KMS_KEY_DIR=/data/.kms \
  npm test -- --grep-invert BKT-
```

## Console E2E in CI

The [workflow](../.github/workflows/console-e2e.yml) runs on Console and scanner usage changes and on manual dispatch. It starts three isolated servers with [the CI Compose override](compose.ci.yml).

- The compatibility suite uses RustFS 1.1.0 and its bundled Console on port 9001.
- The historical AccountInfo test uses the bundled Console in the [earlier V5 build](https://github.com/rustfs/rustfs/actions/runs/52561222186) on port 19001.
- The current bucket and KV tests serve the Console export on the management origin of a [matching validation build](https://github.com/rustfs/rustfs/actions/runs/53292033751) on port 29001. The data port stays inside the container. The validation binary requires glibc 2.43, so this fixture uses Ubuntu 26.04. The historical AccountInfo fixture stays on Ubuntu 24.04. The workflow verifies both packages by SHA-256 before extraction.

For [#10810](https://github.com/rustfs/rustfs/issues/10810), the historical Console renders four AccountInfo snapshots covering partial progress, a completed estimate, a scan reset and carried usage. The current Console uses V5 bucket summaries, which expose measurements only. Its separate test checks unknown and stale measurements. Node also compares the current display helper to the pre-fix revision and checks that a reset-only regression is detected.

Run the current tests against a disposable server that supports Console sessions. Use its bundled Console or set `BUCKET_CONSOLE_DIST` to the matching static export. To include both #10810 tests, point `ACCOUNT_INFO_CONSOLE_URL` at the historical server and set `RUSTFS_CONSOLE_10810=1`.

```bash
BUCKET_CONSOLE_URL=http://127.0.0.1:29001 \
RUSTFS_CONSOLE_3633=1 npm test -- tests/specs/buckets.spec.ts tests/specs/management-port-3633.spec.ts
```

`BUCKET_CONSOLE_URL` defaults to `CONSOLE_URL`. The management-only cases allow same-origin Console assets and management calls. They block and report attempts to contact the data listener, even if the page recovers.

# RustFS Console E2E Tests (Playwright)

Black-box browser tests against a live RustFS Console. The default management port is `9001`.

## Covered flows

| Case ID | Coverage |
| --- | --- |
| `CONSOLE-BKT-001` | Create a bucket and upload an object |
| `CONSOLE-BKT-002` | Reject a bucket name shorter than three characters |
| `CONSOLE-BKT-003` | Create a bucket with versioning enabled and verify the setting |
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

The [workflow](../.github/workflows/console-e2e.yml) runs on Console and scanner usage changes and on manual dispatch. It starts two isolated servers with [the CI Compose override](compose.ci.yml).

- The compatibility suite uses RustFS 1.1.0 and its bundled Console on port 9001.
- The bucket suite uses the SHA-256 verified [RustFS build](https://github.com/rustfs/rustfs/actions/runs/52561222186) on port 19001. RustFS 1.1.0 returns 501 during Admin V5 discovery. The current Console export uses the same S3 and STS endpoint as the server's embedded UI. Login and permission checks stay live.

For [#10810](https://github.com/rustfs/rustfs/issues/10810), the bundled Console on the bucket server renders four AccountInfo snapshots covering partial progress, a completed estimate, a scan reset and carried usage. The current Console uses V5 bucket summaries, which expose measurements only. Its separate test checks unknown and stale measurements. Node also compares the current display helper to the pre-fix revision and checks that a reset-only regression is detected.

To run the bucket tests locally, use a V5 server with the matching bundled Console. Set `CONSOLE_SOURCE` to a checkout of `rustfs/console`. With the CI ports and the credentials above, run these commands from `console-e2e` with Node 22 and the Console's pnpm version.

```bash
(cd "$CONSOLE_SOURCE" && pnpm ci && \
  NEXT_PUBLIC_S3_ENDPOINT=http://127.0.0.1:19000 \
  NEXT_PUBLIC_STS_ENDPOINT=http://127.0.0.1:19000 pnpm build)
BUCKET_CONSOLE_URL=http://127.0.0.1:19001 \
BUCKET_CONSOLE_DIST="$CONSOLE_SOURCE/out/rustfs/console" \
RUSTFS_CONSOLE_10810=1 npm test -- tests/specs/bucket
```

`BUCKET_CONSOLE_URL` defaults to `CONSOLE_URL`. Without `BUCKET_CONSOLE_DIST`, all bucket tests use the bundled UI. Set `RUSTFS_CONSOLE_10810=1` to include both usage tests.

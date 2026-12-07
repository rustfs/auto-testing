# Upgrade and expansion validation

Run **RustFS Upgrade and Expansion** in GitHub Actions with `from_version` and `to_version`. Use release tags such as `1.0.0-beta.11` or `1.0.7`. Use `nightly` for the latest successful scheduled main build, `nightly:<run>:<attempt>` for a specific attempt, or `nightly@<40-character-commit>` for an exact main build. The workflow resolves the pair once. Both environments consume the same plan artifact and verify the package bytes before starting a server. The full matrix is the default.

The GitHub-hosted auto-testing job provisions independent loop-backed ext4 drives. The Aliyun job provisions a separate ECS Spot machine and runs the same multi-node fixture there. The processes in each job share one Linux host. The jobs exercise distributed RustFS processes and independent drive filesystems. Cross-machine failure domains need separate fleet coverage.

## Case coverage

| Cases | Exercise |
| --- | --- |
| `upgrade-only`, `rolling-upgrade` | Original media, full-stop upgrade, and mixed-version reads, writes and DELETE. Record protocol-version refusals during mixed operation, verify the object is still readable, and retry the deletion after every node is upgraded. |
| `hot-no-rebalance`, `hot-rebalance`, `cold-no-rebalance`, `cold-rebalance` | The four independent expansion branches, persisted boot topology, new-pool placement and historical placement or actual migration. |
| `hot-reject-and-retry` | Reject mismatched geometry, cancel maintenance, verify data and retry a valid hot expansion. |
| `fresh-target-control` | Expansion and Rebalance on the target binary with a fresh dataset. |
| `legacy-heal-hot`, `legacy-heal-cold-rebalance`, `heal-hot-rebalance`, `heal-cold` | A real write while a node is down, verified missing shards, upgrade- or expansion-side recovery and target shard evidence. |
| `scanner-hot-rebalance`, `scanner-cold` | Kill the Scanner owner after observing an active cycle, then require a new publication and readable objects. |
| `rebalance-restart`, `rebalance-concurrent-versions` | Restart the owner after observing non-zero active movement, or overwrite, remove a specific version and create a delete marker during movement. Require exact post-move inventory and contents. |
| `ilm-hot-*`, `tier-hot-*`, `replication-cold-*`, `all-features-hot-rebalance` | Lifecycle expiry with a surviving control, transition and restore using an independent tier, and bucket replication with an independent peer and outage backlog. The separate feature cases exercise both Rebalance choices. |

Each case seeds its own source-version data. Checkpoints cover the source, each upgrade step, each appended pool, fault and recovery stages, background convergence, full restart and completion of the multipart upload started on the source. Every active node must return the exact paginated current object and version inventories. The oracle checks delete markers, HEAD, full streaming SHA-256, range responses, metadata and tags. Older releases can list the S3 null version as the nil UUID. Receipts record that wire alias and require a complete read through both selectors. Success requires all selected cases and their evidence. Only the explicitly expiring fixture key may disappear during its active ILM window.

## Run an exact pair on a dedicated Linux test host

Use Docker, Python with boto3, curl, dpkg-deb, ext4 tooling and noninteractive sudo for loop devices. Fetch public release metadata and Actions artifacts with authenticated `gh`. The checked-in example pins one beta.11-to-nightly pair for deterministic manual execution.

```sh
python3 -B -m scripts.resolve_upgrade_expansion \
  --from-version 1.0.0-beta.11 --to-version nightly --output-dir resolved-upgrade

python3 -B -m scripts.validation_pool.upgrade_expansion \
  --config resolved-upgrade/plan.json --plan

python3 -B -m scripts.validation_pool.upgrade_expansion \
  --config resolved-upgrade/plan.json --evidence-dir upgrade-evidence
```

Repeat `--case` to select individual cases. A custom JSON plan can use a verified local `path` or an immutable HTTPS `url` for either version. Supported formats are `zip`, `tar.gz`, `deb`, and `binary`. Supply the SHA-256 and release version or full source commit. `pools` contains the ordered existing and appended layouts, and `existing_pools` specifies where expansion begins. Set `objects`, `object_bytes`, and `timeout_seconds` for the fixture and recovery window. Use a larger data fixture when a movement finishes before its required crash injection.

## Enable and run Aliyun

Configure a trusted Linux or macOS control host as a self-hosted Actions runner with the `rustfs-aliyun-upgrade` label. Install Alibaba Cloud CLI and Session Manager there and configure a dedicated RAM profile. Set the repository variable `ALIYUN_UPGRADE_RUN_CONFIG` to the approved Spot YAML path on that controller. Protect the `rustfs-aliyun-upgrade` environment and runner from untrusted workflows. The cloud job accepts default-branch dispatches.

Set explicit hourly and per-run budgets, ECS auto-release deadline, and `run.artifact_transport: public-download` in the Spot config. Allow enough bootstrap time to fetch packages, Docker and the fixture image. The controller checks the estimate, runs ECS DryRun before provisioning, uses temporary outbound access for bootstrap, and removes it before tests. The existing controller retains its cleanup journal and verifies resource release including after a failing test. Keep time between the configured instance deadline and the CI job timeout for recovery and evidence upload.

The same pinned plan can be used from the controller directly.

```sh
rustfs-spot run --suite upgrade-expansion --topology 1x4 \
  --config /path/to/spot-run.yaml --upgrade-plan resolved-upgrade/plan.json \
  --testing-repo "$PWD" --results-dir aliyun-evidence
```

Download `upgrade-auto-testing` and `upgrade-aliyun` from a completed run. Inspect the report and phase receipts for the actual binaries, object populations and failure stage. The ECS controller copies `upgrade-report.json` first and then fetches the compressed phase receipts and logs in `upgrade-evidence.tar.gz`. Check `run-state.json` for resource release. An absent or failing result in either environment leaves the pair unqualified.

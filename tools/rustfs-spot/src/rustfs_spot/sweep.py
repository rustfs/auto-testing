"""Global orphan sweeper for Alibaba Cloud resources tagged managed_by=rustfs-spot."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import time

from .aliyun import CloudError, LifecycleAPI
from .config import names, section
from .journal import active_locked_run_ids, write_json
from .lifecycle import (
    ABSENT,
    LEGACY_RUN_ID_TAG_KEY,
    MANAGED_BY_TAG_KEY,
    MANAGED_BY_TAG_VALUE,
    RUN_ID_TAG_KEY,
    ram_identity,
    row_tags,
    wait_for,
)
from .plan import entries, now


def parse_utc_timestamp(raw: object) -> datetime | None:
    """Parse Aliyun ISO-8601 UTC timestamps such as 2026-12-08T10:00Z or 2026-12-08T10:00:00Z."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _abandoned_local_run_ids(account: str, active_ids: set[str], lock_root: Path | None) -> set[str]:
    """Detect local pending run_id(s) whose controller process is no longer holding the flock."""
    root = lock_root or Path.home() / ".cache/rustfs-spot"
    pending_file = root / f"{account}.json"
    if not pending_file.exists():
        return set()
    try:
        owner = Path(json.loads(pending_file.read_text(encoding="utf-8"))["run_directory"])
        state = json.loads((owner / "run-state.json").read_text(encoding="utf-8"))
        run_id = state.get("run_id")
        if isinstance(run_id, str) and run_id and run_id not in active_ids:
            return {run_id}
    except (OSError, KeyError, json.JSONDecodeError, TypeError):
        return set()
    return set()


def _tag_filter_params() -> dict[str, str]:
    return {
        "Tag.1.Key": MANAGED_BY_TAG_KEY,
        "Tag.1.Value": MANAGED_BY_TAG_VALUE,
    }


def _describe_tagged(api: LifecycleAPI, region: str, kind: str) -> list[dict]:
    query_map = {
        "instance": ("ecs", "DescribeInstances", "Instances", "Instance"),
        "disk": ("ecs", "DescribeDisks", "Disks", "Disk"),
        "security_group": ("ecs", "DescribeSecurityGroups", "SecurityGroups", "SecurityGroup"),
    }
    service, operation, wrapper, label = query_map[kind]
    try:
        response = api.query(service, operation, region, PageSize=100, **_tag_filter_params())
    except CloudError as error:
        if error.code in ABSENT:
            return []
        raise
    rows = entries(response, wrapper, label)
    filtered: list[dict] = []
    for row in rows:
        tags = row_tags(row)
        # Keep rows whose explicit tags confirm managed_by=rustfs-spot (or if the mock API omitted Tags after tag filtering).
        if not tags or tags.get(MANAGED_BY_TAG_KEY) == MANAGED_BY_TAG_VALUE:
            filtered.append(row)
    return filtered


def _classify_resource(
    kind: str,
    region: str,
    row: dict,
    *,
    now_utc: datetime,
    max_age_minutes: int,
    active_run_ids: set[str],
    abandoned_run_ids: set[str],
) -> dict:
    id_field = {"instance": "InstanceId", "disk": "DiskId", "security_group": "SecurityGroupId"}[kind]
    name_field = {"instance": "InstanceName", "disk": "DiskName", "security_group": "SecurityGroupName"}[kind]
    tags = row_tags(row)
    run_id = tags.get(RUN_ID_TAG_KEY) or tags.get(LEGACY_RUN_ID_TAG_KEY) or ""
    created_raw = row.get("CreationTime")
    created_dt = parse_utc_timestamp(created_raw)
    age_minutes = round((now_utc - created_dt).total_seconds() / 60.0, 2) if created_dt is not None else None

    release_raw = row.get("AutoReleaseTime") if kind == "instance" else None
    release_dt = parse_utc_timestamp(release_raw)
    release_expired = release_dt is not None and release_dt <= now_utc

    has_active_lock = bool(run_id and run_id in active_run_ids)
    is_abandoned = bool(run_id and run_id in abandoned_run_ids)

    reason = "within_grace_window"
    is_orphan = False
    if has_active_lock and not release_expired:
        reason = "active_lock_protected"
        is_orphan = False
    elif release_expired:
        reason = "auto_release_expired"
        is_orphan = True
    elif is_abandoned:
        reason = "abandoned_local_lock"
        is_orphan = True
    elif age_minutes is None:
        reason = "missing_creation_time_unlocked"
        is_orphan = True
    elif age_minutes >= max_age_minutes:
        reason = "age_exceeded"
        is_orphan = True

    return {
        "kind": kind,
        "region": region,
        "id": row.get(id_field),
        "name": row.get(name_field),
        "status": row.get("Status"),
        "run_id": run_id or None,
        "creation_time": created_raw,
        "auto_release_time": release_raw,
        "age_minutes": age_minutes,
        "has_active_lock": has_active_lock,
        "is_orphan": is_orphan,
        "reason": reason,
        "instance_id": row.get("InstanceId") if kind == "disk" else None,
    }


def _resolve_sweep_targets(
    config: dict,
    profile_override: str | None,
    region_overrides: list[str] | None,
) -> tuple[str, tuple[str, ...], object]:
    cloud = section(config, "cloud")
    profile_name = profile_override or cloud.get("profile")
    if not isinstance(profile_name, str) or not profile_name.strip():
        raise ValueError("Set cloud.profile or pass --profile for sweep.")
    configured_raw = cloud.get("regions")
    if region_overrides:
        regions = tuple(dict.fromkeys(region_overrides))
    elif configured_raw:
        regions = names(configured_raw, "cloud.regions", r"[a-z][a-z0-9-]+")
    else:
        raise ValueError("Provide at least one --region or configure cloud.regions for sweep.")
    return profile_name, regions, cloud.get("expected_account_id")


def execute_sweep(
    config: dict,
    *,
    profile: str | None = None,
    regions: list[str] | None = None,
    max_age_minutes: int = 120,
    dry_run: bool = False,
    proof_out: Path | None = None,
    api: LifecycleAPI | None = None,
    now_utc: datetime | None = None,
    lock_root: Path | None = None,
) -> tuple[int, dict]:
    """Scan tagged Aliyun ECS resources, sweep leaked orphans, and emit zero-residual proof."""
    if max_age_minutes < 0:
        raise ValueError("--max-age-minutes must be >= 0.")
    profile_name, target_regions, expected_account = _resolve_sweep_targets(config, profile, regions)
    client = api or LifecycleAPI(profile_name)
    identity = ram_identity(client, expected_account)
    ref_now = now_utc or datetime.now(timezone.utc)
    active_run_ids = active_locked_run_ids(identity["account"], lock_root=lock_root)
    abandoned_run_ids = _abandoned_local_run_ids(identity["account"], active_run_ids, lock_root)

    discovered: dict[str, list[dict]] = {"instances": [], "disks": [], "security_groups": []}
    orphans: dict[str, list[dict]] = {"instances": [], "disks": [], "security_groups": []}
    terminated: dict[str, list[dict]] = {"instances": [], "disks": [], "security_groups": []}
    errors: list[dict] = []

    kind_to_bucket = {"instance": "instances", "disk": "disks", "security_group": "security_groups"}

    # Phase 1: Discover and classify all managed_by=rustfs-spot resources across target regions.
    for region in target_regions:
        for kind in ("instance", "disk", "security_group"):
            bucket = kind_to_bucket[kind]
            rows = _describe_tagged(client, region, kind)
            for row in rows:
                item = _classify_resource(
                    kind,
                    region,
                    row,
                    now_utc=ref_now,
                    max_age_minutes=max_age_minutes,
                    active_run_ids=active_run_ids,
                    abandoned_run_ids=abandoned_run_ids,
                )
                discovered[bucket].append(item)
                if item["is_orphan"]:
                    orphans[bucket].append(item)

    # Phase 2: Terminate leaked resources unless --dry-run.
    if not dry_run:
        for region in target_regions:
            region_instances = [item for item in orphans["instances"] if item["region"] == region and item["id"]]
            if region_instances:
                ids = [item["id"] for item in region_instances]
                for start in range(0, len(ids), 100):
                    batch = ids[start : start + 100]
                    params = {f"InstanceId.{idx}": iid for idx, iid in enumerate(batch, 1)}
                    try:
                        client.query("ecs", "DeleteInstances", region, Force="true", **params)
                        for item in region_instances[start : start + 100]:
                            terminated["instances"].append(item)
                    except CloudError as error:
                        if error.code not in ABSENT:
                            errors.append({"region": region, "kind": "instance", "ids": batch, "error": str(error)})
                try:
                    wait_for(
                        lambda r=region, expected=set(ids): not any(
                            row.get("InstanceId") in expected for row in _describe_tagged(client, r, "instance")
                        ),
                        90,
                        f"orphan instance termination in {region}",
                    )
                except (TimeoutError, CloudError) as error:
                    errors.append({"region": region, "kind": "instance", "ids": ids, "error": str(error)})

            # Re-check orphan disks after instance termination (some may now be Available).
            region_disks = [item for item in orphans["disks"] if item["region"] == region and item["id"]]
            for item in region_disks:
                disk_id = item["id"]
                if item.get("status") not in (None, "Available", "Detaching") and item.get("instance_id"):
                    # Disk may already have been released via DeleteWithInstance; re-check live state.
                    live_rows = [row for row in _describe_tagged(client, region, "disk") if row.get("DiskId") == disk_id]
                    if not live_rows:
                        terminated["disks"].append(item)
                        continue
                    if live_rows[0].get("Status") != "Available":
                        continue
                try:
                    client.query("ecs", "DeleteDisk", region, DiskId=disk_id)
                    terminated["disks"].append(item)
                except CloudError as error:
                    if error.code in ABSENT:
                        terminated["disks"].append(item)
                    else:
                        errors.append({"region": region, "kind": "disk", "id": disk_id, "error": str(error)})

            region_sgs = [item for item in orphans["security_groups"] if item["region"] == region and item["id"]]
            for item in region_sgs:
                sg_id = item["id"]
                try:
                    client.query("ecs", "DeleteSecurityGroup", region, SecurityGroupId=sg_id)
                    terminated["security_groups"].append(item)
                except CloudError as error:
                    if error.code in ABSENT:
                        terminated["security_groups"].append(item)
                    else:
                        errors.append({"region": region, "kind": "security_group", "id": sg_id, "error": str(error)})

    # Phase 3: Re-query Aliyun ECS to verify zero-residual state.
    residual: dict[str, list[dict]] = {"instances": [], "disks": [], "security_groups": []}
    total_tagged_after = {"instances": 0, "disks": 0, "security_groups": 0}
    if dry_run:
        residual = {k: list(v) for k, v in orphans.items()}
        total_tagged_after = {k: len(v) for k, v in discovered.items()}
    else:
        for region in target_regions:
            for kind in ("instance", "disk", "security_group"):
                bucket = kind_to_bucket[kind]
                rows = _describe_tagged(client, region, kind)
                total_tagged_after[bucket] += len(rows)
                for row in rows:
                    item = _classify_resource(
                        kind,
                        region,
                        row,
                        now_utc=ref_now,
                        max_age_minutes=max_age_minutes,
                        active_run_ids=active_run_ids,
                        abandoned_run_ids=abandoned_run_ids,
                    )
                    if item["is_orphan"]:
                        residual[bucket].append(item)

    residual_instances = len(residual["instances"])
    residual_disks = len(residual["disks"])
    residual_sgs = len(residual["security_groups"])
    zero_residual_verified = (
        residual_instances == 0
        and residual_disks == 0
        and residual_sgs == 0
        and len(errors) == 0
    )

    proof = {
        "schema_version": 1,
        "command": "rustfs-spot sweep",
        "generated_at_utc": now(),
        "account": identity["account"],
        "identity": identity,
        "profile": profile_name,
        "regions": list(target_regions),
        "tag_filter": {MANAGED_BY_TAG_KEY: MANAGED_BY_TAG_VALUE},
        "max_age_minutes": max_age_minutes,
        "dry_run": dry_run,
        "active_locked_run_ids": sorted(active_run_ids),
        "discovered": discovered,
        "orphan_candidates": orphans,
        "terminated": terminated,
        "total_tagged_after": total_tagged_after,
        "residual_instances": residual_instances,
        "residual_disks": residual_disks,
        "residual_security_groups": residual_sgs,
        "residual_resources": residual,
        "errors": errors,
        "zero_residual_verified": zero_residual_verified,
    }

    if proof_out is not None:
        proof_path = proof_out.expanduser().resolve()
        proof_path.parent.mkdir(parents=True, exist_ok=True)
        write_json(proof_path, proof)

    if dry_run:
        return 0, proof
    return (0 if zero_residual_verified else 4), proof


"""Incremental, resumable Silver/Gold publication.

Data layout remains business-oriented:
  wildfire-silver/{dimensions,facts,integrated,...}/...
  wildfire-gold/{ml,dashboard,serving_v2,predictions}/...

Publication state is stored separately in wildfire-metadata.

Rules:
- No Bronze writes.
- No automatic deletes.
- No automatic replacement of published partitions.
- Resume incomplete units using pending manifests.
- New partitions are allowed.
- Existing complete units are immutable.
- Single-writer execution is required.
"""

from __future__ import annotations

import hashlib
import logging
from pathlib import Path

from .storage import (
    client,
    json_object,
    objects,
    read_json_object,
    sha,
    upload_atomic_file,
    verify_object,
)

LOG = logging.getLogger(__name__)

ALLOWED = {
    "silver": {
        "dimensions",
        "facts",
        "integrated",
        "dashboard_v2",
        "quarantine",
    },
    "gold": {
        "ml",
        "dashboard",
        "serving_v2",
        "predictions",
    },
}


def _discover(layer, local_root):
    local_root = Path(local_root)

    if layer not in ALLOWED:
        raise ValueError(f"Unsupported layer: {layer}")

    if not local_root.is_dir():
        raise FileNotFoundError(local_root)

    files = {}

    for path in local_root.rglob("*"):
        if not path.is_file():
            continue

        relative = path.relative_to(local_root)

        if relative.parts[0] not in ALLOWED[layer]:
            continue

        if any(
            part.startswith((".", "_"))
            for part in relative.parts
        ):
            continue

        if path.name.endswith(".crc"):
            continue

        key = relative.as_posix()

        if key in files:
            raise RuntimeError(
                f"Duplicate publication key: {key}"
            )

        files[key] = path

    if not files:
        raise RuntimeError(
            f"No publishable outputs for {layer}"
        )

    return files


def _unit(key):
    """One leaf directory is one publication unit.

    For partitioned tables, this is generally a year/month/date
    partition. For unpartitioned tables, it is the table folder.
    """
    if "/" not in key:
        return key
    return key.rsplit("/", 1)[0]


def _manifest_key(layer, unit):
    value = f"{layer}/{unit}"
    digest = hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()

    return f"publication/units/{layer}/{digest}.json"


def _group_files(files):
    grouped = {}

    for key, path in files.items():
        unit = _unit(key)
        grouped.setdefault(unit, {})[key] = path

    return {
        unit: dict(sorted(members.items()))
        for unit, members in sorted(grouped.items())
    }


def _remote_index(s3, bucket):
    return {
        item["Key"]: int(item["Size"])
        for item in objects(s3, bucket)
    }


def _manifest_matches(manifest, unit, expected):
    if manifest.get("unit") != unit:
        return False

    if manifest.get("objects") != expected:
        return False

    return manifest.get("state") in (
        "pending", "complete"
    )


def plan_publish(layer, local_root, s3=None):
    """Read-only preflight; never writes MinIO objects."""
    if layer not in ALLOWED:
        raise ValueError(layer)

    s3 = s3 or client()
    bucket = f"wildfire-{layer}"

    files = _discover(layer, local_root)
    groups = _group_files(files)
    remote = _remote_index(s3, bucket)

    # Index all keys in existing leaf directories.
    remote_groups = {}

    for key in remote:
        remote_groups.setdefault(
            _unit(key), set()
        ).add(key)

    plans = []
    total_new = 0
    total_existing = 0

    for unit, members in groups.items():
        # Hash local content once during preflight.
        expected = {
            key: {
                "size": path.stat().st_size,
                "sha256": sha(path),
            }
            for key, path in members.items()
        }

        marker = _manifest_key(layer, unit)

        manifest = read_json_object(
            s3, "wildfire-metadata", marker
        )

        remote_keys = remote_groups.get(
            unit, set()
        )

        expected_keys = set(expected)

        if manifest is None:
            # Untracked objects must not be silently adopted:
            # they may be incomplete or belong to another writer.
            if remote_keys:
                raise RuntimeError(
                    f"Untracked published data at "
                    f"s3://{bucket}/{unit}. "
                    "No publication manifest exists. "
                    "Manual reconciliation is required."
                )

            state = "new"

        else:
            if not _manifest_matches(
                manifest, unit, expected
            ):
                raise RuntimeError(
                    f"Publication manifest conflict: "
                    f"s3://{bucket}/{unit}. "
                    "Existing dataset content differs "
                    "from the local publication contract."
                )

            state = manifest["state"]

            if not remote_keys.issubset(expected_keys):
                raise RuntimeError(
                    f"Unexpected object in published unit: {unit}"
                )

            if (
                state == "complete"
                and remote_keys != expected_keys
            ):
                raise RuntimeError(
                    f"Completed unit has missing objects: {unit}"
                )

        existing = []
        missing = []

        for key, path in members.items():
            info = expected[key]

            if key not in remote:
                missing.append(key)
                continue

            if remote[key] != info["size"]:
                raise RuntimeError(
                    f"Size conflict: s3://{bucket}/{key}"
                )

            verify_object(
                s3,
                path,
                bucket,
                key,
                expected_sha256=info["sha256"],
            )

            existing.append(key)

        if state == "complete" and missing:
            raise RuntimeError(
                f"Completed unit is incomplete: {unit}"
            )

        total_new += len(missing)
        total_existing += len(existing)

        plans.append({
            "unit": unit,
            "marker": marker,
            "state": state,
            "members": members,
            "objects": expected,
            "missing": missing,
            "existing": existing,
        })

    LOG.info(
        "%s preflight: units=%d new=%d unchanged=%d",
        layer,
        len(plans),
        total_new,
        total_existing,
    )

    return {
        "layer": layer,
        "bucket": bucket,
        "local_root": str(local_root),
        "units": plans,
        "unit_count": len(plans),
        "local_count": len(files),
        "new_count": total_new,
        "unchanged_count": total_existing,
    }


def publish(layer, local_root, run_id, plan=None, s3=None):
    """Execute a validated publish plan.

    Pending manifest is written before uploading any unit files.
    Retrying the same dataset resumes a pending unit safely.
    """
    if layer not in ALLOWED:
        raise ValueError(layer)

    s3 = s3 or client()

    if plan is None:
        plan = plan_publish(
            layer, local_root, s3=s3
        )

    if plan["layer"] != layer:
        raise ValueError("Publication plan layer mismatch")

    if Path(plan["local_root"]).resolve() != Path(
        local_root
    ).resolve():
        raise ValueError(
            "Publication plan source mismatch"
        )

    bucket = plan["bucket"]
    results = []

    for index, unit_plan in enumerate(
        plan["units"], start=1
    ):
        unit = unit_plan["unit"]
        marker = unit_plan["marker"]
        expected = unit_plan["objects"]
        members = unit_plan["members"]

        state_doc = {
            "schema_version": 1,
            "layer": layer,
            "bucket": bucket,
            "unit": unit,
            "objects": expected,
            "state": "pending",
        }

        # Recheck before writing, in case storage changed
        # after the preflight plan was constructed.
        current = read_json_object(
            s3, "wildfire-metadata", marker
        )

        if current is not None:
            if not _manifest_matches(
                current, unit, expected
            ):
                raise RuntimeError(
                    f"Concurrent publication conflict: {unit}"
                )

            if current["state"] == "complete":
                for key, path in members.items():
                    verify_object(
                        s3,
                        path,
                        bucket,
                        key,
                        expected_sha256=expected[key]["sha256"],
                    )

                    results.append({
                        "bucket": bucket,
                        "key": key,
                        "size": expected[key]["size"],
                        "sha256": expected[key]["sha256"],
                        "status": "unchanged",
                    })
                continue
        else:
            # Mark the intended full set of objects BEFORE
            # the first upload, so retries can safely resume.
            json_object(
                s3,
                "wildfire-metadata",
                marker,
                state_doc,
            )

        for key, path in members.items():
            info = expected[key]

            # This handles files uploaded before a network
            # interruption without overwriting them.
            result = upload_atomic_file(
                s3,
                path,
                bucket,
                key,
                if_exists="verify",
                expected_sha256=info["sha256"],
            )

            results.append(result)

        # Verify the complete unit after upload.
        for key, path in members.items():
            ok = verify_object(
                s3,
                path,
                bucket,
                key,
                expected_sha256=expected[key]["sha256"],
            )

            if not ok:
                raise RuntimeError(
                    f"Missing published object: {key}"
                )

        # Mark the unit complete only after verification.
        state_doc["state"] = "complete"

        json_object(
            s3,
            "wildfire-metadata",
            marker,
            state_doc,
        )

        LOG.info(
            "Published %s unit %d/%d: %s",
            layer,
            index,
            len(plan["units"]),
            unit,
        )

    uploaded = sum(
        item["status"] == "uploaded"
        for item in results
    )
    unchanged = len(results) - uploaded

    summary = {
        "run_id": run_id,
        "layer": layer,
        "bucket": bucket,
        "status": "complete",
        "unit_count": plan["unit_count"],
        "total_objects": len(results),
        "uploaded": uploaded,
        "unchanged": unchanged,
        "objects": results,
    }

    json_object(
        s3,
        "wildfire-metadata",
        f"manifests/{layer}/{run_id}.json",
        summary,
    )

    return results

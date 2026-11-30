"""Immutable fixture publication and transformation lineage manifests."""
from __future__ import annotations

import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping


def sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def write_fixture_parquet(frame, output_root: str | Path, relative_path: str, *, job_name: str, job_version: str, output_version: str, input_versions: Mapping[str, str], input_paths: Mapping[str, str], expected_columns: tuple[str, ...] | None = None, dry_run: bool = False) -> tuple[Path, Path]:
    """Write create-only Parquet and manifest under a dedicated test_fixture prefix."""
    root = Path(output_root).resolve()
    rel = Path(relative_path)
    if rel.is_absolute() or ".." in rel.parts or not rel.parts or rel.parts[0] != "test_fixture":
        raise ValueError("fixture output must be a relative path below test_fixture/")
    target = (root / rel).resolve()
    if root not in target.parents:
        raise ValueError("output escaped configured fixture root")
    manifest = target.with_suffix(target.suffix + ".manifest.json")
    if target.exists() or manifest.exists():
        raise FileExistsError("published fixture output is immutable; use a new run/version path")
    if not job_version or not output_version or not input_versions:
        raise ValueError("explicit job, input and output versions are required")
    if expected_columns is not None and tuple(frame.columns) != tuple(expected_columns):
        raise ValueError("output columns do not match explicit schema contract")
    if dry_run:
        return target, manifest
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = target.with_name(target.name + f".{uuid.uuid4().hex}.partial")
    manifest_temp = manifest.with_name(manifest.name + f".{uuid.uuid4().hex}.partial")
    created_target = False
    meta = {
        "job_name": job_name, "job_version": job_version, "output_version": output_version,
        "provenance": "test_fixture", "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_versions": dict(input_versions), "input_paths": dict(input_paths),
        "output_path": str(target), "output_rows": int(len(frame)),
        "output_columns": list(frame.columns),
        "lineage": {"inputs": list(input_paths), "transformation": job_name},
    }
    try:
        frame.to_parquet(temp, index=False)
        meta["output_sha256"] = sha256_file(temp)
        # Hard-link publication is atomic and create-only on the same volume.
        os.link(temp, target)
        created_target = True
        temp.unlink()
        with manifest_temp.open("x", encoding="utf-8") as f:
            json.dump(meta, f, indent=2, ensure_ascii=False, default=str)
        os.link(manifest_temp, manifest)
    except Exception:
        if created_target and not manifest.exists():
            target.unlink(missing_ok=True)
        raise
    finally:
        temp.unlink(missing_ok=True)
        manifest_temp.unlink(missing_ok=True)
    return target, manifest


def validate_station_day_keys(frame, table_name: str, *, require_unique: bool = True) -> dict[str, int]:
    required = {"station_id", "date"}
    if not required.issubset(frame.columns):
        raise ValueError(f"{table_name} missing station-day key fields: {sorted(required - set(frame.columns))}")
    null_keys = int(frame.station_id.isna().sum() + frame.date.isna().sum())
    duplicates = int(frame.duplicated(["station_id", "date"]).sum())
    if null_keys or (require_unique and duplicates):
        raise ValueError(f"{table_name} key validation failed: null_key_cells={null_keys}, duplicate_keys={duplicates}")
    return {"rows": len(frame), "null_key_cells": null_keys, "duplicate_station_day_keys": duplicates}


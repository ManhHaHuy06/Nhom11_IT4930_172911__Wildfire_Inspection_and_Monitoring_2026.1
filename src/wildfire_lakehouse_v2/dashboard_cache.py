"""Read-only, checksum-verified local cache for the legacy Streamlit dashboard."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable


@dataclass(frozen=True)
class DashboardObject:
    bucket: str
    key: str
    relative_path: str
    size_bytes: int
    sha256: str


def _manifest_objects(manifest_path: Path) -> dict[str, DashboardObject]:
    latest: dict[str, DashboardObject] = {}
    for line in manifest_path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        if row.get("event") != "object" or row.get("status") != "copied_verified":
            continue
        source = Path(str(row.get("source_path", "")).replace("/", "\\")).name
        layer = str(row.get("layer", ""))
        relative = str(row.get("relative_path", "")).replace("\\", "/")
        # Only the specific serving objects below are selected by callers. Refuse
        # any object that does not carry the expected immutable import prefix.
        if not row.get("object_key", "").startswith("legacy_import/import_id="):
            continue
        latest[f"{layer}/{relative}"] = DashboardObject(
            bucket=str(row["bucket"]), key=str(row["object_key"]),
            relative_path=relative, size_bytes=int(row["size_bytes"]),
            sha256=str(row["sha256"]),
        )
    return latest


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def dashboard_object_contract() -> tuple[tuple[str, str], ...]:
    """Paths used by the copied dashboard; relative path is within the cache root."""
    return (
        ("gold/serving_v2/gold_system_overview.parquet", "data/gold/serving_v2/gold_system_overview.parquet"),
        ("gold/serving_v2/gold_region_overview.parquet", "data/gold/serving_v2/gold_region_overview.parquet"),
        ("gold/serving_v2/gold_forest_overview.parquet", "data/gold/serving_v2/gold_forest_overview.parquet"),
        ("gold/serving_v2/gold_region_daily.parquet", "data/gold/serving_v2/gold_region_daily.parquet"),
        ("gold/serving_v2/gold_forest_daily.parquet", "data/gold/serving_v2/gold_forest_daily.parquet"),
        ("gold/serving_v2/gold_region_monthly.parquet", "data/gold/serving_v2/gold_region_monthly.parquet"),
        ("gold/serving_v2/gold_station_latest.parquet", "data/gold/serving_v2/gold_station_latest.parquet"),
        ("gold/serving_v2/gold_prediction_region.parquet", "data/gold/serving_v2/gold_prediction_region.parquet"),
        ("gold/serving_v2/gold_prediction_forest.parquet", "data/gold/serving_v2/gold_prediction_forest.parquet"),
        ("gold/serving_v2/prediction/gold_prediction_station_historical.parquet", "data/gold/serving_v2/prediction/gold_prediction_station_historical.parquet"),
        ("gold/dashboard/gold_fire_hotspots.parquet", "data/gold/dashboard/gold_fire_hotspots.parquet"),
        ("silver/dashboard_v2/dim_region.geojson", "data/silver/dashboard_v2/dim_region.geojson"),
        ("silver/dashboard_v2/dim_forest.geojson", "data/silver/dashboard_v2/dim_forest.geojson"),
        # The legacy dashboard searches Silver for a station-day table at runtime.
        ("silver/fact_weather_daily.backup.parquet", "data/silver/fact_weather_daily.backup.parquet"),
    )


def prepare_dashboard_cache(
    *, cache_root: Path | None = None, manifest_path: Path | None = None,
    required: Iterable[tuple[str, str]] | None = None,
) -> Path:
    """Download only dashboard-required legacy objects to an isolated local cache.

    Every source object is under legacy_import. Downloads use a temporary file,
    source metadata SHA-256 and atomic replace; the source object is never changed.
    """
    root = Path(cache_root or os.environ.get(
        "V2_DASHBOARD_CACHE_DIR",
        str(Path(__file__).resolve().parents[2] / "outputs" / "dashboard_cache"),
    )).expanduser().resolve()
    manifest_path = Path(manifest_path or os.environ.get(
        "V2_LEGACY_IMPORT_MANIFEST",
        Path(__file__).resolve().parents[2] / "outputs/bootstrap/legacy_import_audit-initial.jsonl",
    ))
    manifest = _manifest_objects(manifest_path)
    selected = tuple(required or dashboard_object_contract())
    missing = [source for source, _ in selected if source not in manifest]
    if missing:
        raise RuntimeError(f"dashboard legacy import manifest is missing required objects: {missing}")

    import boto3
    client = boto3.client(
        "s3", endpoint_url=os.environ.get("V2_MINIO_ENDPOINT", "http://127.0.0.1:9000"),
        aws_access_key_id=os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY"),
        aws_secret_access_key=os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY"),
        region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"),
    )
    for source, relative in selected:
        item = manifest[source]
        destination = (root / Path(relative)).resolve()
        if root != destination and root not in destination.parents:
            raise ValueError("dashboard cache path escapes configured cache root")
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists() and destination.stat().st_size == item.size_bytes:
            if _sha256(destination) == item.sha256:
                continue
            raise RuntimeError(f"existing dashboard cache file checksum mismatch: {relative}")
        if destination.exists():
            raise RuntimeError(f"existing dashboard cache file has unexpected size: {relative}")
        descriptor, temporary_name = tempfile.mkstemp(prefix=".wildfire-dashboard-", suffix=".part", dir=destination.parent)
        os.close(descriptor)
        temporary = Path(temporary_name)
        try:
            with temporary.open("wb") as output:
                client.download_fileobj(item.bucket, item.key, output)
            if temporary.stat().st_size != item.size_bytes or _sha256(temporary) != item.sha256:
                raise RuntimeError(f"downloaded dashboard object failed size/SHA-256 verification: {relative}")
            os.replace(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)
    return root

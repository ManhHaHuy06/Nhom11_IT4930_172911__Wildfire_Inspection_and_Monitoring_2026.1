"""Approved immutable raw-object ingestion, with offline manifest planning.

Does not normalize source records: original payload is Bronze evidence.
LANDFIRE/geography require approved source files until domain crawler integration
has been verified on the target platform. No implicit downloads or replacement.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Mapping

from wildfire_lakehouse_v2.adapters.base import HttpArtifactFetcher
from wildfire_lakehouse_v2.adapters.sources import (GridMETAdapter, NOAAHMSAdapter,
    LANDFIREAdapter, USFSGeographyAdapter, GACCGeographyAdapter)

SAFE = re.compile(r"^[a-zA-Z0-9_.-]{1,120}$")
SOURCES = {"gridmet", "noaa_hms", "landfire", "usfs", "gacc"}


def _validate(conf: Mapping, source: str):
    if source not in SOURCES:
        raise ValueError("Unknown Bronze source")
    for field in ("run_id", "output_version"):
        if not SAFE.fullmatch(str(conf.get(field, ""))) or str(conf[field]) in {".", ".."}:
            raise ValueError(f"Unsafe {field}")
    if conf.get("namespace") not in {"test_fixture", "new_pipeline"}:
        raise ValueError("Unrecognized isolated namespace")
    if conf.get("namespace") == "new_pipeline" and conf.get("provenance") != "new_pipeline":
        raise ValueError("Production provenance required")


def _requests(source, conf):
    years = conf.get("years", [])
    if not isinstance(years, list) or len(years) > 10:
        raise ValueError("years must be an explicitly bounded list of at most 10")
    if source == "gridmet":
        variables = conf.get("variables", [])
        if not isinstance(variables, list) or len(variables) > 15:
            raise ValueError("Explicit GridMET variables required (at most 15)")
        return list(GridMETAdapter().plan(years, variables))
    if source == "noaa_hms":
        return list(NOAAHMSAdapter().plan(years))
    if source == "usfs" and conf.get("auto_fetch") is True:
        return [USFSGeographyAdapter().plan_official_archive()]
    return []


def _sha(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _file_items(source, conf):
    raw = conf.get("source_files", [])
    if not isinstance(raw, list) or len(raw) > 500:
        raise ValueError("source_files must be an explicitly bounded list")
    items = []
    for item in raw:
        if not isinstance(item, dict) or not {"path", "name", "format"} <= set(item):
            raise ValueError("Each source file needs path, name and format")
        name = str(item["name"])
        if not SAFE.fullmatch(name) or name in {".", ".."}:
            raise ValueError("Unsafe source basename")
        path = Path(item["path"]).resolve()
        if not path.is_file() or Path(item["path"]).is_symlink():
            raise FileNotFoundError(f"Approved source not a regular file: {path}")
        if conf.get("namespace") == "new_pipeline":
            approved_root = os.environ.get("V2_APPROVED_INPUT_ROOT")
            if not approved_root:
                raise PermissionError("V2_APPROVED_INPUT_ROOT must be configured for production source files")
            root = Path(approved_root).resolve()
            if root != path.parent and root not in path.parents:
                raise PermissionError("Source path outside V2_APPROVED_INPUT_ROOT")
        items.append((path, name, item["format"]))
    return items


def run_ingestion(conf: Mapping, source: str) -> dict:
    _validate(conf, source)
    requests = _requests(source, conf)
    files = _file_items(source, conf)
    auto_gacc = source == "gacc" and conf.get("auto_fetch") is True
    landfire_jobs = conf.get("landfire_jobs", []) if source == "landfire" else []
    if not isinstance(landfire_jobs, list) or len(landfire_jobs) > 3:
        raise ValueError("LANDFIRE requests must specify at most 3 forest AOIs per run")
    for item in landfire_jobs:
        if not isinstance(item, dict) or not SAFE.fullmatch(str(item.get("forest_id", ""))):
            raise ValueError("LANDFIRE requests require a safe forest_id")
        bounds = item.get("bounds", [])
        if not isinstance(bounds, (list, tuple)) or len(bounds) != 4:
            raise ValueError("LANDFIRE bounds require [west, south, east, north]")
        if not (-125 <= float(bounds[0]) < float(bounds[2]) <= -66.5 and
                24 <= float(bounds[1]) < float(bounds[3]) <= 49.5):
            raise ValueError("LANDFIRE requested AOI must lie within CONUS")
        if not item.get("email"):
            raise ValueError("LANDFIRE requires an approved email contact")
    if not requests and not files and not auto_gacc and not landfire_jobs:
        raise ValueError("An explicit source request, auto_fetch, or source_files is required")
    if len(requests) + len(files) + len(landfire_jobs) + int(auto_gacc) > 150:
        raise ValueError("Ingestion artifact count exceeds safe bound")
    prefix = f'{conf["namespace"]}/source={source}/run_id={conf["run_id"]}/version={conf["output_version"]}'
    planned = [r.relative_destination for r in requests] + [n for _, n, _ in files]
    if auto_gacc:
        planned.append("geography/gacc.geojson")
    planned += [f'landfire/{item["forest_id"]}.zip' for item in landfire_jobs]
    if len(planned) != len(set(planned)):
        raise ValueError("Duplicate artifact names")
    if conf["dry_run"]:
        return {"status": "dry_run", "source": source, "prefix": prefix,
                "planned": planned, "network_requests": len(requests) + int(auto_gacc) + len(landfire_jobs), "local_files": len(files)}
    if conf.get("allow_network") is not True and (requests or auto_gacc or landfire_jobs):
        raise ValueError("Remote crawling requires allow_network=true")
    if os.environ.get("V2_PRODUCTION_WRITES_APPROVED") != "YES" and conf["namespace"] == "new_pipeline":
        raise PermissionError("Production writing requires V2_PRODUCTION_WRITES_APPROVED=YES")
    endpoint = os.environ.get("V2_MINIO_ENDPOINT")
    access = os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY")
    secret = os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY")
    if not all((endpoint, access, secret)):
        raise RuntimeError("Missing scoped MinIO runtime configuration")
    import boto3
    client = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=access,
                          aws_secret_access_key=secret, region_name=os.getenv("V2_MINIO_REGION", "us-east-1"))
    bucket = "wildfire-bronze" if conf["namespace"] == "new_pipeline" else "wildfire-test-bronze"
    fetcher = HttpArtifactFetcher()
    artifacts = []
    with tempfile.TemporaryDirectory(prefix="v2_ingest_") as tmp:
        root = Path(tmp)
        for req in requests:
            output = fetcher.fetch(req, root, allow_network=True)
            files.append((output, req.relative_destination, req.expected_format))
        if auto_gacc:
            result = GACCGeographyAdapter().fetch_features(allow_network=True)
            if result["failed_object_ids"] or result["feature_count"] != result["requested_ids"]:
                raise RuntimeError("GACC acquisition is incomplete; refuse to publish partial data")
            name = "geography/gacc.geojson"
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"type": "FeatureCollection", "features": result["features"]}), encoding="utf-8")
            files.append((path, name, "json"))
        for spec in landfire_jobs:
            adapter = LANDFIREAdapter()
            job_id = adapter.submit_job("LF2024_EVC", tuple(float(v) for v in spec["bounds"]), spec["email"], allow_network=True)
            url, _metadata = adapter.wait_for_job(job_id, allow_network=True)
            name = f'landfire/{spec["forest_id"]}.zip'
            output = adapter.download_result(url, str(root), name, allow_network=True)
            files.append((output, name, "zip"))
        for path, name, fmt in files:
            if fmt not in {"zip", "netcdf", "json", "opaque"}:
                raise ValueError("Unsupported source format")
            fetcher._validate_file(path, fmt)
            key = f"{prefix}/{name}"
            sha = _sha(path)
            # Conditional-create only. Existing byte-identical objects are an idempotent retry.
            try:
                with path.open("rb") as stream:
                    client.put_object(Bucket=bucket, Key=key, Body=stream,
                                      IfNoneMatch="*", Metadata={"sha256": sha})
            except client.exceptions.ClientError as exc:
                if exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 412:
                    raise
                previous = client.head_object(Bucket=bucket, Key=key)
                if previous.get("Metadata", {}).get("sha256") != sha or previous["ContentLength"] != path.stat().st_size:
                    raise RuntimeError("Immutable Bronze artifact conflict") from exc
            head = client.head_object(Bucket=bucket, Key=key)
            if head["ContentLength"] != path.stat().st_size or head.get("Metadata", {}).get("sha256") != sha:
                raise RuntimeError("Bronze upload metadata verification failed")
            verified = hashlib.sha256()
            remote = client.get_object(Bucket=bucket, Key=key)["Body"]
            try:
                for chunk in iter(lambda: remote.read(8 * 1024 * 1024), b""):
                    verified.update(chunk)
            finally:
                remote.close()
            if verified.hexdigest() != sha:
                raise RuntimeError("Bronze S3 readback SHA256 mismatch; manifest not committed")
            artifacts.append({"name": name, "uri": f"s3://{bucket}/{key}",
                              "size_bytes": path.stat().st_size, "sha256": sha})
    manifest = {"status": "complete", "source": source, "run_id": conf["run_id"],
                "input_snapshot": conf["input_snapshot"], "output_version": conf["output_version"],
                "namespace": conf["namespace"], "artifacts": artifacts}
    manifest_key = f"{prefix}/manifest.json"
    payload = json.dumps(manifest, sort_keys=True).encode()
    try:
        client.put_object(Bucket=bucket, Key=manifest_key, Body=payload, IfNoneMatch="*", ContentType="application/json")
    except client.exceptions.ClientError as exc:
        if exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 412:
            raise
        prior = client.get_object(Bucket=bucket, Key=manifest_key)["Body"].read()
        if prior != payload:
            raise RuntimeError("Immutable manifest conflict") from exc
    return {"status": "complete", "manifest_uri": f"s3://{bucket}/{manifest_key}", "artifact_count": len(artifacts)}


def make_ingest_handler(source):
    def handler(conf):
        return run_ingestion(conf, source)
    return handler


def storage_health(conf):
    """Read-only connectivity and bucket access check; never creates objects."""
    if conf["dry_run"]:
        return {"status": "dry_run", "operation": "head_bucket"}
    import boto3
    endpoint = os.environ["V2_MINIO_ENDPOINT"]
    client = boto3.client("s3", endpoint_url=endpoint,
                          aws_access_key_id=os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"],
                          aws_secret_access_key=os.environ["V2_MINIO_RUNTIME_SECRET_KEY"],
                          region_name=os.getenv("V2_MINIO_REGION", "us-east-1"))
    bucket = "wildfire-bronze" if conf["namespace"] == "new_pipeline" else "wildfire-test-bronze"
    client.head_bucket(Bucket=bucket)
    return {"status": "complete", "bucket": bucket, "operation": "head_bucket"}

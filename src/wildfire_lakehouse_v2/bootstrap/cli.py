"""Explicitly mapped, dry-run-by-default local-to-MinIO bootstrap command."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from wildfire_lakehouse_v2.bootstrap.config import ImportRoot, load_roots, object_key, validate_run_id
from wildfire_lakehouse_v2.bootstrap.copier import S3BootstrapCopier
from wildfire_lakehouse_v2.bootstrap.inventory import InventoryRecord, iter_inventory, sha256_file
from wildfire_lakehouse_v2.bootstrap.manifest import atomic_json_write, ensure_outside_sources


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mapping", type=Path, required=True, help="JSON file with explicit local roots and bucket mapping")
    parser.add_argument("--run-id", required=True, help="Unique import ID or isolated fixture run ID")
    parser.add_argument("--provenance", choices=("legacy_import", "test_fixture"), default="legacy_import")
    parser.add_argument("--manifest", type=Path, help="Local JSONL manifest path; defaults under V2 outputs")
    parser.add_argument("--state-dir", type=Path, help="Local multipart checkpoint directory; defaults under V2 outputs")
    parser.add_argument("--metadata-bucket", help="Defaults to the matching legacy/test metadata bucket")
    parser.add_argument("--part-size-mib", type=int, default=16)
    parser.add_argument("--execute", action="store_true", help="Perform object writes; without it the command is inventory/dry-run only")
    parser.add_argument("--no-readback", action="store_true", help="Skip full remote SHA-256 read-back (not recommended)")
    parser.add_argument("--resume", action="store_true", help="Continue an existing .partial.jsonl execution manifest")
    return parser


def _new_s3_client():
    # Load the V2-only environment file silently for an explicitly approved copy run.
    # Dry-run never calls this function and does not need or read credentials.
    env_file = Path(__file__).resolve().parents[3] / ".env"
    if env_file.is_file():
        from dotenv import load_dotenv

        load_dotenv(env_file, override=False, encoding="utf-8")
    import boto3
    from botocore.config import Config

    endpoint = os.environ.get("V2_MINIO_ENDPOINT")
    access = os.environ.get("V2_MINIO_BOOTSTRAP_ACCESS_KEY")
    secret = os.environ.get("V2_MINIO_BOOTSTRAP_SECRET_KEY")
    if not all((endpoint, access, secret)):
        raise RuntimeError("Set V2_MINIO_ENDPOINT, V2_MINIO_BOOTSTRAP_ACCESS_KEY and V2_MINIO_BOOTSTRAP_SECRET_KEY in the process environment")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"),
        config=Config(retries={"mode": "standard", "max_attempts": 8}, s3={"addressing_style": "path"}),
    )


def _append_jsonl(path: Path, row: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def _validate_buckets(roots: list[ImportRoot], metadata_bucket: str, provenance: str) -> None:
    all_buckets = [root.bucket for root in roots] + [metadata_bucket]
    if provenance == "test_fixture" and any(not bucket.startswith("wildfire-test-") for bucket in all_buckets):
        raise ValueError("test_fixture runs may write only to wildfire-test-* buckets")
    if provenance == "legacy_import" and any(bucket.startswith("wildfire-test-") for bucket in all_buckets):
        raise ValueError("legacy_import runs may not target wildfire-test-* buckets")


def _validate_local_output(path: Path, v2_root: Path, source_roots: list[Path]) -> Path:
    target = ensure_outside_sources(path, source_roots)
    output_root = (v2_root / "outputs").resolve()
    if target != output_root and output_root not in target.parents:
        raise ValueError(f"Manifest and checkpoint outputs must stay under the V2 outputs directory: {output_root}")
    return target


def run(args: argparse.Namespace) -> int:
    run_id = validate_run_id(args.run_id)
    roots = load_roots(args.mapping)
    metadata_bucket = args.metadata_bucket or ("wildfire-test-metadata" if args.provenance == "test_fixture" else "wildfire-metadata")
    _validate_buckets(roots, metadata_bucket, args.provenance)
    source_paths = [root.source_root for root in roots]
    v2_root = Path(__file__).resolve().parents[3]
    default_base = v2_root / "outputs" / "bootstrap"
    final_manifest = _validate_local_output(args.manifest or default_base / f"{args.provenance}_{run_id}.jsonl", v2_root, source_paths)
    partial_manifest = final_manifest.with_suffix(final_manifest.suffix + ".partial")
    state_dir = _validate_local_output(args.state_dir or default_base / "state" / run_id, v2_root, source_paths)

    if args.execute:
        approval_key = "V2_BOOTSTRAP_APPROVED" if args.provenance == "legacy_import" else "V2_TEST_NAMESPACE_APPROVED"
        if os.environ.get(approval_key) != "YES":
            raise RuntimeError(f"Object writes are gated. Set {approval_key}=YES only after reviewing the exact mapping and destination.")
        if final_manifest.exists():
            raise FileExistsError(f"Refusing to overwrite an existing manifest: {final_manifest}")
        if partial_manifest.exists() and not args.resume:
            raise FileExistsError(f"Partial execution exists; pass --resume after reviewing it: {partial_manifest}")
        if args.resume and not partial_manifest.exists():
            raise FileNotFoundError(f"No partial manifest to resume: {partial_manifest}")
    elif args.resume:
        raise ValueError("--resume applies only to an explicit --execute run")

    records = iter_inventory(roots, run_id, args.provenance)
    s3 = _new_s3_client() if args.execute else None
    copier = S3BootstrapCopier(s3, state_dir, part_size=args.part_size_mib * 1024 * 1024) if s3 is not None else None
    count = 0
    total_bytes = 0
    failures = 0
    started = datetime.now(timezone.utc).isoformat()

    if args.execute and not args.resume:
        _append_jsonl(partial_manifest, {"event": "import_started", "run_id": run_id, "provenance": args.provenance, "started_at_utc": started})

    for item in records:
        count += 1
        total_bytes += item.size_bytes
        if not args.execute:
            print(f"DRY_RUN s3://{item.bucket}/{item.object_key} bytes={item.size_bytes} sha256={item.sha256}")
            continue
        assert copier is not None
        try:
            result = copier.copy(item, provenance=args.provenance, execute=True, readback=not args.no_readback)
            failures += result["status"] not in {"copied_verified", "already_present_verified"}
            _append_jsonl(partial_manifest, {"event": "object", **item.as_dict(), **result})
        except Exception as exc:
            failures += 1
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            _append_jsonl(partial_manifest, {"event": "object_failure", **item.as_dict(), "error_type": type(exc).__name__, "service_error_code": code})
            raise

    summary = {"event": "import_complete" if args.execute else "dry_run_complete", "run_id": run_id, "provenance": args.provenance, "file_count": count, "total_bytes": total_bytes, "failures": failures, "finished_at_utc": datetime.now(timezone.utc).isoformat()}
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    if not args.execute:
        return 0

    _append_jsonl(partial_manifest, summary)
    manifest_sha = sha256_file(partial_manifest)
    manifest_item = InventoryRecord(
        layer="metadata",
        source_path=str(partial_manifest),
        relative_path=final_manifest.name,
        bucket=metadata_bucket,
        object_key=f"{args.provenance}/{'import_id' if args.provenance == 'legacy_import' else 'run_id'}={run_id}/{final_manifest.name}",
        size_bytes=partial_manifest.stat().st_size,
        source_mtime_ns=partial_manifest.stat().st_mtime_ns,
        sha256=manifest_sha,
    )
    assert copier is not None
    copier.copy(manifest_item, provenance=args.provenance, execute=True, readback=not args.no_readback)
    partial_manifest.rename(final_manifest)
    return 0 if failures == 0 else 2


def main() -> int:
    args = _parser().parse_args()
    try:
        return run(args)
    except Exception as exc:
        # Do not print environment/config values; exception text is limited to paths and API errors.
        print(f"bootstrap failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

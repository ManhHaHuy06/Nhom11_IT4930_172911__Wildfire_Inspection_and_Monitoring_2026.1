"""Verify MinIO manifests, checksums and bounded Parquet outputs for raw sample E2E."""
from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path

from dotenv import load_dotenv


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    load_dotenv(root / ".env", override=False)
    import boto3
    import pyarrow.parquet as pq

    client = boto3.client(
        "s3", endpoint_url=os.environ["V2_MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"],
        aws_secret_access_key=os.environ["V2_MINIO_RUNTIME_SECRET_KEY"],
        region_name=os.getenv("V2_MINIO_REGION", "us-east-1"),
    )
    run = "airflow-raw-bronze-sample-20261119-01"
    version = "v1"
    manifests = {
        "silver": ("wildfire-test-silver", f"test_fixture/run_id={run}/version={version}/manifest.json"),
        "gold": ("wildfire-test-gold", f"test_fixture/run_id={run}/version={version}/manifest.json"),
    }
    results = {}
    selected = {}
    for layer, (bucket, key) in manifests.items():
        response = client.get_object(Bucket=bucket, Key=key)
        manifest = json.loads(response["Body"].read().decode("utf-8"))
        if manifest.get("provenance") != "test_fixture" or manifest.get("run_id") != run or manifest.get("output_version") != version:
            raise RuntimeError(f"manifest identity/provenance check failed for {layer}")
        artifacts = manifest.get("artifacts", {})
        if not artifacts:
            raise RuntimeError(f"manifest has no artifacts for {layer}")
        for name, spec in artifacts.items():
            uri = spec["uri"]
            object_bucket, object_key = uri.removeprefix("s3://").split("/", 1)
            body = client.get_object(Bucket=object_bucket, Key=object_key)["Body"]
            digest = hashlib.sha256()
            size = 0
            buffer = io.BytesIO() if name in {"mart_station_daily", "gold_ml_model_matrix", "gold_ml_label_index", "bridge_forest_gacc"} else None
            try:
                while chunk := body.read(8 * 1024 * 1024):
                    digest.update(chunk); size += len(chunk)
                    if buffer is not None: buffer.write(chunk)
            finally:
                body.close()
            if digest.hexdigest() != spec["sha256"] or size != spec["size_bytes"]:
                raise RuntimeError(f"readback checksum/size mismatch: {uri}")
            if buffer is not None:
                table = pq.read_table(buffer)
                selected[f"{layer}.{name}"] = (table.num_rows, table.num_columns, table.schema)
        results[layer] = len(artifacts)
    ml = selected["gold.gold_ml_model_matrix"]
    if ml[1] != 207 or ml[2].names != json.loads((root / "config" / "feature_columns.json").read_text(encoding="utf-8")):
        raise RuntimeError("read-back Gold model matrix does not match ordered 207 feature contract")
    if selected["silver.mart_station_daily"][0] != 42:
        raise RuntimeError("read-back Silver mart row count differs from the raw sample expectation")
    print(json.dumps({"status":"PASS", "run_id":run, "provenance":"test_fixture",
                      "artifact_counts":results,
                      "readback_tables":{k:{"rows":v[0],"columns":v[1]} for k,v in selected.items()},
                      "feature_columns":ml[1], "checksum_verified_artifacts":sum(results.values())}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

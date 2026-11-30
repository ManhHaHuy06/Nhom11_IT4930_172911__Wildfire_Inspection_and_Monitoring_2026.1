"""Verify the live Airflow fixture publication in the isolated MinIO test bucket."""

from __future__ import annotations

import json
import os
from pathlib import Path

from dotenv import load_dotenv


RUN_ID = "airflow-fixture-publish-v1"
OUTPUT_VERSION = "v1"
BUCKET = "wildfire-test-gold"


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    load_dotenv(root / ".env", override=False)
    import boto3
    import pyarrow.parquet as pq
    from pyarrow.fs import S3FileSystem

    endpoint = os.environ.get("V2_MINIO_ENDPOINT", "http://127.0.0.1:9000")
    access = os.environ["V2_MINIO_RUNTIME_ACCESS_KEY"]
    secret = os.environ["V2_MINIO_RUNTIME_SECRET_KEY"]
    client = boto3.client(
        "s3", endpoint_url=endpoint, aws_access_key_id=access,
        aws_secret_access_key=secret, region_name=os.environ.get("V2_MINIO_REGION", "us-east-1"),
    )
    prefix = f"test_fixture/run_id={RUN_ID}/version={OUTPUT_VERSION}/"
    response = client.get_object(Bucket=BUCKET, Key=prefix + "manifest.json")
    manifest = json.loads(response["Body"].read())
    if manifest.get("status") != "complete" or manifest.get("provenance") != "test_fixture":
        raise RuntimeError("Fixture publication manifest is incomplete or has wrong provenance")
    artifacts = manifest.get("artifacts", {})
    if len(artifacts) != 18:
        raise RuntimeError(f"Expected 18 fixture Gold/serving outputs, got {len(artifacts)}")
    for artifact in artifacts.values():
        uri = artifact["uri"]
        bucket, key = uri.removeprefix("s3://").split("/", 1)
        if bucket != BUCKET or not key.startswith(prefix + "staged/"):
            raise RuntimeError("Fixture manifest points outside the test output namespace")
        head = client.head_object(Bucket=bucket, Key=key)
        metadata = {str(k).lower(): str(v) for k, v in head.get("Metadata", {}).items()}
        if (
            head["ContentLength"] != artifact["size_bytes"]
            or metadata.get("sha256") != artifact["sha256"]
            or metadata.get("provenance") != "test_fixture"
        ):
            raise RuntimeError(f"Fixture object metadata mismatch: {key}")

    fs = S3FileSystem(
        access_key=access, secret_key=secret,
        endpoint_override=endpoint.removeprefix("http://").removeprefix("https://"),
        scheme="http", region=os.environ.get("V2_MINIO_REGION", "us-east-1"),
        force_virtual_addressing=False,
    )
    table_key = prefix + "staged/gold_ml_model_matrix.parquet"
    with fs.open_input_file(f"{BUCKET}/{table_key}") as source:
        table = pq.read_table(source)
    if table.num_rows != 7 or table.num_columns != 207:
        raise RuntimeError("Published model matrix violates expected fixture rows/features")
    actual_keys = {row["Key"] for row in client.list_objects_v2(Bucket=BUCKET, Prefix=prefix).get("Contents", [])}
    if len(actual_keys) != len(artifacts) + 1:
        raise RuntimeError("Unexpected object count in this immutable fixture version")
    print(
        f"MINIO_FIXTURE_PUBLICATION_VERIFIED objects={len(actual_keys)} tables={len(artifacts)} "
        f"model_matrix_rows={table.num_rows} features={table.num_columns} provenance=test_fixture"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

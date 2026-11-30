"""Verify registry metadata, source checksum, and prediction parity on two rows."""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path

import mlflow
import numpy as np
import xgboost as xgb
from dotenv import load_dotenv
from mlflow.tracking import MlflowClient

from wildfire_lakehouse_v2.ml.legacy_model import load_ordered_feature_schema


MODEL_NAME = "wildfire_xgb_legacy"
MODEL_VERSION = "1"
SOURCE_BUCKET = "wildfire-model-artifacts"
SOURCE_KEY = (
    "legacy_import/import_id=audit-initial/models/wildfire_xgboost/wildfire_xgb.json"
)


def main() -> int:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=False)
    import boto3

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000"))
    tracking = MlflowClient()
    version = tracking.get_model_version(MODEL_NAME, MODEL_VERSION)
    tags = version.tags or {}
    if tags.get("provenance") != "legacy_import" or not tags.get("model_sha256"):
        raise RuntimeError("Registered model version lacks legacy provenance/checksum tags")
    expected_sha = tags["model_sha256"]
    feature_columns = load_ordered_feature_schema(Path("/opt/config/feature_columns.json"))

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["MLFLOW_S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )
    source_head = s3.head_object(Bucket=SOURCE_BUCKET, Key=SOURCE_KEY)
    source_metadata = {str(k).lower(): str(v) for k, v in source_head.get("Metadata", {}).items()}
    if source_metadata.get("sha256") != expected_sha or source_metadata.get("provenance") != "legacy_import":
        raise RuntimeError("Migrated source model checksum/provenance differs from MLflow registry")

    with tempfile.TemporaryDirectory(prefix="wildfire_v2_mlflow_verify_") as temp:
        source_model = Path(temp) / "wildfire_xgb.json"
        response = s3.get_object(Bucket=SOURCE_BUCKET, Key=SOURCE_KEY)
        digest = hashlib.sha256()
        with source_model.open("wb") as stream:
            body = response["Body"]
            try:
                while chunk := body.read(1024 * 1024):
                    digest.update(chunk)
                    stream.write(chunk)
            finally:
                body.close()
        if digest.hexdigest() != expected_sha:
            raise IOError("Source model read-back checksum mismatch")

        original = xgb.Booster()
        original.load_model(str(source_model))
        imported = mlflow.xgboost.load_model(f"models:/{MODEL_NAME}/{MODEL_VERSION}")
        matrix = np.zeros((2, len(feature_columns)), dtype=np.float32)
        matrix[1, 0] = np.nan
        dmatrix = xgb.DMatrix(matrix, feature_names=feature_columns, missing=np.nan)
        expected = original.predict(dmatrix)
        actual = imported.predict(dmatrix)
        np.testing.assert_allclose(actual, expected, rtol=0, atol=1e-7)

        raw_mlflow_artifact = mlflow.artifacts.download_artifacts(
            artifact_uri=f"runs:/{version.run_id}/legacy_artifacts/wildfire_xgb.json"
        )
        if hashlib.sha256(Path(raw_mlflow_artifact).read_bytes()).hexdigest() != expected_sha:
            raise IOError("Raw source model artifact logged to MLflow did not preserve SHA-256")

    print(
        "MLFLOW_MODEL_VERIFY_PASS "
        f"name={MODEL_NAME} version={MODEL_VERSION} features={len(feature_columns)} "
        f"sha256={expected_sha} fixture_rows=2 predictions_match=true raw_artifact_hash_match=true"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

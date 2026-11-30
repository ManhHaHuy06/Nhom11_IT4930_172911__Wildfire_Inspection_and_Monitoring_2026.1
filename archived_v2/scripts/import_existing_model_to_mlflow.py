"""Import the existing XGBoost artifact into MLflow without training or editing it."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path

import mlflow
import pandas as pd
from dotenv import load_dotenv
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient

from wildfire_lakehouse_v2.ml.legacy_model import load_legacy_model, load_ordered_feature_schema


BUCKET = "wildfire-model-artifacts"
IMPORT_ID = "audit-initial"
SOURCE_PREFIX = f"legacy_import/import_id={IMPORT_ID}/models/wildfire_xgboost/"
EXPERIMENT_NAME = "wildfire-legacy-model-import"
REGISTERED_MODEL_NAME = "wildfire_xgb_legacy"


def _download_model_directory(client, target: Path) -> tuple[str, int]:
    response = client.list_objects_v2(Bucket=BUCKET, Prefix=SOURCE_PREFIX)
    files = response.get("Contents", [])
    if response.get("IsTruncated"):
        raise RuntimeError("Legacy model artifact listing exceeded one page; refusing partial import")
    if not files:
        raise FileNotFoundError("No migrated legacy model files found in the expected immutable prefix")

    model_hash = ""
    total_bytes = 0
    for item in files:
        key = item["Key"]
        relative = key.removeprefix(SOURCE_PREFIX)
        if not relative or "mtbs" in relative.lower():
            raise RuntimeError("Unexpected/forbidden artifact path in legacy model import prefix")
        output = target / Path(relative)
        output.parent.mkdir(parents=True, exist_ok=True)
        head = client.head_object(Bucket=BUCKET, Key=key)
        metadata = {str(k).lower(): str(v) for k, v in head.get("Metadata", {}).items()}
        if metadata.get("provenance") != "legacy_import" or head["ContentLength"] != item["Size"]:
            raise RuntimeError(f"Imported model source metadata failed: s3://{BUCKET}/{key}")
        response = client.get_object(Bucket=BUCKET, Key=key)
        digest = hashlib.sha256()
        size = 0
        with output.open("wb") as stream:
            body = response["Body"]
            try:
                while chunk := body.read(1024 * 1024):
                    digest.update(chunk)
                    size += len(chunk)
                    stream.write(chunk)
            finally:
                body.close()
        if size != head["ContentLength"] or digest.hexdigest() != metadata.get("sha256"):
            raise IOError(f"Checksum verification failed for s3://{BUCKET}/{key}")
        total_bytes += size
        if relative == "wildfire_xgb.json":
            model_hash = digest.hexdigest()

    if not model_hash:
        raise FileNotFoundError("The original wildfire_xgb.json model file is absent")
    return model_hash, total_bytes


def _find_finished_import(client, experiment_id: str, model_hash: str):
    runs = client.search_runs(
        [experiment_id],
        filter_string=f"tags.model_sha256 = '{model_hash}'",
        max_results=20,
        order_by=["attributes.start_time ASC"],
    )
    return next((run for run in runs if run.info.status == "FINISHED"), None)


def main() -> int:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=False)
    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=os.environ["MLFLOW_S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000"))
    tracking = MlflowClient()
    experiment = tracking.get_experiment_by_name(EXPERIMENT_NAME)
    if experiment is None:
        experiment_id = tracking.create_experiment(EXPERIMENT_NAME)
    else:
        experiment_id = experiment.experiment_id

    with tempfile.TemporaryDirectory(prefix="wildfire_v2_mlflow_legacy_import_") as temp:
        model_dir = Path(temp) / "wildfire_xgboost"
        model_dir.mkdir()
        model_sha256, copied_bytes = _download_model_directory(client, model_dir)
        model = load_legacy_model(model_dir)
        contract_path = Path("/opt/config/feature_columns.json")
        contract = load_ordered_feature_schema(contract_path)
        if list(model.feature_columns) != contract or len(contract) != 207:
            raise ValueError("Migrated model and ordered 207-feature V2 contract do not match")

        run = _find_finished_import(tracking, experiment_id, model_sha256)
        if run is None:
            input_example = pd.DataFrame(
                [[0.0] * len(contract)], columns=contract, dtype="float32"
            )
            prediction = model.booster.predict(
                __import__("xgboost").DMatrix(input_example, feature_names=contract)
            )
            signature = infer_signature(input_example, prediction)
            with mlflow.start_run(
                experiment_id=experiment_id,
                run_name="legacy_xgboost_copy_import",
            ) as active:
                mlflow.set_tags(
                    {
                        "provenance": "legacy_import",
                        "legacy_import_id": IMPORT_ID,
                        "legacy_source_uri": f"s3://{BUCKET}/{SOURCE_PREFIX}",
                        "model_sha256": model_sha256,
                        "model_version": model.model_version,
                        "feature_count": "207",
                        "feature_contract": "ordered-207-v1",
                        "threshold_source": "evaluation_metrics.json:selected_threshold_from_validation",
                        "score_is_calibrated_probability": "false",
                    }
                )
                mlflow.log_params(
                    {
                        "import_mode": "copy_only_no_retraining",
                        "threshold": model.threshold,
                        "source_artifact_bytes": copied_bytes,
                    }
                )
                mlflow.log_artifacts(str(model_dir), artifact_path="legacy_artifacts")
                mlflow.xgboost.log_model(
                    xgb_model=model.booster,
                    artifact_path="model",
                    input_example=input_example,
                    signature=signature,
                )
                run_id = active.info.run_id
            run = tracking.get_run(run_id)
        else:
            run_id = run.info.run_id

        try:
            registered = tracking.get_registered_model(REGISTERED_MODEL_NAME)
        except MlflowException:
            tracking.create_registered_model(REGISTERED_MODEL_NAME)
        versions = tracking.search_model_versions(
            f"name='{REGISTERED_MODEL_NAME}'"
        )
        version = next((v for v in versions if v.run_id == run.info.run_id), None)
        if version is None:
            version = mlflow.register_model(
                f"runs:/{run.info.run_id}/model", REGISTERED_MODEL_NAME
            )
            tracking.set_model_version_tag(
                REGISTERED_MODEL_NAME,
                version.version,
                "provenance",
                "legacy_import",
            )
            tracking.set_model_version_tag(
                REGISTERED_MODEL_NAME,
                version.version,
                "model_sha256",
                model_sha256,
            )

        print(
            "MLFLOW_LEGACY_MODEL_IMPORT_PASS "
            f"registered_model={REGISTERED_MODEL_NAME} version={version.version} "
            f"run_id={run.info.run_id} sha256={model_sha256} features={len(contract)} "
            f"threshold={model.threshold} retrained=false"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

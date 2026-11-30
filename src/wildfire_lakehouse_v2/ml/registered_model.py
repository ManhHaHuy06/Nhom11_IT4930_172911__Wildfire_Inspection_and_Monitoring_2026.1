"""Load a verified, already-registered XGBoost model without retraining."""
from __future__ import annotations

import os

from wildfire_lakehouse_v2.ml.legacy_model import VerifiedLegacyModel


def load_registered_xgboost_model(model_uri: str, expected_features: list[str]) -> VerifiedLegacyModel:
    if not model_uri.startswith("models:/"):
        raise ValueError("MLflow model URI must use models:/name/version")
    if len(expected_features) != 207 or len(set(expected_features)) != 207:
        raise ValueError("the registered wildfire model contract requires 207 ordered features")
    import mlflow
    from mlflow import MlflowClient

    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI")
    if not tracking_uri:
        raise RuntimeError("MLFLOW_TRACKING_URI must point at the V2 tracking server")
    # MLflow's S3 artifact client reads standard AWS variables. Bind those from
    # the V2-scoped MinIO identity rather than depending on ambient credentials.
    access_key = os.environ.get("V2_MINIO_RUNTIME_ACCESS_KEY")
    secret_key = os.environ.get("V2_MINIO_RUNTIME_SECRET_KEY")
    if access_key and secret_key:
        os.environ["AWS_ACCESS_KEY_ID"] = access_key
        os.environ["AWS_SECRET_ACCESS_KEY"] = secret_key
        os.environ["AWS_DEFAULT_REGION"] = os.environ.get("V2_MINIO_REGION", "us-east-1")
        os.environ["MLFLOW_S3_ENDPOINT_URL"] = os.environ.get(
            "V2_MINIO_ENDPOINT", "http://minio:9000"
        )
    mlflow.set_tracking_uri(tracking_uri)
    parts = model_uri.removeprefix("models:/").rsplit("/", 1)
    if len(parts) != 2 or not parts[1].isdigit():
        raise ValueError("registered model URI must include an explicit numeric version")
    model_name, version_number = parts
    client = MlflowClient(tracking_uri=tracking_uri)
    version = client.get_model_version(model_name, version_number)
    run = client.get_run(version.run_id)
    tags = dict(version.tags)
    run_tags = dict(run.data.tags)
    params = dict(run.data.params)
    if tags.get("provenance", run_tags.get("provenance")) != "legacy_import" or run_tags.get("provenance") != "legacy_import":
        raise ValueError("only a model explicitly imported from legacy artifacts is accepted")
    if run_tags.get("feature_count") != "207":
        raise ValueError("MLflow model does not declare the required 207-feature contract")
    if run_tags.get("feature_contract") != "ordered-207-v1":
        raise ValueError("MLflow run lacks the ordered feature-contract tag")
    if run_tags.get("score_is_calibrated_probability") != "false":
        raise ValueError("model score semantics are missing or unexpectedly marked calibrated")
    threshold = params.get("threshold")
    if threshold is None:
        raise ValueError("registered model has no imported validation threshold metadata")

    model = mlflow.xgboost.load_model(model_uri)
    feature_names = getattr(model, "feature_names", None)
    if feature_names is not None and list(feature_names) != expected_features:
        raise ValueError("MLflow XGBoost feature names/order differ from the V2 contract")
    model_bytes_sha = tags.get("model_sha256") or tags.get("source_artifact_sha256") or run_tags.get("model_sha256")
    if not model_bytes_sha or len(model_bytes_sha) != 64:
        raise ValueError("registered model source-artifact checksum is missing")
    return VerifiedLegacyModel(
        booster=model,
        feature_columns=tuple(expected_features),
        threshold=float(threshold),
        model_version=f"{model_name}/{version_number}",
        model_sha256=model_bytes_sha,
    )

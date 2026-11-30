import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

from wildfire_lakehouse_v2.jobs.cli import run_job
from wildfire_lakehouse_v2.jobs.fixture_smoke import load_feature_allowlist
from wildfire_lakehouse_v2.ml.legacy_model import VerifiedLegacyModel


class BatchInferenceJobTests(unittest.TestCase):
    def test_bounded_fixture_inference_preserves_output_contract_and_lineage(self):
        v2_root = Path(__file__).resolve().parents[1]
        fixture_root = v2_root / "tmp" / "test_fixtures"
        fixture_root.mkdir(parents=True, exist_ok=True)
        allowlist = load_feature_allowlist()
        with tempfile.TemporaryDirectory(dir=fixture_root) as directory:
            folder = Path(directory)
            model_dir = folder / "model"
            model_dir.mkdir()
            feature_row = {name: np.float32(0) for name in allowlist}
            feature_row.update({
                "station_id": "fixture-station",
                "date": "2024-01-07",
                "forest_id": "fixture-forest",
            })
            features = pd.DataFrame([feature_row])
            feature_path = folder / "features.parquet"
            features.to_parquet(feature_path, index=False)
            station_map_path = folder / "station_map.parquet"
            pd.DataFrame({
                "station_id": ["fixture-station"],
                "gacc_id": ["fixture-gacc"],
                "gacc_name": ["Fixture GACC"],
            }).to_parquet(station_map_path, index=False)
            model = VerifiedLegacyModel(
                booster=object(), feature_columns=tuple(allowlist), threshold=.836,
                model_version="wildfire_xgb_v1", model_sha256="a" * 64,
            )
            config = {
                "run_id": "fixture-infer-test", "input_snapshot": "fixture-silver-v1",
                "output_version": "fixture-gold-v1", "namespace": "test_fixture",
                "provenance": "test_fixture", "dry_run": True,
                "input_uris": {
                    "gold_ml_station_day_features": str(feature_path),
                    "dim_station_region_map": str(station_map_path),
                },
                "input_versions": {
                    "gold_ml_station_day_features": "gold-fixture-v1",
                    "dim_station_region_map": "silver-fixture-v1",
                },
                "model_dir": str(model_dir),
            }
            with patch("wildfire_lakehouse_v2.jobs.batch_inference_job.load_legacy_model", return_value=model), \
                 patch("wildfire_lakehouse_v2.jobs.batch_inference_job.predict_features", return_value=(np.array([.9], dtype=np.float32), np.array(["Very High"]))):
                result = run_job("batch_inference", config)

        self.assertEqual(result["status"], "dry_run")
        self.assertEqual(result["rows"], 1)
        self.assertEqual(result["feature_count"], 207)
        self.assertFalse(result["score_is_calibrated_probability"])
        manifest = result["publication"]["manifest"]
        lineage_versions = manifest["input_versions"]
        self.assertEqual(lineage_versions["legacy_model"], "a" * 64)
        artifact = manifest["artifacts"]["gold_prediction_station_historical"]
        self.assertEqual(artifact["rows"], 1)
        self.assertIn("risk_level_display_band", artifact["columns"])


if __name__ == "__main__":
    unittest.main()

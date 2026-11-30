import importlib.util
import tempfile
import unittest
from pathlib import Path

from wildfire_lakehouse_v2.jobs.fixture_smoke import fixture_relations, run_fixture_smoke
from wildfire_lakehouse_v2.jobs.gold_ml import transform_gold_ml_station_partition
from wildfire_lakehouse_v2.jobs.cli import run_job
from wildfire_lakehouse_v2.transformations.gold import WEATHER_COLUMNS, build_gold_frames


class FixtureSmokeTests(unittest.TestCase):
    def test_packaged_contract_and_fixture_inputs(self):
        relations, features = fixture_relations()
        self.assertEqual(len(features), 207)
        self.assertEqual(len(relations["mart_station_daily"]), 20)
        self.assertFalse(relations["mart_station_daily"].duplicated(["station_id", "date"]).any())

    def test_station_partition_gold_ml_rows_windows_and_label_identity(self):
        relations, features = fixture_relations()
        output = transform_gold_ml_station_partition(
            {"mart_station_daily": relations["mart_station_daily"]},
            0,
            feature_allowlist=features,
        )
        self.assertTrue(output.key_complete)
        self.assertEqual(len(output.frame), 7)
        self.assertEqual(list(output.artifacts), ["gold_ml_label_index"])
        self.assertEqual(len(output.artifacts["gold_ml_label_index"]), 7)
        self.assertEqual(list(output.frame.columns[:2]), ["station_id", "date"])

    def test_gold_ml_cli_reads_partitioned_fixture_with_explicit_versions(self):
        relations, _ = fixture_relations()
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "mart.parquet"
            relations["mart_station_daily"].to_parquet(path, index=False)
            result = run_job("gold_ml", {
                "run_id": "ml-fixture-run", "input_snapshot": "synthetic-fixture-v1",
                "output_version": "ml-fixture-v1", "dry_run": True,
                "namespace": "test_fixture", "provenance": "test_fixture",
                "input_uris": {"mart_station_daily": str(path)},
                "input_versions": {"mart_station_daily": "synthetic-v1"},
                "complete_snapshot_dependencies": ["mart_station_daily"],
                "partition_count": 1, "max_partition_rows": 100,
            })
            self.assertEqual(result["status"], "dry_run")
            self.assertEqual(result["manifest"]["partitions"][0]["rows"], 7)

    def test_gold_ml_quality_gate_checks_ordered_allowlist_and_key_alignment(self):
        relations, features = fixture_relations()
        outputs = build_gold_frames(relations, features)
        with tempfile.TemporaryDirectory() as td:
            uris = {}
            for name in ("gold_ml_station_day_features", "gold_ml_label_index", "gold_ml_model_matrix"):
                path = Path(td) / f"{name}.parquet"
                outputs[name].to_parquet(path, index=False)
                uris[name] = str(path)
            result = run_job("gold_quality", {
                "run_id": "gold-ml-quality", "input_snapshot": "fixture-gold-v1",
                "output_version": "quality-v1", "dry_run": True,
                "namespace": "test_fixture", "provenance": "test_fixture", "quality_target": "ml",
                "input_uris": uris, "input_versions": {name: "fixture-gold-v1" for name in uris},
            })
            self.assertEqual(result["status"], "quality_pass")
            self.assertEqual(result["metrics"]["feature_columns"], 207)

    def test_silver_core_cli_builds_weather_led_mart_from_prepared_fixture(self):
        import pandas as pd
        with tempfile.TemporaryDirectory() as td:
            dates = ["2024-03-01", "2024-03-02"]
            weather = pd.DataFrame([{"station_id":"s1","date":d,**{column:10.0 for column in WEATHER_COLUMNS}} for d in dates])
            weather["tmmn"] = 2.0
            weather["tmmx"] = 18.0
            relations = {
                "dim_station": pd.DataFrame({"station_id":["s1"]}),
                "fact_weather_daily_source": weather,
                "fact_landcover_station": pd.DataFrame({"station_id":["s1"],"tree_cover_pct":[25.0],"landfire_value":[130],"landfire_year":[2024]}),
                "fact_fire_detection": pd.DataFrame([{"detection_id":"d1","datetime_utc":"2024-03-02T12:00:00Z","date":"2024-03-02","station_id":"s1","frp":5.0}]),
            }
            uris = {}
            for name, frame in relations.items():
                path = Path(td) / f"{name}.parquet"
                frame.to_parquet(path, index=False)
                uris[name] = str(path)
            result = run_job("silver_core", {
                "run_id":"silver-fixture-run", "input_snapshot":"synthetic-fixture-v1",
                "output_version":"silver-v1", "dry_run":True,
                "namespace":"test_fixture", "provenance":"test_fixture",
                "input_uris":uris, "input_versions":{name:"synthetic-v1" for name in uris},
                "max_input_rows":20, "max_uncompressed_bytes":4*1024*1024,
            })
            self.assertEqual(result["status"],"dry_run")
            self.assertEqual(result["manifest"]["artifacts"]["mart_station_daily"]["rows"],2)

    @unittest.skipUnless(importlib.util.find_spec("duckdb"), "DuckDB is required for Gold serving CLI execution")
    def test_gold_dashboard_cli_builds_serving_and_prediction_aggregates(self):
        relations, _ = fixture_relations()
        input_names = {"mart_station_daily", "fact_fire_detection", "dim_date", "dim_region", "dim_forest", "dim_station_region_map", "bridge_forest_gacc", "predictions"}
        with tempfile.TemporaryDirectory() as td:
            uris = {}
            for name in sorted(input_names):
                path = Path(td) / f"{name}.parquet"
                relations[name].to_parquet(path, index=False)
                uris[name] = str(path)
            result = run_job("gold_dashboard", {
                "run_id": "dashboard-fixture-run", "input_snapshot": "synthetic-fixture-v1",
                "output_version": "dashboard-v1", "dry_run": True,
                "namespace": "test_fixture", "provenance": "test_fixture",
                "input_uris": uris, "input_versions": {name: "synthetic-v1" for name in uris},
                "max_input_rows": 100, "max_uncompressed_bytes": 4 * 1024 * 1024,
            })
            self.assertEqual(result["status"], "dry_run")
            self.assertIn("gold_prediction_region", result["manifest"]["artifacts"])

    @unittest.skipUnless(importlib.util.find_spec("duckdb"), "DuckDB is required for serving fixture execution")
    def test_end_to_end_fixture_gold_and_serving(self):
        result = run_fixture_smoke(run_id="airflow-fixture-test", output_version="v-test", dry_run=True)
        self.assertEqual(result["status"], "validated_only")
        self.assertIn("gold_ml_station_day_features", result["tables"])
        self.assertIn("gold_prediction_region", result["tables"])


if __name__ == "__main__":
    unittest.main()

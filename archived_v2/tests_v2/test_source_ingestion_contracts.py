"""Offline source-adapter acceptance: no network or MinIO is required."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from wildfire_lakehouse_v2.jobs.cli import JOB_HANDLERS, run_job
from wildfire_lakehouse_v2.jobs.source_ingestion import run_ingestion


class IngestionContracts(unittest.TestCase):
    def setUp(self):
        self.config = {"run_id": "check-2026", "input_snapshot": "approved-001", "output_version": "v1",
                       "namespace": "test_fixture", "provenance": "test_fixture", "dry_run": True}

    def test_all_ingestion_handlers_are_registered(self):
        for src in ("gridmet", "noaa_hms", "landfire", "usfs", "gacc"):
            self.assertIn("ingest_" + src, JOB_HANDLERS)
        self.assertIn("silver_dashboard_extension", JOB_HANDLERS)
        self.assertIn("storage_health", JOB_HANDLERS)

    def test_gridmet_plan_is_explicit_and_offline(self):
        output = run_job("ingest_gridmet", {**self.config, "years": [2024], "variables": ["tmmx", "pr"]})
        self.assertEqual(output["status"], "dry_run")
        self.assertEqual(output["planned"], ["gridmet/tmmx_2024.nc", "gridmet/pr_2024.nc"])

    def test_hms_plan_is_offline(self):
        output = run_job("ingest_noaa_hms", {**self.config, "years": [2023, 2024]})
        self.assertEqual(output["network_requests"], 2)
        self.assertEqual(len(output["planned"]), 2)

    def test_manual_source_requires_existing_read_only_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "gacc.geojson"
            source.write_text('{"type":"FeatureCollection","features":[]}', encoding="utf-8")
            output = run_job("ingest_gacc", {**self.config, "source_files": [
                {"path": str(source), "name": "gacc.geojson", "format": "json"}]})
            self.assertEqual(output["local_files"], 1)
            self.assertEqual(source.read_text(encoding="utf-8"), '{"type":"FeatureCollection","features":[]}')

    def test_reject_duplicate_and_unsafe_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "same.json"
            source.write_text("{}", encoding="utf-8")
            row = {"path": str(source), "name": "same.json", "format": "json"}
            with self.assertRaises(ValueError):
                run_ingestion({**self.config, "source_files": [row, row]}, "usfs")
            with self.assertRaises(ValueError):
                run_ingestion({**self.config, "source_files": [{**row, "name": "../escape"}]}, "usfs")

    def test_fail_closed_on_network_without_permission(self):
        with self.assertRaises(ValueError):
            run_job("ingest_gridmet", {**self.config, "dry_run": False, "years": [2024], "variables": ["pr"]})

    def test_production_requires_explicit_approval(self):
        config = {**self.config, "namespace": "new_pipeline", "provenance": "new_pipeline", "dry_run": False}
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "gacc.geojson"
            source.write_text("{}", encoding="utf-8")
            with patch.dict("os.environ", {"V2_PRODUCTION_WRITES_APPROVED": "NO"}):
                with self.assertRaises(PermissionError):
                    run_job("ingest_gacc", {**config, "source_files": [
                        {"path": str(source), "name": "gacc.geojson", "format": "json"}]})

    def test_production_transformation_not_misrepresented_as_implemented(self):
        with self.assertRaisesRegex(ValueError, "Production transformation"):
            run_job("silver_core", {**self.config, "namespace": "new_pipeline", "provenance": "new_pipeline"})

    def test_storage_health_dryrun_does_not_access_network(self):
        result = run_job("storage_health", self.config)
        self.assertEqual(result["status"], "dry_run")


if __name__ == "__main__":
    unittest.main()

class RemotePlanningContracts(unittest.TestCase):
    def setUp(self):
        self.conf = {"run_id": "r2026", "input_snapshot": "s2026", "output_version": "v2", "dry_run": True,
                     "namespace": "test_fixture", "provenance": "test_fixture"}

    def test_usfs_approved_archive_plan(self):
        self.assertEqual(run_job("ingest_usfs", {**self.conf, "auto_fetch": True})["planned"],
                         ["geography/usfs_administrative_forest.zip"])

    def test_gacc_explicit_auto_fetch_plans_feature_bundle(self):
        result = run_job("ingest_gacc", {**self.conf, "auto_fetch": True})
        self.assertEqual(result["planned"], ["geography/gacc.geojson"])

    def test_landfire_aoi_plan_is_bounded_and_requires_email(self):
        job = {"forest_id": "forest1", "bounds": [-120, 40, -119, 41], "email": "contact@example.org"}
        result = run_job("ingest_landfire", {**self.conf, "landfire_jobs": [job]})
        self.assertEqual(result["planned"], ["landfire/forest1.zip"])
        with self.assertRaises(ValueError):
            run_job("ingest_landfire", {**self.conf, "landfire_jobs": [{**job, "email": ""}]})
        with self.assertRaises(ValueError):
            run_job("ingest_landfire", {**self.conf, "landfire_jobs": [{**job, "bounds": [-150, 40, -119, 41]}]})

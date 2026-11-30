import unittest

from wildfire_lakehouse_v2.adapters.base import HttpArtifactFetcher, NetworkDisabledError
from wildfire_lakehouse_v2.adapters.sources import GACCGeographyAdapter, GridMETAdapter, LANDFIREAdapter, NOAAHMSAdapter, USFSGeographyAdapter
from wildfire_lakehouse_v2.contracts.schema import FieldContract, TableContract, compare_schema
from wildfire_lakehouse_v2.contracts.issues import DataIssue, Disposition, IssueCategory, RowDecision
from wildfire_lakehouse_v2.validation.row import RowRule, evaluate_row
from wildfire_lakehouse_v2.validation.quarantine import QuarantineSink
from wildfire_lakehouse_v2.jobs.contracts import JobContext, Provenance
from wildfire_lakehouse_v2.validation.artifact import validate_artifact
import zipfile
from pathlib import Path
import tempfile
import json


class AdapterPlanTests(unittest.TestCase):
    def test_gridmet_request_matches_current_filename_pattern(self):
        request = next(GridMETAdapter().plan([2024], ["erc"]))
        self.assertEqual(request.url, "https://www.northwestknowledge.net/metdata/data/erc_2024.nc")
        self.assertEqual(request.relative_destination, "gridmet/erc_2024.nc")

    def test_hms_plans_annual_zip_without_fetching(self):
        request = next(NOAAHMSAdapter().plan([2023]))
        self.assertEqual(request.url.rsplit("/", 1)[-1], "hms_fire2023.zip")
        with self.assertRaises(NetworkDisabledError):
            HttpArtifactFetcher().fetch(request, __import__("pathlib").Path("."))

    def test_landfire_submission_does_not_print_sensitive_params(self):
        request = LANDFIREAdapter().submission("LF2024_EVC", (-120, 35, -119, 36), "local@example.invalid")
        self.assertNotIn("local@example.invalid", repr(request))
        self.assertEqual(request.params["Layer_List"], "LF2024_EVC")

    def test_geography_request_plans_are_bounded(self):
        usfs = USFSGeographyAdapter().plan_official_archive()
        self.assertEqual(usfs.expected_format, "zip")
        gacc = GACCGeographyAdapter()
        self.assertEqual(gacc.ids_request().params["returnIdsOnly"], "true")
        batches = list(gacc.feature_batches("OBJECTID", range(101), batch_size=50))
        self.assertEqual(len(batches), 3)
        self.assertEqual(batches[0].params["objectIds"], ",".join(map(str, range(50))))

    def test_landfire_submit_and_status_protocol_can_be_contract_tested_offline(self):
        class FakeFetcher:
            def request_json(self, request, *, allow_network=False, **kwargs):
                self_request = request
                if self_request.url.endswith("/job/submit"):
                    return {"jobId": "fixture-job-1", "success": True}
                return {"status": "Succeeded", "downloadUrl": "https://lfps.example.invalid/results/file.zip"}

        fetcher = FakeFetcher()
        adapter = LANDFIREAdapter("https://lfps.example.invalid/api")
        job_id = adapter.submit_job("LF2024_EVC", (-120, 35, -119, 36), "fixture@example.invalid", allow_network=True, fetcher=fetcher)
        self.assertEqual(job_id, "fixture-job-1")
        url, status = adapter.wait_for_job(job_id, allow_network=True, max_wait_seconds=1, poll_seconds=1, fetcher=fetcher)
        self.assertEqual(url, "https://lfps.example.invalid/results/file.zip")
        self.assertEqual(status["status"], "Succeeded")

    def test_gacc_batch_failure_fallback_is_bounded_and_reports_ids(self):
        class FakeFetcher:
            def request_json(self, request, *, allow_network=False, **kwargs):
                if request.url.endswith("/FeatureServer/0"):
                    return {"objectIdField": "OBJECTID", "fields": []}
                if request.params.get("returnIdsOnly") == "true":
                    return {"objectIds": [1, 2, 3]}
                ids = [int(value) for value in request.params["objectIds"].split(",")]
                if ids == [1, 2]:
                    raise RuntimeError("simulated batch error")
                return {"features": [{"properties": {"OBJECTID": value}, "geometry": None} for value in ids]}

        result = GACCGeographyAdapter().fetch_features(allow_network=True, batch_size=2, fetcher=FakeFetcher())
        self.assertEqual(result["requested_ids"], 3)
        self.assertEqual(result["feature_count"], 3)
        self.assertEqual(result["failed_object_ids"], ())


class ContractTests(unittest.TestCase):
    def test_schema_comparison_reports_differences_without_inference(self):
        contract = TableContract("fixture", "explicit grain", (FieldContract("id", "int64"), FieldContract("day", "date")))
        actual = {"id": "int64", "unexpected": "string"}
        result = compare_schema(contract, actual)
        self.assertEqual({row.category for row in result}, {"missing_column", "unexpected_column"})

    def test_issue_categories_and_dispositions_remain_separate(self):
        issue = DataIssue(IssueCategory.MISSING, "required_value", "value absent", "value")
        decision = RowDecision(Disposition.QUARANTINED, (issue,))
        self.assertTrue(decision.quarantined)
        self.assertFalse(decision.accepted)

    def test_row_rules_preserve_distinct_issue_and_disposition(self):
        rule = RowRule("lat_required", IssueCategory.MISSING, Disposition.QUARANTINED, lambda row: row.get("lat") is not None, "latitude required", "lat")
        decision = evaluate_row({"lat": None}, (rule,))
        self.assertTrue(decision.quarantined)
        self.assertEqual(decision.issues[0].category, IssueCategory.MISSING)

    def test_quarantine_sink_is_fixture_only_and_preserves_original_row(self):
        issue = DataIssue(IssueCategory.INVALID, "range", "outside configured range", "measure")
        decision = RowDecision(Disposition.QUARANTINED, (issue,))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "test_fixture" / "quarantine.jsonl"
            sink = QuarantineSink(path)
            self.assertTrue(sink.write({"measure": -9, "extra": "kept"}, decision, source_identity="fixture-1"))
            saved = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(saved["original_row"], {"measure": -9, "extra": "kept"})
            with self.assertRaises(ValueError):
                QuarantineSink(Path(tmp) / "quarantine.jsonl")

    def test_job_context_accepts_only_explicit_nonlegacy_output_namespace(self):
        fixture = JobContext("unit-1", Provenance.TEST_FIXTURE, ("s3://wildfire-test-bronze/test_fixture/a.json",), "test_fixture/unit-1")
        self.assertEqual(fixture.provenance, Provenance.TEST_FIXTURE)
        with self.assertRaises(ValueError):
            JobContext("legacy", Provenance.LEGACY_IMPORT, (), "legacy_import/x")
        with self.assertRaises(ValueError):
            JobContext("bad", Provenance.NEW_PIPELINE, (), "test_fixture/bad")

    def test_csv_validation_is_header_only_and_does_not_invent_types(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fixture.csv"
            path.write_text("a,b\n1,2\n", encoding="utf-8")
            contract = TableContract("fixture", "explicit test grain", (FieldContract("a", "int64"), FieldContract("b", "string")))
            result = validate_artifact(path, "csv", contract=contract)
            self.assertTrue(result.valid)
            self.assertEqual(result.method, "header_only")
            self.assertEqual(result.columns, (("a", "unknown_header_only"), ("b", "unknown_header_only")))

    def test_parquet_validation_uses_footer_metadata_only(self):
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError:
            self.skipTest("PyArrow unavailable")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fixture.parquet"
            pq.write_table(pa.table({"id": pa.array([1, 2], type=pa.int64())}), path)
            contract = TableContract("fixture", "explicit test grain", (FieldContract("id", "int64"),))
            result = validate_artifact(path, "parquet", contract=contract)
            self.assertTrue(result.valid)
            self.assertEqual(result.row_count, 2)
            self.assertEqual(result.method, "parquet_footer_metadata_only")

    def test_zip_validation_reports_full_crc_scan(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fixture.zip"
            with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
                archive.writestr("fixture.txt", "small")
            result = validate_artifact(path, "zip")
            self.assertTrue(result.valid)
            self.assertEqual(result.method, "full_archive_crc_scan")


if __name__ == "__main__":
    unittest.main()

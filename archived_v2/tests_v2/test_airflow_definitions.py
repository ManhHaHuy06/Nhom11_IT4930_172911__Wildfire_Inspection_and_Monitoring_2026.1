"""Static safety checks; runtime DAG parsing requires the Airflow image."""
import ast
import json
import contextlib
import io
import tempfile
import unittest
from types import SimpleNamespace
from pathlib import Path

from wildfire_lakehouse_v2.jobs.airflow_tasks import JobBlockedError, execute_airflow_job
from wildfire_lakehouse_v2.jobs.cli import JobNotImplementedError, build_parser, main, run_job


ROOT = Path(__file__).resolve().parents[1]


class AirflowDefinitionTests(unittest.TestCase):
    def test_dag_module_is_manual_only_and_bounded(self):
        source = (ROOT / "dags" / "wildfire_v2_workflows.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        keywords = {
            node.arg: ast.unparse(node.value)
            for node in ast.walk(tree)
            if isinstance(node, ast.keyword)
        }
        self.assertEqual(keywords.get("schedule"), "None")
        self.assertEqual(keywords.get("catchup"), "False")
        self.assertEqual(keywords.get("max_active_runs"), "1")
        self.assertEqual(keywords.get("max_active_tasks"), "2")
        for source_name in ("gridmet", "noaa_hms", "landfire", "usfs", "gacc"):
            self.assertIn(f'"{source_name}"', source)
        self.assertIn('f"wildfire_v2_ingest_{_source}"', source)
        self.assertNotRegex(source.lower(), r"mtbs")
        source_dags = 5  # five entries in the source-specific ingestion tuple above
        named_dags = sum(
            1 for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "_dag"
            and node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str)
        )
        # Twelve original workflows plus the explicit bounded raw-Bronze
        # sample E2E DAG; production schedules remain manual-only.
        self.assertEqual(source_dags + named_dags, 13)
        self.assertIn('"wildfire_v2_raw_bronze_sample_e2e"', source)
        self.assertIn('"raw_bronze_sample_e2e"', source)

    def test_compose_pauses_dags_when_created_and_uses_localexecutor_postgres(self):
        compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
        self.assertIn('AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "true"', compose)
        self.assertIn("AIRFLOW__CORE__EXECUTOR: LocalExecutor", compose)
        self.assertIn("postgres:16.6", compose)

    def test_task_boundary_fails_closed_without_handler(self):
        source = (ROOT / "src" / "wildfire_lakehouse_v2" / "jobs" / "airflow_tasks.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        self.assertTrue(any(isinstance(node, ast.Raise) for node in ast.walk(tree)))
        self.assertIn("run_job(job_key", source)

    def test_task_boundary_requires_explicit_versions_and_test_writes(self):
        source = (ROOT / "src" / "wildfire_lakehouse_v2" / "jobs" / "airflow_tasks.py").read_text(encoding="utf-8")
        self.assertIn('("run_id", "input_snapshot", "output_version", "dry_run")', source)
        self.assertIn('conf.get("provenance") != "test_fixture"', source)

    def test_airflow_dispatch_fails_closed_and_validates_run_contract(self):
        context = {"dag_run": SimpleNamespace(conf={})}
        with self.assertRaisesRegex(ValueError, "Explicit run configuration"):
            execute_airflow_job("bronze_to_silver", **context)
        context["dag_run"].conf = {
            "run_id": "fixture-1", "input_snapshot": "snapshot-1",
            "output_version": "v1", "dry_run": True,
            "provenance": "test_fixture",
        }
        with self.assertRaises(JobBlockedError):
            execute_airflow_job("bronze_to_silver", **context)

    def test_cli_rejects_unsupported_jobs_and_non_fixture_namespaces(self):
        conf = {"run_id": "r1", "input_snapshot": "snapshot-1", "output_version": "v1", "dry_run": True, "namespace": "test_fixture", "provenance": "test_fixture"}
        with self.assertRaises(JobNotImplementedError):
            run_job("bronze_to_silver", conf)
        conf["namespace"] = "legacy_import"
        with self.assertRaisesRegex(ValueError, "test_fixture namespace"):
            run_job("fixture_smoke", conf)

    def test_cli_config_file_supplies_global_run_arguments(self):
        config = {
            "run_id": "fixture-config-test", "input_snapshot": "synthetic-fixture-v1",
            "output_version": "v1", "dry_run": True, "namespace": "test_fixture",
            "provenance": "test_fixture",
        }
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "job.json"
            artifact = Path(td) / "small.csv"
            artifact.write_text("id,value\n1,2\n", encoding="utf-8")
            config["artifacts"] = [{"path": str(artifact), "format": "csv"}]
            path.write_text(json.dumps(config), encoding="utf-8")
            parsed = build_parser().parse_args(["bronze_validation", "--config", str(path)])
            self.assertIsNone(parsed.run_id)
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                self.assertEqual(main(["bronze_validation", "--config", str(path)]), 0)
            self.assertIn('"status": "validated"', stdout.getvalue())

    def test_bronze_validation_handler_reads_fixture_and_fails_quality_gate(self):
        with tempfile.TemporaryDirectory() as td:
            artifact = Path(td) / "small.csv"
            artifact.write_text("id,value\n1,2\n", encoding="utf-8")
            conf = {"run_id": "r1", "input_snapshot": "synthetic-fixture-v1", "output_version": "v1", "dry_run": True, "namespace": "test_fixture", "provenance": "test_fixture", "artifacts": [{"path": str(artifact), "format": "csv"}]}
            result = run_job("bronze_validation", conf)
            self.assertEqual(result["status"], "validated")
            task_result = execute_airflow_job("bronze_validation", dag_run=SimpleNamespace(conf={key: value for key, value in conf.items() if key != "namespace"}))
            self.assertEqual(task_result["status"], "validated")
            artifact.write_text("", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "quality gate failed"):
                run_job("bronze_validation", conf)


if __name__ == "__main__":
    unittest.main()

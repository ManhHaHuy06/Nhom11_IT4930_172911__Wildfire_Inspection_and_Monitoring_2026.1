
"""Airflow stage dispatcher for Wildfire Lakehouse V3.

Bronze sources are uploaded manually.
Silver, Gold, training and inference use the existing pipeline.
Publish is incremental, non-destructive and resumable.
"""

from __future__ import annotations

import argparse
import json
import os
import re

from datetime import date
from pathlib import Path


STAGES = (
    "preflight",
    "stage",
    "normalize_hms",
    "bronze_quality",
    "landfire",
    "silver",
    "spark_silver",
    "geography",
    "gold",
    "spark_serving",
    "train",
    "inference",
    "spark_predictions",
    "publish",
)


def _safe_component(value):
    value = re.sub(
        r"[^A-Za-z0-9_-]", "_", str(value)
    )
    if not value.strip("_"):
        raise ValueError("Invalid run-id")
    return value


def _publish(root, run_id, dry_run=False):
    from .publish import plan_publish, publish
    from .storage import (
        client,
        json_object,
        upload_atomic_file,
    )

    s3 = client()
    plans = {}

    # Validate BOTH layers before uploading any Silver/Gold data.
    # Buckets are NOT required to be empty.
    for layer in ("silver", "gold"):
        plans[layer] = plan_publish(
            layer,
            root / "data" / layer,
            s3=s3,
        )

    if dry_run:
        return {
            layer: {
                "unit_count": plans[layer]["unit_count"],
                "total_objects": plans[layer]["local_count"],
                "new_objects": plans[layer]["new_count"],
                "unchanged_objects": plans[layer][
                    "unchanged_count"
                ],
                "status": "dry_run_pass",
            }
            for layer in ("silver", "gold")
        }

    result = {}

    for layer in ("silver", "gold"):
        published = publish(
            layer,
            root / "data" / layer,
            run_id,
            plan=plans[layer],
            s3=s3,
        )

        result[layer] = {
            "total_objects": len(published),
            "uploaded": sum(
                item["status"] == "uploaded"
                for item in published
            ),
            "unchanged": sum(
                item["status"] == "unchanged"
                for item in published
            ),
            "status": "complete",
        }

    # Model artifacts are stored outside Gold.
    # Keep versions separate to avoid clobbering the
    # model that produced historical predictions.
    model_root = root / "models"
    model_uploaded = 0
    model_unchanged = 0

    if model_root.is_dir():
        version = "unversioned"
        metrics_path = (
            model_root / "model_metrics.json"
        )

        if metrics_path.exists():
            metadata = json.loads(
                metrics_path.read_text(
                    encoding="utf-8"
                )
            )

            version = re.sub(
                r"[^A-Za-z0-9_.-]",
                "_",
                str(
                    metadata.get(
                        "version", "unversioned"
                    )
                ),
            )

        for item in sorted(model_root.iterdir()):
            if not item.is_file():
                continue

            outcome = upload_atomic_file(
                s3,
                item,
                "wildfire-artifacts",
                f"models/{version}/{item.name}",
                if_exists="verify",
            )

            if outcome["status"] == "uploaded":
                model_uploaded += 1
            else:
                model_unchanged += 1

    result["models"] = {
        "uploaded": model_uploaded,
        "unchanged": model_unchanged,
    }

    # Keep quality reports in Metadata, not in Silver
    # table folders.
    reports = (
        root / "data" / "silver" / "reports"
    )
    report_uploaded = 0
    report_unchanged = 0

    if reports.is_dir():
        for item in sorted(reports.rglob("*")):
            if not item.is_file():
                continue

            relative = item.relative_to(
                reports
            ).as_posix()

            outcome = upload_atomic_file(
                s3,
                item,
                "wildfire-metadata",
                f"quality/silver/{run_id}/{relative}",
                if_exists="verify",
            )

            if outcome["status"] == "uploaded":
                report_uploaded += 1
            else:
                report_unchanged += 1

    result["quality_reports"] = {
        "uploaded": report_uploaded,
        "unchanged": report_unchanged,
    }

    # Write lineage AFTER all layer and artifact uploads.
    json_object(
        s3,
        "wildfire-metadata",
        f"lineage/{run_id}.json",
        {
            "run_id": run_id,
            "manual_bronze_upload": True,
            "crawling_performed": False,
            "source_manifest":
                "manifests/bronze_staged.json",
            "silver_manifest":
                f"manifests/silver/{run_id}.json",
            "gold_manifest":
                f"manifests/gold/{run_id}.json",
            "stages": [
                "bronze_quality",
                "landfire",
                "source_silver",
                "spark_silver",
                "geography",
                "spark_gold",
                "spark_serving",
                "xgboost",
                "inference",
                "spark_predictions",
            ],
            "retired_sources": ["mtbs"],
        },
    )

    # Commit marker. This is updated only after all
    # required uploads, manifests and reports complete.
    json_object(
        s3,
        "wildfire-metadata",
        "published/current.json",
        {
            "run_id": run_id,
            "status": "validated",
            "results": result,
        },
    )

    return result


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "stage", choices=STAGES
    )
    parser.add_argument(
        "--start",
        default=os.getenv(
            "START_DATE", "2023-01-01"
        ),
    )
    parser.add_argument(
        "--end",
        default=os.getenv(
            "END_DATE", "2024-12-31"
        ),
    )
    parser.add_argument(
        "--run-id",
        default="fresh-rebuild-initial",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate publish without uploading",
    )

    args = parser.parse_args()
    args.run_id = _safe_component(args.run_id)

    if args.dry_run and args.stage != "publish":
        parser.error(
            "--dry-run is only supported for publish"
        )

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)

    if start > end:
        raise ValueError(
            "Start date must not exceed end date"
        )

    startyear = start.year
    endyear = end.year

    root = Path(
        os.getenv(
            "REBUILD_WORKSPACE", "/workspace"
        )
    ).resolve()

    root.mkdir(
        parents=True, exist_ok=True
    )

    if args.stage == "preflight":
        from .bronze import inventory
        result = inventory(
            startyear, endyear
        )

    elif args.stage == "stage":
        from .bronze import stage
        result = str(
            stage(root, startyear, endyear)
        )

    elif args.stage == "normalize_hms":
        os.environ["DATA_ROOT"] = str(
            root / "data"
        )
        from .hms import normalize
        result = normalize(
            root, startyear, endyear
        )

    elif args.stage == "bronze_quality":
        from .bronze_quality import validate
        result = validate(
            root, startyear, endyear
        )

    elif args.stage == "landfire":
        os.environ["DATA_ROOT"] = str(
            root / "data"
        )
        from .landfire import prepare
        result = prepare(root)

    elif args.stage == "silver":
        from .silver import build
        build(root, args.start, args.end)
        result = (
            "silver source-specific processing complete"
        )

    elif args.stage == "spark_silver":
        from .spark_silver import run
        result = run(root)

    elif args.stage == "geography":
        from .geo_extension import build
        result = build(root)

    elif args.stage == "gold":
        from .spark_gold import run
        run(
            root,
            Path(
                "/opt/config/feature_columns.json"
            ),
        )
        result = "Spark Gold complete"

    elif args.stage == "spark_serving":
        from .spark_serving import run
        run(root)
        result = (
            "Spark V2 serving tables complete"
        )

    elif args.stage == "train":
        from .model import train
        result = train(
            root,
            Path(
                "/opt/config/feature_columns.json"
            ),
        )

    elif args.stage == "inference":
        from .model import inference
        result = {
            "predicted_stations": inference(root)
        }

    elif args.stage == "spark_predictions":
        from .spark_predictions import run
        run(root)
        result = (
            "prediction aggregates complete"
        )

    elif args.stage == "publish":
        import logging

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s | %(levelname)s | %(message)s",
            force=True,
        )
                
        result = _publish(
            root,
            args.run_id,
            dry_run=args.dry_run,
        )

    print(
        json.dumps(
            {
                "stage": args.stage,
                "result": result,
            },
            default=str,
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()

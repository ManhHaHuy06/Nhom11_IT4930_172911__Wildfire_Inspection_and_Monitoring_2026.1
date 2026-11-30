"""Fixture-isolated quarantine sink preserving original row values."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from wildfire_lakehouse_v2.contracts.issues import RowDecision


class QuarantineSink:
    def __init__(self, path: Path, *, provenance: str = "test_fixture") -> None:
        if provenance != "test_fixture":
            raise ValueError("This initial sink is limited to test_fixture; production quarantine needs an approved storage contract")
        resolved = path.expanduser().resolve()
        if "test_fixture" not in {part.casefold() for part in resolved.parts}:
            raise ValueError("Quarantine fixture output path must include a test_fixture segment")
        self.path = resolved

    def write(self, row: Mapping[str, Any], decision: RowDecision, *, source_identity: str | None = None) -> bool:
        if not decision.quarantined:
            return False
        payload = {
            "provenance": "test_fixture",
            "quarantined_at_utc": datetime.now(timezone.utc).isoformat(),
            "source_identity": source_identity,
            "original_row": dict(row),
            "issues": [
                {"category": issue.category.value, "rule_id": issue.rule_id, "message": issue.message, "field": issue.field}
                for issue in decision.issues
            ],
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
        return True

"""Bounded Dashboard parity audit: legacy page code + V2 cache-backed runtime."""
from __future__ import annotations

import json
from pathlib import Path

from streamlit.testing.v1 import AppTest


V2 = Path(__file__).resolve().parents[1]
ROOT = V2.parent


def main() -> int:
    legacy = (ROOT / "wildfire_dashboard.py").read_text(encoding="utf-8")
    migrated = (V2 / "wildfire_dashboard.py").read_text(encoding="utf-8")
    marker = "def page_overview() -> None:"
    legacy_page_logic = legacy[legacy.index(marker):]
    migrated_page_logic = migrated[migrated.index(marker):]
    if legacy_page_logic != migrated_page_logic:
        raise AssertionError("Dashboard page/business logic differs from the legacy application")

    initial = AppTest.from_file(str(V2 / "wildfire_dashboard.py"), default_timeout=90).run()
    if initial.exception:
        raise RuntimeError(f"V2 initial Dashboard render failed: {initial.exception[0].message}")
    page_radio = next((item for item in initial.radio if item.label == "Điều hướng"), None)
    if page_radio is None:
        raise AssertionError("Dashboard navigation control is missing")
    pages = list(page_radio.options)
    if len(pages) != 4:
        raise AssertionError(f"unexpected legacy Dashboard page count: {len(pages)}")

    observations = {}
    for page in pages:
        app = AppTest.from_file(str(V2 / "wildfire_dashboard.py"), default_timeout=90).run()
        nav = next(item for item in app.radio if item.label == "Điều hướng")
        nav.set_value(page).run()
        if app.exception:
            raise RuntimeError(f"page {page!r} failed: {app.exception[0].message}")
        observations[page] = {
            "exceptions": 0,
            "metrics": len(app.metric),
            "plotly_charts": len(app.get("plotly_chart")),
            "dataframes": len(app.dataframe),
            "selectboxes": len(app.selectbox),
        }
    print(json.dumps({
        "status": "PASS",
        "evidence": "all page functions from def page_overview to EOF byte-identical to legacy source; V2 AppTest passed each navigation page against checksum-verified MinIO cache",
        "pages": observations,
        "business_logic_changed": False,
    }, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

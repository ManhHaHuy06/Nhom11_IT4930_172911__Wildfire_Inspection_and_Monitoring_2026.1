"""Read-only repository audit; never contacts sources, Docker or MinIO."""
from __future__ import annotations
import ast
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQUIRED_SOURCE_JOBS = {
    'ingest_gridmet', 'ingest_noaa_hms', 'ingest_landfire', 'ingest_usfs', 'ingest_gacc',
    'silver_dashboard_extension', 'storage_health'
}

def main():
    cli = ROOT/'src/wildfire_lakehouse_v2/jobs/cli.py'
    tree = ast.parse(cli.read_text(encoding='utf-8'))
    registered = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == 'JOB_HANDLERS' and isinstance(node.value, ast.Dict):
                    registered = {key.value for key in node.value.keys if isinstance(key, ast.Constant) and isinstance(key.value, str)}
    archived = sorted(p.name for p in (ROOT/'legacy_source').glob('*.py'))
    required_docs = ('AGENTS.md','docs/BUSINESS_RULES.md','docs/DATA_ANALYSIS.md','docs/SYSTEMS.md','docs/IMPLEMENTATION_STATUS.md')
    missing_docs = [name for name in required_docs if not (ROOT/name).exists()]
    result = {
        'classification': 'PARTIAL_NOT_PRODUCTION_ACCEPTED',
        'registered_handlers': sorted(registered),
        'unregistered_production_handlers': sorted(REQUIRED_SOURCE_JOBS - registered),
        'reference_crawlers': archived,
        'missing_core_documents': missing_docs,
        'legacy_source_is_reference_only': True,
        'production_e2e_verified_here': False,
    }
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 1 if missing_docs else 0

if __name__ == '__main__':
    raise SystemExit(main())

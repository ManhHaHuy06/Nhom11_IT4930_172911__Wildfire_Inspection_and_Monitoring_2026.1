"""Packaging-level static guardrails, no external dependencies needed."""
from pathlib import Path
import ast

ROOT = Path(__file__).resolve().parents[1]

def test_agent_docs_exist():
    for p in ('AGENTS.md','docs/BUSINESS_RULES.md','docs/DATA_ANALYSIS.md','docs/SYSTEMS.md','docs/IMPLEMENTATION_STATUS.md'):
        assert (ROOT/p).is_file()

def test_retired_crawler_not_packaged_in_reference():
    assert not (ROOT/'legacy_source/crawl_mtbs.py').exists()

def test_no_fastapi_in_runtime_dependencies():
    assert 'fastapi' not in (ROOT/'requirements-runtime.txt').read_text().lower()

def test_legacy_source_is_not_an_active_import_in_jobs():
    for source in (ROOT/'src').rglob('*.py'):
        syntax = ast.parse(source.read_text(encoding='utf-8'))
        for n in ast.walk(syntax):
            if isinstance(n, ast.Import):
                assert all(not item.name.startswith('legacy_source') for item in n.names)
            elif isinstance(n, ast.ImportFrom):
                assert not (n.module or '').startswith('legacy_source')

from __future__ import annotations
import ast,json,sys
from pathlib import Path
import pytest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from wildfire_rebuild.bronze import VARS,SOURCES


def test_bronze_business_paths():
    assert SOURCES==('geography/','gridmet/','landfire/','noaa_hms/')
    assert len(VARS)==15
    assert 'mtbs/' not in SOURCES


def test_feature_contract():
    features=json.loads((ROOT/'config'/'feature_columns.json').read_text())
    assert len(features)==len(set(features))==207
    for col in ('tmmx_day_0','tmmx_day_6','vpd_mean7','fire_days_7d','tree_cover_pct'):
        assert col in features


def test_single_rebuild_dag_no_crawling():
    code=(ROOT/'dags'/'wildfire_full_rebuild.py').read_text()
    assert 'wildfire_full_rebuild' in code
    assert all(t in code for t in ('preflight','spark_silver','gold','inference','publish'))
    assert not any(f'crawl_{x}' in code for x in ('gridmet','geography','landfire','noaa_hms'))
    assert len(list((ROOT/'dags').glob('*.py')))==1


def test_published_table_layout_is_business_first():
    code=(ROOT/'src'/'wildfire_rebuild'/'spark_gold.py').read_text()
    assert "'ml/gold_ml_station_day_features'" in code
    assert "'gold_forest_daily'" in (ROOT/'src'/'wildfire_rebuild'/'spark_serving.py').read_text()
    assert 'partitionBy(\'year\')' in code
    for token in ('legacy_import/','snapshot=','import_id='):
        assert token not in code


def test_no_mtbs_code_in_active_source_builder():
    code=(ROOT/'legacy_source'/'build_silver.py').read_text().lower()
    assert 'process_mtbs' not in code
    assert 'fact_mtbs_perimeter' not in code


def test_docker_isolated_configuration():
    import yaml
    data=yaml.safe_load((ROOT/'compose.yaml').read_text())
    svc=data['services']
    assert {'minio','postgres','airflow-scheduler','airflow-webserver','mlflow','dashboard'} <= set(svc)
    mounts=svc['airflow-scheduler']['volumes']
    assert any('/workspace' in str(x) for x in mounts)
    assert all('../data/bronze' not in str(x) for x in mounts)


def test_parser_python_files():
    roots=[ROOT/'src'/'wildfire_rebuild',ROOT/'dags',ROOT/'scripts']
    paths=[p for parent in roots for p in parent.glob('*.py')]
    assert len(paths)>5
    for p in paths:
        ast.parse(p.read_text(encoding='utf-8'),filename=str(p))


def test_empty_bronze_rejected(monkeypatch):
    from wildfire_rebuild import bronze
    monkeypatch.setattr(bronze,'client',lambda:object())
    monkeypatch.setattr(bronze,'objects',lambda s,b,p:iter(()))
    with pytest.raises(FileNotFoundError,match='Bronze incomplete'):
        bronze.inventory(2023,2024)

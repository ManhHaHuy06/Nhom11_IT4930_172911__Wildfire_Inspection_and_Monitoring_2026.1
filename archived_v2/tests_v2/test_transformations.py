from __future__ import annotations

import json
import importlib.util
import tempfile
import unittest
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds

from wildfire_lakehouse_v2.transformations.gridmet import extract_weather
from wildfire_lakehouse_v2.transformations.hms import normalize_hms
from wildfire_lakehouse_v2.transformations.publication import validate_station_day_keys, write_fixture_parquet
from wildfire_lakehouse_v2.transformations.silver import apply_weather_quality, build_dim_date, build_fire_station_daily, build_station_daily, convert_temperature
from wildfire_lakehouse_v2.transformations.spatial import assign_station_gacc, build_forest_gacc_bridge
from wildfire_lakehouse_v2.transformations.spatial import assign_hms_spatial
from wildfire_lakehouse_v2.transformations.gridmet import make_stations
from wildfire_lakehouse_v2.transformations.geography import transform_usfs
from wildfire_lakehouse_v2.transformations.quality import validate_foreign_key, validate_silver_relations
from wildfire_lakehouse_v2.transformations.io import parquet_batches
from wildfire_lakehouse_v2.transformations.gold import WEATHER_COLUMNS, build_gold_frames, build_serving_frames


ROOT = Path(__file__).resolve().parents[2]


class SilverTransformationTests(unittest.TestCase):
    def test_weather_quality_nulls_hard_domain_but_preserves_row_and_flags_iqr(self):
        rows = []
        for i in range(22):
            r = {c: float(i % 5 + 1) for c in WEATHER_COLUMNS}
            r.update(station_id=f"s{i}", date=f"2024-01-{(i%28)+1:02d}")
            rows.append(r)
        rows[0]["pr"] = -2.0
        rows[1]["tmmx"] = 500.0
        rows[2]["vpd"] = 1000.0
        out = apply_weather_quality(pd.DataFrame(rows))
        self.assertEqual(len(out.data), len(rows))
        self.assertTrue(pd.isna(out.data.loc[0, "pr"]))
        self.assertTrue(pd.isna(out.data.loc[1, "tmmx"]))
        self.assertTrue(out.data.loc[2, "qc_outlier_iqr_vpd"])
        self.assertEqual(len(out.quarantine), 2)
        self.assertEqual(out.metrics["imputation_performed"], False)

    def test_temperature_conversion_known_and_inferred_unit(self):
        vals, method = convert_temperature(pd.Series([273.15, 280.0]), {"units": "K"})
        self.assertEqual(method, "converted_K_to_C")
        self.assertAlmostEqual(vals.iloc[0], 0.0)
        vals, method = convert_temperature(pd.Series([280.0]), {})
        self.assertEqual(method, "assumed_K_from_gridMET_convention")
        self.assertAlmostEqual(vals.iloc[0], 6.85)

    def test_hms_invalid_duplicate_negative_frp_and_null_semantics(self):
        rows = [
            {"date":"2024-01-02", "datetime_utc":"2024-01-02T01:00:00Z", "latitude":40, "longitude":-120, "frp":5, "satellite":"A", "method":"M"},
            {"date":"2024-01-02", "datetime_utc":"2024-01-02T01:00:00Z", "latitude":40, "longitude":-120, "frp":5, "satellite":"A", "method":"M"},
            {"date":"2024-01-03", "datetime_utc":"2024-01-03T01:00:00Z", "latitude":40, "longitude":-120, "frp":-999, "satellite":"B", "method":"M"},
            {"date":"2024-01-03", "datetime_utc":"2024-01-03T01:00:00Z", "latitude":100, "longitude":-120, "frp":1},
        ]
        result = normalize_hms(pd.DataFrame(rows), "2024-01-01", "2024-01-31")
        self.assertEqual(result.metrics, {"input_rows":4,"invalid_rows":1,"exact_duplicates":1,"negative_frp_nulled":1,"accepted_rows":2})
        self.assertTrue(pd.isna(result.accepted.iloc[1].frp))
        self.assertEqual(result.quarantine.invalid_reason.value_counts().to_dict(), {"exact_duplicate_source_record":1,"negative_frp_set_to_null_in_silver":1,"missing_or_out_of_range_coordinates":1})

    def test_station_day_mart_is_weather_led_left_join(self):
        weather = pd.DataFrame({"station_id":["s1","s2"], "date":["2024-01-01","2024-01-01"], "tmmx":[20.,21.]})
        landcover = pd.DataFrame({"station_id":["s1"], "tree_cover_pct":[30]})
        fire = pd.DataFrame({"station_id":["s1"], "date":["2024-01-01"], "hms_detection_count":[2], "hms_total_frp":[4.], "hms_mean_frp":[2.], "hms_max_frp":[3.], "hms_detection_observed":[True], "hms_source":["NOAA_HMS"]})
        mart = build_station_daily(pd.DataFrame(), weather, landcover, fire)
        self.assertEqual(len(mart), 2)
        self.assertEqual(mart.station_id.tolist(), ["s1","s2"])
        self.assertTrue(pd.isna(mart.loc[1,"hms_detection_count"]))
        self.assertFalse(mart.loc[1,"hms_detection_observed"])
        self.assertTrue(pd.isna(mart.loc[1,"tree_cover_pct"]))

    def test_fire_daily_counts_distinct_detection_and_all_null_frp(self):
        d = pd.DataFrame({"station_id":["s1","s1","s1"], "date":["2024-01-01T00:00:00Z"]*3, "detection_id":["a","a","b"], "frp":[None,None,None]})
        result = build_fire_station_daily(d)
        self.assertEqual(result.hms_detection_count.iloc[0], 2)
        self.assertTrue(pd.isna(result.hms_total_frp.iloc[0]))
        self.assertTrue(result.hms_detection_observed.iloc[0])

    def test_dim_date_types_and_complete_calendar(self):
        d = build_dim_date("2024-02-28", "2024-03-01")
        self.assertEqual(d.date_key.tolist(), [20240228,20240229,20240301])
        self.assertEqual(str(d.year.dtype), "int16")
        self.assertEqual(d.day_of_week.tolist(), [2,3,4])

    def test_duplicate_station_day_key_is_detected(self):
        frame = pd.DataFrame({"station_id":["s","s"],"date":["2024-01-01"]*2})
        with self.assertRaises(ValueError): validate_station_day_keys(frame, "mart_station_daily")


class GoldTransformationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.features = json.loads((ROOT / "feature_columns.json").read_text(encoding="utf-8"))

    def test_gold_rows_windows_labels_and_dashboard_kpis(self):
        rows = []
        dates = pd.date_range("2024-01-01", periods=15, freq="2D")  # ROWS semantics: intentionally not consecutive dates
        for i, date in enumerate(dates):
            row = {c: float(i + 1) for c in WEATHER_COLUMNS}
            row.update({"station_id":"s1", "date":date, "forest_id":"f1", "latitude":40., "longitude":-120., "landfire_value":130, "tree_cover_pct":30, "landfire_year":2024, "weather_complete":True, "weather_missing_count":0, "weather_qc_flag_count":0, "hms_detection_count":1 if i==9 else (None if i==2 else 0), "hms_total_frp":7. if i==9 else None})
            if i==4: row["tmmx"]=float("nan")
            rows.append(row)
        det = pd.DataFrame([
            {"detection_id":"d1", "datetime_utc":pd.Timestamp("2024-01-01T01:00:00Z"), "date":dates[0], "latitude":40., "longitude":-120., "frp":10., "station_id":"s1", "distance_m":12., "station_match_method":"nearest_station_within_2000m", "station_match_status":"matched", "forest_id":"f1", "gacc_id":"g1", "source":"NOAA_HMS", "satellite":"sat", "method":"m", "ecosystem":None, "source_year":2024},
            {"detection_id":"d2", "datetime_utc":pd.Timestamp("2024-01-01T02:00:00Z"), "date":dates[0], "latitude":41., "longitude":-121., "frp":None, "station_id":None, "distance_m":None, "station_match_method":"nearest_station_within_2000m", "station_match_status":"unmatched_within_2km", "forest_id":None, "gacc_id":None, "source":"NOAA_HMS", "satellite":"sat", "method":"m", "ecosystem":None, "source_year":2024},
        ])
        out = build_gold_frames({"mart_station_daily":pd.DataFrame(rows), "fact_fire_detection":det}, self.features)
        feat = out["gold_ml_station_day_features"]
        self.assertEqual(len(feat),2)
        row = feat.loc[pd.to_datetime(feat.date).eq(dates[6])].iloc[0]
        self.assertEqual(row.history_days_available, 7)
        self.assertEqual(row.future_days_available, 7)
        self.assertEqual(row.hms_detection_count_at_t, 0)  # zero is a modeled fallback; NULL source remains distinct in Silver
        self.assertEqual(row.target_hms_detection_count_7d, 1)
        self.assertEqual(row.y_fire_next_7d, 1)
        self.assertEqual(row.fire_days_7d, 0)
        self.assertTrue(pd.isna(row.tmmx_day_2))
        self.assertAlmostEqual(row.tmmx_mean7,23/6,places=5)
        self.assertEqual(list(out["gold_ml_model_matrix"].columns), self.features)
        self.assertEqual(set(map(str, out["gold_ml_model_matrix"].dtypes)), {"float32"})
        self.assertEqual(str(out["gold_ml_label_index"].y_fire_next_7d.dtype),"int32")
        self.assertEqual(str(out["gold_ml_label_index"].target_fire_days_7d.dtype),"int64")
        self.assertEqual(len(out["gold_fire_hotspots"]), 2)  # unmatched detection retained
        fire_day = out["gold_fire_daily"].iloc[0]
        self.assertEqual(fire_day.hms_detection_count, 2)
        self.assertEqual(fire_day.matched_detection_count, 1)
        self.assertEqual(fire_day.unmatched_detection_count, 1)
        self.assertEqual(fire_day.total_frp, 10)

    @unittest.skipUnless(importlib.util.find_spec("duckdb"), "DuckDB is not installed in the host test environment")
    def test_duckdb_backend_rows_windows_and_serving_risk_aggregation(self):
        rows=[]; dates=pd.date_range("2024-01-01",periods=15,freq="2D")
        for i,date in enumerate(dates):
            row={c:float(i+1) for c in WEATHER_COLUMNS}
            row.update({"station_id":"s1","date":date,"forest_id":"f1","latitude":40.,"longitude":-120.,"landfire_value":130,"tree_cover_pct":30,"landfire_year":2024,"weather_complete":True,"weather_missing_count":0,"weather_qc_flag_count":0,"hms_detection_count":1 if i==9 else 0,"hms_total_frp":7. if i==9 else None})
            rows.append(row)
        det=pd.DataFrame([{"detection_id":"d1","datetime_utc":dates[0],"date":dates[0],"latitude":40.,"longitude":-120.,"frp":10.,"station_id":"s1","distance_m":10.,"station_match_method":"nearest_station_within_2000m","station_match_status":"matched","forest_id":"f1","gacc_id":"g1","source":"NOAA_HMS","satellite":"s","method":"m","ecosystem":None,"source_year":2024}])
        gold=build_gold_frames({"mart_station_daily":pd.DataFrame(rows),"fact_fire_detection":det},self.features)
        self.assertEqual(len(gold["gold_ml_station_day_features"]),2)
        self.assertEqual(list(gold["gold_ml_model_matrix"].columns),self.features)
        daily=gold["gold_fire_daily"].iloc[0]
        self.assertEqual((daily.hms_detection_count,daily.matched_detection_count,daily.unmatched_detection_count),(1,1,0))

        station_map=pd.DataFrame({"station_id":["s1"],"gacc_id":["g1"],"gacc_name":["Region"]})
        det2=pd.concat([det,pd.DataFrame([{**det.iloc[0].to_dict(),"detection_id":"d2","station_id":None,"station_match_status":"unmatched_within_2km","frp":None}])],ignore_index=True)
        relation={"mart_station_daily":pd.DataFrame(rows),"fact_fire_detection":det2,"dim_date":pd.DataFrame({"date":dates[:2]}),"dim_region":pd.DataFrame({"gacc_id":["g1"],"gacc_name":["Region"]}),"dim_forest":pd.DataFrame({"forest_id":["f1"],"forest_name":["Forest"]}),"dim_station_region_map":station_map,"bridge_forest_gacc":pd.DataFrame({"forest_id":["f1"],"gacc_id":["g1"]}),"predictions":pd.DataFrame({"gacc_id":["g1","g1"],"forest_id":["f1","f1"],"prediction_as_of_date":[dates[0].date()]*2,"prediction_run_id":["r1"]*2,"model_version":["m1"]*2,"prediction_horizon_days":[7]*2,"risk_score":[.2,.8],"risk_flag_at_validation_threshold":[False,True],"risk_level_display_band":["Low","Very High"]})}
        serving=build_serving_frames(relation)
        self.assertEqual(len(serving["gold_region_daily"]),2)
        self.assertEqual(serving["gold_region_daily"].iloc[0].hms_detection_count,2)
        risk=serving["gold_prediction_region"].iloc[0]
        self.assertAlmostEqual(risk.mean_risk_score,.5)
        self.assertAlmostEqual(risk.median_risk_score,.5)
        self.assertAlmostEqual(risk.p90_risk_score,.74)
        self.assertEqual(risk.stations_over_threshold,1)
        self.assertEqual(risk.very_high_station_count,1)

    def test_allowlist_must_have_207_ordered_entries(self):
        with self.assertRaises(ValueError): build_gold_frames({}, self.features[:10])
        bad=self.features.copy(); bad[-1]="y_fire_next_7d"
        with self.assertRaisesRegex(ValueError,"label/support/identifier"):
            build_gold_frames({},bad)


class PublicationTests(unittest.TestCase):
    def test_fixture_publication_is_create_only_and_manifest_has_lineage(self):
        with tempfile.TemporaryDirectory() as td:
            frame = pd.DataFrame({"x":[1,2]})
            path, manifest_path = write_fixture_parquet(frame, td, "test_fixture/run-1/output.parquet", job_name="fixture", job_version="1", output_version="v1", input_versions={"input":"v1"}, input_paths={"input":"fixture://source"})
            meta = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertEqual(meta["provenance"], "test_fixture")
            self.assertEqual(meta["output_rows"], 2)
            self.assertEqual(meta["lineage"]["inputs"], ["input"])
            with self.assertRaises(FileExistsError): write_fixture_parquet(frame, td, "test_fixture/run-1/output.parquet", job_name="fixture", job_version="1", output_version="v1", input_versions={"input":"v1"}, input_paths={})

    def test_dry_run_validates_contract_without_writing(self):
        with tempfile.TemporaryDirectory() as td:
            frame=pd.DataFrame({"a":[1]})
            path,manifest=write_fixture_parquet(frame,td,"test_fixture/dry/output.parquet",job_name="dry",job_version="2",output_version="out-1",input_versions={"src":"in-1"},input_paths={"src":"local-fixture"},expected_columns=("a",),dry_run=True)
            self.assertFalse(path.exists()); self.assertFalse(manifest.exists())

    def test_local_parquet_reader_projects_and_filters_in_batches(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"part-000.parquet"
            pd.DataFrame({"id":[1,2,3],"value":[10,20,30],"unused":["a","b","c"]}).to_parquet(p,index=False)
            batches=list(parquet_batches(str(p),batch_size=2,columns=["id","value"],filters=ds.field("id")>=2))
            got=pd.concat([b.to_pandas() for b in batches],ignore_index=True)
            self.assertEqual(got.to_dict("records"),[{"id":2,"value":20},{"id":3,"value":30}])
            self.assertEqual(list(got.columns),["id","value"])

    def test_cross_table_quality_reports_unmatched_without_dropping(self):
        weather=pd.DataFrame({"station_id":["s1","s2"],"date":["2024-01-01","2024-01-01"]})
        mart=pd.DataFrame({"station_id":["s1","s2"],"date":["2024-01-01","2024-01-01"]})
        detections=pd.DataFrame({"detection_id":["d1","d2"],"station_id":["s1",None],"forest_id":["f1",None],"gacc_id":["g1",None]})
        report=validate_silver_relations({"fact_weather_daily":weather,"mart_station_daily":mart,"fact_fire_detection":detections})
        self.assertEqual(report["mart_weather_coverage"]["weather_keys_missing_from_mart"],0)
        self.assertEqual(report["fact_fire_detection"]["unmatched_station_id"],1)

    def test_foreign_key_quarantines_nonnull_orphan_but_retains_null(self):
        child=pd.DataFrame({"station_id":["ok","orphan",None],"value":[1,2,3]})
        parent=pd.DataFrame({"station_id":["ok"]})
        kept,quarantine=validate_foreign_key(child,"station_id",parent,"station_id")
        self.assertEqual(kept.station_id.iloc[0],"ok")
        self.assertTrue(pd.isna(kept.station_id.iloc[1]))
        self.assertEqual(quarantine.station_id.tolist(),["orphan"])
        self.assertEqual(quarantine.invalid_reason.iloc[0],"orphan_foreign_key_station_id")


@unittest.skipUnless(importlib.util.find_spec("geopandas"), "geopandas is not installed in host test environment")
class SpatialTransformationTests(unittest.TestCase):
    def test_within_boundary_unmatched_and_many_to_many_forest_gacc(self):
        import geopandas as gpd
        from shapely.geometry import Polygon
        forests = gpd.GeoDataFrame({"forest_id":["f1","f2"],"forest_name":["F1","F2"]}, geometry=[Polygon([(0,0),(2,0),(2,2),(0,2)]),Polygon([(1,0),(3,0),(3,2),(1,2)])], crs="EPSG:4326")
        gaccs = gpd.GeoDataFrame({"gacc_id":["g1","g2"],"gacc_name":["G1","G2"]}, geometry=[Polygon([(0,0),(1.5,0),(1.5,2),(0,2)]),Polygon([(1.5,0),(3,0),(3,2),(1.5,2)])], crs="EPSG:4326")
        bridge = build_forest_gacc_bridge(forests, gaccs)
        self.assertEqual(set(zip(bridge.forest_id, bridge.gacc_id)), {("f1","g1"),("f1","g2"),("f2","g1"),("f2","g2")})
        stations = pd.DataFrame({"station_id":["inside","boundary","outside","invalid"],"forest_id":["f1"]*4,"forest_name":["F1"]*4,"latitude":[1.,1.,5.,None],"longitude":[0.5,0.,5.,0.]})
        overlap_gacc=gpd.GeoDataFrame({"gacc_id":["g0"],"gacc_name":["G0"]},geometry=[Polygon([(0,0),(2,0),(2,2),(0,2)])],crs="EPSG:4326")
        multi_gacc=pd.concat([gaccs,overlap_gacc],ignore_index=True)
        multi_gacc=gpd.GeoDataFrame(multi_gacc,geometry="geometry",crs="EPSG:4326")
        mapped = assign_station_gacc(stations, forests, multi_gacc).set_index("station_id")
        self.assertEqual(mapped.loc["inside","gacc_id"], "g0")
        self.assertEqual(mapped.loc["inside","gacc_match_count"],2)
        self.assertEqual(mapped.loc["boundary","gacc_assignment_method"], "unassigned")
        self.assertTrue(pd.isna(mapped.loc["outside","gacc_id"]))
        self.assertEqual(mapped.loc["invalid","gacc_assignment_method"], "invalid_coordinates")

    def test_gridmet_coordinate_membership_raster_nodata_and_tree_value(self):
        import geopandas as gpd
        import numpy as np
        import rasterio
        import xarray as xr
        from rasterio.transform import from_bounds
        from shapely.geometry import Polygon
        with tempfile.TemporaryDirectory() as td:
            td=Path(td); nc=td/"coords.nc"
            xr.Dataset(coords={"lat":[0.5,1.5],"lon":[0.5,1.5]}).to_netcdf(nc)
            forests=gpd.GeoDataFrame({"forest_id":["z_forest","a_forest"],"forest_name":["Z","A"]},geometry=[Polygon([(0,0),(2,0),(2,2),(0,2)]),Polygon([(0,0),(1,0),(1,1),(0,1)])],crs="EPSG:4326")
            raster=td/"tree.tif"
            with rasterio.open(raster,"w",driver="GTiff",height=2,width=2,count=1,dtype="int16",crs="EPSG:4326",transform=from_bounds(0,0,2,2,2,2),nodata=-9999) as dst:
                dst.write(np.array([[110,-9999],[119,199]],dtype="int16"),1)
            stations,landcover,metrics=make_stations(forests,nc,{"z_forest":raster,"a_forest":raster},(0,2,0,2),[110,119,199],"STN")
            self.assertEqual(len(stations),3)
            self.assertEqual(set(stations.landfire_value),{110,119,199})
            self.assertEqual(int(metrics.loc[metrics.stage.eq("rejected_by_landfire"),"rows"].iloc[0]),1)
            self.assertTrue((stations.tree_cover_pct==stations.landfire_value-100).all())
            # The overlapping point is assigned to the lexical first forest, matching legacy sort.
            overlap=stations[(stations.longitude==0.5)&(stations.latitude==0.5)]
            self.assertEqual(overlap.forest_id.iloc[0],"a_forest")
            self.assertEqual(len(landcover),3)

    def test_gridmet_nearest_cell_temperature_units_and_crs_contract(self):
        import geopandas as gpd
        import numpy as np
        import xarray as xr
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"grid.nc"; dims=("day","lat","lon"); coords={"day":pd.to_datetime(["2024-01-01"]),"lat":[40.0,41.0],"lon":[-121.0,-120.0]}
            data={}
            for col in WEATHER_COLUMNS:
                value=290.0 if col=="tmmx" else (280.0 if col=="tmmn" else (60.0 if col=="rmax" else (20.0 if col=="rmin" else 1.0)))
                data[col]=(dims,np.full((1,2,2),value,dtype="float32"))
            ds=xr.Dataset(data,coords=coords); ds["tmmx"].attrs["units"]="K"; ds["tmmn"].attrs["units"]="K"; ds.to_netcdf(p)
            stations=pd.DataFrame({"station_id":["s1"],"latitude":[40.2],"longitude":[-120.2]})
            files={(2024,c):p for c in WEATHER_COLUMNS}
            weather,audit=extract_weather(files,stations,"2024-01-01","2024-01-01")
            self.assertEqual(len(weather),1)
            self.assertAlmostEqual(weather.tmmx.iloc[0],16.85,places=3)
            self.assertEqual(audit["tmmx_2024"]["source_units"],"K")
            self.assertEqual(audit["tmmx_2024"]["silver_conversion"],"converted_K_to_C")
            bad_forests=gpd.GeoDataFrame({"forest_id":[],"forest_name":[]},geometry=[],crs="EPSG:5070")
            with self.assertRaisesRegex(ValueError,"EPSG:4326"):
                make_stations(bad_forests,p,{},(-125,-66,24,50),[110],"STN")

    def test_gridmet_quarantine_is_opt_in_and_preserves_legacy_return_shape(self):
        import numpy as np
        import xarray as xr
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"grid.nc"
            dims=("day","lat","lon")
            data={column:(dims,np.full((1,1,1), 1.0, dtype="float32")) for column in WEATHER_COLUMNS}
            xr.Dataset(data, coords={"day":pd.to_datetime(["2024-01-01"]),"lat":[40.0],"lon":[-120.0]}).to_netcdf(path)
            stations=pd.DataFrame({"station_id":["s1"],"latitude":[40.0],"longitude":[-120.0]})
            files={(2024,column):path for column in WEATHER_COLUMNS}
            legacy_shape=extract_weather(files,stations,"2024-01-01","2024-01-01")
            with_quarantine=extract_weather(files,stations,"2024-01-01","2024-01-01",include_quarantine=True)
            self.assertEqual(len(legacy_shape),2)
            self.assertEqual(len(with_quarantine),3)
            pd.testing.assert_frame_equal(legacy_shape[0],with_quarantine[0])
            self.assertEqual(len(with_quarantine[2]),0)

    def test_hms_nearest_station_two_kilometer_limit_and_unmatched_retention(self):
        import geopandas as gpd
        from shapely.geometry import Polygon
        forests=gpd.GeoDataFrame({"forest_id":["f1"]},geometry=[Polygon([(-121,39),(-119,39),(-119,41),(-121,41)])],crs="EPSG:4326")
        gacc=gpd.GeoDataFrame({"gacc_id":["g1"]},geometry=[Polygon([(-121,39),(-119,39),(-119,41),(-121,41)])],crs="EPSG:4326")
        stations=pd.DataFrame({"station_id":["s1"],"latitude":[40.],"longitude":[-120.]})
        detections=pd.DataFrame({"detection_id":["near","within","far"],"latitude":[40.,40.,40.],"longitude":[-120.,-119.985,-119.95],"frp":[1.,2.,3.]})
        result=assign_hms_spatial(detections,stations,forests,gacc).set_index("detection_id")
        self.assertEqual(result.loc["near","station_id"],"s1")
        self.assertAlmostEqual(result.loc["near","distance_m"],0,places=4)
        self.assertEqual(result.loc["within","station_id"],"s1")
        self.assertLessEqual(result.loc["within","distance_m"],2000)
        self.assertTrue(pd.isna(result.loc["far","station_id"]))
        self.assertEqual(result.loc["far","station_match_status"],"unmatched_within_2km")
        self.assertEqual(len(result),3)

    def test_invalid_geometry_repair_and_null_geometry_quarantine(self):
        import geopandas as gpd
        from shapely.geometry import Polygon
        bowtie=Polygon([(0,0),(2,2),(0,2),(2,0),(0,0)])
        source=gpd.GeoDataFrame({"ADMINFORESTID":["A","B"],"FORESTNAME":["A","B"]},geometry=[bowtie,None],crs="EPSG:4326")
        forests,quarantine=transform_usfs(source,(-1,3,-1,3))
        self.assertEqual(forests.forest_id.tolist(),["A"])
        self.assertTrue(forests.geometry.is_valid.all())
        self.assertIn("null_empty_or_invalid_geometry_after_repair",quarantine.invalid_reason.tolist())


if __name__ == "__main__":
    unittest.main()

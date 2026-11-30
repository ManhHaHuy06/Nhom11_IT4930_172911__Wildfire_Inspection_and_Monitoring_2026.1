"""Silver transformation functions. Functions are side-effect free unless stated."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

import pandas as pd


WEATHER_COLUMNS = ("tmmx", "tmmn", "pr", "rmax", "rmin", "sph", "srad", "vs", "bi", "fm100", "fm1000", "erc", "etr", "pet", "vpd")
HARD_BOUNDS = {
    "tmmx": (-90.0, 70.0), "tmmn": (-90.0, 70.0), "pr": (0.0, None),
    "rmax": (0.0, 100.0), "rmin": (0.0, 100.0), "srad": (0.0, None),
    "vs": (0.0, None), "vpd": (0.0, None), "sph": (0.0, None),
}


def convert_temperature(series: pd.Series, attrs: Mapping[str, Any]) -> tuple[pd.Series, str]:
    """Port of build_silver._convert_temperature_to_celsius."""
    units = str(attrs.get("units", "")).strip().lower()
    values = pd.to_numeric(series, errors="coerce")
    if units in {"k", "kelvin", "degrees_k", "degree_k"}:
        return values - 273.15, "converted_K_to_C"
    if units in {"c", "degc", "degree_celsius", "degrees_celsius", "Â°c"}:
        return values, "already_C"
    finite = values.dropna()
    if not finite.empty and finite.median() > 100:
        return values - 273.15, "assumed_K_from_gridMET_convention"
    return values, "units_unconfirmed_no_conversion"


@dataclass(frozen=True)
class QualityResult:
    data: pd.DataFrame
    quarantine: pd.DataFrame
    metrics: Mapping[str, Any]


def apply_weather_quality(weather: pd.DataFrame) -> QualityResult:
    """Retain rows, null hard-domain violations, quarantine evidence, flag IQR outliers."""
    out = weather.copy()
    quarantine: list[pd.DataFrame] = []
    domains: dict[str, int] = {}
    outliers: dict[str, int] = {}
    present = [c for c in WEATHER_COLUMNS if c in out]
    for col in present:
        out[col] = pd.to_numeric(out[col], errors="coerce")
        if col not in HARD_BOUNDS:
            domains[col] = 0
            continue
        low, high = HARD_BOUNDS[col]
        bad = out[col].notna()
        if low is not None:
            bad &= out[col] < low
        if high is not None:
            bad |= out[col].notna() & (out[col] > high)
        domains[col] = int(bad.sum())
        if bad.any():
            q = out.loc[bad, [c for c in ("station_id", "date", col) if c in out]].copy()
            q["invalid_reason"] = f"{col}_outside_hard_domain"
            q["original_value"] = q[col]
            quarantine.append(q)
            out.loc[bad, col] = float("nan")
    out["qc_flag_tmmn_gt_tmmx"] = False
    if {"tmmn", "tmmx"}.issubset(out.columns):
        mask = out.tmmn.notna() & out.tmmx.notna() & (out.tmmn > out.tmmx)
        out.loc[mask, "qc_flag_tmmn_gt_tmmx"] = True
        if mask.any():
            q = out.loc[mask, ["station_id", "date", "tmmn", "tmmx"]].copy()
            q["invalid_reason"] = "tmmn_greater_than_tmmx_review_required"
            quarantine.append(q)
    out["qc_flag_rmin_gt_rmax"] = False
    if {"rmin", "rmax"}.issubset(out.columns):
        mask = out.rmin.notna() & out.rmax.notna() & (out.rmin > out.rmax)
        out.loc[mask, "qc_flag_rmin_gt_rmax"] = True
        if mask.any():
            q = out.loc[mask, ["station_id", "date", "rmin", "rmax"]].copy()
            q["invalid_reason"] = "rmin_greater_than_rmax_review_required"
            quarantine.append(q)
    for col in present:
        flag = f"qc_outlier_iqr_{col}"
        out[flag] = False
        values = out[col].dropna()
        if len(values) < 20:
            outliers[col] = 0
            continue
        q1, q3 = values.quantile([0.25, 0.75])
        iqr = q3 - q1
        if pd.isna(iqr) or iqr == 0:
            outliers[col] = 0
            continue
        mask = out[col].notna() & ((out[col] < q1 - 3 * iqr) | (out[col] > q3 + 3 * iqr))
        out.loc[mask, flag] = True
        outliers[col] = int(mask.sum())
    if all(c in out for c in WEATHER_COLUMNS):
        out["weather_missing_count"] = out[list(WEATHER_COLUMNS)].isna().sum(axis=1)
        out["weather_complete"] = out.weather_missing_count.eq(0)
    else:
        raise ValueError("Silver weather quality requires all 15 legacy weather columns")
    qc_cols = [c for c in out if c.startswith("qc_flag_") or c.startswith("qc_outlier_iqr_")]
    out["weather_qc_flag_count"] = out[qc_cols].fillna(False).astype(bool).sum(axis=1)
    qout = pd.concat(quarantine, ignore_index=True, sort=False) if quarantine else pd.DataFrame()
    return QualityResult(out, qout, {"hard_domain_invalid": domains, "iqr_flagged": outliers, "imputation_performed": False})


def normalize_utc_naive(frame: pd.DataFrame, column: str = "date") -> pd.DataFrame:
    result = frame.copy()
    if column not in result:
        raise KeyError(f"missing required date column {column!r}")
    parsed = pd.to_datetime(result[column], errors="coerce", utc=True)
    invalid = parsed.isna() & result[column].notna()
    if invalid.any():
        raise ValueError(f"{column} has {int(invalid.sum())} unparseable non-null values")
    result[column] = parsed.dt.tz_localize(None)
    return result


def build_fire_station_daily(detections: pd.DataFrame) -> pd.DataFrame:
    cols = ["station_id", "date", "hms_detection_count", "hms_total_frp", "hms_mean_frp", "hms_max_frp", "hms_detection_observed", "hms_source"]
    if detections.empty or "station_id" not in detections:
        return pd.DataFrame(columns=cols)
    d = normalize_utc_naive(detections)
    matched = d[d.station_id.notna()].copy()
    if matched.empty:
        return pd.DataFrame(columns=cols)
    if "detection_id" not in matched or "frp" not in matched:
        raise ValueError("HMS aggregate requires detection_id and frp columns")
    grouped = matched.groupby(["station_id", "date"], dropna=False).agg(
        hms_detection_count=("detection_id", "nunique"),
        hms_total_frp=("frp", lambda s: s.sum(min_count=1)),
        hms_mean_frp=("frp", "mean"), hms_max_frp=("frp", "max"),
    ).reset_index()
    grouped["hms_detection_observed"] = True
    grouped["hms_source"] = "NOAA_HMS"
    return grouped


def build_station_daily(stations: pd.DataFrame, weather: pd.DataFrame, landcover: pd.DataFrame, fire_daily: pd.DataFrame) -> pd.DataFrame:
    """Weather-led left joins and explicit HMS observation semantics."""
    w = normalize_utc_naive(weather)
    f = normalize_utc_naive(fire_daily) if not fire_daily.empty else fire_daily.copy()
    if landcover.station_id.duplicated().any():
        raise ValueError("fact_landcover_station must be many-to-one by station_id")
    mart = w.merge(landcover, on="station_id", how="left", validate="many_to_one", suffixes=("", "_landfire"))
    if not f.empty:
        if f.duplicated(["station_id", "date"]).any():
            raise ValueError("fact_fire_station_daily must be unique by station_id + date")
        mart = mart.merge(f, on=["station_id", "date"], how="left", validate="one_to_one")
    else:
        for c in ("hms_detection_count", "hms_total_frp", "hms_mean_frp", "hms_max_frp"):
            mart[c] = float("nan")
        mart["hms_detection_observed"] = False
        mart["hms_source"] = pd.NA
    mart["hms_detection_observed"] = mart["hms_detection_observed"].fillna(False).astype(bool)
    mart = mart.sort_values(["station_id", "date"]).reset_index(drop=True)
    if mart.duplicated(["station_id", "date"]).any():
        raise ValueError("mart violates station_id + date grain")
    return mart


def build_dim_date(start: str, end: str) -> pd.DataFrame:
    dates = pd.date_range(start, end, freq="D")
    d = pd.DataFrame({"date": dates})
    d["date_key"] = d.date.dt.strftime("%Y%m%d").astype("int32")
    d["year"] = d.date.dt.year.astype("int16")
    d["quarter"] = d.date.dt.quarter.astype("int8")
    d["month"] = d.date.dt.month.astype("int8")
    d["day"] = d.date.dt.day.astype("int8")
    d["day_of_year"] = d.date.dt.day_of_year.astype("int16")
    d["day_of_week"] = d.date.dt.day_of_week.astype("int8")
    d["is_weekend"] = d.day_of_week.ge(5)
    return d


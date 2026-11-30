# Gold Machine Learning specification

## Artifacts and grain

| Artifact | Rows × columns (EDA scan) | Grain / use |
|---|---:|---|
| `data/gold/ml/gold_ml_station_day_features.parquet` | 26,046,168 × 221 | station/day feature plus label/support fields; wide model dataset source |
| `data/gold/ml/gold_ml_label_index.parquet` | 26,046,168 × 8 | same retained station/day rows, target and support index |

Rows/schema from current PyArrow batch scan recorded at [Gold inventory](../../reports/eda/gold/01_GOLD_ARCHITECTURE_AND_INVENTORY.md); all 18 parquet inputs profiled in batches. Feature/label key uniqueness for all rows was not fully measured. Label class profile from scan: 120,711 positive / 25,925,457 negative (0.46345% positive); all rows had `future_days_available=7`. These are EDA-reported snapshots.

## Feature engineering and temporal semantics

Code in `gold_pipeline.py:238-385` creates station/day rows from `mart_station_daily`, ordered within station. For configured weather fields it emits lag values T-6…T, rolling 7-row mean/min/max/population std, last value and current-minus-oldest delta. It adds month sine/cosine, fire-history signals, last-fire timing and HMS detection-at-current-day signals. The documented feature set is built from 15 weather variables. Exact field-level formula/source mapping: [Gold schema/data dictionary](../../reports/eda/gold/02_GOLD_SCHEMA_AND_DATA_DICTIONARY.md), and [ML data analysis](../../reports/eda/gold/05_GOLD_MACHINE_LEARNING_DATA_ANALYSIS.md).

Label uses fire occurrence over next seven dates/rows; target support fields include `y_fire_next_7d`, `target_fire_days_7d`, `target_hms_detection_count_7d`, `future_days_available` and internal `_future_n`. The build filters to seven history and seven future rows. Calendar-day continuity and look-ahead relation should be confirmed from exact SQL/window order before interpreting as 7 consecutive days. The all-7 future count scan is evidence that current saved rows pass that counter, not proof of continuity.

## Training/evaluation/inference code

- Training script feature allowlist has 207 predictor columns (`train_wildfire_xgboost.py:17-58`); it joins features and label index by station/date and samples deterministic negatives, retaining positives. It declares 2023 training period (exact bounds in script). Do not use all 221 columns as predictors.
- Evaluation script applies validation 2024-01-07..2024-06-23 and test 2024-07-01..2024-12-24; threshold is chosen on validation (`evaluate_wildfire_xgboost_after_training.py:183-270`). Not executed here.
- Inference reads features, saved model and station-region map; batch default 10,000, default start 2024-01-07 and threshold 0.8360062893081761 (`run_historical_inference.py:555-658`). Output includes score/threshold/risk classification. Score is not verified calibrated probability.

## Leakage / allowed feature treatment

The trainer's explicit 207-column allowlist is the operative predictor contract. Exclude label and forward/support columns (`y_fire_next_7d`, `target_fire_days_7d`, `target_hms_detection_count_7d`, `future_days_available`, `_future_n`) from predictor matrix. The feature file is wide and contains target/support data by construction. This is a direct code fact; a field should only be classified as leakage after checking generation timing. Current builder writes forward target fields beside predictors, while training applies allowlist. Avoid random row-level split as a substitute for temporal split; current script uses date ranges.

`HMS` negative target means no retained HMS detection in the target window, not confirmed absence of wildfire. Class imbalance and observation limitations should be carried into model interpretation. Model evaluation outcomes are not rerun; inspect existing artifacts only when specifically summarizing reported metrics.

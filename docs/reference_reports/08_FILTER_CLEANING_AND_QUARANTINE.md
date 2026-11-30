# 08 — Filter, Cleaning, Cast and Quarantine Rules

## Rule matrix

“Rows affected” is only populated where an existing data scan/audit provides evidence. Other counts are **NOT MEASURED**; code conditions alone do not prove current counts.

| Source | Step and condition | Action | Rows affected | Code evidence |
|---|---|---|---:|---|
| USFS/GACC | Null/empty/invalid geometry after attempted make_valid/buffer(0) | Quarantine attrs, remove geometry row | USFS 0 quarantined; GACC 0 per stored audit | `src/build_silver.py:264-303`; quality report |
| USFS | Outside configured CONUS rectangle | Remove; clip intersecting geometry to rectangle | NOT MEASURED | `:314-320` |
| USFS | Missing/empty forest ID after string trim | Quarantine and remove | NOT MEASURED | `:354-361` |
| USFS | Duplicate forest ID | Dissolve geometry, first forest name | Input 112 to 109 IDs in audit; exact multiplicities not recomputed | `:363-375` |
| GACC | Missing/blank ID | Generate stable `GACC_` hash from name and geometry | NOT MEASURED | `:391-410` |
| GACC | Duplicate GACC IDs | Dissolve by ID, first name | 10 source features to 9 GACC in audit; details not recomputed | `:412-421` |
| Station candidates | Outside bbox; not within forest | Excluded before station output | Candidate bbox=810,810; after forest=53,518 (audit); not all 757,292 are attributable solely to filter because exact sequential counts yes difference is arithmetic, not row identities | `:455-513` |
| LANDFIRE sample | Raster missing | Raise error, refuse silent continue | Current stage files 109; failed job rows 6 historical attempts | `:515-561` |
| LANDFIRE sample | Masked/nodata, nonfinite, or EVC code not in configured list | Exclude station candidate | 17,242 rejects in stored audit | `:538-549`; configured `src/config.py` |
| Station output | Duplicate generated station_id | Quarantine rows then raise; not silently deduplicate | 0 per audit | `src/build_silver.py:583-588` |
| GridMET | Date outside configured overlap | Filter | NOT MEASURED; code ranges annual extracts | `:906-913` |
| GridMET | Invalid/missing date | Quarantine then remove | NOT MEASURED | `:963-970` |
| GridMET | Duplicate station/date | Keep first; quarantine duplicates | 0 in final output; duplicate input count NOT MEASURED | `:972-977` |
| GridMET | Orphan station FK after left join | Quarantine then remove orphan | 0 non-null unmatched in final key validation; prior count before removal NOT MEASURED | `:981-992` |
| Weather | Hard domain breach | Quarantine offending variable value and set that measurement null; preserve row | Stored audit reported 0 counts for configured hard-bounded variables | `:667-713` |
| Weather | tmmn>tmmx or rmin>rmax | Flag + quarantine for review; values remain | Stored audit counts in quality report; not restated as deletion | `:715-733` |
| Weather | outside 3×IQR | QC flag only, keep original | Audit has per-variable flagged counts; no deletion | `:734-757` |
| Weather | Null measurement | Preserve; no imputation. Derived missing_count/complete flags. | Audit: zero missing cells in output (LOG VERIFIED) | `:763-777`; README |
| HMS crawler | Null date/coordinate; outside bbox; wrong year | Drop before normalized Bronze write | NOT MEASURED at each condition | `src/crawl_noaa_hms.py:255-269` |
| HMS crawler | Exact duplicate normalized output rows | `drop_duplicates` | NOT MEASURED | `:274-300` |
| HMS Silver | invalid date, coord outside [-90,90]/[-180,180], or date outside config | Quarantine and remove | NOT MEASURED | `src/build_silver.py:1095-1109` |
| HMS Silver | Duplicate source identity fields | Keep first, quarantine duplicate | NOT MEASURED | `:1111-1124` |
| HMS Silver | FRP < 0 | Quarantine row, null FRP, retain detection | 666,249 nulls in Silver FRP and 666,249 rows in each of two quarantine outputs; identity comparison NOT DONE | `:1126-1132`; profile |
| HMS attribution | No forest/GACC match or no station ≤2km | Left join keeps record with null attribution | Station null 3,692,665; forest null 3,183,353; GACC null 617,987 | `:1152-1213`; profile |
| HMS→daily | Null station_id | Exclude from station-day aggregate, retain in detection fact | 3,692,665 rows (from station null count; exact code filter applies) | `:1279-1284` |
| MTBS | No shapefile in archive | Skip archive; record metric | NOT MEASURED | `:1352-1369` |
| MTBS | Missing `.shx/.dbf/.prj` | Raise error | NOT MEASURED | `:1371-1385` |
| MTBS | Geometry invalid | Repair; irreparable quarantine/drop | NOT MEASURED for MTBS | `:1391-1393`; helper `:264-293` |
| MTBS | Outside CONUS; empty clipped geometry | Drop | NOT MEASURED | `:1394-1399` |
| MTBS | Exact duplicated attributes + geometry WKB | Quarantine duplicate, retain first | NOT MEASURED | `:1409-1417` |
| Dashboard extension | Invalid station coordinates | Retain in station map with null GACC and method label | report output exists; count use `silver_dashboard_v2_report.json` if needed; not independently recounted here | extension `:479-510,582-605` |

## Sentinel and NULL distinctions

- `-999` is directly observed in Bronze HMS `frp`; active Silver code does **not** special-case exactly -999. It invalidates every numeric negative FRP (`frp < 0`), records the row in quarantine, then assigns null. Do not describe -999 as a formally documented sentinel without source metadata.
- Bronze HMS fields have zero observed nulls, while schema allows null. Silver null station/forest/GACC are outputs of left spatial/nearest joins, not quarantined rows. Silver null FRP is a transformed measurement after a negative value rule.
- In mart, missing HMS aggregate values are null when no station-day detection group joins. `hms_detection_observed` is filled false. False means no matched HMS station-day observation in this table, not confirmed no fire.
- Statistical extremes are not deletions. Cross-variable violations are quarantined for review but values remain. Hard domain values are the only weather measurements nulled by rules.

## Quarantine identity limitation

The two `invalid_noaa_hms_frp*.parquet` files have the same row count (666,249); current `fact_fire_detection.frp` null count is also 666,249. This supports count agreement only. No canonical row-hash or key-based comparison of each quarantine row to Bronze/Silver was performed. Since `detection_id` is built after FRP is nulled and Bronze has no persistent native row ID, source identity reconstruction needs careful canonicalization.

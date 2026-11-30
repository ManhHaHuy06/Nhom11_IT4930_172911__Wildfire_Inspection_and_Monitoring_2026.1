from pathlib import Path
import os
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", override=False)


def _path_env(name: str, default: str) -> Path:
    p = Path(os.getenv(name, default)).expanduser()
    return p if p.is_absolute() else ROOT / p

DATA_ROOT = _path_env("DATA_ROOT", "data")
BRONZE = DATA_ROOT / "bronze"
SILVER = DATA_ROOT / "silver"
MANIFESTS = BRONZE / "manifests"
SILVER_PIPELINE_DIR = SILVER / "_pipeline"

MIN_LAT = float(os.getenv("CONUS_MIN_LAT", "24.0"))
MAX_LAT = float(os.getenv("CONUS_MAX_LAT", "49.5"))
MIN_LON = float(os.getenv("CONUS_MIN_LON", "-125.0"))
MAX_LON = float(os.getenv("CONUS_MAX_LON", "-66.5"))
START_DATE = os.getenv("START_DATE", "2023-01-01")
END_DATE = os.getenv("END_DATE", "2024-12-31")

GRIDMET_BASE_URL = os.getenv("GRIDMET_BASE_URL", "https://www.northwestknowledge.net/metdata/data").rstrip("/")
GRIDMET_VARIABLES = [x.strip() for x in os.getenv(
    "GRIDMET_VARIABLES", "tmmx,tmmn,pr,rmax,rmin,sph,srad,vs,bi,fm100,fm1000,erc,etr,pet,vpd"
).split(",") if x.strip()]

FOREST_ARCGIS_URL = os.getenv(
    "FOREST_ARCGIS_URL",
    "https://apps.fs.usda.gov/arcx/rest/services/EDW/EDW_ForestSystemBoundaries_01/MapServer/1",
).rstrip("/")
USFS_OFFICIAL_ZIP_URL = os.getenv(
    "USFS_OFFICIAL_ZIP_URL",
    "https://data.fs.usda.gov/geodata/edw/edw_resources/shp/BdyAdm_LSRS_AdministrativeForest.zip",
)
GACC_ARCGIS_URL = os.getenv(
    "GACC_ARCGIS_URL",
    "https://services3.arcgis.com/T4QMspbfLg3qTGWY/ArcGIS/rest/services/DMP_NationalGACCBoundaries_Public/FeatureServer/0",
).rstrip("/")
USFS_RAW = BRONZE / "geography" / "usfs_forests.geojson"
USFS_REPAIRED = BRONZE / "geography" / "usfs_forests_repaired.geojson"
GACC_FILE = BRONZE / "geography" / "gacc.geojson"

NOAA_HMS_BASE_URL = os.getenv(
    "NOAA_HMS_ANNUAL_URL",
    "https://satepsanone.nesdis.noaa.gov/pub/FIRE/web/HMS/Fire_Points/Shapefile/Annual_Bundles",
).rstrip("/")
NOAA_HMS_DIR = BRONZE / "noaa_hms"

LANDFIRE_EMAIL = os.getenv("LANDFIRE_EMAIL", "").strip()
LANDFIRE_API_BASE = os.getenv("LANDFIRE_API_BASE", "https://lfps.usgs.gov/api").rstrip("/")
LANDFIRE_LAYER = os.getenv("LANDFIRE_LAYER", "LF2024_EVC").strip() or "LF2024_EVC"
LANDFIRE_AOI_FILE = _path_env("LANDFIRE_AOI_FILE", "data/bronze/geography/usfs_forests_repaired.geojson")
LANDFIRE_DIR = BRONZE / "landfire"
LANDFIRE_RAW = LANDFIRE_DIR / "raw"
LANDFIRE_EXTRACTED = LANDFIRE_DIR / "extracted"
LANDFIRE_CLIPPED = LANDFIRE_DIR / "clipped"
LANDFIRE_LOGS = LANDFIRE_DIR / "logs"
LANDFIRE_MANIFEST = LANDFIRE_DIR / "manifest.csv"
# LF2024 EVC ADD: 110-199 = Tree Cover classes (10%-99%); 210-299 shrub; 310-399 herb.
LANDFIRE_TREE_VALUES = list(range(110, 200))

STATION_PREFIX = os.getenv("STATION_ID_PREFIX", "STN")

if not (MIN_LAT < MAX_LAT and MIN_LON < MAX_LON):
    raise ValueError("Invalid CONUS bounding box configuration")
if START_DATE > END_DATE:
    raise ValueError("START_DATE must be <= END_DATE")

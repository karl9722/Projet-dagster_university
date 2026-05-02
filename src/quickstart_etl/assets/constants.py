import os

DATA_DIR = "data"
RAW_DATA_DIR = os.path.join(DATA_DIR, "raw")
STAGING_DATA_DIR = os.path.join(DATA_DIR, "staging")
OUTPUTS_DIR = os.path.join(DATA_DIR, "outputs")
REQUESTS_DIR = os.path.join(DATA_DIR, "requests")

TAXI_TRIPS_TEMPLATE_FILE_PATH = os.path.join(RAW_DATA_DIR, "taxi_trips_{}.parquet")
TAXI_ZONES_FILE_PATH = os.path.join(RAW_DATA_DIR, "taxi_zones.csv")

MANHATTAN_STATS_FILE_PATH = os.path.join(STAGING_DATA_DIR, "manhattan_stats.geojson")
MANHATTAN_MAP_FILE_PATH = os.path.join(OUTPUTS_DIR, "manhattan_map.png")
TRIPS_BY_WEEK_FILE_PATH = os.path.join(OUTPUTS_DIR, "trips_by_week.csv")

REQUEST_DESTINATION_TEMPLATE_FILE_PATH = os.path.join(OUTPUTS_DIR, "{}.png")

START_DATE = "2023-01-01"
END_DATE = "2023-04-01"
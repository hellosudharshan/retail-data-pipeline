"""Paths and constants shared by the pipeline."""

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", ROOT / "data"))
RAW_DIR = DATA_DIR / "raw"  # landed Parquet files, partitioned by date
WAREHOUSE = DATA_DIR / "warehouse.duckdb"
QUALITY_DIR = DATA_DIR / "quality"  # Great Expectations HTML reports
ALERTS_LOG = Path(os.getenv("ALERTS_LOG", ROOT / "logs" / "alerts.log"))


def weather_mode() -> str:
    return os.getenv("WEATHER_MODE", "live")


# One store per city. Coordinates are used for the weather API.
STORES = [
    {"store_id": "S01", "store_name": "Chennai T. Nagar", "city": "Chennai",
     "state": "Tamil Nadu", "latitude": 13.0827, "longitude": 80.2707},
    {"store_id": "S02", "store_name": "Bengaluru Indiranagar", "city": "Bengaluru",
     "state": "Karnataka", "latitude": 12.9716, "longitude": 77.5946},
    {"store_id": "S03", "store_name": "Mumbai Andheri", "city": "Mumbai",
     "state": "Maharashtra", "latitude": 19.0760, "longitude": 72.8777},
    {"store_id": "S04", "store_name": "Delhi Connaught Place", "city": "Delhi",
     "state": "Delhi", "latitude": 28.6139, "longitude": 77.2090},
    {"store_id": "S05", "store_name": "Kolkata Park Street", "city": "Kolkata",
     "state": "West Bengal", "latitude": 22.5726, "longitude": 88.3639},
]

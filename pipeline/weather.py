"""Daily weather for the store cities from Open-Meteo (free, no API key).

- Recent days (last 60): the forecast API, which also serves the recent past.
- Older days: the historical archive API.
- One request for all cities, with automatic retries and exponential backoff on
  timeouts, HTTP 429 and 5xx (free public APIs are sometimes slow).

WEATHER_MODE=offline returns synthetic weather instead (for running without
internet, e.g. tests). Those rows are labelled source="offline-synthetic" so
they can never be mistaken for real measurements.
"""

import random
from datetime import date

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pipeline.config import STORES, weather_mode

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
DAILY = "temperature_2m_max,temperature_2m_min,precipitation_sum"


def _session() -> requests.Session:
    retry = Retry(total=5, connect=5, read=5, backoff_factor=2,  # waits 2, 4, 8, 16 s...
                  status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def _fetch_all(day: date) -> list[dict]:
    """One API call for all store cities (Open-Meteo accepts comma-separated coordinates)."""
    url = FORECAST_URL if (date.today() - day).days <= 60 else ARCHIVE_URL
    params = {"latitude": ",".join(str(s["latitude"]) for s in STORES),
              "longitude": ",".join(str(s["longitude"]) for s in STORES),
              "daily": DAILY, "start_date": day.isoformat(), "end_date": day.isoformat(),
              "timezone": "Asia/Kolkata"}
    response = _session().get(url, params=params, timeout=(10, 60))
    response.raise_for_status()
    results = response.json()
    results = results if isinstance(results, list) else [results]  # one city -> one object
    return [{"temperature_max_c": r["daily"]["temperature_2m_max"][0],
             "temperature_min_c": r["daily"]["temperature_2m_min"][0],
             "precipitation_mm": r["daily"]["precipitation_sum"][0],
             "source": "open-meteo"} for r in results]


def _offline_city(store: dict, day: date) -> dict:
    rng = random.Random(f"{store['city']}{day}")
    tmax = rng.uniform(26, 34)
    return {"temperature_max_c": round(tmax, 1), "temperature_min_c": round(tmax - 8, 1),
            "precipitation_mm": round(max(0.0, rng.gauss(2, 4)), 1),
            "source": "offline-synthetic"}


def fetch(day: date, mode: str | None = None) -> pd.DataFrame:
    mode = mode or weather_mode()
    if mode == "live":
        values = _fetch_all(day)  # same order as STORES
    else:
        values = [_offline_city(s, day) for s in STORES]
    rows = [{"weather_date": day, "city": s["city"], **v}
            for s, v in zip(STORES, values, strict=True)]
    return pd.DataFrame(rows)

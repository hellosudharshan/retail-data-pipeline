"""Daily weather for the store cities from Open-Meteo (free, no API key).

- Recent days (last 60): the forecast API, which also serves the recent past.
- Older days: the historical archive API.

WEATHER_MODE=offline returns synthetic weather instead (for running without
internet, e.g. tests). Those rows are labelled source="offline-synthetic" so
they can never be mistaken for real measurements.
"""

import random
from datetime import date

import pandas as pd
import requests

from pipeline.config import STORES, weather_mode

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
DAILY = "temperature_2m_max,temperature_2m_min,precipitation_sum"


def _fetch_city(store: dict, day: date) -> dict:
    url = FORECAST_URL if (date.today() - day).days <= 60 else ARCHIVE_URL
    params = {"latitude": store["latitude"], "longitude": store["longitude"], "daily": DAILY,
              "start_date": day.isoformat(), "end_date": day.isoformat(),
              "timezone": "Asia/Kolkata"}
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    daily = response.json()["daily"]
    return {"temperature_max_c": daily["temperature_2m_max"][0],
            "temperature_min_c": daily["temperature_2m_min"][0],
            "precipitation_mm": daily["precipitation_sum"][0],
            "source": "open-meteo"}


def _offline_city(store: dict, day: date) -> dict:
    rng = random.Random(f"{store['city']}{day}")
    tmax = rng.uniform(26, 34)
    return {"temperature_max_c": round(tmax, 1), "temperature_min_c": round(tmax - 8, 1),
            "precipitation_mm": round(max(0.0, rng.gauss(2, 4)), 1),
            "source": "offline-synthetic"}


def fetch(day: date, mode: str | None = None) -> pd.DataFrame:
    mode = mode or weather_mode()
    fetch_one = _fetch_city if mode == "live" else _offline_city
    rows = [{"weather_date": day, "city": s["city"], **fetch_one(s, day)} for s in STORES]
    return pd.DataFrame(rows)

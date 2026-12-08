"""Extract -> land as Parquet -> (validate) -> load into DuckDB raw tables.

Extract/land and load are separate steps so the data quality check can sit between
them: data that fails a critical check never reaches the warehouse.

Idempotent: every load replaces one date's partition.
  - Parquet: data/raw/<entity>/dt=YYYY-MM-DD/data.parquet is overwritten.
  - DuckDB:  DELETE the rows of that _ingested_date, then INSERT, in one transaction.
  So running the same day twice gives the same result, never duplicates.

Incremental with a watermark: raw._watermark stores the last date loaded.
A run for day D loads every day after the watermark up to D (catch-up of missed
days), or just D when D is already at/behind the watermark (a rerun or backfill).
"""

from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd

from pipeline import config, generator, weather

ENTITIES = ["stores", "products", "customers", "orders", "weather"]


def connect(path: Path | None = None) -> duckdb.DuckDBPyConnection:
    path = path or config.WAREHOUSE
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute("CREATE TABLE IF NOT EXISTS raw._watermark "
                "(source VARCHAR PRIMARY KEY, last_loaded_date DATE, updated_at TIMESTAMP)")
    return con


# ---------- watermark ----------

def get_watermark(con, source: str = "retail") -> date | None:
    row = con.execute("SELECT last_loaded_date FROM raw._watermark WHERE source = ?",
                      [source]).fetchone()
    return row[0] if row else None


def set_watermark(con, day: date, source: str = "retail") -> None:
    """Move the watermark forward only - a backfill of old days never moves it back."""
    con.execute("""
        INSERT INTO raw._watermark VALUES (?, ?, now())
        ON CONFLICT (source) DO UPDATE SET
            last_loaded_date = greatest(raw._watermark.last_loaded_date, excluded.last_loaded_date),
            updated_at = now()
    """, [source, day])


def dates_to_load(target: date, watermark: date | None) -> list[date]:
    if watermark is None or watermark >= target:
        return [target]
    return [watermark + timedelta(days=n) for n in range(1, (target - watermark).days + 1)]


def date_range(start: date, end: date) -> list[date]:
    return [start + timedelta(days=n) for n in range((end - start).days + 1)]


# ---------- extract / land / load ----------

def extract(day: date) -> dict[str, pd.DataFrame]:
    frames = generator.generate(day)
    frames["weather"] = weather.fetch(day)
    return frames


def land(frames: dict[str, pd.DataFrame], day: date) -> dict[str, Path]:
    paths = {}
    for entity, df in frames.items():
        path = landed_path(entity, day)
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False)  # overwrite = idempotent
        paths[entity] = path
    return paths


def landed_path(entity: str, day: date) -> Path:
    return config.RAW_DIR / entity / f"dt={day.isoformat()}" / "data.parquet"


def load(con, paths: dict[str, Path], day: date) -> dict[str, int]:
    counts = {}
    con.execute("BEGIN TRANSACTION")
    try:
        for entity, path in paths.items():
            select = (f"SELECT *, DATE '{day}' AS _ingested_date, now() AS _loaded_at "
                      f"FROM read_parquet('{path}', hive_partitioning = false)")
            con.execute(f"CREATE TABLE IF NOT EXISTS raw.{entity} AS {select} LIMIT 0")
            con.execute(f"DELETE FROM raw.{entity} WHERE _ingested_date = ?", [day])
            con.execute(f"INSERT INTO raw.{entity} {select}")
            counts[entity] = con.execute(f"SELECT count(*) FROM raw.{entity} "
                                         "WHERE _ingested_date = ?", [day]).fetchone()[0]
        set_watermark(con, day)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return counts


def extract_and_land(target: date) -> list[date]:
    """Step 1: land Parquet for every day that needs loading. Returns those days."""
    con = connect()
    try:
        days = dates_to_load(target, get_watermark(con))
    finally:
        con.close()
    for day in days:
        land(extract(day), day)
    return days


def load_days(days: list[date]) -> dict[str, dict[str, int]]:
    """Step 2 (after validation): load the landed days into DuckDB."""
    con = connect()
    try:
        return {d.isoformat(): load(con, {e: landed_path(e, d) for e in ENTITIES}, d)
                for d in days}
    finally:
        con.close()


def run(target: date) -> dict[str, dict[str, int]]:
    """Both steps without validation (handy for tests and local experiments)."""
    return load_days(extract_and_land(target))

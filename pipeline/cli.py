"""Command-line entry points used by Airflow and the Makefile.

    python -m pipeline.cli extract --date 2026-11-30   # land Parquet; last line = days landed
    python -m pipeline.cli load --dates 2026-11-29,2026-11-30
    python -m pipeline.cli ingest --date 2026-11-30    # extract + load, no validation
    python -m pipeline.cli dates --start 2026-11-23 --end 2026-11-29
    python -m pipeline.cli stats                       # row counts, duplicates, watermark
"""

import argparse
import json
from datetime import date

from pipeline import ingest


def parse_dates(text: str) -> list[date]:
    return [date.fromisoformat(d) for d in text.split(",") if d]


def main(argv=None):
    parser = argparse.ArgumentParser(prog="pipeline")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("extract").add_argument("--date", required=True, type=date.fromisoformat)
    sub.add_parser("load").add_argument("--dates", required=True, type=parse_dates)
    sub.add_parser("ingest").add_argument("--date", required=True, type=date.fromisoformat)
    p_dates = sub.add_parser("dates", help="list the days of a backfill range")
    p_dates.add_argument("--start", required=True, type=date.fromisoformat)
    p_dates.add_argument("--end", required=True, type=date.fromisoformat)
    sub.add_parser("stats", help="row counts used to prove reruns create no duplicates")
    args = parser.parse_args(argv)

    if args.command == "extract":
        days = ingest.extract_and_land(args.date)
        print("landed:", len(days), "day(s)")
        print(",".join(d.isoformat() for d in days))  # last line -> Airflow XCom
    elif args.command == "load":
        print(json.dumps(ingest.load_days(args.dates), indent=2))
    elif args.command == "ingest":
        print(json.dumps(ingest.run(args.date), indent=2))
    elif args.command == "dates":
        print("\n".join(d.isoformat() for d in ingest.date_range(args.start, args.end)))
    elif args.command == "stats":
        print(json.dumps(stats(), indent=2, default=str))


def stats() -> dict:
    con = ingest.connect()
    try:
        def one(sql):
            return con.execute(sql).fetchone()[0]

        return {
            "days_loaded": one("SELECT count(DISTINCT _ingested_date) FROM raw.orders"),
            "raw_order_rows": one("SELECT count(*) FROM raw.orders"),
            "fct_sales_rows": one("SELECT count(*) FROM marts.fct_sales"),
            "fct_sales_duplicate_lines": one(
                "SELECT count(*) - count(DISTINCT order_line_id) FROM marts.fct_sales"),
            "quarantined_lines": one("SELECT count(*) FROM quarantine.quarantine_order_lines"),
            "customer_versions": one("SELECT count(*) FROM marts.dim_customer"),
            "customers_with_history": one(
                "SELECT count(*) FROM (SELECT customer_id FROM marts.dim_customer "
                "GROUP BY 1 HAVING count(*) > 1)"),
            "weather_sources": one(
                "SELECT string_agg(DISTINCT weather_source, ',') FROM staging.stg_weather"),
            "watermark": one("SELECT last_loaded_date FROM raw._watermark"),
        }
    finally:
        con.close()


if __name__ == "__main__":
    main()

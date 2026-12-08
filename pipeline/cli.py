"""Command-line entry points used by Airflow and the Makefile.

    python -m pipeline.cli extract --date 2026-11-30   # land Parquet; last line = days landed
    python -m pipeline.cli load --dates 2026-11-29,2026-11-30
    python -m pipeline.cli ingest --date 2026-11-30    # extract + load, no validation
    python -m pipeline.cli dates --start 2026-11-23 --end 2026-11-29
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


if __name__ == "__main__":
    main()

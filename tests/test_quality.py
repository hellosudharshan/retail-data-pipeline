from datetime import date

import pandas as pd
import pytest

from pipeline import config, ingest, quality

DAY = date(2026, 11, 30)


def test_raw_checks_pass_but_report_known_problems_as_warnings():
    ingest.run(DAY)
    summary = quality.validate("raw", quality._raw_frames(DAY), quality.RAW_CHECKS)
    assert summary["passed"] is True
    assert any("be_unique(order_line_id)" in w for w in summary["warnings"])  # duplicates
    assert (config.QUALITY_DIR / "raw" / "index.html").exists()  # HTML report


def test_raw_validation_happens_before_load():
    """Extract lands Parquet but does not touch DuckDB until load runs."""
    days = ingest.extract_and_land(DAY)
    assert not config.WAREHOUSE.exists() or _order_rows() == 0
    ingest.load_days(days)
    assert _order_rows() > 0


def _order_rows():
    con = ingest.connect()
    try:
        tables = con.sql("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'raw'").df()
        if "orders" not in set(tables.table_name):
            return 0
        return con.execute("SELECT count(*) FROM raw.orders").fetchone()[0]
    finally:
        con.close()


def test_critical_failure_stops_the_pipeline():
    ingest.extract_and_land(DAY)
    path = config.RAW_DIR / "orders" / f"dt={DAY}" / "data.parquet"
    broken = pd.read_parquet(path)
    broken["unit_price"] = -1.0  # impossible prices: a critical problem
    broken.to_parquet(path, index=False)

    with pytest.raises(SystemExit) as stopped:
        quality.main(["raw", "--dates", DAY.isoformat()])
    assert stopped.value.code == 1

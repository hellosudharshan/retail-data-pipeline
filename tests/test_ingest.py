from datetime import date

from pipeline import config, ingest

D1, D2, D3 = date(2026, 11, 28), date(2026, 11, 29), date(2026, 11, 30)


def order_counts():
    con = ingest.connect()
    rows = con.execute("SELECT _ingested_date, count(*) FROM raw.orders GROUP BY 1").fetchall()
    con.close()
    return dict(rows)


def test_dates_to_load():
    assert ingest.dates_to_load(D3, None) == [D3]  # first run
    assert ingest.dates_to_load(D3, D1) == [D2, D3]  # catch up missed days
    assert ingest.dates_to_load(D1, D3) == [D1]  # rerun / backfill of an old day


def test_rerun_same_day_creates_no_duplicates():
    ingest.run(D3)
    first = order_counts()
    ingest.run(D3)
    assert order_counts() == first


def test_watermark_catch_up_and_backfill_never_moves_it_back():
    ingest.run(D1)
    loaded = ingest.run(D3)
    assert list(loaded) == ["2026-11-29", "2026-11-30"]  # D2 was missed, so it is caught up
    ingest.run(D1)  # backfill an old day
    con = ingest.connect()
    assert ingest.get_watermark(con) == D3
    con.close()
    assert set(order_counts()) == {D1, D2, D3}


def test_parquet_is_landed_partitioned_by_date():
    ingest.run(D3)
    for entity in ingest.ENTITIES:
        assert (config.RAW_DIR / entity / "dt=2026-11-30" / "data.parquet").exists()


def test_failed_load_rolls_back(monkeypatch):
    ingest.run(D3)
    before = order_counts()

    def broken(*args, **kwargs):
        raise RuntimeError("source down")

    monkeypatch.setattr(ingest, "set_watermark", broken)
    try:
        ingest.run(date(2026, 12, 1))
    except RuntimeError:
        pass
    assert order_counts() == before  # nothing half-loaded

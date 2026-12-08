import pytest


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    """Each test gets its own data folder and never calls the real weather API."""
    from pipeline import config

    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "WAREHOUSE", tmp_path / "warehouse.duckdb")
    monkeypatch.setattr(config, "QUALITY_DIR", tmp_path / "quality")
    monkeypatch.setenv("WEATHER_MODE", "offline")

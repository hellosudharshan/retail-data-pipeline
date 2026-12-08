from datetime import date

from pipeline import weather
from pipeline.config import STORES


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


def test_live_mode_makes_one_call_for_all_cities(monkeypatch):
    calls = []
    payload = [{"daily": {"temperature_2m_max": [30 + i], "temperature_2m_min": [22],
                          "precipitation_sum": [0.0]}} for i in range(len(STORES))]

    class FakeSession:
        def get(self, url, params, timeout):
            calls.append(params)
            return FakeResponse(payload)

    monkeypatch.setattr(weather, "_session", FakeSession)
    df = weather.fetch(date(2026, 11, 30), mode="live")
    assert len(calls) == 1 and params_have_all_cities(calls[0])
    assert list(df.city) == [s["city"] for s in STORES]
    assert list(df.temperature_max_c) == [30, 31, 32, 33, 34]
    assert set(df.source) == {"open-meteo"}


def params_have_all_cities(params):
    return params["latitude"].count(",") == len(STORES) - 1


def test_offline_mode_is_labelled_synthetic():
    df = weather.fetch(date(2026, 11, 30), mode="offline")
    assert len(df) == 5 and set(df.source) == {"offline-synthetic"}


def test_http_retries_are_configured():
    adapter = weather._session().get_adapter("https://api.open-meteo.com")
    assert adapter.max_retries.total == 5
    assert 429 in adapter.max_retries.status_forcelist

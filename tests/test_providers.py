import pytest

from tradingcs483.config import DEFAULTS
from tradingcs483.providers import alpaca_records


def test_alpaca_follows_all_pages_and_preserves_feed(monkeypatch, tmp_path):
    import tradingcs483.providers as p
    monkeypatch.setenv("APCA_API_KEY_ID", "unit-test-key")
    monkeypatch.setenv("APCA_API_SECRET_KEY", "unit-test-secret")
    monkeypatch.setattr(p, "http_session", lambda headers: object())
    monkeypatch.setattr(p.time, "sleep", lambda seconds: None)
    requested = []
    def get(session, url, params):
        requested.append(dict(params))
        idx = len(requested)
        return {"bars": {"AAPL": [{"t": f"2024-01-02T14:3{idx}:00Z", "o": 100, "h": 102, "l": 99,
                                    "c": 101, "v": 1000}]}, "next_page_token": "second" if idx == 1 else None}
    monkeypatch.setattr(p, "get_json", get)
    cfg = {**DEFAULTS, "provider": "alpaca", "feed": "iex", "interval": "1Min"}
    rows = list(alpaca_records(cfg, "AAPL", "2024-01-01", "2024-02-01", "2024-02-02T00:00:00Z", tmp_path))
    assert len(rows) == 2
    assert requested[1]["page_token"] == "second"
    assert all(x["feed"] == "iex" for x in requested)
    assert requested[0]["end"].startswith("2024-01-31T23:59:59.999999")
    assert len(list(tmp_path.glob("*.json.gz"))) == 2


def test_no_credentials_fails_before_request(monkeypatch, tmp_path):
    monkeypatch.delenv("APCA_API_KEY_ID", raising=False)
    monkeypatch.delenv("APCA_API_SECRET_KEY", raising=False)
    with pytest.raises(RuntimeError, match="APCA_API_KEY_ID"):
        list(alpaca_records(DEFAULTS, "AAPL", "2024-01-01", "2024-02-01", "now", tmp_path))


def test_daily_download_batches_symbol_then_resumes_cache(monkeypatch, tmp_path):
    import tradingcs483.providers as p
    calls = []
    def fake(cfg, symbol, start, end, retrieved):
        calls.append((symbol, start, end))
        for stamp in ["2024-01-02T05:00:00+00:00", "2024-02-01T05:00:00+00:00"]:
            yield p.canonical(cfg, symbol, stamp,
                              {"open": 100, "high": 102, "low": 99, "close": 101, "volume": 1000}, retrieved)
    monkeypatch.setattr(p, "yf_records", fake)
    cfg = {**DEFAULTS, "root": str(tmp_path), "symbols": ["AAA"], "start": "2024-01-01", "end": "2024-03-01"}
    a = p.ingest(cfg)
    b = p.ingest(cfg)
    assert len(calls) == 1 and len(a) == len(b) == 2
    assert sum(x["rows"] for x in a) == 2

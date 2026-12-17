"""Unit tests for the ingestion pipeline. No network: every API call is faked."""

import json
from datetime import date

import pandas as pd
import pytest
import requests

import ingest


class FakeResponse:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    """Make retries instant and record the backoff delays."""
    delays = []
    monkeypatch.setattr(ingest.time, "sleep", delays.append)
    return delays


def fake_get(responses):
    """requests.get replacement that returns (or raises) the given items in order."""
    calls = []

    def _get(url, params=None, timeout=None):
        calls.append(params)
        item = responses[len(calls) - 1]
        if isinstance(item, Exception):
            raise item
        return item

    _get.calls = calls
    return _get


# --------------------------------------------------------------------------- goi_api (extract)


def test_goi_api_returns_json_on_200(monkeypatch):
    monkeypatch.setattr(ingest.requests, "get", fake_get([FakeResponse(200, [{"id": 1}])]))
    assert ingest.goi_api("https://api.test/posts") == [{"id": 1}]


def test_goi_api_retries_transient_errors_with_exponential_backoff(monkeypatch, no_sleep):
    get = fake_get([FakeResponse(503), FakeResponse(429), FakeResponse(200, [])])
    monkeypatch.setattr(ingest.requests, "get", get)

    assert ingest.goi_api("https://api.test/posts", so_lan_thu=3) == []
    assert len(get.calls) == 3
    assert no_sleep == [1, 2]  # 2**0, 2**1 seconds


def test_goi_api_retries_network_errors(monkeypatch):
    get = fake_get([requests.exceptions.Timeout(), requests.exceptions.ConnectionError(), FakeResponse(200, [1])])
    monkeypatch.setattr(ingest.requests, "get", get)
    assert ingest.goi_api("https://api.test/posts") == [1]


def test_goi_api_does_not_retry_client_errors(monkeypatch):
    get = fake_get([FakeResponse(404)])
    monkeypatch.setattr(ingest.requests, "get", get)

    with pytest.raises(RuntimeError, match="404"):
        ingest.goi_api("https://api.test/posts")
    assert len(get.calls) == 1


def test_goi_api_gives_up_after_max_retries(monkeypatch):
    get = fake_get([FakeResponse(500)] * 3)
    monkeypatch.setattr(ingest.requests, "get", get)

    with pytest.raises(RuntimeError):
        ingest.goi_api("https://api.test/posts", so_lan_thu=3)
    assert len(get.calls) == 3


# --------------------------------------------------------------------------- lay_tat_ca (pagination)


def test_lay_tat_ca_follows_pages_until_empty(monkeypatch):
    pages = {1: [{"id": 1}, {"id": 2}], 2: [{"id": 3}], 3: []}
    seen = []

    def fake_goi_api(url, params=None, so_lan_thu=3):
        seen.append(params["_page"])
        return pages[params["_page"]]

    monkeypatch.setattr(ingest, "goi_api", fake_goi_api)
    assert ingest.lay_tat_ca(page_size=2) == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert seen == [1, 2, 3]


# --------------------------------------------------------------------------- tach_hop_le (validate)


def test_tach_hop_le_quarantines_records_missing_required_fields():
    records = [
        {"id": 1, "userId": 1, "title": "ok"},
        {"id": 2, "userId": None, "title": "no user"},
        {"id": 3, "userId": 1, "title": ""},
    ]
    valid, bad = ingest.tach_hop_le(records)

    assert [r["id"] for r in valid] == [1]
    assert [b["thieu"] for b in bad] == [["userId"], ["title"]]


# --------------------------------------------------------------------------- lam_sach (transform)


def test_lam_sach_drops_duplicate_ids_and_normalises_titles():
    df = ingest.lam_sach(
        [
            {"id": 1, "userId": 1, "title": "  Hello World "},
            {"id": 1, "userId": 1, "title": "Hello World"},
            {"id": 2, "userId": 2, "title": "SECOND"},
        ]
    )
    assert df["id"].tolist() == [1, 2]
    assert df["title"].tolist() == ["hello world", "second"]


# --------------------------------------------------------------------------- main (load, idempotency)


def test_main_writes_daily_parquet_and_is_idempotent(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    records = [
        {"id": 1, "userId": 1, "title": "A"},
        {"id": 2, "userId": 1, "title": "B"},
        {"id": 3, "userId": None, "title": "C"},
    ]
    monkeypatch.setattr(ingest, "lay_tat_ca", lambda: records)

    ingest.main()
    ingest.main()  # a re-run on the same day must not duplicate data

    files = list((tmp_path / "data" / "bronze").glob("*.parquet"))
    assert [f.name for f in files] == [f"posts_{date.today().isoformat()}.parquet"]
    assert len(pd.read_parquet(files[0])) == 2

    quarantined = json.loads((tmp_path / "loi.json").read_text(encoding="utf-8"))
    assert [q["ban_ghi"]["id"] for q in quarantined] == [3]

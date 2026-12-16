"""Həftə 4 pipeline vahid testləri (pytest).

Testlər real şəbəkəyə çıxmır: kiçik saxta HTTP server lokal portda qalxır.
İstifadə:
    python -m pytest tests -q
"""
from __future__ import annotations

import json
import random
import sys
import threading
from collections import deque
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import extract as ex  # noqa: E402
from config import get_settings  # noqa: E402
from load import load_day  # noqa: E402
from logging_setup import setup_logging  # noqa: E402
from transform import GOLD_SCHEMA, SILVER_SCHEMA, transform_day  # noqa: E402


# --------------------------------------------------------------------------- #
# Köməkçi: skriptləşdirilmiş saxta HTTP server
# --------------------------------------------------------------------------- #
class FakeAPI:
    def __init__(self, script: list[dict[str, Any]]) -> None:
        self.script = deque(script)
        self.requests: list[dict[str, Any]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                u = urlparse(self.path)
                q = parse_qs(u.query)
                outer.requests.append({"path": u.path, "query": q})
                if u.path != "/v1/readings":
                    self.send_error(404)
                    return
                item = outer.script.popleft() if outer.script else {"status": 500, "body": b"empty script"}
                status = int(item.get("status", 200))
                if "json" in item:
                    body = json.dumps(item["json"], ensure_ascii=False).encode("utf-8")
                else:
                    body = item.get("body", b"")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                for k, v in item.get("headers", {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: Any) -> None:
                pass

        self.httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1/readings"

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()


def make_settings(tmp_path: Path, api_url: str, **overrides: Any) -> Any:
    base = get_settings(run_tag="test")
    settings = replace(
        base,
        api_url=api_url,
        data_dir=tmp_path / "data",
        db_path=tmp_path / "data" / "warehouse.duckdb",
        log_file=tmp_path / "logs" / "pipeline.log",
        per_page=20,
        max_tries=5,
        base_delay=1.0,
        factor=2.0,
        max_delay=8.0,
        jitter=1.0,
        timeout=5.0,
    )
    return replace(settings, **overrides) if overrides else settings


def make_items(day: str, sensor: str, count: int, start_hour: int = 0, temp: float = 10.0, pm25: float = 10.0) -> list[dict[str, Any]]:
    return [
        {
            "sensor": sensor,
            "city": "Quba",
            "ts": f"{day}T{(start_hour + i) % 24:02d}:00:00",
            "temp_c": temp + i,
            "pm25": pm25 + i,
        }
        for i in range(count)
    ]


# --------------------------------------------------------------------------- #
# 1. Backoff / Retry-After hesablaması
# --------------------------------------------------------------------------- #
def test_compute_wait_exponential_backoff_and_cap(tmp_path: Path) -> None:
    s = make_settings(tmp_path, "http://x", base_delay=1.0, factor=2.0, max_delay=8.0, jitter=1.0)
    assert ex.compute_wait(1, 503, None, s, 0.5) == 1.5
    assert ex.compute_wait(2, 503, None, s, 0.5) == 2.5
    assert ex.compute_wait(3, 503, None, s, 0.25) == 4.25
    assert ex.compute_wait(4, 503, None, s, 0.25) == 8.25
    assert ex.compute_wait(5, 500, None, s, 0.0) == 8.0  # max_delay tavanı


def test_compute_wait_respects_retry_after(tmp_path: Path) -> None:
    s = make_settings(tmp_path, "http://x", base_delay=1.0, factor=2.0, max_delay=8.0, jitter=1.0)
    # 429 + Retry-After=7 → eksponensialdan (1.0) böyükdür, 7 + jitter gözlənilir
    assert ex.compute_wait(1, 429, 7.0, s, 0.5) == 7.5
    # Retry-After kiçikdirsə eksponensial qalır
    assert ex.compute_wait(1, 429, 0.1, s, 0.5) == 1.5
    # 503-də Retry-After olmasa da eksponensial tətbiq olunur
    assert ex.compute_wait(2, 503, 9.0, s, 0.0) == 2.0
    # attempt 3-də eksponensial 4, Retry-After 5 → 5 + jitter
    assert ex.compute_wait(3, 429, 5.0, s, 0.25) == 5.25


def test_parse_day_and_retry_after() -> None:
    assert ex.parse_day("2026-11-01").isoformat() == "2026-11-01"
    for bad in ("2026-1-1", "01-11-2026", "2026-11-01T00:00:00", "abc"):
        with pytest.raises(ValueError):
            ex.parse_day(bad)
    assert ex.parse_retry_after("2") == 2.0
    assert ex.parse_retry_after(" 0.5 ") == 0.5
    assert ex.parse_retry_after("-3") == 0.0
    assert ex.parse_retry_after("abc") is None
    assert ex.parse_retry_after(None) is None


# --------------------------------------------------------------------------- #
# 2. Retry, pagination, bronze
# --------------------------------------------------------------------------- #
def test_extract_retries_503_and_429_then_reads_all_pages(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    day = "2026-11-01"
    page1_items = make_items(day, "S74-1", 20)
    page2_items = make_items(day, "S74-1", 3)
    body1 = {"city": "Quba", "page": 1, "items": page1_items}
    body2 = {"city": "Quba", "page": 2, "items": page2_items}
    raw1 = json.dumps(body1, ensure_ascii=False).encode("utf-8")
    raw2 = json.dumps(body2, ensure_ascii=False).encode("utf-8")
    api = FakeAPI([
        {"status": 503, "body": b"<h1>503 Service Unavailable</h1>"},
        {"status": 429, "headers": {"Retry-After": "7"}, "body": b""},
        {"status": 200, "json": body1},
        {"status": 200, "json": body2},
    ])
    sleeps: list[float] = []
    monkeypatch.setattr(ex, "_no_sleep", lambda s: sleeps.append(s))
    try:
        settings = make_settings(tmp_path, api.url)
        log = setup_logging(settings)
        rng = random.Random(42)
        bronze = ex.extract_day(day, settings, log, rng=rng)
    finally:
        api.close()

    assert bronze == settings.data_dir / "bronze" / day
    assert sorted(p.name for p in bronze.glob("*.json")) == ["page_1.json", "page_2.json"]
    # Xam cavab bayt-bayt dəyişdirilmədən yazılır
    assert (bronze / "page_1.json").read_bytes() == raw1
    assert (bronze / "page_2.json").read_bytes() == raw2
    # 2 təkrar cəhd: 503 (1+jitter), sonra 429 (Retry-After 7 + jitter)
    exp_rng = random.Random(42)
    expected1 = ex.compute_wait(1, 503, None, settings, exp_rng.uniform(0.0, settings.jitter))
    expected2 = ex.compute_wait(1, 429, 7.0, settings, exp_rng.uniform(0.0, settings.jitter))
    assert sleeps == pytest.approx([expected1, expected2])
    assert sleeps[0] == pytest.approx(1.0, abs=1.0)
    assert sleeps[1] == pytest.approx(7.0, abs=1.0)
    # 4 sorğu: 503, 429, 200 (səhifə 1), 200 (səhifə 2 → 3 < 20 → son)
    assert len(api.requests) == 4
    assert [r["query"]["page"][0] for r in api.requests] == ["1", "1", "1", "2"]
    assert all(r["query"]["date"][0] == day and r["query"]["per_page"][0] == "20" for r in api.requests)
    text = settings.log_file.read_text(encoding="utf-8")
    assert "status=503" in text and "status=429" in text and "status=200" in text
    assert "event=extract_done" in text and "retries=2" in text


def test_extract_requests_empty_last_page_when_full_multiple(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """per_page=20, 20 sətir → 1 dolu səhifə + 1 boş yoxlama sorğusu (son səhifəni bilmək üçün)."""
    day = "2026-11-02"
    body1 = {"city": "Quba", "page": 1, "items": make_items(day, "S74-1", 20)}
    body2 = {"city": "Quba", "page": 2, "items": []}
    api = FakeAPI([
        {"status": 200, "json": body1},
        {"status": 200, "json": body2},
    ])
    monkeypatch.setattr(ex, "_no_sleep", lambda s: None)
    try:
        settings = make_settings(tmp_path, api.url)
        log = setup_logging(settings)
        bronze = ex.extract_day(day, settings, log, rng=random.Random(1))
    finally:
        api.close()
    assert sorted(p.name for p in bronze.glob("*.json")) == ["page_1.json"]
    assert len(api.requests) == 2
    text = settings.log_file.read_text(encoding="utf-8")
    assert "event=page_empty day=2026-11-02 page=2" in text
    assert "pages_with_data=1 pages_requested=2" in text


def test_extract_fatal_404_not_retried(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    api = FakeAPI([{"status": 404, "body": b"not found"}])
    sleeps: list[float] = []
    monkeypatch.setattr(ex, "_no_sleep", lambda s: sleeps.append(s))
    try:
        settings = make_settings(tmp_path, api.url)
        log = setup_logging(settings)
        with pytest.raises(ex.ExtractError):
            ex.extract_day("2026-11-03", settings, log, rng=random.Random(1))
    finally:
        api.close()
    assert len(api.requests) == 1          # 404 təkrarlanmır
    assert sleeps == []
    assert "event=fatal" in settings.log_file.read_text(encoding="utf-8")


def test_extract_gives_up_after_max_tries(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    api = FakeAPI([{"status": 503, "body": b""} for _ in range(5)])
    sleeps: list[float] = []
    monkeypatch.setattr(ex, "_no_sleep", lambda s: sleeps.append(s))
    try:
        settings = make_settings(tmp_path, api.url, max_tries=3)
        log = setup_logging(settings)
        with pytest.raises(ex.ExtractError):
            ex.extract_day("2026-11-03", settings, log, rng=random.Random(1))
    finally:
        api.close()
    assert len(api.requests) == 3          # max_tries=3
    assert len(sleeps) == 2                # son cəhddən sonra gözləmə yoxdur
    assert "event=give_up day=2026-11-03 page=1 attempt=3 status=503" in settings.log_file.read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# 3. Transform: silver tipləri + gold aqreqatları
# --------------------------------------------------------------------------- #
def _write_bronze(bronze_dir: Path, day: str, pages: list[list[dict[str, Any]]]) -> None:
    bronze_dir.mkdir(parents=True, exist_ok=True)
    for i, items in enumerate(pages, start=1):
        (bronze_dir / f"page_{i}.json").write_text(
            json.dumps({"city": "Quba", "page": i, "items": items}, ensure_ascii=False),
            encoding="utf-8",
        )


def test_transform_silver_types_and_gold_aggregates(tmp_path: Path) -> None:
    day = "2026-11-05"
    rows = [
        {"sensor": "S74-1", "city": "Quba", "ts": f"{day}T00:00:00", "temp_c": 10.0, "pm25": 10.0},
        {"sensor": "S74-1", "city": "Quba", "ts": f"{day}T01:00:00", "temp_c": 20.0, "pm25": 35.0},  # 35 → sayılmır
        {"sensor": "S74-1", "city": "Quba", "ts": f"{day}T02:00:00", "temp_c": 30.0, "pm25": 36.0},  # >35 → sayılır
        {"sensor": "S74-1", "city": "Quba", "ts": f"{day}T02:00:00", "temp_c": 30.0, "pm25": 36.0},  # dublikat
        {"sensor": "S74-2", "city": "Quba", "ts": f"{day}T00:00:00", "temp_c": 0.0, "pm25": 50.0},
        {"sensor": "S74-2", "city": "Quba", "ts": f"{day}T01:00:00", "temp_c": 2.0, "pm25": 40.0},
    ]
    _write_bronze(tmp_path / "data" / "bronze" / day, day, [rows[:4], rows[4:]])
    settings = make_settings(tmp_path, "http://unused")
    log = setup_logging(settings)
    gold_path = transform_day(day, settings, log)

    silver_path = settings.data_dir / "silver" / f"day={day}" / "readings.parquet"
    gold_parquet = settings.data_dir / "gold" / f"day={day}" / "sensor_daily.parquet"
    assert gold_path == gold_parquet
    assert silver_path.exists() and gold_parquet.exists()

    silver = pq.read_table(silver_path)
    assert silver.schema.equals(SILVER_SCHEMA)
    assert silver.column("ts").type == pa.timestamp("us")
    assert silver.column("day").type == pa.date32()
    assert silver.num_rows == 5  # 6-dan 1 dublikat atıldı

    gold = pq.read_table(gold_parquet)
    assert gold.schema.equals(GOLD_SCHEMA)
    df = gold.to_pandas().set_index("sensor")
    assert df.loc["S74-1", "avg_temp_c"] == pytest.approx(20.0)
    assert df.loc["S74-1", "max_pm25"] == pytest.approx(36.0)
    assert df.loc["S74-1", "hours_pm25_gt_35"] == 1         # yalnız 36 > 35 (35 daxil deyil)
    assert df.loc["S74-1", "readings"] == 3
    assert df.loc["S74-2", "avg_temp_c"] == pytest.approx(1.0)
    assert df.loc["S74-2", "max_pm25"] == pytest.approx(50.0)
    assert df.loc["S74-2", "hours_pm25_gt_35"] == 2
    assert str(df.loc["S74-1", "day"]) == day
    text = settings.log_file.read_text(encoding="utf-8")
    assert "duplicates_dropped=1" in text and "event=gold_write" in text


# --------------------------------------------------------------------------- #
# 4. Load: idempotent upsert
# --------------------------------------------------------------------------- #
def _prepare_day(tmp_path: Path, day: str, pm25_values: dict[str, list[float]]) -> Any:
    rows: list[dict[str, Any]] = []
    for sensor, values in pm25_values.items():
        for h, pm in enumerate(values):
            rows.append({
                "sensor": sensor, "city": "Quba", "ts": f"{day}T{h:02d}:00:00",
                "temp_c": 10.0 + h, "pm25": pm,
            })
    _write_bronze(tmp_path / "data" / "bronze" / day, day, [rows])
    settings = make_settings(tmp_path, "http://unused")
    log = setup_logging(settings)
    transform_day(day, settings, log)
    return settings, log


def test_load_upsert_is_idempotent(tmp_path: Path) -> None:
    day = "2026-11-01"
    settings, log = _prepare_day(
        tmp_path, day,
        {"S74-1": [10.0, 40.0, 50.0], "S74-2": [20.0, 20.0, 20.0], "S74-3": [36.0, 0.0, 0.0]},
    )
    first = load_day(day, settings, log)
    assert first["inserted"] == 3 and first["updated"] == 0
    assert first["total_rows_before"] == 0 and first["total_rows_after"] == 3
    assert first["day_rows_after"] == 3 and first["count_unchanged"] is False

    second = load_day(day, settings, log)
    assert second["inserted"] == 0 and second["updated"] == 3
    assert second["total_rows_before"] == 3 and second["total_rows_after"] == 3
    assert second["day_rows_before"] == 3 and second["day_rows_after"] == 3
    assert second["count_unchanged"] is True

    # Fərqli gün əlavə olunur, köhnə gün toxunulmaz qalır
    day2 = "2026-11-02"
    rows = [{
        "sensor": "S74-1", "city": "Quba", "ts": f"{day2}T00:00:00", "temp_c": 5.0, "pm25": 20.0,
    }]
    _write_bronze(tmp_path / "data" / "bronze" / day2, day2, [rows])
    transform_day(day2, settings, log)
    third = load_day(day2, settings, log)
    assert third["inserted"] == 1 and third["total_rows_before"] == 3 and third["total_rows_after"] == 4


def test_load_missing_gold_raises(tmp_path: Path) -> None:
    from load import LoadError

    settings = make_settings(tmp_path, "http://unused")
    log = setup_logging(settings)
    with pytest.raises(LoadError):
        load_day("2026-11-09", settings, log)

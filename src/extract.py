"""Extract (v1): API kəşfi, timeout və səhifələmə generatoru, bronze xam JSON.

Bu ilkin versiya hər səhifəni bir cəhddə çəkir: timeout verilir, 200 → davam,
qeyri-200 → dərhal xəta. Növbəti commit-də 429/503 üçün retry/backoff/jitter
və Retry-After dəstəyi əlavə olunur.
"""
from __future__ import annotations

import datetime as dt
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

import requests

from config import Settings, get_settings
from logging_setup import setup_logging

USER_AGENT = "de-w4-M2026201161/1.0"
_PAGE_RE = re.compile(r"^page_(\d+)\.json$")


class ExtractError(RuntimeError):
    """Extract başa çatmadı."""


@dataclass
class DayStats:
    day: str
    pages_with_data: int = 0
    pages_requested: int = 0
    items: int = 0
    responses: int = 0
    status_200: int = 0


def parse_day(day: str) -> dt.date:
    """`YYYY-MM-DD` formatını yoxlayır və `date` qaytarır."""
    try:
        parsed = dt.date.fromisoformat(day)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Tarix YYYY-MM-DD formatında olmalıdır: {day!r}") from exc
    if parsed.isoformat() != day:
        raise ValueError(f"Tarix YYYY-MM-DD formatında olmalıdır: {day!r}")
    return parsed


def make_session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    return session


def fetch_page(
    session: requests.Session,
    settings: Settings,
    log: Any,
    day: str,
    page: int,
    stats: DayStats,
) -> tuple[dict[str, Any], bytes]:
    """Bir səhifəni timeout ilə çəkir; 200 → JSON, əks halda ExtractError."""
    params = {"date": day, "page": page, "per_page": settings.per_page}
    log.info("event=attempt day=%s page=%d attempt=1 run=%s", day, page, settings.run_tag)
    try:
        resp = session.get(settings.api_url, params=params, timeout=settings.timeout)
    except requests.RequestException as exc:
        log.error("event=fatal day=%s page=%d error=%s run=%s", day, page, type(exc).__name__, settings.run_tag)
        raise ExtractError(f"HTTP sorğusu alınmadı: {exc}") from exc
    stats.responses += 1
    if resp.status_code != 200:
        log.error("event=fatal day=%s page=%d status=%d run=%s", day, page, resp.status_code, settings.run_tag)
        raise ExtractError(f"HTTP {resp.status_code}: day={day} page={page}")
    stats.status_200 += 1
    data = resp.json()
    log.info(
        "event=response day=%s page=%d attempt=1 status=200 items=%d bytes=%d run=%s",
        day, page, len(data.get("items") or []), len(resp.content), settings.run_tag,
    )
    return data, resp.content


def iter_pages(
    settings: Settings,
    log: Any,
    day: str,
    session: requests.Session,
    stats: DayStats,
) -> Iterator[tuple[int, dict[str, Any], bytes]]:
    """Bütün səhifələri generatorla oxuyur (`len(items) < per_page` → son səhifə)."""
    page = 1
    while True:
        data, raw = fetch_page(session, settings, log, day, page, stats)
        items = data.get("items") or []
        stats.pages_requested += 1
        log.info("event=page day=%s page=%d items=%d city=%s run=%s", day, page, len(items), data.get("city", ""), settings.run_tag)
        yield page, data, raw
        if len(items) < settings.per_page:
            break
        page += 1


def extract_day(
    day: str,
    settings: Settings | None = None,
    log: Any = None,
    session: requests.Session | None = None,
) -> Path:
    """Bir günün bütün səhifələrini çəkir və bronze qatına xam yazır."""
    parse_day(day)
    settings = settings or get_settings()
    log = log or setup_logging(settings)
    stats = DayStats(day=day)
    bronze = settings.bronze_day(day)
    bronze.mkdir(parents=True, exist_ok=True)
    log.info(
        "event=extract_start day=%s api=%s per_page=%d timeout=%.1f run=%s",
        day, settings.api_url, settings.per_page, settings.timeout, settings.run_tag,
    )
    session = session or make_session()
    written: dict[int, Path] = {}
    for page, data, raw in iter_pages(settings, log, day, session, stats):
        items = data.get("items") or []
        if not items:
            log.info("event=page_empty day=%s page=%d run=%s", day, page, settings.run_tag)
            continue
        path = bronze / f"page_{page}.json"
        tmp = bronze / f"page_{page}.json.tmp"
        tmp.write_bytes(raw)
        os.replace(tmp, path)
        written[page] = path
        stats.pages_with_data += 1
        stats.items += len(items)
        log.info(
            "event=bronze_write day=%s page=%d path=%s items=%d bytes=%d run=%s",
            day, page, path.relative_to(settings.data_dir).as_posix(), len(items), len(raw), settings.run_tag,
        )
    for old in sorted(bronze.glob("page_*.json")):
        m = _PAGE_RE.match(old.name)
        if m and int(m.group(1)) not in written:
            old.unlink()
            log.warning("event=bronze_cleanup day=%s removed=%s run=%s", day, old.name, settings.run_tag)
    if not written:
        raise ExtractError(f"heç bir səhifə məlumat qaytarmadı: day={day}")
    log.info(
        "event=extract_done day=%s pages_with_data=%d pages_requested=%d items=%d status_200=%d run=%s",
        day, stats.pages_with_data, stats.pages_requested, stats.items, stats.status_200, settings.run_tag,
    )
    return bronze

"""Extract: etibarsız HTTP API-dən etibarlı, səhifələnmiş çəkmə.

Prinsiplər (Həftə 4):
- hər sorğuya `timeout` verilir (skript sonsuz gözləmir);
- status koduna görə qərar: 200 → davam; 429/5xx → təkrar; 4xx → dərhal dayan;
- eksponensial backoff (`base * factor^(attempt-1)`, `max_delay` ilə məhdud) + jitter;
- 429 cavabındakı `Retry-After` başlığına hörmət (`max(Retry-After, backoff)`);
- bütün səhifələr generatorla oxunur (`iter_pages`);
- xam cavab baytları dəyişdirilmədən `data/bronze/<tarix>/page_<n>.json` kimi yazılır.
"""
from __future__ import annotations

import datetime as dt
import os
import random
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

import requests

from config import Settings, get_settings
from logging_setup import setup_logging

RETRYABLE = frozenset({429, 500, 502, 503, 504})
USER_AGENT = "de-w4-M2026201161/1.0"
_PAGE_RE = re.compile(r"^page_(\d+)\.json$")


class ExtractError(RuntimeError):
    """Extract başa çatmadı: bərpa olunmayan status və ya cəhdlərin tükənməsi."""


@dataclass
class DayStats:
    """Bir günün extract statistikası (log-dakı rəqəmlərin içinə xülasə)."""

    day: str
    pages_with_data: int = 0
    pages_requested: int = 0
    items: int = 0
    responses: int = 0
    network_errors: int = 0
    status_200: int = 0
    status_429: int = 0
    status_503: int = 0
    other_status: int = 0
    retries: int = 0
    max_sleep_s: float = 0.0


def parse_day(day: str) -> dt.date:
    """`YYYY-MM-DD` formatını yoxlayır və `date` qaytarır."""
    try:
        parsed = dt.date.fromisoformat(day)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Tarix YYYY-MM-DD formatında olmalıdır: {day!r}") from exc
    if parsed.isoformat() != day:
        raise ValueError(f"Tarix YYYY-MM-DD formatında olmalıdır: {day!r}")
    return parsed


def parse_retry_after(value: str | None) -> float | None:
    """`Retry-After` başlığını saniyəyə çevirir (rəqəm deyilsə `None`)."""
    if value is None:
        return None
    try:
        return max(0.0, float(str(value).strip()))
    except ValueError:
        return None


def compute_wait(
    attempt: int,
    status: int | None,
    retry_after: float | None,
    settings: Settings,
    jitter_draw: float,
) -> float:
    """Növbəti cəhddən əvvəl gözləmə müddəti (saniyə).

    - eksponensial əsas: `min(max_delay, base_delay * factor^(attempt-1))`;
    - 429 + `Retry-After`: əsas = `max(eksponensial, Retry-After)` — başlığa hörmət;
    - jitter: `[0, settings.jitter]` aralığından əlavə edilir.
    """
    exp = min(settings.max_delay, settings.base_delay * settings.factor ** (attempt - 1))
    base = exp
    if status == 429 and retry_after is not None:
        base = max(exp, retry_after)
    return base + jitter_draw


def make_session() -> requests.Session:
    """Yeni HTTP sessiyası (proxy mühitini nəzərə almır, user-agent verilir)."""
    session = requests.Session()
    session.trust_env = False
    session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    return session


def _no_sleep(_seconds: float) -> None:  # testlərdə monkeypatch üçün
    time.sleep(_seconds)


def fetch_page(
    session: requests.Session,
    settings: Settings,
    log: Any,
    day: str,
    page: int,
    stats: DayStats,
    rng: random.Random | Any = random,
) -> tuple[dict[str, Any], bytes]:
    """Bir səhifəni retry/backoff/jitter ilə çəkir; `(json, xam_baytlar)` qaytarır."""
    params = {"date": day, "page": page, "per_page": settings.per_page}
    tag = settings.run_tag

    for attempt in range(1, settings.max_tries + 1):
        log.info(
            "event=attempt day=%s page=%d attempt=%d max_tries=%d run=%s",
            day, page, attempt, settings.max_tries, tag,
        )
        try:
            resp = session.get(settings.api_url, params=params, timeout=settings.timeout)
        except (requests.Timeout, requests.ConnectionError) as exc:
            stats.network_errors += 1
            err = "timeout" if isinstance(exc, requests.Timeout) else "connection"
            log.warning(
                "event=error day=%s page=%d attempt=%d error=%s run=%s",
                day, page, attempt, err, tag,
            )
            if attempt >= settings.max_tries:
                log.error(
                    "event=give_up day=%s page=%d attempt=%d error=%s run=%s",
                    day, page, attempt, err, tag,
                )
                raise ExtractError(
                    f"{settings.max_tries} cəhddən sonra {err}: day={day} page={page}"
                ) from exc
            jitter_draw = rng.uniform(0.0, settings.jitter)
            wait = compute_wait(attempt, None, None, settings, jitter_draw)
            stats.retries += 1
            stats.max_sleep_s = max(stats.max_sleep_s, wait)
            backoff = min(settings.max_delay, settings.base_delay * settings.factor ** (attempt - 1))
            log.warning(
                "event=retry day=%s page=%d attempt=%d status=none error=%s retry_after=none "
                "backoff_s=%.3f jitter_s=%.3f sleep_s=%.3f run=%s",
                day, page, attempt, err, backoff, jitter_draw, wait, tag,
            )
            _no_sleep(wait)
            continue
        except requests.RequestException as exc:
            log.error(
                "event=fatal day=%s page=%d attempt=%d error=%s detail=%r run=%s",
                day, page, attempt, type(exc).__name__, str(exc)[:120], tag,
            )
            raise ExtractError(f"HTTP sorğusu alınmadı: {exc}") from exc

        stats.responses += 1
        status = resp.status_code
        raw = resp.content
        retry_after = parse_retry_after(resp.headers.get("Retry-After"))

        if status == 200:
            try:
                data = resp.json()
            except ValueError as exc:
                log.warning(
                    "event=response day=%s page=%d attempt=%d status=200 error=invalid_json bytes=%d run=%s",
                    day, page, attempt, len(raw), tag,
                )
                if attempt >= settings.max_tries:
                    raise ExtractError(f"200 cavabı JSON deyil: day={day} page={page}") from exc
                jitter_draw = rng.uniform(0.0, settings.jitter)
                wait = compute_wait(attempt, None, None, settings, jitter_draw)
                stats.retries += 1
                stats.max_sleep_s = max(stats.max_sleep_s, wait)
                log.warning(
                    "event=retry day=%s page=%d attempt=%d status=200 error=invalid_json retry_after=none "
                    "backoff_s=%.3f jitter_s=%.3f sleep_s=%.3f run=%s",
                    day, page, attempt,
                    min(settings.max_delay, settings.base_delay * settings.factor ** (attempt - 1)),
                    jitter_draw, wait, tag,
                )
                _no_sleep(wait)
                continue
            stats.status_200 += 1
            log.info(
                "event=response day=%s page=%d attempt=%d status=200 items=%d bytes=%d run=%s",
                day, page, attempt, len(data.get("items") or []), len(raw), tag,
            )
            return data, raw

        log.warning(
            "event=response day=%s page=%d attempt=%d status=%d retry_after=%s bytes=%d run=%s",
            day, page, attempt, status,
            "none" if retry_after is None else f"{retry_after:.3f}", len(raw), tag,
        )
        if status == 429:
            stats.status_429 += 1
        elif status == 503:
            stats.status_503 += 1
        else:
            stats.other_status += 1

        if status not in RETRYABLE:
            # 400, 401, 403, 404, 422, ... → sorğu/icazə səhvdir, təkrar kömək etməz
            log.error(
                "event=fatal day=%s page=%d attempt=%d status=%d detail=%r run=%s",
                day, page, attempt, status, raw[:160].decode("utf-8", "replace"), tag,
            )
            raise ExtractError(
                f"HTTP {status}: bərpa olunmayan cavab (day={day}, page={page})"
            )

        if attempt >= settings.max_tries:
            log.error(
                "event=give_up day=%s page=%d attempt=%d status=%d run=%s",
                day, page, attempt, status, tag,
            )
            raise ExtractError(
                f"{settings.max_tries} cəhddən sonra HTTP {status} (day={day}, page={page})"
            )

        jitter_draw = rng.uniform(0.0, settings.jitter)
        wait = compute_wait(attempt, status, retry_after, settings, jitter_draw)
        stats.retries += 1
        stats.max_sleep_s = max(stats.max_sleep_s, wait)
        backoff = min(settings.max_delay, settings.base_delay * settings.factor ** (attempt - 1))
        log.warning(
            "event=retry day=%s page=%d attempt=%d status=%d retry_after=%s "
            "backoff_s=%.3f jitter_s=%.3f sleep_s=%.3f run=%s",
            day, page, attempt, status,
            "none" if retry_after is None else f"{retry_after:.3f}",
            backoff, jitter_draw, wait, tag,
        )
        _no_sleep(wait)

    raise ExtractError(f"gözlənilməz vəziyyət: day={day} page={page}")  # pragma: no cover


def iter_pages(
    settings: Settings,
    log: Any,
    day: str,
    session: requests.Session,
    stats: DayStats,
    rng: random.Random | Any = random,
) -> Iterator[tuple[int, dict[str, Any], bytes]]:
    """Bütün səhifələri generatorla oxuyur.

    API `items` siyahısı qaytarır; `len(items) < per_page` olan səhifə sonuncudur.
    Bizim ID-də gün 96 sətirdir: 20+20+20+20+16 → 5 səhifə, boş səhifə sorğusu
    olmur. `per_page`-ə tam bölünən günlərdə isə növbəti boş səhifə son səhifə
    sayılır (`test_extract_requests_empty_last_page_when_full_multiple`).
    """
    page = 1
    while True:
        data, raw = fetch_page(session, settings, log, day, page, stats, rng)
        items = data.get("items") or []
        stats.pages_requested += 1
        log.info(
            "event=page day=%s page=%d items=%d city=%s run=%s",
            day, page, len(items), data.get("city", ""), settings.run_tag,
        )
        yield page, data, raw
        if len(items) < settings.per_page:
            break
        page += 1


def extract_day(
    day: str,
    settings: Settings | None = None,
    log: Any = None,
    session: requests.Session | None = None,
    rng: random.Random | Any = random,
) -> Path:
    """Bir günün bütün səhifələrini çəkir və bronze qatına xam yazır.

    Qaytarır: `data/bronze/<day>` qovluğunun yolu (XCom üçün yalnız yol ötürülür).
    """
    parse_day(day)
    settings = settings or get_settings()
    log = log or setup_logging(settings)
    stats = DayStats(day=day)
    bronze = settings.bronze_day(day)
    bronze.mkdir(parents=True, exist_ok=True)

    log.info(
        "event=extract_start day=%s api=%s per_page=%d max_tries=%d base_delay=%.2f "
        "factor=%.2f max_delay=%.1f jitter=%.1f timeout=%.1f run=%s",
        day, settings.api_url, settings.per_page, settings.max_tries, settings.base_delay,
        settings.factor, settings.max_delay, settings.jitter, settings.timeout,
        settings.run_tag,
    )
    session = session or make_session()
    written: dict[int, Path] = {}

    for page, data, raw in iter_pages(settings, log, day, session, stats, rng):
        items = data.get("items") or []
        if not items:
            log.info("event=page_empty day=%s page=%d (son səhifə) run=%s", day, page, settings.run_tag)
            continue
        path = bronze / f"page_{page}.json"
        tmp = bronze / f"page_{page}.json.tmp"
        tmp.write_bytes(raw)                      # xam cavab, dəyişdirilmədən
        os.replace(tmp, path)                     # atomik əvəzləmə (idempotent overwrite)
        written[page] = path
        stats.pages_with_data += 1
        stats.items += len(items)
        log.info(
            "event=bronze_write day=%s page=%d path=%s items=%d bytes=%d run=%s",
            day, page, path.relative_to(settings.data_dir).as_posix(),
            len(items), len(raw), settings.run_tag,
        )

    # Köhnə run-dan qalıb artıq yazılmayan səhifələri təmizlə (partisiya overwrite)
    for old in sorted(bronze.glob("page_*.json")):
        m = _PAGE_RE.match(old.name)
        if m and int(m.group(1)) not in written:
            old.unlink()
            log.warning("event=bronze_cleanup day=%s removed=%s run=%s", day, old.name, settings.run_tag)

    if not written:
        log.error("event=extract_failed day=%s reason=no_data run=%s", day, settings.run_tag)
        raise ExtractError(f"heç bir səhifə məlumat qaytarmadı: day={day}")

    log.info(
        "event=extract_done day=%s pages_with_data=%d pages_requested=%d items=%d "
        "http_responses=%d network_errors=%d status_200=%d status_429=%d status_503=%d "
        "other_status=%d retries=%d max_sleep_s=%.3f run=%s",
        day, stats.pages_with_data, stats.pages_requested, stats.items,
        stats.responses, stats.network_errors, stats.status_200, stats.status_429,
        stats.status_503, stats.other_status, stats.retries, stats.max_sleep_s,
        settings.run_tag,
    )
    return bronze

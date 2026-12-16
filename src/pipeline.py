"""Pipeline giriş nöqtəsi: bir gün üçün extract → transform → load.

İstifadə:
    python src/pipeline.py 2026-11-01
    python src/pipeline.py 2026-11-01 --api-timeout 5   # yox, parametrlər mühitlə verilir

Bütün günlər təkrar işə salına bilər (idempotent): bronze/silver/gold partisiyaları
atomik əvəzlənir, gold DuckDB-də `(sensor, day)` açarı ilə upsert olunur.
"""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from config import Settings, get_settings
from extract import extract_day, parse_day
from load import load_day
from logging_setup import setup_logging
from transform import transform_day


def run_day(day: str, settings: Settings | None = None, log: Any = None) -> dict[str, Any]:
    """Bir günün tam pipeline-ı. Qaytarır: load xülasəsi (`out/idempotency.json` üçün)."""
    parse_day(day)
    settings = settings or get_settings()
    log = log or setup_logging(settings)
    tag = settings.run_tag
    log.info(
        "event=run_start day=%s run=%s api=%s per_page=%d max_tries=%d",
        day, tag, settings.api_url, settings.per_page, settings.max_tries,
    )
    bronze = extract_day(day, settings, log)
    gold = transform_day(day, settings, log)
    summary = load_day(day, settings, log)
    log.info(
        "event=run_done day=%s run=%s bronze=%s gold=%s total_rows=%d day_rows=%d count_unchanged=%s",
        day, tag, bronze.relative_to(settings.data_dir).as_posix(),
        gold.relative_to(settings.data_dir).as_posix(),
        summary["total_rows_after"], summary["day_rows_after"],
        str(summary["count_unchanged"]).lower(),
    )
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Həftə 4 pipeline: bir gün üçün ETL")
    ap.add_argument("day", help="YYYY-MM-DD")
    args = ap.parse_args(argv)
    settings = get_settings()
    log = setup_logging(settings)
    try:
        summary = run_day(args.day, settings, log)
    except Exception:
        log.error("event=pipeline_failed day=%s run=%s", args.day, settings.run_tag, exc_info=True)
        return 1
    print("\nXÜLASƏ:")
    print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Idempotent Load: gold aqreqatlarını DuckDB-yə `(sensor, day)` açarı ilə upsert edir.

`INSERT ... ON CONFLICT (sensor, day) DO UPDATE` — eyni günü ikinci dəfə işə salanda
cədvəldə yeni sətir yaranmır, mövcud sətirlər yenilənir (`loaded_at` dəyişir).
Cədvəl DDL-i (`gold_sensor_daily`) `PRIMARY KEY (sensor, day)` ilə qorunur.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from config import Settings, get_settings
from extract import parse_day
from logging_setup import setup_logging

DDL = """
CREATE TABLE IF NOT EXISTS gold_sensor_daily (
    sensor             VARCHAR   NOT NULL,
    day                DATE      NOT NULL,
    city               VARCHAR   NOT NULL,
    avg_temp_c         DOUBLE    NOT NULL,
    max_pm25           DOUBLE    NOT NULL,
    hours_pm25_gt_35   INTEGER   NOT NULL CHECK (hours_pm25_gt_35 >= 0),
    readings           INTEGER   NOT NULL CHECK (readings > 0),
    loaded_at          TIMESTAMP NOT NULL,
    PRIMARY KEY (sensor, day)
);
"""

UPSERT = """
INSERT INTO gold_sensor_daily
    (sensor, day, city, avg_temp_c, max_pm25, hours_pm25_gt_35, readings, loaded_at)
VALUES (?, ?, ?, ?, ?, ?, ?, now())
ON CONFLICT (sensor, day) DO UPDATE SET
    city             = excluded.city,
    avg_temp_c       = excluded.avg_temp_c,
    max_pm25         = excluded.max_pm25,
    hours_pm25_gt_35 = excluded.hours_pm25_gt_35,
    readings         = excluded.readings,
    loaded_at        = excluded.loaded_at;
"""


class LoadError(RuntimeError):
    """Gold faylı yoxdur və ya yükləmə uzlaşmadı."""


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    settings.db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(settings.db_path))


def ensure_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(DDL)


def _gold_rows(gold_path: Path) -> list[tuple[Any, ...]]:
    df = pd.read_parquet(gold_path)
    if df.empty:
        raise LoadError(f"gold faylı boşdur: {gold_path}")
    rows: list[tuple[Any, ...]] = []
    for r in df.itertuples(index=False):
        day_val = r.day if isinstance(r.day, dt.date) else dt.date.fromisoformat(str(r.day))
        rows.append((
            str(r.sensor), day_val, str(r.city),
            float(r.avg_temp_c), float(r.max_pm25),
            int(r.hours_pm25_gt_35), int(r.readings),
        ))
    return rows


def load_day(
    day: str,
    settings: Settings | None = None,
    log: Any = None,
) -> dict[str, Any]:
    """Gold Parquet-i DuckDB-yə upsert edir; əvvəl/sonra COUNT(*) qaytarır."""
    parse_day(day)
    settings = settings or get_settings()
    log = log or setup_logging(settings)
    tag = settings.run_tag
    gold_path = settings.gold_day(day) / "sensor_daily.parquet"
    if not gold_path.exists():
        log.error("event=load_failed day=%s reason=missing_gold path=%s run=%s", day, gold_path, tag)
        raise LoadError(f"gold faylı yoxdur: {gold_path}")

    rows = _gold_rows(gold_path)
    con = connect(settings)
    try:
        ensure_schema(con)
        total_before = int(con.execute("SELECT COUNT(*) FROM gold_sensor_daily").fetchone()[0])
        day_before = int(
            con.execute("SELECT COUNT(*) FROM gold_sensor_daily WHERE day = ?", [day]).fetchone()[0]
        )
        existing = {
            r[0] for r in con.execute(
                "SELECT sensor FROM gold_sensor_daily WHERE day = ?", [day]
            ).fetchall()
        }
        log.info(
            "event=load_start day=%s db=%s rows_in=%d total_rows_before=%d day_rows_before=%d run=%s",
            day, settings.db_path.name, len(rows), total_before, day_before, tag,
        )

        con.execute("BEGIN TRANSACTION")
        try:
            con.executemany(UPSERT, rows)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            log.error("event=load_failed day=%s reason=upsert_rollback run=%s", day, tag, exc_info=True)
            raise

        total_after = int(con.execute("SELECT COUNT(*) FROM gold_sensor_daily").fetchone()[0])
        day_after = int(
            con.execute("SELECT COUNT(*) FROM gold_sensor_daily WHERE day = ?", [day]).fetchone()[0]
        )
        loaded_at = con.execute(
            "SELECT MAX(loaded_at) FROM gold_sensor_daily WHERE day = ?", [day]
        ).fetchone()[0]
        inserted = sum(1 for r in rows if r[0] not in existing)
        updated = len(rows) - inserted
    finally:
        con.close()

    idempotent = (total_after == total_before) and (day_after == day_before) and (day_after == len(rows))
    result = {
        "day": day,
        "rows_in": len(rows),
        "inserted": inserted,
        "updated": updated,
        "total_rows_before": total_before,
        "total_rows_after": total_after,
        "day_rows_before": day_before,
        "day_rows_after": day_after,
        "loaded_at": str(loaded_at),
        "count_unchanged": idempotent,
    }
    log.info(
        "event=load_done day=%s rows_in=%d inserted=%d updated=%d total_rows_before=%d "
        "total_rows_after=%d day_rows_before=%d day_rows_after=%d count_unchanged=%s "
        "loaded_at=%s run=%s",
        day, len(rows), inserted, updated, total_before, total_after,
        day_before, day_after, str(idempotent).lower(), loaded_at, tag,
    )
    return result

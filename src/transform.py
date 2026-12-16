"""Transform: bronze (xam JSON) → silver (Parquet, düzgün tiplər) → gold (aqreqatlar).

Silver: `data/silver/day=<tarix>/readings.parquet`
    sütunlar: sensor (string), city (string), ts (timestamp[us]),
              temp_c (float64), pm25 (float64), day (date32)

Gold: `data/gold/day=<tarix>/sensor_daily.parquet`
    hər sensor və gün üçün: avg_temp_c (orta temperatur),
    max_pm25 (maksimum PM2.5), hours_pm25_gt_35 (PM2.5 > 35 olan saatların sayı).
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from config import Settings, get_settings
from extract import parse_day
from logging_setup import setup_logging

SILVER_COLS = ["sensor", "city", "ts", "temp_c", "pm25"]
GOLD_THRESHOLD = 35.0

SILVER_SCHEMA = pa.schema([
    pa.field("sensor", pa.string(), nullable=False),
    pa.field("city", pa.string(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
    pa.field("temp_c", pa.float64(), nullable=False),
    pa.field("pm25", pa.float64(), nullable=False),
    pa.field("day", pa.date32(), nullable=False),
])

GOLD_SCHEMA = pa.schema([
    pa.field("sensor", pa.string(), nullable=False),
    pa.field("day", pa.date32(), nullable=False),
    pa.field("city", pa.string(), nullable=False),
    pa.field("avg_temp_c", pa.float64(), nullable=False),
    pa.field("max_pm25", pa.float64(), nullable=False),
    pa.field("hours_pm25_gt_35", pa.int32(), nullable=False),
    pa.field("readings", pa.int32(), nullable=False),
])


class TransformError(RuntimeError):
    """Bronze məlumatı yoxdur və ya silver/gold qurula bilmədi."""


def _page_files(bronze_dir: Path) -> list[Path]:
    if not bronze_dir.exists():
        raise TransformError(f"bronze qovluğu yoxdur: {bronze_dir}")
    files = []
    for p in bronze_dir.glob("page_*.json"):
        stem = p.stem.split("_", 1)
        if len(stem) == 2 and stem[1].isdigit():
            files.append((int(stem[1]), p))
    return [p for _, p in sorted(files)]


def read_bronze(bronze_dir: Path, log: Any, run_tag: str) -> tuple[list[dict[str, Any]], int, int]:
    """Bütün `page_*.json` fayllarını sıra ilə oxuyub `items` sətirlərini birləşdirir."""
    files = _page_files(bronze_dir)
    if not files:
        raise TransformError(f"bronze-da page_*.json tapılmadı: {bronze_dir}")
    rows: list[dict[str, Any]] = []
    pages_with_items = 0
    for path in files:
        payload = json.loads(path.read_text(encoding="utf-8"))
        items = payload.get("items") or []
        if items:
            pages_with_items += 1
        rows.extend(items)
    log.info(
        "event=bronze_read day=%s pages=%d pages_with_items=%d rows=%d run=%s",
        bronze_dir.name, len(files), pages_with_items, len(rows), run_tag,
    )
    return rows, len(files), pages_with_items


def build_silver(
    rows: list[dict[str, Any]],
    day_obj: Any,
    log: Any,
    day: str,
    run_tag: str,
) -> pd.DataFrame:
    """Xam sətirlərdən təmizlənmiş, tiplənmiş DataFrame qurur və validasiya edir."""
    if not rows:
        raise TransformError(f"bronze boşdur: day={day}")
    df = pd.DataFrame(rows)
    missing = [c for c in SILVER_COLS if c not in df.columns]
    if missing:
        raise TransformError(f"bronze sətirlərində sütun yoxdur: {missing}")

    n_in = len(df)
    df = df[SILVER_COLS].copy()
    df["sensor"] = df["sensor"].astype("string").str.strip()
    df["city"] = df["city"].astype("string").str.strip()
    df["ts"] = pd.to_datetime(df["ts"], format="%Y-%m-%dT%H:%M:%S", errors="coerce")
    df["temp_c"] = pd.to_numeric(df["temp_c"], errors="coerce").astype("float64")
    df["pm25"] = pd.to_numeric(df["pm25"], errors="coerce").astype("float64")

    null_mask = df[["sensor", "city", "ts", "temp_c", "pm25"]].isna().any(axis=1)
    n_null = int(null_mask.sum())
    df = df.loc[~null_mask].copy()

    before_dedup = len(df)
    df = df.drop_duplicates(subset=["sensor", "ts"], keep="last")
    n_dups = before_dedup - len(df)

    bad_mask = (
        (df["temp_c"] < -60.0) | (df["temp_c"] > 60.0)
        | (df["pm25"] < 0.0) | (df["pm25"] > 1000.0)
        | (df["ts"].dt.date != day_obj)
        | (df["sensor"].str.len() == 0)
    )
    n_bad = int(bad_mask.sum())
    df = df.loc[~bad_mask].copy()
    if df.empty:
        raise TransformError(f"təmizləmədən sonra sətir qalmadı: day={day}")

    df["ts"] = df["ts"].astype("datetime64[us]")
    df["day"] = day_obj
    df = df.sort_values(["sensor", "ts"]).reset_index(drop=True)

    hours = df.groupby("sensor")["ts"].nunique()
    log.info(
        "event=silver_validate day=%s rows_in=%d rows_out=%d nulls_dropped=%d "
        "duplicates_dropped=%d invalid_dropped=%d sensors=%d hours_min=%d hours_max=%d run=%s",
        day, n_in, len(df), n_null, n_dups, n_bad, int(df["sensor"].nunique()),
        int(hours.min()), int(hours.max()), run_tag,
    )
    return df[["sensor", "city", "ts", "temp_c", "pm25", "day"]]


def _write_parquet_atomic(table: pa.Table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    pq.write_table(table, tmp)
    os.replace(tmp, path)


def build_gold(df: pd.DataFrame, day_obj: Any) -> pd.DataFrame:
    """Hər sensor və gün üçün aqreqatları hesablayır (PM2.5 > 35 saat sayı daxil)."""
    gold = (
        df.groupby(["sensor", "city"], as_index=False, sort=True)
        .agg(
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            hours_pm25_gt_35=("pm25", lambda s: int((s > GOLD_THRESHOLD).sum())),
            readings=("pm25", "size"),
        )
    )
    gold["day"] = day_obj
    gold["avg_temp_c"] = gold["avg_temp_c"].round(2).astype("float64")
    gold["max_pm25"] = gold["max_pm25"].astype("float64")
    gold["hours_pm25_gt_35"] = gold["hours_pm25_gt_35"].astype("int32")
    gold["readings"] = gold["readings"].astype("int32")
    gold = gold[["sensor", "day", "city", "avg_temp_c", "max_pm25", "hours_pm25_gt_35", "readings"]]
    return gold.sort_values("sensor").reset_index(drop=True)


def transform_day(
    day: str,
    settings: Settings | None = None,
    log: Any = None,
) -> Path:
    """Bronze → silver Parquet + gold aqreqat Parquet. Qaytarır: gold Parquet yolu."""
    day_obj = parse_day(day)
    settings = settings or get_settings()
    log = log or setup_logging(settings)
    tag = settings.run_tag
    log.info("event=transform_start day=%s run=%s", day, tag)
    try:
        rows, n_pages, pages_with_items = read_bronze(settings.bronze_day(day), log, tag)
        df = build_silver(rows, day_obj, log, day, tag)
    except TransformError:
        log.error("event=transform_failed day=%s run=%s", day, tag)
        raise

    silver_table = pa.table(
        {
            "sensor": pa.array(df["sensor"].tolist(), type=pa.string()),
            "city": pa.array(df["city"].tolist(), type=pa.string()),
            "ts": pa.array(df["ts"].to_numpy(), type=pa.timestamp("us")),
            "temp_c": pa.array(df["temp_c"].tolist(), type=pa.float64()),
            "pm25": pa.array(df["pm25"].tolist(), type=pa.float64()),
            "day": pa.array([day_obj] * len(df), type=pa.date32()),
        },
        schema=SILVER_SCHEMA,
    )
    silver_path = settings.silver_day(day) / "readings.parquet"
    _write_parquet_atomic(silver_table, silver_path)
    log.info(
        "event=silver_write day=%s path=%s rows=%d sensors=%d columns=%s bytes=%d run=%s",
        day, silver_path.relative_to(settings.data_dir).as_posix(), len(df),
        int(df["sensor"].nunique()), ",".join(SILVER_SCHEMA.names), silver_path.stat().st_size, tag,
    )

    gold = build_gold(df, day_obj)
    gold_table = pa.table(
        {
            "sensor": pa.array(gold["sensor"].tolist(), type=pa.string()),
            "day": pa.array([day_obj] * len(gold), type=pa.date32()),
            "city": pa.array(gold["city"].tolist(), type=pa.string()),
            "avg_temp_c": pa.array(gold["avg_temp_c"].tolist(), type=pa.float64()),
            "max_pm25": pa.array(gold["max_pm25"].tolist(), type=pa.float64()),
            "hours_pm25_gt_35": pa.array(gold["hours_pm25_gt_35"].tolist(), type=pa.int32()),
            "readings": pa.array(gold["readings"].tolist(), type=pa.int32()),
        },
        schema=GOLD_SCHEMA,
    )
    gold_path = settings.gold_day(day) / "sensor_daily.parquet"
    _write_parquet_atomic(gold_table, gold_path)

    top = gold.sort_values(["hours_pm25_gt_35", "max_pm25", "sensor"], ascending=[False, False, True]).iloc[0]
    log.info(
        "event=gold_write day=%s path=%s rows=%d threshold=%.1f total_hours_pm25_gt_35=%d "
        "top_sensor=%s top_hours=%d top_max_pm25=%.1f run=%s",
        day, gold_path.relative_to(settings.data_dir).as_posix(), len(gold), GOLD_THRESHOLD,
        int(gold["hours_pm25_gt_35"].sum()), str(top["sensor"]),
        int(top["hours_pm25_gt_35"]), float(top["max_pm25"]), tag,
    )
    log.info("event=transform_done day=%s silver_rows=%d gold_rows=%d run=%s", day, len(df), len(gold), tag)
    return gold_path

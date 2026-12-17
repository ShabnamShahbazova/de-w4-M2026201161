"""Həftə 4 — Airflow DAG `week4_2026201161` (Şəbnəm Şahbazova, ID 2026201161).

Pipeline: extract → transform → load (TaskFlow API).
- `ds` — run-ın logical date-i (YYYY-MM-DD); hər task yalnız öz gününü emal edir,
  ona görə eyni DAG həm bu gün, həm də keçmiş günlər üçün (backfill) düzgün işləyir.
- XCom ilə yalnız fayl yolu ötürülür (DataFrame yox).
- `default_args`: retries=3, retry_delay=10 san — task səviyyəsində əlavə təkrar;
  HTTP səviyyəsində retry/backoff extract() içindədir (429/503, Retry-After).
- `catchup=False`: scheduler köhnə günləri avtomatik işə salmır; keçmiş dövr üçün
  `airflow backfill create` istifadə olunur (idempotent olduğu üçün təhlükəsizdir).
- `end_date=2026-11-08`: DAG-ın planlaşdırma pəncərəsi tapşırıqdakı dövrlə
  (2026-11-01 – 2026-11-07) məhdudlaşdırılır; ona görə cari tarix (2026-12-16)
  üçün əlavə planlı run yaranmır və backfill dəqiq 7 günü əhatə edir.

Backfill nümunəsi:
    airflow backfill create --dag-id week4_2026201161 \
        --from-date 2026-11-01 --to-date 2026-11-07 --max-active-runs 1
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from airflow.sdk import dag, task  # noqa: E402

from config import STUDENT_ID, get_settings  # noqa: E402
from extract import extract_day  # noqa: E402
from load import load_day  # noqa: E402
from logging_setup import setup_logging  # noqa: E402
from transform import transform_day  # noqa: E402

DAG_ID_VALUE = "week4_2026201161"
START_DATE = datetime(2026, 11, 1, tzinfo=timezone.utc)
END_DATE = datetime(2026, 11, 8, tzinfo=timezone.utc)


@dag(
    dag_id=DAG_ID_VALUE,
    schedule="@daily",
    start_date=START_DATE,
    end_date=END_DATE,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": STUDENT_ID,
        "retries": 3,
        "retry_delay": timedelta(seconds=10),
    },
    tags=["week4", STUDENT_ID, "etl", "idempotent"],
    doc_md=__doc__,
)
def week4_pipeline():
    """Etibarsız API → bronze (xam JSON) → silver (Parquet) → gold (DuckDB upsert)."""

    @task
    def extract(ds: str | None = None) -> str:
        """Bütün səhifələri retry/backoff/jitter ilə çəkir, bronze-a xam yazır."""
        settings = get_settings(run_tag="airflow")
        log = setup_logging(settings)
        log.info("event=task_start task=extract day=%s dag=%s run=airflow", ds, DAG_ID_VALUE)
        bronze = extract_day(ds, settings, log)
        log.info("event=task_done task=extract day=%s path=%s run=airflow", ds, bronze)
        return str(bronze)

    @task
    def transform(bronze_path: str, ds: str | None = None) -> str:
        """Bronze → silver Parquet (tiplər) + gold aqreqat Parquet."""
        settings = get_settings(run_tag="airflow")
        log = setup_logging(settings)
        log.info(
            "event=task_start task=transform day=%s dag=%s bronze=%s run=airflow",
            ds, DAG_ID_VALUE, bronze_path,
        )
        gold = transform_day(ds, settings, log)
        log.info("event=task_done task=transform day=%s path=%s run=airflow", ds, gold)
        return str(gold)

    @task
    def load(gold_path: str, ds: str | None = None) -> dict:
        """Gold Parquet → DuckDB `gold_sensor_daily` (sensor, day) upsert."""
        settings = get_settings(run_tag="airflow")
        log = setup_logging(settings)
        log.info(
            "event=task_start task=load day=%s dag=%s gold=%s run=airflow",
            ds, DAG_ID_VALUE, gold_path,
        )
        summary = load_day(ds, settings, log)
        log.info(
            "event=task_done task=load day=%s total_rows=%d day_rows=%d count_unchanged=%s run=airflow",
            ds, summary["total_rows_after"], summary["day_rows_after"],
            str(summary["count_unchanged"]).lower(),
        )
        return summary

    load(transform(extract()))


week4_pipeline()

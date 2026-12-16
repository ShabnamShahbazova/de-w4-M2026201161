"""Həftə 4 — konfiqurasiya (sirlər koddan ayrı, mühit dəyişənləri ilə idarə olunur).

Bütün yollar repo kökünə nisbətən hesablanır; heç bir açar/token koda yazılmır.
Mühit dəyişənləri (hamısı opsional, default-ları var):

    W4_API_URL     — API ünvanı         (default http://localhost:8000/v1/readings)
    W4_DATA_DIR    — data qovluğu       (default <repo>/data)
    W4_DB_PATH     — DuckDB faylı       (default <repo>/data/warehouse.duckdb)
    W4_LOG_FILE    — log faylı          (default <repo>/logs/pipeline.log)
    W4_RUN_TAG     — run etiketi        (default "cli"; Airflow DAG "airflow" verir)
    W4_PER_PAGE    — səhifə ölçüsü      (default 20)
    W4_MAX_TRIES   — cəhd sayı          (default 5)
    W4_BASE_DELAY  — ilk gecikmə, san   (default 1.0)
    W4_FACTOR      — artım əmsalı       (default 2.0)
    W4_MAX_DELAY   — maks. backoff, san (default 30.0)
    W4_JITTER      — jitter həddi, san  (default 1.0)
    W4_TIMEOUT     — HTTP timeout, san  (default 10.0)
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

STUDENT_NAME = "Şəbnəm Şahbazova"
STUDENT_ID = "2026201161"          # API serveri bu ID ilə işə salınır
SID = int(STUDENT_ID)
STUDENT_GROUP = "656TR1"
DAG_ID = f"week4_{STUDENT_ID}"

ROOT = Path(__file__).resolve().parents[1]
SHOTS = ROOT / "screenshots"
OUT = ROOT / "out"


def sid_str() -> str:
    """capture.py banner-i üçün tələbə ID-si."""
    return STUDENT_ID


@dataclass(frozen=True)
class Settings:
    api_url: str
    data_dir: Path
    db_path: Path
    log_file: Path
    out_dir: Path
    per_page: int
    max_tries: int
    base_delay: float
    factor: float
    max_delay: float
    jitter: float
    timeout: float
    run_tag: str

    # ---- medallion qatlarının yolları ----
    @property
    def bronze_dir(self) -> Path:
        return self.data_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.data_dir / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.data_dir / "gold"

    def bronze_day(self, day: str) -> Path:
        return self.bronze_dir / day

    def silver_day(self, day: str) -> Path:
        return self.silver_dir / f"day={day}"

    def gold_day(self, day: str) -> Path:
        return self.gold_dir / f"day={day}"


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw else default


def get_settings(run_tag: str | None = None) -> Settings:
    """Cari mühit dəyişənlərindən `Settings` qurur (hər çağırışda təzə oxunur)."""
    data_dir = Path(os.getenv("W4_DATA_DIR", str(ROOT / "data")))
    db_path = Path(os.getenv("W4_DB_PATH", str(data_dir / "warehouse.duckdb")))
    log_file = Path(os.getenv("W4_LOG_FILE", str(ROOT / "logs" / "pipeline.log")))
    return Settings(
        api_url=os.getenv("W4_API_URL", "http://localhost:8000/v1/readings"),
        data_dir=data_dir,
        db_path=db_path,
        log_file=log_file,
        out_dir=OUT,
        per_page=int(os.getenv("W4_PER_PAGE", "20")),
        max_tries=int(os.getenv("W4_MAX_TRIES", "5")),
        base_delay=_env_float("W4_BASE_DELAY", 1.0),
        factor=_env_float("W4_FACTOR", 2.0),
        max_delay=_env_float("W4_MAX_DELAY", 30.0),
        jitter=_env_float("W4_JITTER", 1.0),
        timeout=_env_float("W4_TIMEOUT", 10.0),
        run_tag=run_tag or os.getenv("W4_RUN_TAG", "cli"),
    )

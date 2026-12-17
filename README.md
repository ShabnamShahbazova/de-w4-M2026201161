# de-w4-M2026201161 — Etibarsız API-dən idempotent pipeline

**Şəbnəm Şahbazova** · Tələbə ID **2026201161** · qrup **656TR1**
AzTU · Python ilə Data Mühəndisliyi · Həftə 4 fərdi tapşırığı

Fərdi API (`python src/mock_api_w4.py 2026201161`): **Quba**, **4 sensor**
(`S74-1` … `S74-4`), günə **96 oxunuş**, `FAIL = 0.16` (429 ≈ 5.33 %, 503 ≈ 10.67 %),
`per_page=20` → günə **5 səhifə** (20+20+20+20+16).

## Nəticə (qısa)

* `logs/pipeline.log`: **61 sorğu**, **4 × 429**, **7 × 503**, **11 retry**
  (4 + 7), **ən uzun gözləmə 4.706 san**, `give_up/fatal` 0/0, 50 səhifə
  (960 sətir) bronze-da.
* DuckDB `gold_sensor_daily`: **28 sətir** (7 gün × 4 sensor), cəmi
  **130 saat** PM2.5 > 35; ən çox aşan **S74-3 (Quba), 2026-11-07 — 9 saat**
  (maks. 58.4).
* İdempotentlik: eyni gün 2 dəfə → `inserted=0 updated=4`, `COUNT(*)` 4 → 4,
  `loaded_at` yeniləndi; adi append nəzarəti 4 → 8 (+4 dublikat).
* Airflow `week4_2026201161`: backfill 2026-11-01 … 2026-11-07 → **7 run**,
  **21 task**, hamısı `success`.
* Testlər: `pytest` → **10 passed**.

Ətraflı: [`REPORT.md`](REPORT.md) · qərarlar: [`DECISIONS.md`](DECISIONS.md) ·
AI qeydi: [`AI_USAGE.md`](AI_USAGE.md) · ekranlar: [`screenshots/`](screenshots).

## Repo strukturu

```
src/
  config.py            # tələbə/ID, yollar, mühit dəyişənləri (W4_*)
  logging_setup.py     # struktur log: logs/pipeline.log + stdout
  mock_api_w4.py       # fərdi "etibarsız" API (30 sətir, dəyişdirilməyib)
  extract.py           # retry/backoff/jitter, Retry-After, səhifələmə, bronze
  transform.py         # bronze → silver Parquet (tiplər) → gold aqreqatları
  load.py              # DuckDB (sensor, day) upsert
  pipeline.py          # CLI: python src/pipeline.py YYYY-MM-DD
  idempotency_demo.py  # eyni gün 2 dəfə + append nəzarəti
  discover.py          # API kəşfi (statuslar, Retry-After, səhifələr)
  log_stats.py         # logs/pipeline.log → out/log_stats.json
  gold_report.py       # DuckDB gold → out/gold_summary.json + CSV
  tenacity_demo.py     # tenacity @retry ilə müqayisə
  capture.py           # real icra çıxışından ekran görüntüsü (PNG + log)
  regen_screenshots.py # mövcud *.log-lardakı əmrləri yenidən icra edir
dags/
  week4_2026201161.py  # Airflow 3 TaskFlow DAG: extract → transform → load
tests/
  test_pipeline.py     # 10 test (pytest)
logs/
  pipeline.log         # sübut logu (repoya daxildir)
out/
  log_stats.json · gold_summary.json · gold_sensor_daily.csv
  idempotency.json · tenacity_demo.json · mock_api_stdout.txt
  screenshots_index.txt
screenshots/           # 00…14 PNG + hər addımın *.log mətni
data/                  # .gitignore-dadır: API-dən yenidən qurulur
```

## Quraşdırma və işə salma (Windows, CLI)

```powershell
# 1) asılılıqlar (Python 3.12)
pip install -r requirements.txt

# 2) API-ni ayrı terminalda başlat (8000 portu)
python src/mock_api_w4.py 2026201161

# 3) bir gün üçün pipeline: extract → transform → load
python src/pipeline.py 2026-11-01

# 4) idempotentlik sübutu (eyni gün 2 dəfə → COUNT(*) dəyişmir)
python src/idempotency_demo.py

# 5) hesabatlar
python src/log_stats.py
python src/gold_report.py
python src/tenacity_demo.py --trials 12

# 6) testlər
python -m pytest tests -q
```

Bütün parametrlər mühit dəyişənləri ilə dəyişdirilə bilər (`src/config.py`):
`W4_API_URL`, `W4_DATA_DIR`, `W4_DB_PATH`, `W4_LOG_FILE`, `W4_RUN_TAG`,
`W4_PER_PAGE`, `W4_MAX_TRIES`, `W4_BASE_DELAY`, `W4_FACTOR`, `W4_MAX_DELAY`,
`W4_JITTER`, `W4_TIMEOUT`. Default: `max_tries=5`, `base=1.0`, `factor=2.0`,
`max_delay=30`, `jitter=1.0`, `timeout=10`.

## Data qatları və DuckDB

| Qat | Yol | Format |
|---|---|---|
| bronze | `data/bronze/<gün>/page_<n>.json` | xam API cavabı (bayt-bayt) |
| silver | `data/silver/day=<gün>/readings.parquet` | `sensor` string, `city` string, `ts` timestamp[us], `temp_c`/`pm25` float64, `day` date32 |
| gold | `data/gold/day=<gün>/sensor_daily.parquet` | `sensor`, `city`, `avg_temp_c`, `max_pm25`, `hours_pm25_gt_35`, `readings` |
| warehouse | `data/warehouse.duckdb` → `gold_sensor_daily` | PK `(sensor, day)`, `loaded_at` |

Gold yükləmə: `INSERT INTO gold_sensor_daily … ON CONFLICT (sensor, day) DO UPDATE
SET … = excluded.*, loaded_at = excluded.loaded_at`. `data/` repoya commit
olunmur — API və generatorla yenidən qurulur.

## Airflow (WSL Ubuntu, Airflow 3.4.1)

DAG `dags/week4_2026201161.py`: TaskFlow API (`from airflow.sdk import dag, task`),
`schedule="@daily"`, `start_date=2026-11-01`, `end_date=2026-11-08`,
`catchup=False`, `max_active_runs=1`, `default_args={"owner": "2026201161",
"retries": 3, "retry_delay": 10s}`. Task-lar: `extract(ds) → transform → load`,
XCom yalnız fayl yolu; loglar repo-nun `logs/pipeline.log` faylına
`run=airflow` etiketi ilə yazılır.

```bash
# WSL daxilində (nümunə; AIRFLOW_HOME və DAGS_FOLDER repo-ya yönləndirilib)
python src/mock_api_w4.py 2026201161 &          # API 8000-də
airflow dags test week4_2026201161 2026-11-03   # 1 günü terminalda yoxla
airflow backfill create --dag-id week4_2026201161 \
    --from-date 2026-11-01 --to-date 2026-11-07 --max-active-runs 1
airflow dags unpause week4_2026201161           # backfill icrası üçün
```

Nəticə: 7 backfill run (`2026-11-01` … `2026-11-07`), 21 task — hamısı
`success`; `airflow.db`-də `dag_run`, `task_instance`, `backfill` cədvəlləri
ilə yoxlanılır (`screenshots/11_airflow_status.png`). Airflow admin şifrəsi
repoda saxlanılmır (`AIRFLOW_HOME`-dadır).

## Ekran görüntüləri

`src/capture.py` əmrləri həqiqətən icra edir, `whoami` / `date` / ID
banner-i ilə birlikdə PNG-yə çevirir və mətni `*.log` kimi saxlayır. Mövcud
`*.log`-lardakı əmrləri yenidən icra edib görüntüləri yeniləmək üçün:

```powershell
python src/regen_screenshots.py --dry-run
python src/regen_screenshots.py
```

Qeyd: mutasiya edən addımlar (`03_pipeline_cli`, `04_idempotency`)
`logs/pipeline.log`-u dəyişir; onlardan sonra `log_stats.py` və
`gold_report.py` yenidən işlədilib `REPORT.md` rəqəmləri yenilənməlidir.
Terminal görüntülərindəki `whoami` sətri həmin maşında real icra çıxışıdır
(`enleul001\amin`); ətraflı qeyd `REPORT.md` və `AI_USAGE.md`-dədir.

## Mərhələli commit-lər

```
feat(extract)     səhifələmə generatoru, timeout və bronze xam JSON
feat(retry)       eksponensial backoff+jitter, Retry-After, status qərarları
feat(transform)   bronze → silver Parquet (düzgün tiplər) və gold aqreqatları
feat(load)        DuckDB (sensor, day) upsert + pipeline CLI
feat(idempotency) eyni günü 2 dəfə işə salma sübutu + append nəzarəti
feat(airflow)     week4_2026201161 DAG — extract → transform → load, ds, retries
feat(report)      log statistikası, gold hesabatı, tenacity, capture, testlər
fix(airflow)      end_date=2026-11-08 (planlama pəncərəsi)
feat(discover)    API kəşf skripti
```

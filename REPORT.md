# Həftə 4 — Etibarsız API-dən idempotent pipeline

**Şəbnəm Şahbazova** · Tələbə ID **2026201161** · qrup **656TR1**
AzTU · Python ilə Data Mühəndisliyi · Repo: `de-w4-M2026201161`

Fərdi API (`2026201161`): şəhər **Quba**, **4 sensor** (`S74-1` … `S74-4`),
`FAIL = 0.16` (429 ≈ 5.33 %, 503 ≈ 10.67 %), günə **96 oxunuş** (4 sensor × 24 saat).
Bütün rəqəmlər `logs/pipeline.log` (385 hadisə sətri), `out/log_stats.json` və
`out/gold_summary.json` fayllarından götürülüb; rəqəmləri yazan skriptlər:
`src/log_stats.py`, `src/gold_report.py`.

---

## 1. API kəşfi

| Sual | Cavab | Sübut |
|---|---|---|
| Bir gün neçə səhifədir (`per_page=20`)? | **5 səhifə**: 20+20+20+20+16 = **96 sətir** | `screenshots/02_api_pages.png` |
| Hansı status kodları göründü? | **200, 429, 503** (`429` cavabında `Retry-After: 2`) | `screenshots/01_api_curl.png` |
| 40 sorğuluq kəşf nümunəsi | 200: 33 · 429: 1 · 503: 6 | `screenshots/02_api_pages.log` |
| Server banner-i | `şəhər=Quba  sensor sayı=4` | `out/mock_api_stdout.txt` |

Kəşf alətləri: `curl -i` (başlıqlar), `src/discover.py` (40 sorğu + bütün
səhifələr). Son səhifə `len(items) < per_page` şərti ilə tapılır
(`16 < 20`), ona görə bizim ID üçün boş səhifə sorğusu olmur: 5 sorğu = 5
məlumatlı səhifə (`src/extract.py`, `iter_pages`).

---

## 2. Pipeline arxitekturası

```
mock API (etibarsız: 429/503)
   │  timeout=10 san, eksponensial backoff + jitter, Retry-After
   ▼
bronze/  data/bronze/<gün>/page_<n>.json     — xam baytlar, dəyişdirilmədən
   │  tipləmə, təmizləmə, dublikat/aralıq yoxlaması
   ▼
silver/  data/silver/day=<gün>/readings.parquet
   │  sensor + gün üzrə aqreqat
   ▼
gold/    data/gold/day=<gün>/sensor_daily.parquet
   │  INSERT ... ON CONFLICT (sensor, day) DO UPDATE
   ▼
DuckDB   data/warehouse.duckdb · cədvəl gold_sensor_daily
```

* **Extract** (`src/extract.py`): hər sorğuya `timeout=10`; status qərarı —
  `200` davam, `429/500/502/503/504` təkrar, digər `4xx` dərhal `fatal`;
  gözləmə `min(30, 1.0 × 2^(cəhd-1)) + U(0,1)` san, `429`-da
  `max(eksponensial, Retry-After) + jitter`; `max_tries=5`; bütün səhifələr
  generatorla (`iter_pages`) oxunur; bronze faylları `.tmp` → `os.replace` ilə
  atomik yazılır, köhnə artıq səhifələr təmizlənir.
* **Transform** (`src/transform.py`): silver Parquet açıq PyArrow sxemi ilə
  (`sensor` string, `city` string, `ts` timestamp[us], `temp_c`/`pm25` float64,
  `day` date32); null/dublikat (`sensor, ts`)/aralıq xaricində sətirlər atılır;
  gold: sensor + gün üzrə `avg_temp_c`, `max_pm25`, `hours_pm25_gt_35`
  (şərt **ciddi** `pm25 > 35.0`), `readings`.
* **Load** (`src/load.py`): DuckDB `gold_sensor_daily` cədvəli,
  `PRIMARY KEY (sensor, day)`, `INSERT … ON CONFLICT (sensor, day) DO UPDATE`
  (`loaded_at = now()`, `excluded.*`), bir tranzaksiyada.
* **Orkestrasiya** (`dags/week4_2026201161.py`): Airflow 3.4.1 TaskFlow DAG
  `week4_2026201161`, `schedule="@daily"`, `start_date=2026-11-01`,
  `end_date=2026-11-08`, `catchup=False`, `max_active_runs=1`; task-lar
  `extract → transform → load`, hər biri `ds` ilə yalnız öz gününü emal edir,
  XCom ilə yalnız fayl yolu ötürülür.

---

## 3. Log əsaslı rəqəmlər (tələb olunan)

Mənbə: [`logs/pipeline.log`](logs/pipeline.log), hesablayan:
`python src/log_stats.py` → [`out/log_stats.json`](out/log_stats.json)
(ekran: `screenshots/07_log_stats.png`, kəsilmiş nüsxə: `screenshots/05_retry_log.png`).

| Göstərici | Dəyər |
|---|---:|
| Cəmi HTTP sorğusu (cəhdlər) | **61** |
| — cavab alındı (200 + 429 + 503) | 61 |
| — şəbəkə xətası (timeout/connection) | 0 |
| Status **200** | **50** |
| Status **429** | **4** |
| Status **503** | **7** |
| Digər status | 0 |
| Təkrar cəhdlər (**retry**) | **11** (429 səbəbilə 4, 503 səbəbilə 7) |
| **Ən uzun gözləmə** | **4.706 san** |
| Cəmi gözləmə | 23.271 san |
| Uğurlu səhifə (bronze faylı) | 50 (boş səhifə 0) |
| Qaytarılan sətir (items) | 960 (= 10 × 96) |
| Extract run sayı | 10 (7 airflow + 1 cli + 2 idem) |
| `give_up` / `fatal` | 0 / 0 |

**Ən uzun gözləmənin detalı — log sətri 64:**

```
2026-12-16 22:45:56,259 WARNING w4 event=retry day=2026-11-01 page=5 attempt=3 status=503 retry_after=none backoff_s=4.000 jitter_s=0.706 sleep_s=4.706 run=idem
```

Yəni `2026-11-01`, səhifə 5, 3-cü cəhd, status 503, `Retry-After` yoxdur →
eksponensial gözləmə `4.000` san + jitter `0.706` san = **4.706 san**
(3-cü cəhddə təkrar alınmadı, 4-cü cəhd uğurlu oldu — həmin run-un
`extract_done` sətri 69: `http_responses=8 … status_429=1 status_503=2 retries=3 max_sleep_s=4.706`).
`429` cavablarında `Retry-After: 2` başlığı 4 dəfə görünüb və gözləmə
`max(backoff, 2.0) + jitter` qaydası ilə hesablanıb (məs. sətir 61:
`backoff_s=2.000 jitter_s=0.576 sleep_s=2.576`; sətir 133:
`retry_after=2.000 backoff_s=1.000 jitter_s=0.772 sleep_s=2.772`).

**Run etiketinə görə** (`out/log_stats.json`):

| run | extract | sorğu | 200 | 429 | 503 | retry | bronze | sətir |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| airflow | 7 | 42 | 35 | 3 | 4 | 7 | 35 | 672 |
| cli | 1 | 6 | 5 | 0 | 1 | 1 | 5 | 96 |
| idem | 2 | 13 | 10 | 1 | 2 | 3 | 10 | 192 |
| **cəmi** | **10** | **61** | **50** | **4** | **7** | **11** | **50** | **960** |

Necə uyğun gəlir: 50 uğurlu səhifə (200) + 4 × 429 + 7 × 503 = **61 cəhd**;
hər uğursuz cəhddən sonra növbəti cəhd edildiyi üçün təkrar cəhd sayı
4 + 7 = **11** (uğursuz cəhdlərin hamısı `max_tries=5` daxilində bərpa olunub;
`give_up` yoxdur). Log-da `run_done` 3-dür (`cli` 1 + `idem` 2), çünki DAG
task-ları öz hesabatını `task_start` / `task_done` hadisələri ilə yazır
(21 + 21 = 42 sətir); Airflow run/task vəziyyətləri metadata-da saxlanılır
(bax: bölmə 6).

---

## 4. Gold nəticələri — ən çox aşan sensor və gün

Mənbə: `gold_sensor_daily` (DuckDB) → `python src/gold_report.py` →
[`out/gold_summary.json`](out/gold_summary.json),
[`out/gold_sensor_daily.csv`](out/gold_sensor_daily.csv)
(ekran: `screenshots/06_gold_report.png`). Hədd **PM2.5 > 35.0** (ciddi
böyükdür), hər saat bir oxunuşdur (sensor başına günə 24 oxunuş).

> **Ən çox aşan sensor və gün: `S74-3` (Quba) — `2026-11-07`, 9 saat
> PM2.5 > 35** (həmin gün maks. PM2.5 = **58.4**; log sətri 379:
> `event=gold_write day=2026-11-07 … top_sensor=S74-3 top_hours=9 top_max_pm25=58.4`).

Cəmi: **28 sətir** (7 gün × 4 sensor), **130 saat** PM2.5 > 35.

Günlər üzrə:

| Gün | Saat (PM2.5 > 35) | Maks PM2.5 | Qeyd |
|---|---:|---:|---|
| 2026-11-01 | 18 | 58.2 | ən çox: S74-1 (7 saat, 58.2) |
| 2026-11-02 | 17 | 57.6 | ən çox: S74-4 (6 saat, 57.6) |
| 2026-11-03 | **24** | 53.1 | günlük cəmdə ən yüksək; S74-1 8 saat |
| 2026-11-04 | 14 | 56.4 | ən çox: S74-2 (6 saat, 56.4) |
| 2026-11-05 | 15 | 52.2 | ən çox: S74-4 (5 saat, 41.6) |
| 2026-11-06 | 19 | 58.5 | ən çox: S74-3 (6 saat, 41.1) |
| 2026-11-07 | 23 | 58.4 | ən çox: **S74-3 (9 saat, 58.4)** |
| **Cəmi** | **130** | 58.5 | |

Sensorlar üzrə (bütün 7 gün):

| Sensor | Orta °C | Maks PM2.5 | Saat > 35 |
|---|---:|---:|---:|
| S74-4 | 12.27 | 58.5 | 34 |
| S74-3 | 11.73 | 58.4 | 33 |
| S74-1 | 12.45 | 58.2 | 32 |
| S74-2 | 12.25 | 56.4 | 31 |

Tam 28 sətirlik cədvəl `out/gold_sensor_daily.csv` və
`screenshots/06_gold_report.png`-dədir. Qeyd: gün üzrə cəm ən yüksək
**2026-11-03**-dür (24 saat), lakin tək sensor-gün maksimumu **S74-3,
2026-11-07 (9 saat)**-dir.

---

## 5. İdempotentlik sübutu

`python src/idempotency_demo.py` eyni günü (**2026-11-01**) iki dəfə işə salır
(əvvəl həmin günün sətirlərini silir, sonra `cli`/`idem` etiketi ilə 2 run):

| | 1-ci run | 2-ci run |
|---|---:|---:|
| `inserted` | 4 | **0** |
| `updated` | 0 | **4** |
| Gün üzrə `COUNT(*)` | 4 | **4** |
| Ümumi `COUNT(*)` | 4 | **4** |
| `loaded_at` | `22:46:03.124313` | `22:46:13.630070` (yeniləndi) |

Log sübutu: sətir 36 (`idem_reset`), 77–78 (1-ci run: `inserted=4 …
total_rows_after=4`), 110–111 (2-ci run: `inserted=0 updated=4 …
total_rows_before=4 total_rows_after=4 count_unchanged=true`), 112
(`idem_result … count_unchanged=true loaded_at_refreshed=true
append_control_rows=8`). Ekran: `screenshots/04_idempotency.png`; nəticə:
`out/idempotency.json`.

Nəzarət təcrübəsi (adi `INSERT INTO`, 2 dəfə): 4 sətir → **8 sətir
(+4 dublikat)** — append üsulu idempotent deyil. Həmçinin Airflow backfill-i
2026-11-01 gününü yenidən işlədəndə (log sətri 150) `inserted=0 updated=4`,
`total_rows_before=4 total_rows_after=4`, `count_unchanged=true` oldu: yəni
CLI, idempotency demo və Airflow eyni cədvəldə bir-birinin üzərinə təhlükəsiz
yazır.

---

## 6. Airflow DAG və backfill

* DAG: `dags/week4_2026201161.py`, `dag_id="week4_2026201161"`,
  `schedule="@daily"` (`0 0 * * *`), `start_date=2026-11-01`,
  `end_date=2026-11-08`, `catchup=False`, `max_active_runs=1`,
  `default_args={"owner": "2026201161", "retries": 3, "retry_delay": 10s}`.
* Backfill: `airflow backfill create --dag-id week4_2026201161 --from-date
  2026-11-01 --to-date 2026-11-07 --max-active-runs 1` (sonra DAG unpause
  edilib; Airflow 3.4.1-də backfill yalnız unpause-dan sonra icra olunur).
* Nəticə (metadata `airflow.db` və ekran `screenshots/11_airflow_status.png`):
  **7 backfill run** (`2026-11-01` … `2026-11-07`), hamısı `success`;
  **21 task instance** (7 × extract/transform/load), hamısı `success`;
  backfill `completed_at = 2026-12-16 18:48:40`; `end_date` sayəsində əlavə
  planlı run (məs. cari tarix üçün) yaranmadı. DuckDB-də yekun: **28 sətir,
  7 gün, 4 sensor**.
* Ekran görüntüləri: qraf görünüşü `screenshots/12_airflow_graph.png`
  (`extract → transform → load`), 7 run `screenshots/13_airflow_runs.png` və
  `screenshots/13b_airflow_runs_all7.png`, task logu
  `screenshots/14_airflow_task_log.png` (`extract`, `backfill__2026-11-07…`,
  logda 429/503 retry sətirləri görünür).
* `airflow dags test week4_2026201161 2026-11-03` əmri ilə bir gün UI-sız
  terminalda yoxlanılıb (backfill-dən əvvəl); bu, `ds`-in düzgün ötürüldüyünü
  və DuckDB-yə yazının işlədiyini sürətlə təsdiqlədi.

---

## 7. Maraqlı məsləhətlər — nə sınadım, nə öyrəndim

1. **`curl -i` ilə başlıqlara baxmaq** (`screenshots/01_api_curl.png`):
   öyrəndim ki, retry qərarı body-ni oxumadan **status və başlıqdan**
   başlayır — `429` cavabında `Retry-After: 2` başlığı gözləməni idarə edir,
   `503` isə yalnız statusdur.
2. **`mock_api_w4.py`-nin kodunu oxumaq** (30 sətir): gördüm ki, etibarsızlıq
   `FAIL` ehtimalı ilə iki yerə bölünür (`FAIL/3` → 429 + `Retry-After: 2`,
   qalanı → 503), data isə `random.Random(f"{SID}-{day}")` ilə günə
   deterministikdir; ona görə eyni günü təkrar çəkəndə nəticə eynidir və
   idempotentliyi müqayisə etmək mümkündür. Öz mock serverini yazmağın nə
   qədər sadə olduğunu da göstərir.
3. **`tenacity` dekoratoru ilə müqayisə** (`python src/tenacity_demo.py
   --trials 12`, `screenshots/08_tenacity.png`, `out/tenacity_demo.json`):
   12/12 çağırış uğurlu, 15 HTTP cəhdi, 3 təkrar cəhd (2 × 429, 1 × 503), ən
   uzun gözləmə 2.143 san. Öyrəndim ki, `tenacity` retry dövrünü və
   `stop_after_attempt`/`before_sleep` qarmaqlarını verir, amma statusu
   istisnaya çevirmək və `Retry-After`-a hörmət edən wait strategiyası
   (`WaitRetryAware`) yenə öz kodumuz olur — yəni kitabxana seçimi mahiyyəti
   dəyişmir, yalnız dövrün yazılışını qısaldır.
4. **`airflow dags test week4_2026201161 2026-11-03`**: öyrəndim ki, DAG-ı
   backfill/UI-sız, bir logical date üçün terminalda icra edib səhvi dərhal
   görmək olur; `ds` parametrinin task-lara necə ötürüldüyünü də burada
   yoxladım.

---

## 8. Testlər

`python -m pytest tests -q` → **10 passed** (`screenshots/09_tests.png`):
backoff hesablanması (`compute_wait`, cap, `Retry-After`), tarix/başlıq
parsing-i, 503+429 retry-dən sonra bütün səhifələrin oxunması, tam bölünən
günlərdə boş son səhifə, 404-ün təkrar edilməməsi (`fatal`), `max_tries`-dən
sonra `give_up`, silver tipləri + gold aqreqatları, DuckDB upsert-in
idempotentliyi, gold faylı olmadıqda `LoadError`.

---

## 9. Ekran görüntüləri

Bütün terminal görüntüləri `src/capture.py` ilə **real icra çıxışından**
hazırlanıb (`whoami`, `date`, ID banner-i ilə); hər addımın mətn nüsxəsi
`*.log` faylındadır, tam siyahı `out/screenshots_index.txt`-dədir.

| Fayl | Məzmun |
|---|---|
| `00_env.png` | mühit: `whoami`, tarix, Python, `pip list`, API status |
| `01_api_curl.png` | server banner-i, `curl -i` 200/429/503, `Retry-After: 2` |
| `02_api_pages.png` | 40 sorğuluq status paylanması + 5 səhifə (96 sətir) |
| `03_pipeline_cli.png` | CLI pipeline 2026-11-01: bronze/silver/gold + DuckDB |
| `04_idempotency.png` | iki run: `COUNT(*)` 4 → 4, append nəzarəti 4 → 8 |
| `05_retry_log.png` | `logs/pipeline.log`-dan retry sətirləri və ən uzun gözləmə |
| `06_gold_report.png` | 28 sətir gold hesabatı, ən çox aşan S74-3 / 2026-11-07 |
| `07_log_stats.png` | log statistikası (61 sorğu, 4 × 429, 7 × 503, 11 retry) |
| `08_tenacity.png` | tenacity müqayisəsi (12 trial, 3 retry) |
| `09_tests.png` | pytest: 10 passed |
| `10_git_log.png` | mərhələli commit tarixçəsi |
| `11_airflow_status.png` | WSL Airflow: 7 backfill run, 21 task, DuckDB yekunu |
| `12_airflow_graph.png` | Airflow UI: `week4_2026201161` qraf görünüşü |
| `13_airflow_runs.png` | Airflow UI: "7 Dag Runs", success |
| `13b_airflow_runs_all7.png` | Airflow UI: bütün 7 run (2026-11-01 … 11-07) |
| `14_airflow_task_log.png` | Airflow UI: `extract` task logu (2026-11-07) |

---

## 10. Mühit qeydləri

* Pipeline (CLI, testlər, hesabatlar): Windows, Python 3.12.10, `.venv`:
  `requests 2.34.2`, `duckdb 2.0.1`, `pandas 3.1.2`, `pyarrow 26.0.1`,
  `tenacity 9.2.1`, `pytest 9.2.0`.
* Airflow: WSL Ubuntu, Python 3.12.16, `apache-airflow 3.4.1` (standalone),
  eyni repo `dags/` qovluğuna baxır; DuckDB faylı `/mnt/c/...` üzərindədir.
  Docker bu maşında yoxdur, ona görə WSL seçilib.
* **`whoami` haqqında şəffaf qeyd:** terminal görüntülərindəki `whoami` sətri
  `capture.py`-nin həmin maşında həqiqətən icra etdiyi `whoami` əmrinin
  çıxışıdır — `enleul001\amin`. İş bu Windows maşınında (hesabı
  `enleul001\amin`) icra olunub; banner-dəki ad/ID tələbənin fərdi
  məlumatıdır (`config.py`). Heç bir çıxış və ya ekran görüntüsü əl ilə
  dəyişdirilməyib, uydurulmayıb.
* **Sirlər:** token, şifrə və API açarları repoya yazılmayıb; `.env` yoxdur;
  `data/` (bronze/silver/gold/`warehouse.duckdb`) `.gitignore`-dadır və
  generator/API ilə yenidən qurulur. Airflow admin şifrəsi yalnız WSL-dəki
  `AIRFLOW_HOME`-dadır.

---

## 11. Nəticə

Etibarsız API-dən (61 cəhddən 11-i 429/503 olub, hamısı backoff+jitter və
`Retry-After` ilə bərpa olunub) 7 günlük data tam çəkilib, bronze→silver→gold
qatlarından keçib DuckDB-yə idempotent yüklənib. `week4_2026201161` DAG-ı 7
backfill run-ı ilə uğurla tamamlanıb; ən çox PM2.5 aşması **S74-3, 2026-11-07 —
9 saat** (maks. 58.4), ümumi 130 saat.

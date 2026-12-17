# AI istifadəsi — Həftə 4

**Şəbnəm Şahbazova** · ID **2026201161** · qrup **656TR1**

## Harada istifadə olundu

| Harada | Nə üçün |
|---|---|
| `src/extract.py`, `src/transform.py`, `src/load.py` | retry/backoff/jitter, səhifələmə, Parquet sxemi, DuckDB upsert kodunun yazılması və baxılması |
| `dags/week4_2026201161.py` | Airflow 3 TaskFlow DAG-ının yazılması; `ds`, XCom, `end_date` və backfill davranışının ayıqlanması |
| `src/idempotency_demo.py`, `src/log_stats.py`, `src/gold_report.py`, `src/discover.py`, `src/tenacity_demo.py` | sübut və hesabat skriptlərinin hazırlanması |
| `tests/test_pipeline.py` | 10 testin yazılması (backoff, `Retry-After`, 404 `fatal`, `give_up`, səhifələmə, gold, upsert) |
| `src/capture.py`, `src/regen_screenshots.py` | ekran görüntülərinin real icra çıxışından hazırlanması |
| `REPORT.md`, `DECISIONS.md`, `README.md` | rəqəmlərin və qərarların səliqəli mətnə çevrilməsi, redaktə |

AI köməkçisi (opencode mühitində DeepSeek modeli) kodun yazılmasında, xətaların
ayıqlanmasında (məs. Airflow 3.4-də backfill-in yalnız unpause-dan sonra
işləməsi, `end_date` ehtiyacı) və sənədlərin redaktəsində istifadə olunub.

## Nə **etmədim**

* **Rəqəmlər AI-dan gəlmir.** Hesabatdakı hər ədəd real icra nəticəsidir:
  `logs/pipeline.log` (385 hadisə sətri), `out/log_stats.json`,
  `out/gold_summary.json`, `out/idempotency.json`, `out/tenacity_demo.json`.
  `python src/log_stats.py` və `python src/gold_report.py` log/DuckDB-dən
  deterministik hesablayır; pipeline yenidən işlədilsə, rəqəmlər də yenidən
  yaranır.
* **Ekran görüntüləri əl ilə düzəldilmədi.** `src/capture.py` əmrləri
  PowerShell-də həqiqətən icra edir, çıxışı tutur, `whoami`/`date`/ID
  banner-i əlavə edib Pillow ilə PNG-yə çevirir; mətn nüsxəsi `*.log`
  faylındadır. Airflow görüntüləri brauzerdə real UI-dən (`localhost:8080`,
  `week4_2026201161`) çəkilib.
* **Uydurma nəticə yoxdur.** Log və ya DB-də olmayan heç bir rəqəm hesabata
  yazılmayıb; `give_up/fatal` 0 olanda 0 kimi, 429/503 sayları log-dakı
  faktiki sətirlərdən götürülüb.
* **Sirlər repoda deyil.** Token, Airflow admin şifrəsi və `.env` repoya
  yazılmayıb; `data/` (bronze/silver/gold/`warehouse.duckdb`) `.gitignore`-dadır.

## `whoami` və maşın haqqında şəffaf qeyd

Terminal görüntülərindəki `whoami` sətri `capture.py`-nin bu maşında real
olaraq icra etdiyi əmrin çıxışıdır: `enleul001\amin`. İş bu Windows
maşınında (hesab `enleul001\amin`) aparılıb; banner-dəki ad/ID tələbənin
fərdi məlumatıdır (`config.py`: `Şəbnəm Şahbazova`, `2026201161`, `656TR1`).
Heç bir çıxış, log sətri və ya ekran görüntüsü əl ilə dəyişdirilməyib —
`whoami` nəticəsi də olduğu kimi (`enleul001\amin`) saxlanılıb.

## Təkrar yoxlama

```powershell
python src/mock_api_w4.py 2026201161        # ayrı terminalda: API (Quba, 4 sensor)
python src/pipeline.py 2026-11-01           # extract → transform → load (CLI)
python src/idempotency_demo.py              # eyni gün 2 dəfə → COUNT(*) dəyişmir
python src/discover.py 2026-11-03           # status paylanması + 5 səhifə
python src/log_stats.py                     # out/log_stats.json
python src/gold_report.py                   # out/gold_summary.json, CSV
python src/tenacity_demo.py --trials 12     # tenacity müqayisəsi
python -m pytest tests -q                   # 10 passed
python src/regen_screenshots.py --dry-run   # ekran görüntülərinin planı
```

Airflow (WSL Ubuntu, `AIRFLOW_HOME=/root/airflow-w4/airflow-home`):

```bash
airflow dags test week4_2026201161 2026-11-03     # bir günü terminalda yoxla
airflow backfill create --dag-id week4_2026201161 \
    --from-date 2026-11-01 --to-date 2026-11-07 --max-active-runs 1
airflow dags unpause week4_2026201161              # backfill-in icrası üçün
```

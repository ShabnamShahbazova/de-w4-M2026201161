# Qərar jurnalı — Həftə 4

**Şəbnəm Şahbazova** · ID **2026201161** · qrup **656TR1**

Hər qərar: nə seçdim → hansı alternativi rədd etdim → niyə (öz datamla,
`logs/pipeline.log` və fərdi API parametrləri əsasında).

---

## 1. Retry sayı və gecikmə: **`max_tries=5`, `base=1.0`, `factor=2.0`, `max_delay=30`, `jitter=U(0,1)`**

* **Seçim:** 429/5xx üçün ən çox **5 cəhd** (yəni 4 təkrar). Gözləmə
  `min(30, 1.0 × 2^(cəhd-1)) + jitter` san:
  1 → ~1–2, 2 → ~2–3, 3 → ~4–5, 4 → ~8–9 san. `429` cavabında isə əsas
  `max(eksponensial, Retry-After)` götürülür (bizim API-də `Retry-After: 2`).
  `max_delay=30` yuxarı sərhəddir, jitter `[0, 1]` san aralığındadır.
* **Rədd edilən alternativlər:**
  1. *Sabit 2 san gözləmə* — 429-da `Retry-After: 2`-yə bərabər olsa da,
     server bir neçə saniyəlik nasazlıqda (503 seriyası) tez-tez təkrar yaradır;
     eksponensial artım yükü tez azaldır.
  2. *Çox cəhd (məs. 10) və ya cəhd limiti olmadan* — ID-nin xəta ehtimalı
     `FAIL=0.16` (429 ≈ 5.33 %, 503 ≈ 10.67 %). Bir səhifənin 5 cəhddə
     alınmama ehtimalı təqribən `0.16^5 ≈ 0.0001`-dir (praktikada 61 cəhddə
     0 `give_up`), ona görə 5 kifayətdir; limitsiz dövr isə API tam
     sıradan çıxanda skripti əbədi gözlədərdi.
  3. *Jitter-siz backoff* — bütün klientlər eyni anda "2 san gözlə və təkrarla"
     desə, sinxron dalğa serveri yenidən vurur (thundering herd); `U(0,1)` +
     `Retry-After` minimumu bu dalğanı pozur.
  4. *Yalnız `tenacity`-nin default strategiyası* — `Retry-After` başlığını
     oxumur; müqayisə üçün `src/tenacity_demo.py`-də xüsusi `WaitRetryAware`
     yazmaq lazım gəldi (bax qərar 7).
* **Nəticə (log):** 61 sorğu, 4 × 429, 7 × 503, 11 retry, ən uzun gözləmə
  **4.706 san** (sətir 64: `backoff_s=4.000 jitter_s=0.706`), cəmi gözləmə
  23.271 san, `give_up/fatal` = 0/0.

## 2. Status koduna görə qərar: **yalnız 429/5xx təkrar, 4xx dərhal `fatal`**

* **Seçim:** `RETRYABLE = {429, 500, 502, 503, 504}`; `200` → davam;
  `400/401/403/404/422` kimi 4xx → **dərhal** `ExtractError` (`event=fatal`),
  heç bir gözləmə yoxdur.
* **Rədd edilən alternativ:** bütün qeyri-200 cavabları təkrar etmək.
* **Niyə:** 404 (yanlış yol) və ya 400 (yanlış parametr) təkrarlandıqda
  nəticə dəyişmir — 5 cəhd × gözləmə boşa gedər və xəta gizlədilər. 429 isə
  "çox sorğu" (müvəqqəti), 503 "xidmət əlçatan deyil" (müvəqqəti) deməkdir.
  Test `test_extract_fatal_404_not_retried` bunu yoxlayır: 404-də yalnız
  **1** sorğu gedir.

## 3. İdempotentlik üsulu: **DuckDB-də `PRIMARY KEY (sensor, day)` + `INSERT … ON CONFLICT DO UPDATE`**

* **Seçim:** `gold_sensor_daily` cədvəli, açar `(sensor, day)`, upsert
  `DO UPDATE SET … = excluded.*, loaded_at = now()`; yükləmə bir tranzaksiyada.
* **Rədd edilən alternativlər:**
  1. *Adi `INSERT INTO` (append)* — nəzarət təcrübəsində eyni gün 2 dəfə
     yazılanda 4 sətir → **8 sətir (+4 dublikat)** və `COUNT(*)` ikiqat
     artdı; hesabatlar şişərdi (`out/idempotency.json` → `append_control`).
  2. *`DELETE FROM … WHERE day = ?` + `INSERT`* — nəticə sətir sayına görə
     idempotent görünür, amma (a) silmə ilə yazma arasında cədvəl boş qalır
     (oxucular üçün qısa "deşik"), (b) `loaded_at` tarixçəsi itir, (c) eyni
     anda iki run bir-birinin sətirlərini silə bilər. Upsert isə mövcud
     sətri yerində yeniləyir və `loaded_at`-ın dəyişməsi yenilənmənin baş
     verdiyini sübut edir.
  3. *SQLite/PostgreSQL* — layihədə artıq DuckDB (Həftə 3) istifadə olunur,
     ayrıca server qaldırmaq lazım deyil; DuckDB eyni `ON CONFLICT`
     sintaksisini dəstəkləyir.
* **Sübut:** 1-ci run `inserted=4`, 2-ci run `inserted=0 updated=4`,
  `COUNT(*)` 4 → 4, `loaded_at` yeniləndi; Airflow 2026-11-01-i təkrar
  işlədəndə də `updated=4`, `total_rows_before=4 total_rows_after=4`
  (log sətirləri 110–112, 150).

## 4. Partisiyalama: **gün üzrə qovluqlar (`day=<gün>`) və atomik overwrite**

* **Seçim:**
  * bronze: `data/bronze/<gün>/page_<n>.json` — xam baytlar, `.tmp` →
    `os.replace`, köhnə artıq səhifələr (`page_*.json`) silinir;
  * silver: `data/silver/day=<gün>/readings.parquet` (bir gün = bir fayl);
  * gold: `data/gold/day=<gün>/sensor_daily.parquet`;
  * DuckDB: `gold_sensor_daily` (sütunda `day DATE`).
* **Rədd edilən alternativlər:**
  1. *Hər şey bir böyük faylda* (`bronze.json`, `silver.parquet`) — günü
     təkrar işə salmaq üçün bütün faylı yenidən yazmaq lazım gələrdi; xəta
     yarandıqda bütün tarixçə riskə düşərdi. Gün-üzrə partisiya ilə yalnız
     həmin gün atomik əvəzlənir, backfill paralel/ardıcıl təhlükəsizdir.
  2. *Yalnız `warehouse.duckdb`-də saxlamaq (bronze/silver olmadan)* — xam
     cavab itərdi; transform səhvi zamanı API-yə yenidən müraciət etmədən
     düzəliş etmək və log-la müqayisə mümkün olmazdı. Bronze-un xam baytları
     `len(raw)` ilə logda (`bytes=…`) yoxlanılır.
  3. *Səhifələri gün-üzrə qovluqda təmizləmədən saxlamaq* — əvvəlki run 6
     səhifə yazıb, indiki 5 yazsa, köhnə `page_6.json` silver-ə sızardı;
     ona görə `bronze_cleanup` artıq faylları silir.
* **Niyə bu format:** Parquet sütunlu və tiplidir (PyArrow sxemi:
  `timestamp[us]`, `float64`, `date32`), DuckDB/Pandas birbaşa oxuyur;
  gün-üzrə aqreqat faylı (4 sətir) tam günü təkrar oxumadan yoxlamağa imkan
  verir. Boş səhifə yazılmır (bizim ID-də 5 səhifədə 96 sətir, boş səhifə
  yoxdur).

## 5. Tipləmə və təmizləmə: **açıq PyArrow sxemi + ciddi `PM2.5 > 35.0`**

* **Seçim:** silver-də `ts` `datetime64[us]`, `temp_c`/`pm25` `float64`,
  `day` `date32`; null sətirlər, `(sensor, ts)` dublikatları, `temp_c`
  `[-60, 60]`, `pm25` `[0, 1000]` xaricində və başqa günə aid `ts` atılır.
  Gold-da `hours_pm25_gt_35 = sum(pm25 > 35.0)`, `avg_temp_c` 2 onluğa
  yuvarlaqlaşdırılır.
* **Rədd edilən alternativlər:** (a) *CSV/JSON* — tip itir, `ts` mətn
  qalır, DuckDB-də hər dəfə cast lazım olur; (b) *`>= 35`* — tapşırıq
  "PM2.5 > 35" deyir, 35.0 dəqiq olan oxunuş aşma sayılmamalıdır (bizdə
  sərhədə bərabər oxunuşların olub-olmadığı vacib deyil, amma şərt dəqiq
  olmalıdır); (c) *Pandas-ın avtomatik tip çıxarımı* — `ts` bəzən obyekt
  qalır, Parquet sxemi run-dan run-a dəyişə bilər.
* **Nəticə:** hər 10 extract run-da `silver_validate`: `rows_in=96 rows_out=96
  nulls_dropped=0 duplicates_dropped=0 invalid_dropped=0 sensors=4
  hours_min=24 hours_max=24`; 28 gold sətri, cəmi 130 saat > 35.

## 6. Orkestrasiya: **Airflow 3 TaskFlow DAG, `ds`, XCom yalnız yol, `end_date`**

* **Seçim:** `dags/week4_2026201161.py` — `@dag` + `@task`
  (`extract → transform → load`), `schedule="@daily"`,
  `start_date=2026-11-01`, `end_date=2026-11-08`, `catchup=False`,
  `max_active_runs=1`; hər task `ds` (logical date) ilə işləyir; XCom ilə
  yalnız fayl yolu (`str`) ötürülür; `default_args` ilə task səviyyəsində
  `retries=3, retry_delay=10s`; HTTP retry isə extract() içindədir.
* **Rədd edilən alternativlər:**
  1. *Cron/skript dövrü ilə backfill* — Airflow-un run/task tarixçəsi,
     retry-si, UI-si və `backfill create` idarəsi olmazdı; tapşırıq məhz
     DAG və 7 uğurlu run tələb edir.
  2. *`BashOperator` ilə `python src/pipeline.py {{ ds }}`* — işləyərdi, amma
     TaskFlow `@task` funksiyaları birbaşa Python funksiyalarını çağırır,
     XCom/tipi aydın olur və testləmək asandır (eyni `extract_day`,
     `transform_day`, `load_day` CLI ilə də işlədilir).
  3. *DataFrame-i XCom ilə ötürmək* — XCom metadata bazasında saxlanılır;
     96 sətir kiçik olsa da, vərdiş olaraq yalnız yol ötürmək (gold/bronze
     faylları artıq diskdədir) miqyaslanandır.
  4. *`end_date` qoymamaq* — cari tarix (2026-12-16) üçün DAG unpause
     ediləndə əlavə planlı run yaranırdı; `end_date=2026-11-08` yalnız
     tapşırıqdakı 7 günü (11-01 … 11-07) əhatə edir və backfill dəqiq 7 run
     verir.
* **Nəticə:** `airflow backfill create --from-date 2026-11-01 --to-date
  2026-11-07 --max-active-runs 1` → 7 backfill run, 21 task, hamısı
  `success`; `backfill.completed_at` təyin olunub.

## 7. Retry məntiqi: **öz şəffaf dövrümüz; `tenacity` yalnız müqayisə üçün**

* **Seçim:** retry dövrü `src/extract.py`-də açıq yazılıb (`for attempt in
  range(1, max_tries+1)`, `compute_wait`, `_no_sleep` test üçün
  monkeypatch olunur). `tenacity` `src/tenacity_demo.py`-də eyni endpoint
  üzərində `@retry` + `WaitRetryAware` ilə müqayisə edilir.
* **Rədd edilən alternativ:** bütün retry-i `tenacity`-yə vermək.
* **Niyə:** (1) hər cəhd, status, `Retry-After`, `backoff`, `jitter` və
  `sleep` logda ayrı-ayrı hadisə kimi yazılır — hesabat rəqəmləri birbaşa
  logdan çıxır; (2) 429-da `Retry-After`-ı eksponensial gözləmə ilə
  birləşdirmək üçün xüsusi wait funksiyası yenə lazımdır; (3) 4xx-in dərhal
  `fatal` olması və `invalid_json` halı sadə `if` ilə aydın görünür;
  (4) 10 test bu davranışı birbaşa yoxlayır. `tenacity` demo nəticəsi:
  12/12 uğurlu, 15 cəhd, 3 retry, ən uzun gözləmə 2.143 san
  (`out/tenacity_demo.json`).

## 8. Loglama: **struktur `event=… key=value` sətirləri + `log_stats.py`**

* **Seçim:** bir `w4` logger, həm `logs/pipeline.log` faylına (append,
  UTF-8), həm stdout-a; hər hadisə `event=... key=value` formatındadır
  (`run=cli|idem|airflow` etiketi ilə); `src/log_stats.py` bu logu parse edib
  `out/log_stats.json` yaradır.
* **Rədd edilən alternativ:** yalnız stdout-a çap etmək və rəqəmləri əl ilə
  hesablamaq.
* **Niyə:** tapşırıq "loglar sübutdur, hesabatdakı rəqəmlər bu logdan
  götürülür" deyir; struktur format rəqəmləri deterministik çıxarmağa və
  ekran görüntüsündə göstərməyə imkan verir (61 sorğu, 4 × 429, 7 × 503,
  11 retry, 4.706 san). `logs/pipeline.log` repoya əlavə olunur; `data/`
  isə `.gitignore`-dadır.

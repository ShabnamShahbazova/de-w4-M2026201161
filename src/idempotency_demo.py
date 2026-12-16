"""İdempotentlik sübutu: eyni günü iki dəfə işə sal, COUNT(*) dəyişməsin.

1. Günün mövcud sətirləri gold cədvəlindən silinir (təmiz başlanğıc).
2. `run_day(day)` 1-ci dəfə → 5 sensor sətri əlavə olunur (inserted=5).
3. `run_day(day)` 2-ci dəfə → yeni sətir yoxdur, 5 sətir yenilənir (updated=5),
   `loaded_at` dəyişir, amma `COUNT(*)` və gün üzrə sətir sayı eyni qalır.
4. Nəzarət: adi `INSERT INTO` (append) iki dəfə icra olunsa 5 yerinə 10 sətir olardı.

Nəticə `out/idempotency.json` faylına yazılır.
"""
from __future__ import annotations

import json
from typing import Any

import duckdb

from config import OUT, Settings, get_settings
from load import DDL, connect, ensure_schema
from logging_setup import setup_logging
from pipeline import run_day

DAY = "2026-11-01"


def _db_state(settings: Settings, day: str) -> dict[str, Any]:
    con = connect(settings)
    try:
        total = int(con.execute("SELECT COUNT(*) FROM gold_sensor_daily").fetchone()[0])
        day_rows = int(
            con.execute("SELECT COUNT(*) FROM gold_sensor_daily WHERE day = ?", [day]).fetchone()[0]
        )
        loaded_at = con.execute(
            "SELECT MAX(loaded_at) FROM gold_sensor_daily WHERE day = ?", [day]
        ).fetchone()[0]
        checksum = con.execute(
            "SELECT ROUND(SUM(avg_temp_c), 4), ROUND(SUM(max_pm25), 4), SUM(hours_pm25_gt_35) "
            "FROM gold_sensor_daily WHERE day = ?",
            [day],
        ).fetchone()
    finally:
        con.close()
    return {"total_rows": total, "day_rows": day_rows, "loaded_at": str(loaded_at), "checksum": checksum}


def main() -> int:
    settings = get_settings(run_tag="idem")
    log = setup_logging(settings)

    # 0) Günü təmizlə (əvvəlki run-lardan asılı olmasın)
    con = connect(settings)
    try:
        ensure_schema(con)
        before_delete = int(
            con.execute("SELECT COUNT(*) FROM gold_sensor_daily WHERE day = ?", [DAY]).fetchone()[0]
        )
        con.execute("DELETE FROM gold_sensor_daily WHERE day = ?", [DAY])
        total_after_reset = int(con.execute("SELECT COUNT(*) FROM gold_sensor_daily").fetchone()[0])
    finally:
        con.close()
    log.info(
        "event=idem_reset day=%s deleted_day_rows=%d total_rows_after_reset=%d run=idem",
        DAY, before_delete, total_after_reset,
    )

    # 1) Birinci run
    log.info("event=idem_marker phase=run1 day=%s run=idem", DAY)
    run1 = run_day(DAY, settings, log)
    state1 = _db_state(settings, DAY)

    # 2) İkinci run (eyni gün, eyni kod, heç bir silmə yoxdur)
    log.info("event=idem_marker phase=run2 day=%s run=idem", DAY)
    run2 = run_day(DAY, settings, log)
    state2 = _db_state(settings, DAY)

    # 3) Nəzarət: append (INSERT INTO) approach iki dəfə → dublikat
    con = duckdb.connect(str(settings.db_path))
    try:
        rows = con.execute(
            "SELECT sensor, day, avg_temp_c FROM gold_sensor_daily WHERE day = ? ORDER BY sensor",
            [DAY],
        ).fetchall()
        con.execute("CREATE TEMP TABLE append_control (sensor VARCHAR, day DATE, avg_temp_c DOUBLE)")
        for _ in range(2):
            con.executemany("INSERT INTO append_control VALUES (?, ?, ?)", rows)
        append_rows = int(con.execute("SELECT COUNT(*) FROM append_control").fetchone()[0])
    finally:
        con.close()

    unchanged = (state1["total_rows"] == state2["total_rows"]) and (state1["day_rows"] == state2["day_rows"])
    refreshed = state1["loaded_at"] != state2["loaded_at"]
    result = {
        "day": DAY,
        "run1": {**run1, "db_total_rows": state1["total_rows"], "db_day_rows": state1["day_rows"],
                 "db_loaded_at": state1["loaded_at"]},
        "run2": {**run2, "db_total_rows": state2["total_rows"], "db_day_rows": state2["day_rows"],
                 "db_loaded_at": state2["loaded_at"]},
        "count_unchanged": unchanged,
        "loaded_at_refreshed": refreshed,
        "append_control": {
            "rows_per_insert": len(rows),
            "inserts": 2,
            "rows_after_two_inserts": append_rows,
            "duplicates_created": append_rows - len(rows),
        },
    }
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "idempotency.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    log.info(
        "event=idem_result day=%s run1_total=%d run2_total=%d run1_day=%d run2_day=%d "
        "count_unchanged=%s loaded_at_refreshed=%s append_control_rows=%d run=idem",
        DAY, state1["total_rows"], state2["total_rows"], state1["day_rows"], state2["day_rows"],
        str(unchanged).lower(), str(refreshed).lower(), append_rows,
    )

    print("\n=== İDEMPOTENTLİK SÜBUTU (gold_sensor_daily) ===")
    print(f"Gün: {DAY}   açar: (sensor, day)   üsul: INSERT ... ON CONFLICT DO UPDATE")
    print(f"{'':<24}{'1-ci run':>14}{'2-ci run':>14}")
    print(f"{'inserted':<24}{run1['inserted']:>14}{run2['inserted']:>14}")
    print(f"{'updated':<24}{run1['updated']:>14}{run2['updated']:>14}")
    print(f"{'gün üzrə sətir (COUNT)':<24}{state1['day_rows']:>14}{state2['day_rows']:>14}")
    print(f"{'ümumi sətir (COUNT)':<24}{state1['total_rows']:>14}{state2['total_rows']:>14}")
    print(f"{'loaded_at':<24}{state1['loaded_at']:>32}")
    print(f"{'':<24}{state2['loaded_at']:>32}")
    print(f"{'checksum (avg,max,hours)':<24}{str(state1['checksum']):>20}")
    print(f"COUNT(*) dəyişmədi: {unchanged} | loaded_at yeniləndi: {refreshed}")
    print(
        f"Nəzarət (adi INSERT INTO, 2 dəfə): {len(rows)} sətir → {append_rows} sətir "
        f"(+{append_rows - len(rows)} dublikat)"
    )
    print(f"Yazıldı: out/idempotency.json")
    return 0 if unchanged else 2


if __name__ == "__main__":
    raise SystemExit(main())

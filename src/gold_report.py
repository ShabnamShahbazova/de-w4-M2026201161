"""Gold cədvəlinin hesabatı: DuckDB `gold_sensor_daily` → CSV + JSON xülasə.

Sual: "gold cədvəlində PM2.5 həddini (> 35) ən çox aşan sensor və gün hansıdır?"
Cavab: `hours_pm25_gt_35` ən böyük olan (sensor, day) sətri (bərabərlikdə max_pm25).
"""
from __future__ import annotations

import csv
import json
from typing import Any

from config import OUT, get_settings
from load import connect

THRESHOLD = 35.0


def main() -> int:
    settings = get_settings()
    con = connect(settings)
    try:
        rows = con.execute(
            """
            SELECT sensor, day, city, avg_temp_c, max_pm25, hours_pm25_gt_35, readings, loaded_at
            FROM gold_sensor_daily
            ORDER BY day, sensor
            """
        ).fetchall()
        columns = [d[0] for d in con.description]
    finally:
        con.close()

    if not rows:
        print("gold_sensor_daily boşdur — əvvəlcə pipeline-ı işə salın.")
        return 1

    OUT.mkdir(parents=True, exist_ok=True)
    csv_path = OUT / "gold_sensor_daily.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(columns)
        for r in rows:
            writer.writerow([str(v) for v in r])

    records: list[dict[str, Any]] = []
    for r in rows:
        rec = dict(zip(columns, r))
        rec["day"] = str(rec["day"])
        rec["loaded_at"] = str(rec["loaded_at"])
        records.append(rec)

    top = sorted(
        records,
        key=lambda x: (-x["hours_pm25_gt_35"], -x["max_pm25"], x["sensor"], x["day"]),
    )[0]

    sensors: dict[str, dict[str, Any]] = {}
    days: dict[str, dict[str, Any]] = {}
    for rec in records:
        s = sensors.setdefault(rec["sensor"], {
            "sensor": rec["sensor"], "city": rec["city"], "days": 0,
            "hours_pm25_gt_35": 0, "max_pm25": 0.0, "sum_avg_temp_c": 0.0,
        })
        s["days"] += 1
        s["hours_pm25_gt_35"] += int(rec["hours_pm25_gt_35"])
        s["max_pm25"] = max(s["max_pm25"], float(rec["max_pm25"]))
        s["sum_avg_temp_c"] += float(rec["avg_temp_c"])
        d = days.setdefault(rec["day"], {"day": rec["day"], "hours_pm25_gt_35": 0, "max_pm25": 0.0})
        d["hours_pm25_gt_35"] += int(rec["hours_pm25_gt_35"])
        d["max_pm25"] = max(d["max_pm25"], float(rec["max_pm25"]))

    per_sensor = sorted(
        [
            {**s, "avg_temp_c": round(s["sum_avg_temp_c"] / s["days"], 2)}
            for s in sensors.values()
        ],
        key=lambda x: (-x["hours_pm25_gt_35"], x["sensor"]),
    )
    per_day = sorted(days.values(), key=lambda x: x["day"])

    summary = {
        "threshold_pm25": THRESHOLD,
        "total_rows": len(records),
        "distinct_days": len(days),
        "distinct_sensors": len(sensors),
        "total_hours_pm25_gt_35": sum(int(r["hours_pm25_gt_35"]) for r in records),
        "top_sensor_day": top,
        "top_sensor_overall": per_sensor[0],
        "top_day": max(per_day, key=lambda x: (x["hours_pm25_gt_35"], x["max_pm25"])),
        "per_sensor": per_sensor,
        "per_day": per_day,
    }
    json_path = OUT / "gold_summary.json"
    json_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    print("=== GOLD: sensor × gün (orta temp, maks PM2.5, PM2.5 > 35 saat sayı) ===")
    print(f"{'gün':<12}{'sensor':<8}{'şəhər':<9}{'orta °C':>9}{'maks PM2.5':>12}{'saat >35':>10}{'oxunuş':>8}")
    for rec in records:
        print(
            f"{rec['day']:<12}{rec['sensor']:<8}{rec['city']:<9}{rec['avg_temp_c']:>9.2f}"
            f"{rec['max_pm25']:>12.1f}{rec['hours_pm25_gt_35']:>10}{rec['readings']:>8}"
        )
    print(f"\nSətir sayı: {summary['total_rows']} · gün: {summary['distinct_days']} · sensor: {summary['distinct_sensors']}")
    print(f"Cəmi PM2.5 > {THRESHOLD:.0f} saat: {summary['total_hours_pm25_gt_35']}")
    print(
        "Ən çox aşan sensor və gün: "
        f"{top['sensor']} ({top['city']}) — {top['day']}: "
        f"{top['hours_pm25_gt_35']} saat (maks PM2.5 = {top['max_pm25']:.1f})"
    )
    print("Sensorlar üzrə cəm (bütün günlər):")
    for s in per_sensor:
        print(
            f"  {s['sensor']:<8} {s['city']:<9} orta {s['avg_temp_c']:>6.2f} °C · "
            f"maks {s['max_pm25']:>5.1f} · saat >35: {s['hours_pm25_gt_35']}"
        )
    print(f"Yazıldı: {csv_path} , {json_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

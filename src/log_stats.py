"""Log statistikası: `logs/pipeline.log`-dan hesabat rəqəmlərini çıxarır.

Hesabatdakı bütün rəqəmlər bu skriptin `out/log_stats.json` nəticəsindən götürülür.
Log sətirləri `event=... key=value` formatındadır; skript onları sayır:

- cəmi HTTP cəhdləri (sorğular) = `event=response` + `event=error`;
- status kodları üzrə: 200, 429, 503, digər;
- təkrar cəhdlər = `event=retry`;
- ən uzun gözləmə = `event=retry` sətirlərindəki ən böyük `sleep_s`;
- run etiketinə görə (`run=cli|idem|airflow`) bölgü.
"""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from config import OUT, get_settings

KV_RE = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)=([^\s]+)")


def parse_log(path: Path) -> list[dict[str, Any]]:
    """Log faylını strukturlaşdırılmış event siyahısına çevirir."""
    events: list[dict[str, Any]] = []
    if not path.exists():
        raise FileNotFoundError(f"log faylı yoxdur: {path}")
    for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        marker = " event="
        if marker not in line:
            continue
        head, rest = line.split(marker, 1)
        fields = dict(KV_RE.findall("event=" + rest))
        parts = head.split()
        events.append({
            "line": lineno,
            "ts": f"{parts[0]} {parts[1]}" if len(parts) >= 2 else "",
            "level": parts[2] if len(parts) >= 3 else "",
            "logger": parts[3] if len(parts) >= 4 else "",
            "event": fields.pop("event", ""),
            "fields": fields,
        })
    return events


def _f(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _i(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def summarize(events: list[dict[str, Any]]) -> dict[str, Any]:
    totals: dict[str, Any] = {
        "log_lines_with_event": len(events),
        "total_requests": 0,
        "http_responses": 0,
        "network_errors": 0,
        "status_200": 0,
        "status_429": 0,
        "status_503": 0,
        "other_status": 0,
        "retries": 0,
        "retries_due_429": 0,
        "retries_due_503": 0,
        "retries_due_other": 0,
        "retry_after_values": [],
        "longest_wait_s": 0.0,
        "longest_wait": None,
        "pages_requested": 0,
        "pages_with_data": 0,
        "empty_pages": 0,
        "bronze_files_written": 0,
        "item_rows_returned": 0,
        "extract_runs": 0,
        "extract_done": 0,
        "give_ups": 0,
        "fatals": 0,
        "transform_runs": 0,
        "load_runs": 0,
        "run_done": 0,
        "total_http_sleep_s": 0.0,
    }
    by_run: dict[str, dict[str, Any]] = defaultdict(lambda: {
        "extract_runs": 0, "requests": 0, "status_200": 0, "status_429": 0,
        "status_503": 0, "retries": 0, "longest_wait_s": 0.0, "bronze_files": 0,
        "items": 0, "load_runs": 0, "run_done": 0,
    })
    events_counter: Counter[str] = Counter()
    retry_status_counter: Counter[str] = Counter()
    retry_after_seen: Counter[str] = Counter()

    for ev in events:
        kind = ev["event"]
        f = ev["fields"]
        run = f.get("run", "?")
        events_counter[kind] += 1
        bucket = by_run[run]

        if kind == "response":
            totals["http_responses"] += 1
            totals["total_requests"] += 1
            bucket["requests"] += 1
            status = f.get("status", "?")
            if status == "200":
                totals["status_200"] += 1
                totals["item_rows_returned"] += _i(f.get("items"))
                bucket["status_200"] += 1
            elif status == "429":
                totals["status_429"] += 1
                bucket["status_429"] += 1
            elif status == "503":
                totals["status_503"] += 1
                bucket["status_503"] += 1
            else:
                totals["other_status"] += 1
        elif kind == "error":
            totals["total_requests"] += 1
            totals["network_errors"] += 1
            bucket["requests"] += 1
        elif kind == "retry":
            totals["retries"] += 1
            bucket["retries"] += 1
            status = f.get("status", "none")
            retry_status_counter[status] += 1
            if status == "429":
                totals["retries_due_429"] += 1
            elif status == "503":
                totals["retries_due_503"] += 1
            else:
                totals["retries_due_other"] += 1
            if "retry_after" in f and f["retry_after"] != "none":
                retry_after_seen[f["retry_after"]] += 1
            sleep_s = _f(f.get("sleep_s"))
            totals["total_http_sleep_s"] += sleep_s
            if sleep_s > totals["longest_wait_s"]:
                totals["longest_wait_s"] = round(sleep_s, 3)
                totals["longest_wait"] = {
                    "line": ev["line"], "ts": ev["ts"], "day": f.get("day"),
                    "page": _i(f.get("page")), "attempt": _i(f.get("attempt")),
                    "status": status, "retry_after": f.get("retry_after"),
                    "backoff_s": f.get("backoff_s"), "jitter_s": f.get("jitter_s"),
                    "sleep_s": round(sleep_s, 3), "run": run,
                }
            if sleep_s > bucket["longest_wait_s"]:
                bucket["longest_wait_s"] = round(sleep_s, 3)
        elif kind == "page":
            totals["pages_requested"] += 1
        elif kind == "page_empty":
            totals["empty_pages"] += 1
        elif kind == "bronze_write":
            totals["bronze_files_written"] += 1
            totals["pages_with_data"] += 1
            bucket["bronze_files"] += 1
            bucket["items"] += _i(f.get("items"))
        elif kind == "extract_start":
            totals["extract_runs"] += 1
            bucket["extract_runs"] += 1
        elif kind == "extract_done":
            totals["extract_done"] += 1
        elif kind == "give_up":
            totals["give_ups"] += 1
        elif kind == "fatal":
            totals["fatals"] += 1
        elif kind == "transform_start":
            totals["transform_runs"] += 1
        elif kind == "load_start":
            totals["load_runs"] += 1
            bucket["load_runs"] += 1
        elif kind == "run_done":
            totals["run_done"] += 1
            bucket["run_done"] += 1

    totals["retry_after_values"] = dict(retry_after_seen)
    totals["retry_by_status"] = dict(retry_status_counter)
    totals["events"] = dict(sorted(events_counter.items()))
    totals["by_run"] = {k: dict(v) for k, v in sorted(by_run.items())}
    totals["total_http_sleep_s"] = round(totals["total_http_sleep_s"], 3)
    return totals


def main() -> int:
    settings = get_settings()
    events = parse_log(settings.log_file)
    stats = summarize(events)
    stats["log_file"] = str(settings.log_file)
    OUT.mkdir(parents=True, exist_ok=True)
    out_path = OUT / "log_stats.json"
    out_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")

    print("=== LOG STATİSTİKASI (logs/pipeline.log) ===")
    rows = [
        ("Cəmi HTTP sorğusu (cəhd)", stats["total_requests"]),
        ("  HTTP cavabı alındı", stats["http_responses"]),
        ("  şəbəkə xətası (timeout/connection)", stats["network_errors"]),
        ("Status 200", stats["status_200"]),
        ("Status 429", stats["status_429"]),
        ("Status 503", stats["status_503"]),
        ("Digər status", stats["other_status"]),
        ("Təkrar cəhdlər (retry)", stats["retries"]),
        ("  → 429 səbəbilə", stats["retries_due_429"]),
        ("  → 503 səbəbilə", stats["retries_due_503"]),
        ("Ən uzun gözləmə (san)", stats["longest_wait_s"]),
        ("Cəmi gözləmə (san)", stats["total_http_sleep_s"]),
        ("Səhifə sorğuları (generator)", stats["pages_requested"]),
        ("  məlumatlı səhifələr (bronze faylları)", stats["bronze_files_written"]),
        ("  boş son səhifələr", stats["empty_pages"]),
        ("Qaytarılan sətirlər (items)", stats["item_rows_returned"]),
        ("Extract run sayı", stats["extract_runs"]),
        ("Load run sayı", stats["load_runs"]),
        ("Tamamlanmış run (run_done)", stats["run_done"]),
        ("give_up / fatal", f"{stats['give_ups']} / {stats['fatals']}"),
    ]
    for k, v in rows:
        print(f"  {k:<42} {v}")
    print("\nRun etiketinə görə:")
    print(f"  {'run':<10}{'extract':>8}{'sorğu':>8}{'200':>6}{'429':>6}{'503':>6}{'retry':>7}{'bronze':>8}{'sətir':>8}")
    for run, b in stats["by_run"].items():
        print(
            f"  {run:<10}{b['extract_runs']:>8}{b['requests']:>8}{b['status_200']:>6}"
            f"{b['status_429']:>6}{b['status_503']:>6}{b['retries']:>7}{b['bronze_files']:>8}{b['items']:>8}"
        )
    lw = stats["longest_wait"]
    if lw:
        print(
            f"\nƏn uzun gözləmə detalı: sətir {lw['line']} · {lw['day']} səhifə {lw['page']} · "
            f"cəhd {lw['attempt']} · status {lw['status']} · retry_after={lw['retry_after']} · "
            f"backoff={lw['backoff_s']} · jitter={lw['jitter_s']} · sleep={lw['sleep_s']} san"
        )
    print(f"\nYazıldı: {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

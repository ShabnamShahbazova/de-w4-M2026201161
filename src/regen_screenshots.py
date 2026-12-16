"""Ekran görüntülərini **mövcud `.log` fayllarındakı əmrlərlə** yenidən yaradır.

Nə üçün lazımdır
----------------
`screenshots/*.log` fayllarında hər əmr `PS> <əmr>` sətri kimi saxlanılır.
Bu skript həmin əmrləri oxuyur və `capture.py`-ni **eyni adla** yenidən işlədir.
Beləliklə banner-dəki `whoami`, `date`, `pip list`, `python --version` kimi
sətirlər **cari maşının real nəticələri** ilə yenilənir — mətn əl ilə
dəyişdirilmir, çünki `.png` faylındakı piksel də həmin mətndir: log-u düzəldib
şəkli düzəltməmək ziddiyyət yaradar və `AI_USAGE.md`-də verilən "real icra
çıxışı" vədi pozulardı.

Yəni başqa kompüterdə (məsələn `desktop\\sebnem` hesabında) işlədəndə bütün
görüntülər həmin maşının öz `whoami` nəticəsi ilə **həqiqi** şəkildə yaranır.

İstifadə
--------
    python src/regen_screenshots.py --dry-run      # yalnız planı göstər
    python src/regen_screenshots.py                # hamısını yenidən çək
    python src/regen_screenshots.py 02_queries 04_index   # yalnız seçilmişlər

Qeyd: əmrlər real olaraq icra olunur, ona görə mock API serveri (`python
src/mock_api_w4.py 2026201161`) və pipeline-ın yaratdığı `data/` hazır olmalıdır.
Mutasiya edən addımlar (pipeline run, idempotency demo) `logs/pipeline.log`-u
dəyişir — yenidən çəkdikdən sonra `python src/log_stats.py` və `python
src/gold_report.py` işlədilib `REPORT.md` rəqəmləri yenilənməlidir.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from config import ROOT, SHOTS


def commands_from_log(log: Path) -> list[str]:
    """`.log` faylındakı `PS> ...` sətirlərini sıra ilə qaytarır."""
    cmds: list[str] = []
    for line in log.read_text(encoding="utf-8").splitlines():
        if line.startswith("PS> "):
            cmds.append(line[4:].strip())
    return cmds


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("names", nargs="*", help="yalnız bu addımlar (default: hamısı)")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    logs = sorted(SHOTS.glob("*.log"))
    if not logs:
        print(f"log tapılmadı: {SHOTS}")
        return 1

    chosen = []
    for log in logs:
        if args.names and log.stem not in args.names:
            continue
        cmds = commands_from_log(log)
        if not cmds:
            print(f"[keç] {log.name}: `PS>` əmri yoxdur")
            continue
        chosen.append((log.stem, cmds))

    if not chosen:
        print("uyğun addım tapılmadı")
        return 1

    print(f"{len(chosen)} addım, {sum(len(c) for _, c in chosen)} əmr")
    for name, cmds in chosen:
        print(f"\n=== {name} ===")
        for c in cmds:
            print(f"  PS> {c}")
        if args.dry_run:
            continue
        cmd = [sys.executable, str(ROOT / "src" / "capture.py"), "--name", name]
        for c in cmds:
            cmd += ["--cmd", c]
        res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True,
                             encoding="utf-8", errors="replace")
        tail = (res.stdout or "").strip().splitlines()[-2:]
        print("  " + (" | ".join(tail) if tail else f"çıxış kodu {res.returncode}"))

    if args.dry_run:
        print("\n(dry-run — heç nə icra olunmadı)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

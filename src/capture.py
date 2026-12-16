"""Ekran görüntüsü köməkçisi (Həftə 4).

Verilmiş əmrləri **real olaraq** icra edir, çıxışını tutur, başına
`whoami` / `date` / tələbə ID-si banner-i əlavə edir və nəticəni həm
`.log` mətn, həm də `.png` şəkil kimi `screenshots/` qovluğuna yazır.

Şəkil Pillow ilə real çıxışdan render olunur — məzmun uydurulmur,
yalnız terminal görünüşü verilir.

İstifadə:
    python src/capture.py --name 01_env \
        --cmd "python --version" --cmd "pip list" --cmd "whoami" --cmd "date"
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
import sys
from pathlib import Path

from config import OUT, ROOT, SHOTS, STUDENT_GROUP, STUDENT_NAME, sid_str

FONT = r"C:\Windows\Fonts\consola.ttf"
FONT_BOLD = r"C:\Windows\Fonts\consolab.ttf"


def _activate_script() -> Path | None:
    """Layihənin `.venv`-ini tapır (bir səviyyə yuxarıda ola bilər)."""
    for cand in (ROOT / ".venv", ROOT.parent / ".venv"):
        ps1 = cand / "Scripts" / "Activate.ps1"
        if ps1.exists():
            return ps1
    return None


ACTIVATE = _activate_script()


def run(cmd: str) -> tuple[str, int]:
    """Əmri PowerShell-də (venv aktiv) icra edir və (çıxış, çıxış kodu) qaytarır."""
    full = f'$env:PYTHONUTF8="1"; {cmd}'
    if ACTIVATE is not None:
        full = f'. "{ACTIVATE}"; {full}'
    proc = subprocess.run(
        ["powershell", "-NoProfile", "-Command", full],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
    )
    out = (proc.stdout or "") + (proc.stderr or "")
    return out.rstrip(), proc.returncode


def banner(name: str) -> list[str]:
    who, _ = run("whoami")
    when, _ = run("Get-Date -Format 'yyyy-MM-dd HH:mm:ss zzz'")
    return [
        f"=== Həftə tapşırığı — addım: {name} ===",
        f"student : {STUDENT_NAME}  |  ID: {sid_str()}  |  qrup: {STUDENT_GROUP}",
        f"whoami  : {who.strip()}",
        f"date    : {when.strip()}",
        f"os      : {os.name}  python: {sys.version.split()[0]}",
        "-" * 78,
    ]


def render(lines: list[str], png: Path) -> None:
    from PIL import Image, ImageDraw, ImageFont

    font = ImageFont.truetype(FONT, 15)
    font_b = ImageFont.truetype(FONT_BOLD, 15)
    pad, lh = 18, 21
    width = max(900, int(max(len(s) for s in lines) * 8.6) + pad * 2)
    height = pad * 2 + lh * len(lines)
    img = Image.new("RGB", (width, height), (16, 18, 24))
    d = ImageDraw.Draw(img)
    for i, line in enumerate(lines):
        color = (120, 220, 160) if line.startswith(("student", "whoami", "date")) else \
                (200, 200, 210)
        if line.startswith("==="):
            color = (240, 200, 90)
        if line.startswith(("$ ", "PS>", "> ")):
            color = (130, 190, 255)
        d.text((pad, pad + i * lh), line, font=font_b if line.startswith("===") else font,
               fill=color)
    png.parent.mkdir(parents=True, exist_ok=True)
    img.save(png)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--cmd", action="append", default=[])
    ap.add_argument("--note", default="")
    args = ap.parse_args()

    lines = banner(args.name)
    if args.note:
        lines.append(f"# {args.note}")
    for cmd in args.cmd:
        lines.append(f"PS> {cmd}")
        out, code = run(cmd)
        lines.extend(out.splitlines()[:60] if out else ["(çıxış yoxdur)"])
        if code:
            lines.append(f"[exit code {code}]")
        lines.append("")

    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    log = SHOTS / f"{args.name}.log"
    png = SHOTS / f"{args.name}.png"
    text = "\n".join(lines)
    log.write_text(text, encoding="utf-8")
    render(lines, png)
    (OUT / "screenshots_index.txt").open("a", encoding="utf-8").write(
        f"{stamp}  {args.name}  -> {png.name}\n")

    print(text)
    print(f"\n[yazıldı] {log}\n[yazıldı] {png}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

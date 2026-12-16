"""Strukturlu logging: həm `logs/pipeline.log` faylına, həm stdout-a yazır.

Format (kitabçadakı kimi): `%(asctime)s %(levelname)s %(name)s %(message)s`.
Mesajların içi `event=... key=value ...` strukturundadır ki, `src/log_stats.py`
hesabat rəqəmlərini məhz bu logdan deterministik şəkildə çıxara bilsin.
"""
from __future__ import annotations

import logging
import sys

from config import Settings

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"
LOGGER_NAME = "w4"


def setup_logging(settings: Settings) -> logging.Logger:
    """`w4` logger-ini fayl + stdout handler-ləri ilə qaytarır (təkrar çağırışa davamlı)."""
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        try:
            handler.close()
        except Exception:  # pragma: no cover - bağlanma xətası axını dayandırmasın
            pass

    settings.log_file.parent.mkdir(parents=True, exist_ok=True)
    fh = logging.FileHandler(settings.log_file, mode="a", encoding="utf-8")
    fh.setFormatter(logging.Formatter(LOG_FORMAT))
    logger.addHandler(fh)

    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(logging.Formatter(LOG_FORMAT))
    logger.addHandler(sh)
    return logger

"""Müqayisə: öz retry dövrümüz vs `tenacity` dekoratoru (eyni mock API üzərində).

Məqsəd (Həftə 4 məsləhəti): öz retry kodunuzu yazdıqdan sonra eynisini tenacity ilə
yazıb müqayisə etmək. Bu skript `tenacity`-nin `@retry` dekoratoru ilə 429/503
cavablarında eksponensial backoff + jitter və `Retry-After`-a hörməti göstərir
(xüsusi `WaitRetryAware` wait strategiyası ilə) və nəticəni `out/tenacity_demo.json`
faylına yazır.

İstifadə (mock API localhost:8000-də işləməlidir):
    python src/tenacity_demo.py [--trials 12] [--day 2026-11-04]
"""
from __future__ import annotations

import argparse
import json
import random
import time
from typing import Any

import requests
from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
)

from config import OUT, get_settings
from extract import RETRYABLE, make_session, parse_retry_after

DAY = "2026-11-04"


class RetryableHTTP(Exception):
    """Tenacity-nin təkrar edəcəyi status (429/5xx)."""

    def __init__(self, status: int, retry_after: float | None = None) -> None:
        self.status = status
        self.retry_after = retry_after
        super().__init__(f"HTTP {status}")


class WaitRetryAware:
    """Tenacity üçün wait strategiyası: eksponensial + jitter, 429-da Retry-After-a hörmət."""

    def __init__(self, base: float, factor: float, max_delay: float, jitter: float) -> None:
        self.base, self.factor, self.max_delay, self.jitter = base, factor, max_delay, jitter

    def __call__(self, retry_state: RetryCallState) -> float:
        attempt = retry_state.attempt_number
        exp = min(self.max_delay, self.base * self.factor ** (attempt - 1))
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        base = exp
        if (
            isinstance(exc, RetryableHTTP)
            and exc.status == 429
            and exc.retry_after is not None
        ):
            base = max(exp, exc.retry_after)
        return base + random.uniform(0.0, self.jitter)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=12)
    ap.add_argument("--day", default=DAY)
    args = ap.parse_args(argv)

    settings = get_settings()
    session = make_session()
    retry_events: list[dict[str, Any]] = []

    def before_sleep(retry_state: RetryCallState) -> None:
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        sleep_s = retry_state.next_action.sleep if retry_state.next_action else 0.0
        retry_events.append({
            "attempt": retry_state.attempt_number,
            "status": getattr(exc, "status", None),
            "error": None if getattr(exc, "status", None) else type(exc).__name__,
            "retry_after": getattr(exc, "retry_after", None),
            "sleep_s": round(float(sleep_s), 3),
        })
        print(
            f"  [tenacity] cəhd {retry_state.attempt_number} uğursuz "
            f"(status={getattr(exc, 'status', None) or type(exc).__name__}, "
            f"retry_after={getattr(exc, 'retry_after', None)}) → "
            f"{sleep_s:.3f} san gözləyir"
        )

    @retry(
        retry=retry_if_exception_type((RetryableHTTP, requests.Timeout, requests.ConnectionError)),
        stop=stop_after_attempt(settings.max_tries),
        wait=WaitRetryAware(settings.base_delay, settings.factor, settings.max_delay, settings.jitter),
        before_sleep=before_sleep,
        reraise=True,
    )
    def fetch_page_tenacity(day: str, page: int = 1) -> dict[str, Any]:
        resp = session.get(
            settings.api_url,
            params={"date": day, "page": page, "per_page": settings.per_page},
            timeout=settings.timeout,
        )
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code in RETRYABLE:
            raise RetryableHTTP(resp.status_code, parse_retry_after(resp.headers.get("Retry-After")))
        raise RuntimeError(f"HTTP {resp.status_code}: bərpa olunmayan cavab")

    print("=== TENACITY İLƏ EYNİ ENDPOINT: 429/503 retry + backoff + jitter ===")
    print(f"API: {settings.api_url}  gün={args.day}  trials={args.trials}  "
          f"max_tries={settings.max_tries}  base={settings.base_delay}  factor={settings.factor}  jitter={settings.jitter}")
    ok = 0
    failed_calls = 0
    t0 = time.perf_counter()
    for i in range(1, args.trials + 1):
        try:
            data = fetch_page_tenacity(args.day, 1)
            ok += 1
        except Exception as exc:  # pragma: no cover - nadir
            failed_calls += 1
            print(f"  trial {i}: uğursuz ({exc})")
    elapsed = time.perf_counter() - t0

    total_attempts = args.trials + len(retry_events)
    by_status: dict[str, int] = {}
    for ev in retry_events:
        key = str(ev["status"] or ev["error"])
        by_status[key] = by_status.get(key, 0) + 1
    longest = max((ev["sleep_s"] for ev in retry_events), default=0.0)
    summary = {
        "day": args.day,
        "trials": args.trials,
        "successful_trials": ok,
        "failed_trials": failed_calls,
        "total_attempts": total_attempts,
        "retries": len(retry_events),
        "retries_by_status": by_status,
        "longest_wait_s": longest,
        "elapsed_s": round(elapsed, 2),
        "retry_events": retry_events,
        "library": "tenacity",
    }
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "tenacity_demo.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print("=== NƏTİCƏ ===")
    print(f"Uğurlu çağırış: {ok}/{args.trials} · uğursuz: {failed_calls}")
    print(f"Cəmi HTTP cəhdi: {total_attempts} · təkrar cəhd: {len(retry_events)} · statuslar: {by_status}")
    print(f"Ən uzun gözləmə: {longest:.3f} san · ümumi vaxt: {elapsed:.2f} san")
    print("Yazıldı: out/tenacity_demo.json")
    return 0 if ok == args.trials else 1


if __name__ == "__main__":
    raise SystemExit(main())

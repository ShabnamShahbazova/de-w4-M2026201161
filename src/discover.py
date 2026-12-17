"""API kəşfi: status kodları, Retry-After başlığı və günün səhifə sayı.

Serveri işə saldıqdan sonra:
    python src/discover.py [tarix]

- 40 qısa sorğu ilə status kodlarının (200/429/503) paylanmasını və `Retry-After`
  başlığının dəyərini göstərir;
- günün bütün səhifələrini gəzir (`per_page=20`) və hər səhifədə neçə sətir
  olduğunu çap edir; 429/503 olanda yenidən sorğu göndərir.
Bu skript pipeline loguna yazmır (`logs/pipeline.log` yalnız pipeline-ın özüdür).
"""
from __future__ import annotations

import sys
import time
from collections import Counter

from config import get_settings
from extract import make_session

DAY = sys.argv[1] if len(sys.argv) > 1 else "2026-11-03"
SAMPLES = 40


def main() -> int:
    settings = get_settings(run_tag="discover")
    session = make_session()
    url = settings.api_url
    codes: Counter[int] = Counter()
    retry_after: Counter[str] = Counter()

    for _ in range(SAMPLES):
        r = session.get(
            url, params={"date": DAY, "page": 1, "per_page": settings.per_page},
            timeout=settings.timeout,
        )
        codes[r.status_code] += 1
        ra = r.headers.get("Retry-After")
        if ra is not None:
            retry_after[ra] += 1

    print(f"=== API KƏŞFİ: {url} ===")
    print(f"date={DAY}  per_page={settings.per_page}  |  {SAMPLES} sorğu (page=1)")
    print("Status kodları:", ", ".join(f"{k}: {v}" for k, v in sorted(codes.items())))
    if retry_after:
        print("Retry-After başlığı:", ", ".join(f"{k} san × {v}" for k, v in sorted(retry_after.items())))
    print("Səhifələr:")
    page = 1
    total = 0
    while page <= 50:
        data = None
        for attempt in range(1, 25):
            r = session.get(
                url, params={"date": DAY, "page": page, "per_page": settings.per_page},
                timeout=settings.timeout,
            )
            if r.status_code == 200:
                data = r.json()
                break
            if r.status_code == 429:
                time.sleep(float(r.headers.get("Retry-After", "1")))
            elif r.status_code in (500, 502, 503, 504):
                time.sleep(0.1)
            else:
                raise RuntimeError(f"HTTP {r.status_code}: bərpa olunmayan cavab")
        if data is None:
            raise RuntimeError(f"page={page} alınmadı")
        items = data.get("items") or []
        tail = f"  ilk={items[0]['ts']}  son={items[-1]['ts']}" if items else "  (boş → son səhifə)"
        print(f"  page={page}: items={len(items)}{tail}")
        total += len(items)
        if len(items) < settings.per_page:
            break
        page += 1
    print(f"Nəticə: 1 gün = {total} sətir; per_page={settings.per_page} ilə {page} səhifə "
          f"(son səhifədə {len(items)} sətir) · şəhər={data.get('city')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

# mock_api_w4.py — Həftə 4 fərdi “etibarsız” API (localhost:8000)
import json, random, sys, datetime as dt
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs
SID = int(sys.argv[1]); rnd = random.Random(SID)
CITY = rnd.choice(["Bakı", "Gəncə", "Şəki", "Lənkəran", "Quba", "Naxçıvan", "Şamaxı", "Qəbələ"])
SENSORS = [f"S{SID % 97:02d}-{i}" for i in range(1, 4 + SID % 4)]
FAIL = 0.15 + (SID % 10) / 100
def readings(day):
    r = random.Random(f"{SID}-{day}")
    return [{"sensor": s, "city": CITY, "ts": f"{day}T{h:02d}:00:00", "temp_c": round(r.gauss(12, 6), 1),
             "pm25": max(0, round(r.gauss(25, 12), 1))} for s in SENSORS for h in range(24)]
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        u = urlparse(self.path); q = parse_qs(u.query)
        if u.path != "/v1/readings":
            return self.send_error(404)
        x = random.random()
        if x < FAIL / 3:
            self.send_response(429); self.send_header("Retry-After", "2"); self.end_headers(); return
        if x < FAIL:
            return self.send_error(503)
        day = q.get("date", [dt.date.today().isoformat()])[0]
        page, size = int(q.get("page", [1])[0]), int(q.get("per_page", [20])[0])
        data = readings(day)[(page - 1) * size: page * size]
        body = json.dumps({"city": CITY, "page": page, "items": data}, ensure_ascii=False).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json"); self.end_headers()
        self.wfile.write(body)
    def log_message(self, *a): pass
print(f"API hazırdır: http://localhost:8000/v1/readings  şəhər={CITY}  sensor sayı={len(SENSORS)}")
HTTPServer(("0.0.0.0", 8000), H).serve_forever()
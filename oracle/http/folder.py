#!/usr/bin/env python3
"""Обрыв запроса, Expect и медленная сеть (1.29, 8.9, 1.21) путём LOAD/ → движок → сводка: EDGE=/w/edge python3 oracle/http/folder.py ./loadgen"""
import http.server, threading, time
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import *
expected, lock = [], threading.Lock()
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def handle_expect_100(self):
        time.sleep(.2); return super().handle_expect_100()
    def answer(self, body=b"ok"):
        try: self.send_response(200); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
        except OSError: pass
    def do_GET(self):
        if self.path == "/slow": time.sleep(1.5)
        self.answer(b"x" * 200_000 if self.path == "/page" else b"ok")
    def do_POST(self):
        with lock: expected.append((self.headers.get("Expect"), len(self.rfile.read(int(self.headers["Content-Length"])))))
        self.answer()
class S(http.server.ThreadingHTTPServer): request_queue_size = 256; daemon_threads = True
server = S(("127.0.0.1", 0), H); threading.Thread(target=server.serve_forever, daemon=True).start(); HOME = f"http://127.0.0.1:{server.server_port}"
def row(s, name): return next(o for o in s["operations"] if o["operation"] == name)
def near(what, got, want, slack): same(what, abs(got - want) <= slack or got, True)
for t in (1, 4):
    s, _ = run(folder([step("slow", load={"abort": {"after": "300ms", "share": "50%"}}), step("next")]), HOME, t, "--rps", "50", "--duration", "4s")
    a = row(s, "slow"); same(f"обрыв, потоков {t}", (a["requests"], s["failed_rate"], row(s, "next")["requests"]), (200, 0, 200)); near(f"доля обрывов, потоков {t}", a["aborted"], 100, 35)
    expected.clear(); s, _ = run(folder([step("up", method="post", load={"expectContinue": {"after": "1s"}}, requestBody={"contentType": "text/plain", "payload": "hello"})]), HOME, t, "--rps", "20", "--duration", "2s")
    same(f"Expect, потоков {t}", (s["requests"], s["failed_rate"], set(expected)), (40, 0, {("100-continue", 5)})); near(f"ожидание согласия, потоков {t}", s["timing_ms"]["send"]["med"], 200, 60)
    s, _ = run(folder([step("page", load={"network": [{"profile": "3g", "weight": 1}, {"down": "16Mbps", "up": "1Mbps", "rtt": "50ms", "weight": 1}]})]), HOME, t, "--rps", "20", "--duration", "4s")
    a = row(s, "page")["network"]; same(f"сеть, потоков {t}", (s["requests"], s["failed_rate"], sorted(a["profiles"]), sum(a["profiles"].values())), (80, 0, ["16Mbps/1Mbps/50ms", "3g"], 80))
    near(f"доли сетей, потоков {t}", a["profiles"]["3g"], 40, 18); near(f"передача 200 КБ по 3g, потоков {t}", s["latency_ms"]["p95"], 1000, 150)
def says(what, load, word, code=0, method="get", **x):
    got, text = check(folder([step("a", method=method, load=load, **x)])); same(f"check: {what} {text[-600:] if (got == 0) != (code == 0) or word not in text else ''}", ((got == 0) == (code == 0), word in text), (True, True))
says("медленная сеть предупреждает", {"network": "3g"}, "network.delay_ms")
says("обрыв всех с критерием предупреждает", {"abort": {"after": "300ms"}}, "is broken off")
says("незнакомая сеть", {"network": "5g"}, "network", 1)
says("скорость вне пределов", {"network": {"down": "1kbps", "up": "1Mbps", "rtt": "1ms"}}, "8kbps", 1)
says("пять сетей", {"network": [{"profile": "3g", "weight": 1}] * 5}, "network", 1)
says("Expect без тела", {"expectContinue": {"after": "1s"}}, "expectContinue", 1)
done()

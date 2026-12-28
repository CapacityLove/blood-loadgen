#!/usr/bin/env python3
"""Возможности расписания путём LOAD/ → движок → сводка: EDGE=/w/edge python3 oracle/load/folder.py ./loadgen [случай…]"""
import http.server, json, os, sys, tempfile, threading, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import *
hits, lock = [], threading.Lock()
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def do_GET(self):
        with lock: hits.append((time.monotonic(), self.path.partition("?")[0], self.headers["Host"]))
        self.send_response(200); self.send_header("Content-Length", "2"); self.end_headers(); self.wfile.write(b"ok")
    do_POST = do_GET
class S(http.server.ThreadingHTTPServer): request_queue_size = 1024
def serve(): s = S(("127.0.0.1", 0), H); threading.Thread(target=s.serve_forever, daemon=True).start(); return f"http://127.0.0.1:{s.server_port}"
HOME = serve(); CASES = {}
def case(f): CASES[f.__name__] = f; return f
def of(path): return sorted(at for at, p, _ in hits if p == path)

@case
def gather():
    """2.15: закрытая модель, пользователи ждут друг друга; проба никого не ждёт; отказ `check`."""
    def shop(users, timeout="20s"): return folder([step("ready"), {"stepId": "sale", "x-capacitylab-load": {"gather": {"users": users, "timeout": timeout}}}, step("hit")], block={"model": {"kind": "closed", "users": 40, "think": "500ms", "maxRate": 1000}})
    for t in (1, 4):
        for users in (20, "all"):
            hits.clear(); s, text = run(shop(users), HOME, t, "--users", "40", "--duration", "4s"); g = s["gathers"][0]
            same(f"точка сбора {users}, потоков {t}", (g["workflow"], g["step"], g["full"] >= 5, g["size_max"], s["failed_rate"], "full batches" in text), ("buy", "sale", True, 20 if users == 20 else 40, 0, True))
            same("размах партии меньше 20 мс", g["spread_ms"] < 20, True)
    hits.clear(); at = time.monotonic(); p = cli("run", shop(20), "--target", HOME, "--smoke"); same("проба не ждёт", (p.returncode, len(of("/hit")), time.monotonic() - at < 15), (0, 1, True))
    big = folder([{"stepId": "sale", "x-capacitylab-load": {"gather": {"users": 600, "timeout": "20s"}}}, step("hit")], block={"model": {"kind": "closed", "users": 500, "think": "500ms", "maxRate": 1000}, "runs": {"peak": {"users": 500, "maxRate": 1000, "duration": "10s"}}})
    code, text = check(big, "--profile", "peak"); print(text[-300:] if code == 0 else ""); same("600 из 500", (code != 0, "waits for 600" in text), (True, True))

def requests_folder(runs, tail=()):
    """Сценарии из 4 и 6 запросов поровну."""
    flows = [{"workflowId": w, "steps": [step(f"{w}{i}") for i in range(n)] + list(tail if w == "buy" else ())} for w, n in (("browse", 4), ("buy", 6))]
    return folder([], workflows=flows, block={"runs": runs})
@case
def requests():
    """2.24: 500 запросов/с двух сценариев — 100 итераций/с; прогноз `check --json`; отказ, когда среднего не вывести."""
    d = requests_folder({"peak": {"requestsPerSecond": 500, "duration": "10s"}, "stairs": {"stages": ["=250:4s", "=500:4s"], "unit": "requests"}})
    for t in (1, 4):
        hits.clear(); s, text = run(d, HOME, t, "--profile", "peak"); r = s["request_rate"]
        same(f"500 запросов/с, потоков {t}", (abs(len(hits) - 5000) <= 50, s["planned"], r["target"], abs(r["actual"] - 500) <= 5, r["retries"], "500 requests/s asked" in text), (True, 1000, 500, True, 0, True))
    s, _ = run(d, HOME, 1, "--profile", "stairs"); same("ступени в запросах", (s["planned"], s["request_rate"]["target"], [x["target_rps"] for x in s["stages"]]), (600, 375, [50, 100]))
    s, _ = run(d, HOME, 1, "--requests-per-second", "100", "--duration", "3s"); same("флагом", s["planned"], 60)
    p = cli("check", d, "--profile", "peak", "--engine", "blood", "--json", public=True); f = json.loads(p.stdout.splitlines()[-1])["data"]["forecast"]
    same("прогноз", {k: f[k] for k in ("peak_iterations_per_s", "avg_iterations_per_s", "peak_requests_per_s", "iterations", "requests", "duration_s", "bytes_in", "machines")}, {"peak_iterations_per_s": 100, "avg_iterations_per_s": 100, "peak_requests_per_s": 500, "iterations": 1000, "requests": 5000, "duration_s": 10, "bytes_in": None, "machines": 1})
    print(check(d, "--profile", "peak")[1][:900])
    loop = [{"stepId": "wait", "x-capacitylab-load": {"until": "$steps.poll.outputs.code == 200", "maxTimes": 3, "steps": [step("poll", outputs={"code": "$statusCode"})]}}]
    code, text = check(requests_folder({"peak": {"requestsPerSecond": 500, "duration": "10s"}}, loop)); same("цикл без requestsPerIteration", (code != 0, "wait (while)" in text and "requestsPerIteration: {buy" in text), (True, True)); print(text[-500:])
    code, text = check(requests_folder({"peak": {"requestsPerSecond": 500, "duration": "10s", "requestsPerIteration": {"buy": 7}}}, loop), "--profile", "peak"); same("с ним", (code, "5.5 requests" in text), (0, True))

@case
def cap():
    """2.25: потолок на прогон и на хост, строка отчёта, отказ `check`."""
    def shop(caps): return folder([step("a")], block={"requestCap": caps})
    for t in (1, 4):
        hits.clear(); s, text = run(shop([{"rps": 100, "queue": 10000}, {"rps": 1000, "host": "127.0.0.1"}]), HOME, t, "--rps", "200", "--duration", "5s"); at = of("/a"); [run_, host] = s["throttle"]
        inside = sum(1 <= x - at[0] < 5 for x in at) / 4; print(f"  потоков {t}: {inside:.0f} запросов/с, {run_}")
        same(f"потолок, потоков {t}", (95 <= inside <= 105, run_["scope"], host["scope"], run_["throttled"], host["waited"], s["failed_rate"], "the cap held the load back" in text), (True, "run", "host 127.0.0.1", 0, 0, 0, True))
    code, text = check(shop([{"rps": 5, "workflow": "nope"}])); same("нет такого сценария", (code != 0, 'no workflow "nope"' in text), (True, True))

@case
def balance():
    """2.26: два адреса из `sources.shop.balance` без `--target`, строка каждого в сводке, отказы `check`."""
    def shop(*urls): return folder([step("a"), step("b")], block={"sources": {"shop": {"balance": [{"url": u} for u in urls]}}})
    two = [HOME, HOME.replace("127.0.0.1", "localhost")]
    for t in (1, 4):
        hits.clear(); out = f"{tempfile.mkdtemp()}/s.json"; p = cli("run", shop(*two), "--rps", "20", "--duration", "5s", "--summary", out, threads=t)
        if not os.path.exists(out): raise SystemExit(p.stdout[-2000:] + p.stderr[-2000:])
        rows = json.load(open(out))["target_addresses"]
        same(f"адреса, потоков {t}", [[r["target"], r["url"], r["iterations"], r["requests"], r["failed"]] for r in rows], [["shop", u, 50, 100, 0] for u in two])
        same("запросы и вывод", (sorted(sum(h[2] == u[7:] for h in hits) for u in two), f"{two[1]}  50 iterations, 100 requests, errors 0.00%" in p.stdout + p.stderr), ([100, 100], True))
    code, text = check(shop(*two)); same("check без --target", (code, "Traceback" in text), (0, False))
    code, text = check(shop(HOME, HOME + "/")); same("дважды", (code != 0, "listed twice" in text), (True, True))

class Slow(http.server.BaseHTTPRequestHandler):
    """/slow 300 мс, /flaky через раз 503, /queue 50 мс, /list — список, /broken всегда 500; `log` — приход и уход по trace_id."""
    protocol_version = "HTTP/1.1"; log, turns = {}, {}
    # Ответ одной записью: иначе Nagle держит тело 40 мс.
    wbufsize = 65536
    def log_message(self, *a): pass
    def do_GET(self):
        came, path, trace = time.monotonic(), self.path, (self.headers["traceparent"] or "-----").split("-")[1]
        time.sleep({"/slow": .3, "/queue": .05}.get(path, 0))
        with lock: n = Slow.turns[trace, path] = Slow.turns.get((trace, path), 0) + 1
        body = b'["a","b"]' if path == "/list" else b"ok"
        self.send_response(503 if path == "/flaky" and n == 1 else 500 if path == "/broken" else 200); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body); self.wfile.flush()
        with lock: Slow.log.setdefault(trace, []).append((path, came, time.monotonic()))
def slow_target(): s = S(("127.0.0.1", 0), Slow); threading.Thread(target=s.serve_forever, daemon=True).start(); return f"http://127.0.0.1:{s.server_port}"

@case
def waterfall():
    """3.61: полосы сходятся с журналом цели; ожидание соединения; параллельные ветки; цикл длиннее 64; причины и отбор."""
    shop, near = slow_target(), lambda a, b, by=5: abs(a - b) <= by
    d = folder([step("first"), step("slow", **{"x-capacitylab-client": {"pause": {"after": "1s"}}}), step("flaky", **{"x-capacitylab-client": {"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delay": "200ms", "jitter": "none"}}})])
    for t in (1, 4):
        Slow.log.clear(); s, text = run(d, shop, t, "--rps", "5", "--duration", "4s"); rows = s["iterations"]; x = rows[0]
        same(f"виды, потоков {t}", [(b["step"], b["kind"], b.get("status"), b.get("reason")) for b in x["spans"]], [("first", "request", 200, None), ("slow", "request", 200, None), ("slow", "pause", None, None), ("flaky", "request", 503, "503"), ("flaky", "wait", None, "retry"), ("flaky", "retry", 200, None)])
        same("отбор", (len(rows), [r["outcome"] for r in rows], rows == sorted(rows, key=lambda r: -r["duration_ms"]), x["workflow"]), (3, ["completed"] * 3, True, "buy"))
        for r in rows:
            log = Slow.log[r["trace_id"]]; bars = [b for b in r["spans"] if b["kind"] in ("request", "retry")]; t0 = log[0][1] - bars[0]["start_ms"] / 1000
            off = [max(abs((came - t0) * 1000 - b["start_ms"]), abs((left - t0) * 1000 - b["start_ms"] - b["duration_ms"])) for (_, came, left), b in zip(log, bars)]
            total = sum(b["duration_ms"] for b in r["spans"]); print(f"  расхождение {max(off):.2f} мс, полосы {total:.2f} из {r['duration_ms']:.2f}")
            same("журнал цели и сумма", (len(log), max(off) <= 5, near(total, r["duration_ms"], 2)), (4, True, True))
            same("фазы", all(near(sum(b["phases"].values()), b["duration_ms"], .2) for b in bars), True)
    one = folder([step("queue")], block={"connections": {"maxPerTarget": 1}, "model": {"kind": "closed", "users": 10, "think": "0ms", "maxRate": 1000}})
    s, _ = run(one, shop, 1, "--users", "10", "--duration", "3s"); x = s["iterations"][0]["spans"][0]; print("  одно соединение на десятерых:", x); same("ожидание соединения видно", x["phases"]["blocked"] > 300, True)
    three = folder([step("list", outputs={"ids": "$response.body"}), {"stepId": "all", "x-capacitylab-load": {"foreach": {"in": "$steps.list.outputs.ids", "as": "one", "max": 5, "concurrency": 2}, "steps": [step("slow")]}}, step("broken")])
    s, _ = run(three, shop, 1, "--rps", "2", "--duration", "2s"); x = s["iterations"][0]; print(json.dumps(x)[:900]); same("ветки", (len({b.get("branch") for b in x["spans"] if b["step"].endswith("slow")}), x["outcome"] != "completed", x["spans"][-1].get("reason"), len(s["iterations"])), (2, True, "500", 4))
    loop = folder([{"stepId": "many", "x-capacitylab-load": {"while": "1 == 1", "maxTimes": 100, "steps": [step("a")]}}])
    s, _ = run(loop, HOME, 1, "--rps", "2", "--duration", "2s"); x = s["iterations"][0]; same("длинный цикл", (len(x["spans"]), x.get("truncated"), x["spans"][0]["start_ms"] < 5), (64, True, True))

for name in sys.argv[2:] or CASES: CASES[name]()
done()

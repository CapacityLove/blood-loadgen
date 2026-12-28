"""Приёмка 0.13 живьём: lost.py LOADGEN ПЛАНЫ — две части под координатором из cloud.py, который замолкает. Go так не умеет, сверять не с кем.
Запуск (нужен 203.0.113.5 на lo): python3 oracle/stage0/lost.py ./loadgen .oracle/cloud"""
import os, sys, time
from http.server import BaseHTTPRequestHandler
exe, plans = os.path.abspath(sys.argv[1]), sys.argv[2]
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../e2e/cloud.py")).read().split("\nwant = ")[0]
sys.argv = ["cloud.py", exe, exe, plans, "19000"]; __file__ = os.path.abspath("oracle/e2e/cloud.py")
exec(src)

hits = []
class Target(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(h, *a): pass
    def do_GET(h):
        hits.append(time.time()); h.send_response(200); h.send_header("Content-Length", "2"); h.end_headers(); h.wfile.write(b"ok")
target = Server(("203.0.113.5", 19002), Target); threading.Thread(target=target.serve_forever, daemon=True).start()

SECONDS = 50
def long(p):
    w = p["workflows"][0]; p["workflows"] = [w]
    w["phases"] = [{"id": "s1", "startsAfterSeconds": 0, "durationSeconds": SECONDS, "startRateMilli": 40000, "rateMilli": 40000}]

used = set()
def play2(name, quiet, refuse=False, parts=2, threads=1):
    """quiet(часть, секунд от старта) — молчать ли; refuse — после тишины отвечать отказом part_lost. Одна часть — без координатора, снимками."""
    hits.clear(); s = Service(Case(name, "steady", parts=parts if parts > 1 else 0, seconds=100, edit=long), "bl"); last = {}; was = set(); first = time.time()
    if s.coord:
        hear = s.coord.hear
        def heard(i, kind, m):
            at = (now() - s.coord.t0) / 1000 if s.coord.t0 else -1
            if at >= 0 and quiet(i, at): was.add(i); return None
            if refuse and i in was: return [{"type": "refused", "reason": "part_lost"}]
            last[i] = time.time(); return hear(i, kind, m)
        s.coord.hear = heard
    H = s.handler(); put = H.do_PUT
    def do_PUT(h):
        if s.coord or not h.path.endswith("progress"): return put(h)
        if quiet(0, time.time() - first): h.take(); return h.out(502)
        last[0] = time.time(); put(h)
    H.do_PUT = do_PUT
    srv = Server(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start()
    def run(i):
        base = f"http://127.0.0.1:{srv.server_port}/{i}/runs/1"
        p = subprocess.Popen([exe, "run"], env={**os.environ, "LOADGEN_THREADS": str(threads), "JOB_URL": base + "/job", "RESULT_URL": base + "/result", "RUN_TOKEN": "tok", "MAX_SECONDS": "100"}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        # Сколько потоков было на самом деле: план мог дать меньше, чем просили.
        time.sleep(4); used.add((threads, open(f"/proc/{p.pid}/status").read().split("Threads:")[1].split()[0])); p.communicate()
    ts = [threading.Thread(target=run, args=(i,)) for i in range(parts)]; [t.start() for t in ts]; [t.join() for t in ts]; srv.shutdown()
    got = [(p["headers"].get("x-capacitylab-error", ""), (p["summary"] or {}).get("requests")) for p in s.parts]
    print(name, "| причина и запросы по сводкам", got, "| запросов у цели", len(hits), "| от последнего ответа до последнего запроса, с", round(max(hits) - min(last.values()), 1), flush=True)
    assert sum(n for _, n in got) == len(hits), "сводки не сошлись с целью"
    return got, max(hits) - min(last.values())

LOST = "coordinator_lost"; FULL = SECONDS * 40
for n in (1, 4):
    got, _ = play2(f"тишина 8 с, потоков {n}", lambda i, at: 5 < at < 13, threads=n); assert [r for r, _ in got] == ["", ""] and len(hits) == FULL
    if n == 4: got, tail = play2("тишина навсегда, потоков 4", lambda i, at: at > 5, threads=4); assert [r for r, _ in got] == [LOST, LOST] and tail <= 11
print("потоков просили и стало в процессе:", sorted(used))
got, tail = play2("тишина навсегда", lambda i, at: at > 5); assert [r for r, _ in got] == [LOST, LOST] and tail <= 11
got, _ = play2("одна вернулась через 15 с", lambda i, at: i == 1 and 5 < at < 20, refuse=True); assert got[0] == ("", FULL // 2) and got[1][0] == LOST
got, _ = play2("одиночная, тишина 25 с", lambda i, at: 5 < at < 30, parts=1); assert got == [("", FULL)]
got, tail = play2("одиночная, тишина навсегда", lambda i, at: at > 5, parts=1); assert got[0][0] == LOST and tail <= 32
print("сошлось 7")

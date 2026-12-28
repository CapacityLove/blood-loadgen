"""Облачный вход: поддельный Worker и RunCoordinator для обоих движков. cloud.py BLOOD GO ПАПКА ПОРТ [сценарий…]
ПОРТ+1 и ПОРТ+2 — цели Go и Blood, на 203.0.113.5 (адрес на lo): частные адреса облачный вход не пускает.
Сценарии с `reply` — одна часть и заготовленные ответы; с `parts` — столько процессов под координатором `Coordinator`,
он повторяет переходы src/coordinator/{step,stages}.ts: замеры частей — ведущей, её решения — всем с одним моментом.
DUMP=ПАПКА складывает туда принятые кадры, V=-v печатает всё увиденное."""
import json, math, os, re, subprocess, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
blood, go, plans, port = *sys.argv[1:4], int(sys.argv[4])
# Поля сводки, которых у Go нет, — тот же список, что у compare.py.
NEW = set(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../new-fields.txt")).read().split())
now = lambda: int(time.time() * 1000)

class Case:
    def __init__(s, name, plan, seconds=60, public=True, job_codes=(200,), result_codes=(204,), stop_at=0, reply=None, first=None, parts=0, lose=0, edit=None, extra=None):
        s.__dict__.update(name=name, plan=plan, seconds=seconds, public=public, job_codes=job_codes, result_codes=result_codes, stop_at=stop_at, reply=reply, first=first, parts=parts, lose=lose, edit=edit, extra=extra or {})

# --- Заготовленные ответы одной части.

def drained(kind, m, st): return [{"type": "submit_result"}] if kind == "drained" else []
def leader(kind, m, st):
    if kind == "setup_done": return [{"type": "start", "t0_ms": now() + 300, "leads": True, "setup_outputs": m["outputs"]}]
    if kind == "drained": return [{"type": "run_teardown", "budget_ms": 3000}]
    if kind == "teardown_done": return [{"type": "submit_result"}]
    return []
def drain(kind, m, st):
    if kind == "bucket" and m["watermark"] >= 2 and not st.get("d"): st["d"] = 1; return [{"type": "drain", "deadline_ms": 5000}]
    return drained(kind, m, st)
def stages(kind, m, st):
    """Ведомая: первую ступень поиска начинает сама, вторую — по команде; закрывает обе координатор."""
    w = m["watermark"] if kind == "bucket" else 0
    if w >= 3 and "a" not in st: st["a"] = 1; return [{"type": "cut_stage", "stage_id": "s1", "effective_at_ms": now() + 500, "end": "pass"}, {"type": "stage", "index": 1, "total_rate_milli": 100000, "effective_at_ms": now() + 500}]
    if w >= 7 and "b" not in st: st["b"] = 1; return [{"type": "cut_stage", "stage_id": "s2", "effective_at_ms": now() + 300, "end": "fail", "cancel_streams": True, "last": True}]
    return drained(kind, m, st)

# --- Координатор нескольких частей.

LEAD_MS, START_MS, DRAIN_MS = 2000, 1000, 8000
class Coordinator:
    """Части равного веса, ведёт нулевая. Обрывы ответов — `lose`: теряется каждый такой по счёту ответ."""
    def __init__(s, n, lose):
        s.status, s.t0, s.outputs = "starting", None, None
        s.parts = [dict(status="starting", syncs=0, ack=0, mark=-1, queue=[]) for _ in range(n)]
        s.open, s.sealed, s.evidence, s.steps, s.orders = {}, -1, [], [], []
        s.setup, s.teardown, s.drain_by, s.lose, s.answers = False, 0, 0, lose, 0
    def all(s, c, but=None):
        for i, p in enumerate(s.parts):
            if p["status"] != "submitted" and i != but: p["queue"].append(c)
    def start(s, i): return {"type": "start", "t0_ms": s.t0, "leads": i == 0, "setup_outputs": s.outputs}
    def drain(s):
        if s.status != "running": return
        s.status, s.drain_by = "draining", now() + DRAIN_MS
        for p in s.parts:
            if p["status"] == "running": p["queue"].append({"type": "drain", "reason": "self_stop", "deadline_ms": DRAIN_MS})
    def submit(s):
        s.status = "submitting"; s.all({"type": "submit_result", "deadline_ms": 15000})
    def missed(s, i, p):
        """Команды, которые часть могла не получить."""
        if p["status"] == "submitted": return []
        if s.status == "starting": return [{"type": "run_setup"}] if i == 0 and s.setup and s.outputs is None else []
        if s.status == "submitting": return [{"type": "submit_result", "deadline_ms": 15000}]
        if p["status"] == "drained":
            if s.status == "running": return [] if i == 0 else [{"type": "submit_result", "deadline_ms": 15000}]
            return [{"type": "run_teardown", "setup_outputs": s.outputs, "budget_ms": 60000}] if i == 0 and s.teardown else []
        out = ([s.start(i)] if p["ack"] == 0 else []) + s.steps
        return out + ([{"type": "drain", "deadline_ms": max(0, s.drain_by - now())}] if s.status == "draining" else [])
    def frame(s, i, p, m):
        if m["seq"] <= p["ack"]: return
        p["ack"], p["mark"] = m["seq"], max(p["mark"], m["watermark"])
        for b in m["buckets"]:
            if b["k"] > s.sealed: s.open[i, b["k"]] = b
        if i == 0:
            s.evidence = [e for e in s.evidence if e["k"] > m["judged"]] if "judged" in m else s.evidence
            if "order" in m and s.status == "running": s.order(m["order"])
        s.seal()
    def seal(s):
        live = [p["mark"] for p in s.parts if p["status"] == "running"]
        for k in range(s.sealed + 1, min(live, default=-1) + 1):
            got = [s.open.pop((i, k)) for i in range(len(s.parts)) if (i, k) in s.open]
            seen = [b["evidence"] for b in got if "evidence" in b]
            if seen and s.parts[0]["status"] == "running": s.evidence.append({"type": "evidence", "k": k, "parts": seen})
            s.sealed = k
    def order(s, o):
        at = s.t0 + max(0, math.ceil((now() + LEAD_MS - s.t0) / 1000)) * 1000
        s.orders.append({**o, "at": (at - s.t0) // 1000})
        new = []
        if "cut" in o: new.append({"type": "cut_stage", "stage_id": o["cut"], "effective_at_ms": at, **{k: o[k] for k in ("end", "cancel_streams", "last") if k in o}})
        if "next" in o: new.append({"type": "stage", "index": o["next"]["index"], "total_rate_milli": o["next"]["rate_milli"], "effective_at_ms": at})
        for c in new: s.steps = (s.steps + [c])[-8:]; s.all(c)
    def hear(s, i, kind, m):
        p = s.parts[i]
        if kind == "sync":
            p["syncs"] += 1; p["queue"].insert(0, {"type": "sync_ack", "client_send_ms": m["client_send_ms"], "server_ms": now()})
            if s.status == "starting" and not s.setup and all(x["syncs"] >= 2 for x in s.parts): s.setup = True; s.parts[0]["queue"].append({"type": "run_setup"})
        elif kind == "poll" and m.get("again"):
            again = s.missed(i, p); kinds = {c["type"] for c in again}
            p["queue"] = again + [c for c in p["queue"] if c["type"] not in kinds]
        elif kind == "bucket": s.frame(i, p, m)
        elif kind == "setup_done" and s.status == "starting":
            if not m["ok"]: s.all({"type": "refused", "reason": "setup_failed"}, but=i)
            else:
                s.status, s.outputs, s.t0 = "running", m["outputs"] or {}, now() + START_MS
                for j, x in enumerate(s.parts): x["status"] = "running"; x["queue"].append(s.start(j))
        elif kind == "drained" and p["status"] != "submitted":
            if s.status == "submitting": p["queue"].append({"type": "submit_result", "deadline_ms": 15000})
            else:
                p["status"] = "drained"
                if i == 0: s.evidence = []
                if m.get("self_stop"): s.drain()
                if any(x["status"] == "running" for x in s.parts):
                    if s.status == "running" and i != 0: p["queue"].append({"type": "submit_result", "deadline_ms": 15000})
                elif s.parts[0]["status"] == "drained" and not s.teardown:
                    s.status, s.teardown = "draining", 1; s.parts[0]["queue"].append({"type": "run_teardown", "setup_outputs": s.outputs, "budget_ms": 60000})
        elif kind == "teardown_done": s.submit()
        out, p["queue"] = p["queue"], []
        s.answers += 1
        if s.lose and s.answers % s.lose == 0: return None
        return out + (s.evidence if i == 0 else [])
    def submitted(s, i):
        if s.parts[i]["status"] != "submitted": s.parts[i]["status"] = "submitted"; s.seal()

# --- Кадр: только известные координатору поля (shared/bucket.ts).

FRAME = {"schema", "part", "seq", "watermark", "buckets", "health"}, {"stages", "order", "judged"}
BUCKET = {"k", "stage_id", "sent", "failed"}, {"in_flight_avg", "dispatch_delay_p99_ms", "latency_hist", "ops", "media_failed", "evidence"}
OP = {"i", "operation", "sent", "failed"}, {"reasons"}
ORDER = set(), {"cut", "end", "cancel_streams", "last", "next"}
def frame_errors(m):
    out = []
    def check(what, v, shape):
        if shape[0] - set(v) or set(v) - shape[0] - shape[1]: out.append(f"{what}: лишнее {sorted(set(v) - shape[0] - shape[1])}, нет {sorted(shape[0] - set(v))}")
    check("кадр", m, FRAME); check("health", m["health"], ({"cpu_pct", "rss_mb", "sched_p99_ms"}, {"thread_pct"}))
    if "order" in m: check("order", m["order"], ORDER); "next" in m["order"] and check("next", m["order"]["next"], ({"index", "rate_milli"}, set()))
    for b in m["buckets"]:
        check("секунда", b, BUCKET)
        for o in b.get("ops", []): check("операция", o, OP)
    return out

def hold_plan(p): p["workflows"][0]["phases"][0]["durationSeconds"] = 40
def search_plan(p): p["search"] = {"fromMilli": 200000, "toMilli": 600000, "precision": 0.5}
def slow_start(p): p["workflows"][0]["phases"] = [{"id": f"h{i}", "startsAfterSeconds": 40 * i, "durationSeconds": 40, "startRateMilli": r * 1000, "rateMilli": r * 1000} for i, r in enumerate((100, 800))]
CASES = [
    Case("solo", "steady"), Case("stop", "steady", stop_at=2), Case("deadline", "steady", seconds=3), Case("gone", "steady", job_codes=[410]),
    Case("retry", "steady", job_codes=[500, 500, 200], result_codes=[503, 204]), Case("private", "steady", public=False), Case("setup", "setup"),
    Case("unknown", "steady", edit=lambda p: p.update(requestUpperBound=1)),
    Case("part", "steady", reply=drained), Case("leader", "setup", reply=leader, first=[{"type": "run_setup"}]),
    Case("drain", "steady", reply=drain), Case("refused", "steady", reply=drained, first=[{"type": "refused"}]),
    Case("stages", "search", reply=stages),
    Case("pair", "steady", parts=2), Case("pairLost", "steady", parts=2, lose=4), Case("pairSetup", "setup", parts=2), Case("pairSetupFail", "setupfail", parts=2), Case("pairRooms", "rooms", parts=2),
    Case("pairStop", "sloStop", parts=2),
    Case("hold", "hold", parts=2, edit=hold_plan), Case("holdLost", "hold", parts=2, lose=5, edit=hold_plan), Case("ladder", "hold", parts=2, seconds=100, edit=slow_start),
    Case("search", "search", parts=2, seconds=110, edit=search_plan), Case("trio", "search", parts=3, seconds=110, edit=search_plan),
]

class Server(ThreadingHTTPServer):
    def handle_error(s, *a): pass # оборванный снимок: движок не ждёт ответа на него

class Service:
    """Worker и координатор одного прогона: /<часть>/runs/1/{job,result,progress,bucket}."""
    def __init__(s, case, engine):
        s.case, s.lock = case, threading.Lock()
        s.n = case.parts or 1
        s.coord = Coordinator(case.parts, case.lose) if case.parts else None
        s.plan = json.load(open(f"{plans}/{engine}/{case.plan}.json"))
        s.plan["targets"]["target"] = f"http://{'203.0.113.5' if case.public else '127.0.0.1'}:{port + (1 if engine == 'go' else 2)}"
        for w in s.plan["workflows"]:
            for x in (x for step in w["program"]["steps"] for x in step["parameters"] if x["name"] == "k"): x["value"] += case.name # своя ёмкость цели
        if case.edit: case.edit(s.plan)
        s.parts = [{"syncs": 0, "progress": 0, "jobs": 0, "results": 0, "msgs": [], "last": None, "summary": None, "headers": {}, "state": {}, "bad": [], "gap": 0, "heard": None, "log": 0} for _ in range(s.n)]
    def job(s, i):
        p = dict(s.plan)
        shares = s.n if s.coord else 2
        if s.coord or s.case.reply:
            p["executionSegment"] = f"{f'{i}/{shares}' if i else 0}:{f'{i + 1}/{shares}' if i + 1 < shares else 1}"
            p["executionSegmentSequence"] = ",".join(["0", *[f"{k}/{shares}" for k in range(1, shares)], "1"])
        return {"run_id": "run_x", "plan": p, "secrets": {}, "coordinator": bool(s.coord or s.case.reply), "part": i, **s.case.extra}
    def bucket(s, i, m):
        st, kind = s.parts[i], m.get("type", "bucket")
        t = time.time(); st["gap"] = max(st["gap"], t - (st["heard"] or t)); st["heard"] = t
        if kind not in ("poll", "sync"): st["msgs"].append((kind, m))
        if kind == "bucket": st["bad"] += frame_errors(m)
        if s.coord: return s.coord.hear(i, kind, m)
        if kind != "sync": return s.case.reply(kind, m, st["state"])
        st["syncs"] += 1
        return [{"type": "sync_ack", "server_ms": now()}] + ((s.case.first or [{"type": "start", "t0_ms": 0}]) if st["syncs"] == 2 else [])
    def handler(s):
        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(h, *a): pass
            def out(h, code, v=None):
                b = b"" if v is None else json.dumps(v).encode()
                h.send_response(code); h.send_header("Content-Length", str(len(b))); h.end_headers(); h.wfile.write(b)
            def take(h):
                _, i, *_, what = h.path.split("/")
                return int(i), what, h.rfile.read(int(h.headers.get("Content-Length") or 0))
            def do_GET(h):
                i, _, _ = h.take(); st = s.parts[i]
                with s.lock:
                    assert h.headers["Authorization"] == "Bearer tok"
                    code = s.case.job_codes[min(st["jobs"], len(s.case.job_codes) - 1)]; st["jobs"] += 1
                    h.out(code, s.job(i) if code == 200 else {})
            def do_PUT(h):
                i, what, b = h.take(); st = s.parts[i]
                with s.lock:
                    if what == "progress":
                        st["progress"] += 1; st["last"] = sorted(json.loads(b))
                        return h.out(200, {"command": "stop"} if s.case.stop_at and st["progress"] >= s.case.stop_at else {})
                    code = s.case.result_codes[min(st["results"], len(s.case.result_codes) - 1)]; st["results"] += 1
                    if code < 300:
                        st["summary"] = json.loads(b); st["headers"] = {k.lower(): v for k, v in h.headers.items() if k.lower().startswith("x-")}
                        if s.coord: s.coord.submitted(i)
                    h.out(code)
            def do_POST(h):
                i, what, b = h.take()
                with s.lock:
                    # Журнал прогона (работа 3.57) есть только у Blood: пачка со своим номером, номера идут подряд, повтор — тот же номер.
                    if what == "log":
                        m, st = json.loads(b), s.parts[i]
                        if m.get("part") != i or m.get("seq") not in (st["log"], st["log"] + 1) or not (m.get("events") or m.get("lines")): st["bad"].append(f"журнал: {str(m)[:120]}")
                        st["log"] = max(st["log"], m.get("seq", 0)); return h.out(204)
                    r = s.bucket(i, json.loads(b))
                    h.out(502) if r is None else h.out(200, r)
        return H

def play(case, engine, exe):
    s = Service(case, "go" if engine == "go" else "bl")
    srv = Server(("127.0.0.1", 0), s.handler()); threading.Thread(target=srv.serve_forever, daemon=True).start()
    ends = [None] * s.n
    def run(i):
        base = f"http://127.0.0.1:{srv.server_port}/{i}/runs/1"
        env = {**os.environ, "JOB_URL": base + "/job", "RESULT_URL": base + "/result", "RUN_TOKEN": "tok", "MAX_SECONDS": str(case.seconds)}
        t = time.time()
        try: r = subprocess.run([exe, "run"], env=env, capture_output=True, text=True, timeout=case.seconds + 5); ends[i] = r.returncode, r.stderr, time.time() - t
        except subprocess.TimeoutExpired as e: ends[i] = "timeout", (e.stderr or b"").decode(), time.time() - t
    ts = [threading.Thread(target=run, args=(i,)) for i in range(s.n)]
    for t in ts: t.start()
    for t in ts: t.join()
    srv.shutdown()
    if os.environ.get("DUMP"):
        for i, st in enumerate(s.parts): open(f"{os.environ['DUMP']}/{case.name}.{engine}.{i}.jsonl", "w").writelines(json.dumps(m) + "\n" for k, m in st["msgs"] if k == "bucket")
    seen = {}
    for i in range(s.n):
        for k, v in part_seen(case, s.parts[i], *ends[i]).items(): seen[f"{i}: {k}" if s.n > 1 else k] = v
    if s.coord:
        seen["решения"] = [(o.get("cut"), o.get("end"), bool(o.get("last")), (o.get("next") or {}).get("rate_milli")) for o in s.coord.orders]
        seen["границы, с"] = [o["at"] for o in s.coord.orders]
        # Ступень у всех частей кончается одним моментом.
        lens = [[x["duration_s"] for x in (st["summary"] or {}).get("stages", [])] for st in s.parts]
        seen["ступени частей вместе"] = all(len(a) == len(lens[0]) and all(abs(x - y) <= .1 for x, y in zip(a, lens[0])) for a in lens)
    return seen

def part_seen(case, st, code, err, took):
    s = st["summary"] or {}
    frames = [m for k, m in st["msgs"] if k == "bucket"]
    fresh = list({m["seq"]: m for m in frames}.values())
    buckets = [b for m in fresh for b in m["buckets"]]
    ks = [b["k"] for b in buckets]
    # strain — признак перегрузки машины (работа 0.12), у Go его нет; замер из одного strain Blood шлёт и там, где Go не шлёт замера.
    return {
        "код": code, "заголовки": st["headers"], "jobs": st["jobs"], "results": st["results"], "сводка": sorted(set(s) - NEW), "requests": s.get("requests"), "failed_rate": s.get("failed_rate"),
        "роли": [s.get("setup"), s.get("teardown")], "target_stop": s.get("target_stop"), "поиск": [(d["stage"], d.get("rps"), d["outcome"]) for d in (s.get("search") or {}).get("decisions", [])],
        "ступени": [(x["id"], round(x["target_rps"], 2), x["requests"], (x.get("adaptive_hold") or {}).get("end")) for x in s.get("stages", [])],
        "поля снимка": st["last"], "прогресс": st["progress"], "виды": sorted({k for k, _ in st["msgs"]}), "ошибки кадров": sorted(set(st["bad"])),
        "потерянные секунды": sorted(set(range(max(ks, default=-1) + 1)) - set(ks)), "повторы секунд": len(ks) - len(set(ks)),
        "секунды": len(ks), "ступень по секундам": [b["stage_id"] for b in buckets], "sent по секундам": [b["sent"] for b in buckets], "sent всего": sum(b["sent"] for b in buckets),
        "поля секунд": sorted({k for b in buckets for k in b if k != "evidence" or set(b[k]) - {"k", "strain"}}), "поля замеров": sorted({k for b in buckets for k in b.get("evidence", {}) if set(b["evidence"]) - {"k", "strain"}} - {"strain"}), "вердикты кадров": sorted({(x["id"], x["end"]) for m in fresh for x in m.get("stages", [])}),
        "молчание, с": round(st["gap"], 1), "seconds": round(took, 1),
        # Моменты сверены границами, а какой ответ потерян — у каждого прогона свой.
        "лог": [re.sub(r" from \d\S*( s)?", " from T", re.sub(r" at \d+ s", " at T", x)) for x in err.strip().split("\n") if x and not (case.lose and x.endswith("coordinator HTTP 502"))][:8],
    }

def close(a, b):
    if isinstance(a, bool) or isinstance(b, bool) or type(a) in (str, type(None)): return a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)): return abs(a - b) <= max(2.5, .08 * abs(a))
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)): return abs(len(a) - len(b)) <= (1 if a and isinstance(a[0], (int, float)) or len(a) > 5 else 0) and all(close(x, y) for x, y in zip(a, b))
    return a == b

want = sys.argv[5:] or [c.name for c in CASES]
got, threads = {}, []
for c in CASES:
    if c.name in want:
        for e, exe in (("go", go), ("blood", blood)):
            t = threading.Thread(target=lambda c=c, e=e, exe=exe: got.__setitem__((c.name, e), play(c, e, exe))); t.start(); threads.append(t)
for t in threads: t.join()
same = 0
for n in want:
    a, b = got.get((n, "go")), got.get((n, "blood"))
    if a is None or b is None: print("СБОЙ стенда", n); continue
    bad = [k for k in a if not close(a[k], b[k])]
    same += not bad
    print("DIFF" if bad else "same", n)
    if "-v" in os.environ.get("V", ""): print("      ", json.dumps(a, ensure_ascii=False), "\n       ", json.dumps(b, ensure_ascii=False))
    for k in bad: print("     ", k, "\n          go   ", json.dumps(a[k], ensure_ascii=False)[:300], "\n          blood", json.dumps(b[k], ensure_ascii=False)[:300])
print(f"{same} из {len(want)} без расхождений")
sys.exit(same < len(want))

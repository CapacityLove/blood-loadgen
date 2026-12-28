#!/usr/bin/env python3
"""Лента и журнал облачной машины (3.57): oracle/journal/check.py ДВИЖОК. Код возврата не ноль — расхождение."""
import json, os, subprocess, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ENGINE, CANARY = os.path.abspath(sys.argv[1]), "CANARY-7f3a91-secret"
failed = 0

class Quiet(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(h, *a): pass
    def out(h, code, body):
        h.send_response(code); h.send_header("Content-Length", str(len(body))); h.end_headers(); h.wfile.write(body)
    def body(h): return h.rfile.read(int(h.headers.get("Content-Length", 0)))

class Target(Quiet):
    """Первые секунды — быстро, потом ошибки с секретом в тексте."""
    born = 0
    def do_GET(h):
        Target.born = Target.born or time.time()
        bad = time.time() - Target.born > 3
        h.out(500 if bad else 200, ('{"error":"%s"}' % CANARY).encode())

def serve(kind):
    s = ThreadingHTTPServer(("127.0.0.1", 0), kind); s.daemon_threads = True; s.handle_error = lambda *a: None
    threading.Thread(target=s.serve_forever, daemon=True).start(); return s

def plan(target):
    ph = [{"id": i, "startsAfterSeconds": at, "durationSeconds": 2 if at < 2 else 28, "startRateMilli": 50000, "rateMilli": 50000, "measure": True} for i, at in (("warm", 0), ("hold", 2))]
    step = {"stepId": "a", "operationId": "ok", "parameters": [{"in": "path", "name": "key", "value": CANARY}, {"in": "header", "name": "x-token", "value": CANARY}], "replacements": [], "successCriteria": [], "outputs": {}}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "t", "loadPlanDigest": "sha256:t", "requiredSecretEnv": ["TOKEN"], "secrets": [{"operationId": "ok", "name": "x-key", "env": "TOKEN", "placement": {"kind": "header", "name": "x-key"}}],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "targets": {"d": target},
        "operations": [{"id": "ok", "deploymentId": "d", "method": "GET", "path": "/ok/{key}", "expectedStatuses": [200], "headers": {}, "responseChecks": [], "businessRefusals": [], "maxResponseBytes": 100000}],
        "workflows": [{"id": "w", "deploymentId": "d", "operationId": "w", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 50, "drainSeconds": 5, "phases": ph, "program": {"id": "w", "name": "w", "steps": [step]}}],
        "stopConditions": {"windowSeconds": 2, "conditions": [{"label": "errors<5%", "bounds": None, "errorRatio": 0.05, "workflows": None}]}}

def machine(code, threads):
    """Прогон облачным входом; `code` — ответ сервиса на журнал."""
    Target.born = 0
    target, got = serve(Target), {"log": [], "at": {}}
    class Service(Quiet):
        def do_GET(h): h.out(200, json.dumps({"run_id": "run_j", "plan": plan("http://127.0.0.1:%d" % target.server_port), "secrets": {"TOKEN": CANARY}, "coordinator": False, "part": 0}).encode())
        def do_PUT(h):
            b = h.body(); kind = h.path.rsplit("/", 1)[1]; got["at"][kind] = time.time()
            if kind == "result": got["summary"] = json.loads(b); got["reason"] = h.headers.get("X-Capacitylab-Error")
            h.out(200, b"{}")
        def do_POST(h):
            b = h.body(); assert h.path == "/runs/run_j/log" and h.headers["Authorization"] == "Bearer tok"
            got["log"].append((time.time(), b)); h.out(code, b"{}")
    web = serve(Service); base = "http://127.0.0.1:%d/runs/run_j" % web.server_port
    env = {**os.environ, "JOB_URL": base + "/job", "RESULT_URL": base + "/result", "RUN_TOKEN": "tok", "MAX_SECONDS": "60", "LOADGEN_THREADS": threads}
    p = subprocess.run([ENGINE, "run-local-target"], env=env, capture_output=True, text=True, timeout=70)
    web.shutdown(); target.shutdown()
    assert p.returncode == 0, p.stderr[-500:]
    return got, p.stderr

def check(name, f):
    global failed
    try: f(); print("ok", name)
    except Exception as e: failed += 1; print("DIFF", name, type(e).__name__, str(e)[:600])

def told(threads):
    got, err = machine(200, threads)
    packs = [json.loads(b) for _, b in got["log"]]
    assert [p["seq"] for p in packs] == list(range(1, len(packs) + 1)), packs
    whole = b"".join(b for _, b in got["log"]).decode() + err
    assert CANARY not in whole, "секрет виден"
    events = [e for p in packs for e in p["events"]]; kinds = [e["type"] for e in events if e["type"] != "invalid_seconds"]
    assert kinds == ["run_started", "stage_started", "stage_finished", "stage_started", "slo_breached", "stage_finished", "run_finished"], kinds
    assert "errors<5%" in [e["text"] for e in events if e["type"] == "slo_breached"][0], events
    ordered = [e["at_ms"] for e in events if e["type"] in ("run_started", "stage_started", "slo_breached", "run_finished")]
    assert ordered == sorted(ordered) and abs(ordered[0] / 1000 - got["log"][0][0]) < 10, ordered
    assert got["reason"] == "slo_stop" and all(0 <= b[0] - a[0] for a, b in zip(got["log"], got["log"][1:]))
    lines = [x for p in packs for x in p["lines"]]
    assert any(x.endswith("engine: stop, slo_stop") for x in lines), lines
    assert got["log"][-1][0] <= got["at"]["result"], "сводка раньше журнала"

for threads in ("1", "4"): check("told_%s" % threads, lambda: told(threads))

@lambda f: check("refused_500", f)
def refused():
    got, _ = machine(500, "1")
    assert got["summary"]["requests"] > 100 and len({b for _, b in got["log"]}) <= 2 and got["reason"] == "slo_stop"
    # Последний снимок уходит с концом нагрузки, сводка — не позже чем через 5 с.
    assert 4 < got["at"]["result"] - got["at"]["progress"] < 7.5, got["at"]
@lambda f: check("unknown_404", f)
def unknown():
    got, _ = machine(404, "1")
    assert len(got["log"]) == 1 and got["at"]["result"] - got["at"]["progress"] < 2.5, (len(got["log"]), got["at"])
sys.exit(1 if failed else 0)

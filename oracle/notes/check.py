#!/usr/bin/env python3
"""Сообщения шагов и переменные журнала (1.69): oracle/notes/check.py ДВИЖОК. Рабочая папка — WORK. Код не ноль — расхождение."""
import json, os, re, socket, subprocess, sys, threading

ENGINE, W = os.path.abspath(sys.argv[1]), os.path.abspath(os.environ.get("WORK", "/tmp/notes-oracle"))
PORT, CANARY = 21760, "CANARY-7f3a91-secret"
os.makedirs(W, exist_ok=True)
passed, failed, seen = [], [], []

def serve(c):
    buf = b""
    try:
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        while True:
            while b"\r\n\r\n" not in buf:
                part = c.recv(65536)
                if not part: return
                buf += part
            head, buf = buf.split(b"\r\n\r\n", 1)
            path = head.split(b" ")[1].decode()
            if path.startswith("/row"): seen.append(path)
            code, body = 200, {"id": 17, "total": 3.14159, "evil": "\u001b[2J\nx", "token": CANARY, "o": {"a": [1, 2]}}
            if path.startswith("/bad"): code, body = 500, {"why": "no"}
            data = json.dumps(body).encode()
            c.sendall(b"HTTP/1.1 %d X\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n" % (code, len(data)) + data)
    except OSError: pass

def listen():
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", PORT)); s.listen(512)
    while True: threading.Thread(target=serve, args=(s.accept()[0],), daemon=True).start()
threading.Thread(target=listen, daemon=True).start()

def op(id, path): return {"id": id, "deploymentId": "d", "method": "GET", "path": path, "expectedStatuses": [200], "headers": {}, "responseChecks": [], "businessRefusals": [], "maxResponseBytes": 1048576}
def step(id, operation="get", **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def plan(steps, rate=0, seconds=0, debug=False, inputs=None, data=None):
    flow = {"id": "checkout", "deploymentId": "d", "operationId": "checkout", "role": "load", "arrivals": {"kind": "open" if rate else "once"}, "maxInFlight": 400, "drainSeconds": 10,
        "phases": [{"id": "s", "startsAfterSeconds": 0, "durationSeconds": seconds or 1, "startRateMilli": (rate or 1) * 1000, "rateMilli": (rate or 1) * 1000, "measure": True}],
        "program": {"id": "checkout", "name": "checkout", "steps": steps, **({"inputs": inputs} if inputs else {})}}
    p = {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"},
        "targets": {"d": "http://127.0.0.1:%d" % PORT}, "operations": [op("get", "/get"), op("bad", "/bad"), op("row", "/row/{n}")], "workflows": [flow]}
    if data: p["data"] = data
    if debug: p["debug"] = {"mode": "full"}
    return p

def run(name, p, threads=1, code=0):
    f, out, log = ("%s/%s.%s" % (W, name, x) for x in ("json", "sum", "jsonl"))
    for x in (out, log):
        if os.path.exists(x): os.remove(x)
    json.dump(p, open(f, "w"))
    r = subprocess.run([ENGINE, "run", "--plan", f, "--summary", out, *(["--debug-journal", log] if "debug" in p else [])], capture_output=True, text=True, timeout=120, env={"PATH": os.environ["PATH"], "LOADGEN_THREADS": str(threads)})
    assert r.returncode == code, (r.returncode, r.stdout[-300:], r.stderr[-600:])
    rows = [json.loads(x) for x in open(log, encoding="utf-8")] if "debug" in p else []
    assert CANARY not in r.stdout + r.stderr + json.dumps(rows), "секрет виден"
    return rows, json.load(open(out)), [x for x in r.stderr.splitlines() if x.startswith("log: ")], r.stderr

def check(f):
    try: f(); passed.append(f.__name__); print("прошла  " + f.__name__)
    except Exception as e: failed.append(f.__name__); print("УПАЛА   %s: %s: %s" % (f.__name__, type(e).__name__, str(e)[:900]))

SAY = "cart {$steps.a.outputs.id}, total {$fn.fixed($steps.a.outputs.total, 2)}, {$response.body#/evil}, {$response.body#/o}, {$response.body#/token}, {$response.body#/none}"
KEEP = {"id": "$response.body#/id", "total": "$response.body#/total"}

@check
def one_message():
    rows, s, lines, err = run("one", plan([step("a", outputs=KEEP, log=SAY), step("b", "bad", log="status {$statusCode}")], debug=True))
    want = "cart 17, total 3.14, \\u001b[2J\\nx, {\"a\":[1,2]}, [redacted:20], <none>"
    assert lines == ["log: checkout #1 a: " + want, "log: checkout #1 b: status 500"], lines
    assert "\u001b" not in err
    assert [(r["step"], r["text"]) for r in rows if r["type"] == "log"] == [("a", want), ("b", "status 500")]
    assert s["step_logs"] == [{"step": "a", "count": 1}, {"step": "b", "count": 1}], s["step_logs"]

@check
def variables():
    rows, _, _, _ = run("vars", plan([step(x, outputs={x: "$response.body#/id"}) for x in "abc"], debug=True))
    v = [r for r in rows if r["type"] == "vars"]
    assert len(v) == 4 and v[0]["set"] == [] and "step" not in v[0], v
    assert [[x["name"] for x in r["set"]] for r in v[1:]] == [["$steps.%s.outputs.%s" % (x, x)] for x in "abc"], v
    assert v[1]["set"][0] == {"name": "$steps.a.outputs.a", "type": "number", "value": 17, "origin": "output"}, v[1]

@check
def chosen_row():
    seen.clear()
    table = {"users": [{"n": "x%d" % i, "big": "y" * 3000} for i in range(9)]}
    p = plan([step("a", "row", parameters=[{"in": "path", "name": "n", "value": "$inputs.user#/n"}])], debug=True, inputs={"user": {"kind": "row", "data": "users", "order": "random"}, "p": {"kind": "secret", "name": "P"}}, data=table)
    p["workflows"][0]["program"]["inputs"].pop("p")
    rows, _, _, _ = run("row", p)
    v = [x for r in rows if r["type"] == "vars" for x in r["set"]]
    assert [x["name"] for x in v] == ["$inputs.user"] and v[0]["origin"] == "row" and len(json.dumps(v[0]["value"])) < 1100, v
    assert seen == ["/row/x%d" % (v[0]["row"] - 1)], (seen, v[0]["row"])

def cpu(s):
    g = s["generator"]; return [v for k, v in g.items() if "cpu" in k]

@check
def twenty_of_100000():
    for threads in (1, 4):
        rate, seconds = 2500, 40
        _, s, lines, _ = run("many%d" % threads, plan([step("a", outputs=KEEP, log=SAY)], rate, seconds), threads)
        assert len(lines) == 20 and s["step_logs"] == [{"step": "a", "count": 100000}] and s["requests"] == 100000, (threads, len(lines), s.get("step_logs"), s["requests"])
        print("        потоков %d: 20 строк, %d сообщений, cpu %s" % (threads, s["step_logs"][0]["count"], cpu(s)))
    _, s, lines, _ = run("bare", plan([step("a", outputs=KEEP)], 2500, 40))
    assert lines == [] and "step_logs" not in s
    print("        без log: cpu %s" % cpu(s))

print("%d прошли, %d упали" % (len(passed), len(failed)))
sys.exit(1 if failed else 0)

#!/usr/bin/env python3
"""Образцы провалов под нагрузкой (1.56): oracle/samples/check.py ДВИЖОК. Рабочая папка — WORK."""
import itertools, json, os, socket, stat, subprocess, sys, threading

ENGINE, W = os.path.abspath(sys.argv[1]), os.path.abspath(os.environ.get("WORK", "/tmp/samples-oracle"))
PORT = 21740
CANARY = "CANARY-7f3a91-secret"
os.makedirs(W, exist_ok=True)
failed, passed, turn = [], [], {}

def reply(path, head):
    js = "Content-Type: application/json\r\n"
    n = next(turn.setdefault(path, itertools.count()))
    if path == "/pay":
        if n % 10 == 0: return 503, js, b'{"error": "gateway %d", "password": "%s"}' % (n, CANARY.encode())
        return 200, js, b'{"state": "bad"}' if n % 250 == 1 else b'{"state": "paid"}'
    if path.startswith("/many"): return (500, 502, 503)[n % 3], "Content-Type: text/plain\r\n", b"m" * 40000
    if path == "/login": return 200, js, b'{"access_token": "%s", "id": 7}' % CANARY.encode()
    if path == "/echo": return 400, "Content-Type: text/plain\r\n", b"unknown caller " + head.split(b"Bearer ")[1].split(b"\r\n")[0]
    if path == "/large": return (500 if n % 100 == 0 else 200), "Content-Type: text/plain\r\n", b"l" * 102400
    return 200, js, b"{}"

def serve(c):
    buf = b""
    try:
        while True:
            while b"\r\n\r\n" not in buf:
                part = c.recv(65536)
                if not part: return
                buf += part
            head, buf = buf.split(b"\r\n\r\n", 1)
            size = 0
            for line in head.split(b"\r\n"):
                if line.lower().startswith(b"content-length:"): size = int(line.split(b":")[1])
            while len(buf) < size: buf += c.recv(65536)
            buf = buf[size:]
            code, more, data = reply(head.split(b" ")[1].decode(), head)
            c.sendall(("HTTP/1.1 %d X\r\n%sContent-Length: %d\r\n\r\n" % (code, more, len(data))).encode() + data)
    except OSError: pass

def listen():
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", PORT)); s.listen(512)
    while True: threading.Thread(target=serve, args=(s.accept()[0],), daemon=True).start()
threading.Thread(target=listen, daemon=True).start()

def op(id, path, method="GET", **x):
    return {"id": id, "deploymentId": "d", "method": method, "path": path, "expectedStatuses": [200], "headers": {}, "responseChecks": [], "businessRefusals": [], "maxResponseBytes": 10485760, **x}
def step(id, operation, **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def flow(id, steps, rate, seconds, flight=400, **x):
    return {"id": id, "deploymentId": "d", "operationId": id, "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": flight, "drainSeconds": 10,
        "phases": [{"id": "peak", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": rate * 1000, "rateMilli": rate * 1000, "measure": True}],
        "program": {"id": id, "name": id, "steps": steps}, **x}
def plan(ops, flows, target=None, **x):
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"},
        "targets": {"d": target or "http://127.0.0.1:%d" % PORT}, "operations": ops, "workflows": flows, **x}

def run(name, p, *flags, threads=1, code=0):
    turn.clear()
    path = lambda ext: os.path.join(W, name + ext)
    for f in (".sum", ".sum.failures.jsonl"):
        if os.path.exists(path(f)): os.remove(path(f))
    json.dump(p, open(path(".json"), "w"))
    out = subprocess.run([ENGINE, "run", "--plan", path(".json"), "--summary", path(".sum"), *flags], capture_output=True, text=True, timeout=120, env={**os.environ, "LOADGEN_THREADS": str(threads)})
    assert out.returncode == code, "%s: код %d: %s%s" % (name, out.returncode, out.stdout[-300:], out.stderr[-600:])
    file, rows, text = path(".sum.failures.jsonl"), None, ""
    if os.path.exists(file):
        assert stat.S_IMODE(os.stat(file).st_mode) == 0o600
        text = open(file, encoding="utf-8").read()
        rows = [json.loads(x) for x in text.splitlines()]
        assert [r["seq"] for r in rows] == list(range(len(rows))) and rows[0]["schema"] == "capacitylab.failure-samples/1"
        assert rows[-1]["type"] == "end" and rows[-1]["records"] == len(rows) and len(text) <= 4194304
        times = [r["t_ms"] for r in rows[1:]]
        assert times == sorted(times), times
    summary = json.load(open(path(".sum"))) if os.path.exists(path(".sum")) else None
    assert CANARY not in text + out.stdout + out.stderr + json.dumps(summary), "секрет виден"
    return rows, summary
def requests(rows): return [r for r in rows if r["type"] == "request"]
def check(f):
    try: f(); passed.append(f.__name__)
    except Exception as e: failed.append(f.__name__); print("DIFF %s: %s: %s" % (f.__name__, type(e).__name__, str(e)[:900]))

PAID = {"kind": "json_pointer_equals", "pointer": "/state", "expected": "paid", "name": "оплачено"}
def pay(capture, seconds=10): return plan([op("pay", "/pay")], [flow("checkout", [step("pay", "pay", checks=[PAID], **({"capture": capture} if capture is not None else {}))], 1000, seconds)])

@check
def first_failures():
    for threads in (1, 4):
        rows, s = run("first", pay({}), threads=threads)
        got = requests(rows)
        assert sorted((r["workflow"], r["step"], r["reason"], r["stage"]) for r in got) == sorted([("checkout", "pay", "503", "peak")] * 5 + [("checkout", "pay", got[1]["reason"] if got[1]["reason"] != "503" else next(r["reason"] for r in got if r["reason"] != "503"), "peak")] * 5), [(r["step"], r["reason"]) for r in got]
        for r in got:
            if r["reason"] == "503": assert "gateway" in r["received"]["body"]["text"] and "[redacted:" in r["received"]["body"]["text"], r
            else: assert r["received"]["body"]["text"] == '{"state": "bad"}' and [c["outcome"] for c in r["checks"]] == ["failed"] and r["checks"][0]["failure"], r
        # Счёт — весь, а захвачено только начало.
        tally = {x.get("check", ""): (x["count"], x["captured"], x["per_step"]) for x in rows[-1]["failures"]}
        assert tally == {"": (1000, 5, 5), "оплачено": (40, 5, 5)}, tally
        assert s["requests"] == 10000 and s["captured"]["requests"] == 10 and s["captured"]["dropped"] == 0 and s["captured"]["bytes"] > 0, s["captured"]
        shown = {r["trace_id"] for r in got}
        marked = {x["trace_id"] for x in s["exemplars"] if x.get("captured")}
        assert marked and marked <= shown and all(x["kind"] == "error" for x in s["exemplars"] if x.get("captured")), marked
        assert max(r["t_ms"] for r in got) < 3000, "не самые ранние"

@check
def run_limit():
    n = 128
    flows = [flow("w%d" % i, [step("s", "o%d" % i, capture={"perStep": 20, "maxBytes": 65536})], 30, 3, flight=10) for i in range(n)]
    for threads in (1, 4):
        rows, s = run("limit", plan([op("o%d" % i, "/many%d" % i) for i in range(n)], flows), threads=threads)
        got = requests(rows)
        assert 50 < len(got) <= 200 and rows[-1]["dropped"] > 0 and rows[-1]["truncated"], (len(got), rows[-1]["dropped"])
        assert s["captured"] == {"requests": len(got), "dropped": rows[-1]["dropped"], "bytes": s["captured"]["bytes"]}, s["captured"]
    small = [flow("w%d" % i, [step("s", "o%d" % i, capture={"perStep": 5, "maxBytes": 1000})], 30, 3, flight=10) for i in range(n)]
    rows, s = run("limit", plan([op("o%d" % i, "/many%d" % i) for i in range(n)], small))
    assert len(requests(rows)) == 200 and s["captured"]["dropped"] == n * 3 * 5 - 200, s["captured"]
    assert all(len(r["received"]["body"]["text"]) == 1000 and r["received"]["body"]["bytes"] == 40000 for r in requests(rows))

@check
def no_answer():
    rows, s = run("refused", plan([op("pay", "/pay")], [flow("checkout", [step("pay", "pay", capture={"perStep": 2})], 5, 1)], target="http://127.0.0.1:%d" % (PORT + 1)))
    got = requests(rows)
    assert len(got) == 2 and all("status" not in r and r["error"]["kind"] for r in got), got

@check
def headers_only():
    rows, _ = run("bare", pay({"perStep": 1, "maxBytes": 0}, 1))
    assert len(requests(rows)) == 2
    for r in requests(rows): assert r["received"]["body"]["omitted"] == "mode" and r["received"]["headers"] and "text" not in r["received"]["body"], r

@check
def learned_token():
    steps = [step("login", "login", outputs={"token": "$response.body#/access_token"}), step("echo", "echo", capture={"perStep": 1}, parameters=[{"in": "header", "name": "Authorization", "value": "Bearer {$steps.login.outputs.token}"}])]
    rows, _ = run("echo", plan([op("login", "/login"), op("echo", "/echo")], [flow("checkout", steps, 5, 1)]))
    r, = requests(rows)
    assert r["received"]["body"]["text"].startswith("unknown caller [redacted:"), r["received"]

@check
def roles():
    setup = {"deploymentId": "d", "program": {"id": "setup", "name": "setup", "steps": [step("seed", "many", capture={})]}}
    p = plan([op("ok", "/ok"), op("many", "/many")], [flow("checkout", [step("ok", "ok")], 5, 1)])
    rows, s = run("setup", {**p, "setup": setup}, code=1)
    r, = requests(rows)
    assert (r["workflow"], r["step"], r["reason"]) == ("setup", "seed", "500") and "stage" not in r and s["captured"]["requests"] == 1, r
    rows, s = run("teardown", {**p, "teardown": {**setup, "program": {**setup["program"], "id": "teardown", "name": "teardown"}}})
    assert [(r["workflow"], "stage" in r) for r in requests(rows)] == [("teardown", False)] and s["captured"]["requests"] == 1

@check
def switched_off():
    rows, s = run("off", pay(None, 1))
    assert rows is None and "captured" not in s
    run("off", pay(None, 1), "--failures", os.path.join(W, "x.jsonl"), code=2)
    run("off", pay({"perStep": 21}, 1), code=2)
    own = os.path.join(W, "own.jsonl")
    for _ in range(2): run("own", pay({}, 1), "--failures", own)
    assert stat.S_IMODE(os.stat(own).st_mode) == 0o600 and json.loads(open(own).readline())["type"] == "journal"

@check
def cost():
    def go(capture, name):
        turn.clear()
        p = plan([op("large", "/large")], [flow("checkout", [step("large", "large", **({"capture": {}} if capture else {}))], 1000, 10)])
        json.dump(p, open(os.path.join(W, name), "w"))
        r = subprocess.run([ENGINE, "run", "--plan", os.path.join(W, name), "--summary", os.path.join(W, "cost.sum")], capture_output=True, text=True, env={**os.environ, "LOADGEN_THREADS": "1"})
        assert r.returncode == 0, r.stderr[-300:]
        g = json.load(open(os.path.join(W, "cost.sum")))["generator"]
        return {k: g.get(k) for k in g if "cpu" in k or "rss" in k}
    print("цена: без захвата %s, с захватом %s" % (go(False, "c0.json"), go(True, "c1.json")))

print("%d прошли: %s" % (len(passed), " ".join(passed)))
if failed: print("упали: %s" % " ".join(failed))
sys.exit(1 if failed else 0)

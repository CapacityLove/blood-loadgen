#!/usr/bin/env python3
"""Ответ против JSON Schema (1.64): oracle/schema/check.py ДВИЖОК. Рабочая папка — WORK."""
import itertools, json, os, socket, subprocess, sys, threading

ENGINE, W = os.path.abspath(sys.argv[1]), os.path.abspath(os.environ.get("WORK", "/tmp/schema-oracle"))
PORT = 21741
os.makedirs(W, exist_ok=True)
failed, passed, turn = [], [], itertools.count()

ROW = {"id": 1, "sku": "AB-1234", "price": 9.9, "tags": ["new", "sale"], "stock": {"left": 5, "city": "Riga"}, "note": "x" * 40}
LARGE = json.dumps({"items": [{**ROW, "id": i} for i in range(330)]}).encode()

def reply(path):
    n = next(turn)
    if path == "/list": return 200, json.dumps({"items": [ROW, {**ROW, "price": "9.9" if n % 100 == 0 else 9.9}]}).encode()
    if path == "/large": return 200, LARGE
    if path == "/status": return (404 if n % 2 else 200), b'{"items": []}'
    return 200, b"{}"

def serve(c):
    buf = b""
    try:
        while True:
            while b"\r\n\r\n" not in buf:
                part = c.recv(65536)
                if not part: return
                buf += part
            head, buf = buf.split(b"\r\n\r\n", 1)
            code, data = reply(head.split(b" ")[1].decode())
            c.sendall(b"HTTP/1.1 %d X\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: %d\r\n\r\n" % (code, len(data)) + data)
    except OSError: pass

def listen():
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", PORT)); s.listen(512)
    while True: threading.Thread(target=serve, args=(s.accept()[0],), daemon=True).start()
threading.Thread(target=listen, daemon=True).start()

ORDER = {"type": "object", "required": ["items"], "additionalProperties": False, "properties": {"items": {"type": "array", "items": {"$ref": "#/$defs/row"}}},
    "$defs": {"row": {"type": "object", "required": ["id", "sku", "price"], "properties": {"id": {"type": "integer"}, "sku": {"type": "string", "pattern": "^[A-Z]{2}-[0-9]+$"},
        "price": {"type": "number", "minimum": 0}, "tags": {"type": "array", "items": {"enum": ["new", "sale"]}, "uniqueItems": True},
        "stock": {"type": "object", "properties": {"left": {"type": "integer"}, "city": {"type": "string", "maxLength": 50}}}, "note": {"type": "string"}}}}}

def plan(path, checks, rate, seconds, statuses=(200,), schemas=None):
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "requiredSecretEnv": [], "secrets": [], "requires": ["check.json-schema"],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"},
        "targets": {"d": "http://127.0.0.1:%d" % PORT}, "schemas": schemas or {"order": ORDER},
        "operations": [{"id": "op", "deploymentId": "d", "method": "GET", "path": path, "expectedStatuses": list(statuses), "headers": {}, "responseChecks": [], "businessRefusals": [], "maxResponseBytes": 10485760}],
        "workflows": [{"id": "main", "deploymentId": "d", "operationId": "main", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 400, "drainSeconds": 10,
            "phases": [{"id": "peak", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": rate * 1000, "rateMilli": rate * 1000, "measure": True}],
            "program": {"id": "main", "name": "main", "steps": [{"stepId": "s", "operationId": "op", "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, "checks": checks}]}}]}

def run(name, p, threads=1, code=0):
    global turn
    turn = itertools.count()
    path = lambda ext: os.path.join(W, name + ext)
    if os.path.exists(path(".sum")): os.remove(path(".sum"))
    json.dump(p, open(path(".json"), "w"))
    out = subprocess.run([ENGINE, "run", "--plan", path(".json"), "--summary", path(".sum")], capture_output=True, text=True, timeout=120, env={**os.environ, "LOADGEN_THREADS": str(threads)})
    assert out.returncode == code, "%s: код %d: %s%s" % (name, out.returncode, out.stdout[-300:], out.stderr[-600:])
    return json.load(open(path(".sum"))) if code == 0 else out.stdout + out.stderr

def rows(s):
    for o in s["operations"]:
        if o.get("checks"): return {c["name"]: c for c in o["checks"]}
def check(f):
    try: f(); passed.append(f.__name__)
    except Exception as e: failed.append(f.__name__); print("DIFF %s: %s: %s" % (f.__name__, type(e).__name__, str(e)[:900]))

@check
def one_percent():
    for threads in (1, 4):
        c = rows(run("one", plan("/list", [{"kind": "json_schema", "schema": "order", "name": "форма"}], 1000, 10), threads))["форма"]
        assert (c["passed"], c["failed"]) == (9900, 100), c
        s = run("part", plan("/list", [{"kind": "json_schema", "schema": "order", "name": "форма", "sample": 0.1}], 1000, 10), threads)
        c = rows(s)["форма"]
        assert 4 <= c["failed"] <= 16 and 850 <= c["passed"] <= 1150 and sum(c[k] for k in ("passed", "failed", "skipped")) == 10000, c
        text = json.dumps(s)
        assert '"/items/1/price"' in text and '"condition": "type"' in text, "места нарушения нет в сводке"

@check
def by_status():
    cases = [{"status": "200", "contentType": "application/json", "schema": "order"}, {"status": "201"}]
    c = list(rows(run("status", plan("/status", [{"kind": "json_schema", "responses": cases}], 500, 2, (200, 404)))).values())[0]
    assert (c["passed"], c["failed"], c["skipped"]) == (500, 0, 500), c

@check
def budget():
    s = run("budget", plan("/large", [{"kind": "json_schema", "schema": "loop"}], 100, 2, schemas={"loop": {"$ref": "#"}}))
    c = list(rows(s).values())[0]
    assert (c["failed"], c["skipped"]) == (0, 200), c
    assert [(x["fn"], x["kind"], x["count"]) for x in s["expression_failures"]] == [("json_schema", "budget", 200)], s["expression_failures"]

@check
def unknown_word():
    out = run("word", plan("/list", [{"kind": "json_schema", "schema": "a"}], 10, 1, schemas={"a": {"properties": {"x": {"contains": {}}}}}), code=2)
    assert "/properties/x/contains" in out, out

@check
def cost():
    def go(name, checks):
        g = run(name, plan("/large", checks, 1000, 10))["generator"]
        return {k: g[k] for k in g if "cpu" in k or "rss" in k}
    print("ответ %d байт, 1000/с, 1 поток" % len(LARGE))
    print("  статус:       %s" % go("c0", [{"kind": "body_size", "min": 1}]))
    print("  разбор JSON:  %s" % go("c1", [{"kind": "content_type", "expected": "json"}]))
    print("  схема:        %s" % go("c2", [{"kind": "json_schema", "schema": "order"}]))
    print("  схема, 0.1:   %s" % go("c3", [{"kind": "json_schema", "schema": "order", "sample": 0.1}]))

print("%d прошли: %s" % (len(passed), " ".join(passed)))
if failed: print("упали: %s" % " ".join(failed))
sys.exit(1 if failed else 0)

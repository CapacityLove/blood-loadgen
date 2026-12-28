#!/usr/bin/env python3
"""Тексты ошибок в сводке (3.58): oracle/error-text/check.py ДВИЖОК. Рабочая папка — WORK."""
import itertools, json, os, socket, subprocess, sys, threading, zlib

ENGINE, W = os.path.abspath(sys.argv[1]), os.path.abspath(os.environ.get("WORK", "/tmp/error-text-oracle"))
PORT = 21742
CANARY = "CANARY-7f3a91-secret"
os.makedirs(W, exist_ok=True)
failed, passed, turn = [], [], itertools.count()

def reply(path):
    n = next(turn)
    say = lambda text: json.dumps({"error": {"message": text}}).encode()
    if path == "/order": return 500, say("Lock wait timeout exceeded for order %d" % (1000000 + n)), ""
    if path == "/many": return 500, say("fault of kind " + "abcdefghij"[n % 10] * 3 + "klmno"[n // 10 % 5] * 2), ""
    if path == "/token": return 400, say("aa " * (55 + n % 12) + "caller " + CANARY + " is unknown"), ""
    if path == "/html": return 502, b"<html>bad gateway</html>", ""
    if path == "/long": return 500, say("x " * 40000), ""
    if path == "/gzip":
        z = zlib.compressobj(wbits=31); return 503, z.compress(say("packed away")) + z.flush(), "Content-Encoding: gzip\r\n"
    if path == "/price": return 200, b'{"price": %d}' % (n % 7), ""
    return 200, b'{"ok": true}' + b" " * 100000, ""

def serve(c):
    buf = b""
    try:
        while True:
            while b"\r\n\r\n" not in buf:
                part = c.recv(65536)
                if not part: return
                buf += part
            head, buf = buf.split(b"\r\n\r\n", 1)
            code, data, more = reply(head.split(b" ")[1].decode())
            c.sendall(("HTTP/1.1 %d X\r\nContent-Type: application/json\r\n%sContent-Length: %d\r\n\r\n" % (code, more, len(data))).encode() + data)
    except OSError: pass

def listen():
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", PORT)); s.listen(512)
    while True: threading.Thread(target=serve, args=(s.accept()[0],), daemon=True).start()
threading.Thread(target=listen, daemon=True).start()

def plan(path, rate, seconds, step, **x):
    op = {"id": "op", "deploymentId": "d", "method": "GET", "path": path, "expectedStatuses": [200], "headers": {}, "responseChecks": [], "businessRefusals": [], "maxResponseBytes": 10485760}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"},
        "targets": {"d": "http://127.0.0.1:%d" % PORT}, "operations": [op],
        "workflows": [{"id": "w", "deploymentId": "d", "operationId": "w", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 400, "drainSeconds": 10,
            "phases": [{"id": "peak", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": rate * 1000, "rateMilli": rate * 1000, "measure": True}],
            "program": {"id": "w", "name": "w", "steps": [{"stepId": "a", "operationId": "op", "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **step}]}}], **x}

def sh(*args, threads=1, env=None):
    out = subprocess.run([ENGINE, *args], capture_output=True, text=True, timeout=120, env={**os.environ, "LOADGEN_THREADS": str(threads), **(env or {})})
    assert CANARY not in out.stdout + out.stderr, "секрет виден"
    return out

def run(name, p, *flags, threads=1, env=None):
    global turn
    turn = itertools.count()
    path = lambda ext: os.path.join(W, name + ext)
    json.dump(p, open(path(".json"), "w"))
    out = sh("run", "--plan", path(".json"), "--summary", path(".sum"), *flags, threads=threads, env=env)
    assert os.path.exists(path(".sum")), out.stderr[-600:]
    text = open(path(".sum")).read()
    assert CANARY not in text, "секрет виден"
    return json.loads(text)

def texts(s): row = s["failures"][0]; return row, row.get("texts", []), row.get("texts_other", 0)
def check(f):
    try: f(); passed.append(f.__name__)
    except Exception as e: failed.append(f.__name__); print("DIFF %s: %s: %s" % (f.__name__, type(e).__name__, str(e)[:900]))
TOLD = {"errorText": "/error/message"}

@check
def ten_thousand_orders():
    for threads in (1, 4):
        row, t, other = texts(run("order", plan("/order", 1000, 10, TOLD), threads=threads))
        assert row["failed"] == 10000 and t == [{"reason": "500", "text": "Lock wait timeout exceeded for order *", "count": 10000}] and other == 0, (row["failed"], t, other)

@check
def fifty_texts():
    for threads in (1, 4):
        row, t, other = texts(run("many", plan("/many", 1000, 3, TOLD), threads=threads))
        assert len(t) == 5 and other > 0 and sum(x["count"] for x in t) + other == row["failed"] == 3000, (t, other, row["failed"])

@check
def two_parts():
    whole = run("whole", plan("/many", 500, 4, TOLD))
    files = []
    for i, cut in enumerate(("0:1/2", "1/2:1")):
        run("part-%d" % i, plan("/many", 500, 4, TOLD, executionSegment=cut, executionSegmentSequence="0,1/2,1"), "--run-id", "same")
        files.append(os.path.join(W, "part-%d.sum" % i))
    out = sh("merge", "--out", os.path.join(W, "sum.json"), *files)
    assert out.returncode == 0, out.stderr
    row, t, other = texts(json.load(open(os.path.join(W, "sum.json"))))
    assert len(t) == 5 and sum(x["count"] for x in t) + other == row["failed"] == texts(whole)[0]["failed"], (t, other, row["failed"])

@check
def secret_on_the_edge():
    p = plan("/token", 200, 3, TOLD, requiredSecretEnv=["CAPACITYLAB_SECRET_1"], secrets=[{"operationId": "op", "name": "k", "env": "CAPACITYLAB_SECRET_1", "placement": {"kind": "header", "name": "X-Key"}}])
    keys = os.path.join(W, "keys.json"); json.dump({"CAPACITYLAB_SECRET_1": CANARY}, open(keys, "w"))
    row, t, other = texts(run("token", p, "--secrets", keys))
    assert t and all(len(x["text"].encode()) <= 200 and "CANARY" not in x["text"] for x in t), t
    assert any("[redacted:*]" in x["text"] for x in t), t

@check
def nothing_to_tell():
    for path in ("/html", "/long"):
        row, t, other = texts(run(path[1:], plan(path, 100, 2, TOLD)))
        assert row["failed"] == 200 and not t and not other, (path, t, other)
    row, t, other = texts(run("off", plan("/order", 100, 2, {})))
    assert "texts" not in row and "texts_other" not in row, row

@check
def packed():
    row, t, other = texts(run("gzip", plan("/gzip", 100, 2, {**TOLD, "http": {"compression": {"accept": ["gzip"]}}})))
    assert t == [{"reason": "503", "text": "packed away", "count": 200}], t

@check
def failed_check():
    price = {"kind": "json_pointer_equals", "pointer": "/price", "expected": 990, "name": "цена"}
    row, t, _ = texts(run("price", plan("/price", 100, 2, {**TOLD, "checks": [price]})))
    assert t == [{"reason": "check", "text": "expected /price == *, got *", "count": 200}], t
    row, t, _ = texts(run("price", plan("/price", 100, 2, {**TOLD, "errorValues": False, "checks": [price]})))
    assert t == [{"reason": "check", "text": "expected /price == *", "count": 200}], t

@check
def good_answer_is_not_kept():
    """Тело успешного ответа не хранится: память та же, что без настройки."""
    rss = [run("good", plan("/good", 300, 3, x))["generator"]["rss_max_mb"] for x in ({}, TOLD)]
    assert rss[1] < rss[0] * 1.2 + 2, rss

print("%d прошли%s" % (len(passed), "" if not failed else ", расходятся: " + ", ".join(failed)))
sys.exit(1 if failed else 0)

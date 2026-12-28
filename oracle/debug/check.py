#!/usr/bin/env python3
"""Журнал одного пользователя (1.55): oracle/debug/check.py ДВИЖОК. Рабочая папка — WORK. Код возврата не ноль — расхождение."""
import json, os, signal, socket, stat, subprocess, sys, threading, time

ENGINE, W = os.path.abspath(sys.argv[1]), os.path.abspath(os.environ.get("WORK", "/tmp/debug-oracle"))
HERE = os.path.dirname(os.path.abspath(__file__)); PORT = 21730
SCHEMA = json.load(open(os.path.join(HERE, "../../testdata/debug-journal.schema.json")))
CANARY = "CANARY-7f3a91-secret"
os.makedirs(W, exist_ok=True)
heads, failed, passed = [], [], []

def reply(path, body):
    """Ответ сервера: статус, заголовки, тело."""
    js = [("Content-Type", "application/json")]
    if path.startswith("/bad"): return 400, js, b'{"error": "total must be a number", "token": "%s"}' % CANARY.encode()
    if path.startswith("/login"): return 200, js + [("Set-Cookie", "sid=%s; Path=/" % CANARY)], b'{"access_token": "%s-t", "id": 7}' % CANARY.encode()
    if path.startswith("/big"): return 200, [("Content-Type", "text/plain")], b"b" * 5242880
    if path.startswith("/page"): return 200, [("Content-Type", "text/plain")], b"p" * 65536
    if path.startswith("/bin"): return 200, [("Content-Type", "image/png")], bytes(range(256))
    if path.startswith("/slow"): time.sleep(3)
    return 200, js, b'{"ok": true}'

def serve(c):
    buf = b""
    try:
        while True:
            while b"\r\n\r\n" not in buf:
                part = c.recv(65536)
                if not part: return
                buf += part
            head, buf = buf.split(b"\r\n\r\n", 1)
            lines = head.decode().split("\r\n")
            pairs = [tuple(x.split(": ", 1)) for x in lines[1:]]
            size = int(dict((k.lower(), v) for k, v in pairs).get("content-length", 0))
            while len(buf) < size: buf += c.recv(65536)
            body, buf = buf[:size], buf[size:]
            heads.append((lines[0], pairs, body))
            code, more, data = reply(lines[0].split(" ")[1], body)
            c.sendall(("HTTP/1.1 %d X\r\n" % code + "".join("%s: %s\r\n" % h for h in more) + "Content-Length: %d\r\n\r\n" % len(data)).encode() + data)
    except OSError: pass

def listen():
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", PORT)); s.listen(64)
    while True: threading.Thread(target=serve, args=(s.accept()[0],), daemon=True).start()
threading.Thread(target=listen, daemon=True).start()

def valid(v, s, at="$"):
    """Ровно те слова JSON Schema, которыми написана схема журнала."""
    if "$ref" in s: return valid(v, SCHEMA["$defs"][s["$ref"].split("/")[-1]], at)
    kinds = {"object": dict, "array": list, "string": str, "boolean": bool, "integer": int, "number": (int, float)}
    if "type" in s:
        ok = isinstance(v, kinds[s["type"]]) and (s["type"] == "boolean" or not isinstance(v, bool))
        assert ok, "%s: не %s" % (at, s["type"])
    assert "enum" not in s or v in s["enum"], "%s: %r вне списка" % (at, v)
    if isinstance(v, dict):
        for k in s.get("required", []): assert k in v, "%s: нет %s" % (at, k)
        for k, x in v.items():
            if k in s.get("properties", {}): valid(x, s["properties"][k], at + "." + k)
            else: assert s.get("additionalProperties", True), "%s: лишнее поле %s" % (at, k)
    if isinstance(v, list):
        for i, x in enumerate(v): valid(x, s.get("items", {}), "%s[%d]" % (at, i))

def op(id, path, method="GET", **x):
    return {"id": id, "deploymentId": "d", "method": method, "path": path, "expectedStatuses": [200], "headers": {}, "responseChecks": [], "businessRefusals": [], "maxResponseBytes": 10485760, **x}
OPS = [op("login", "/login", "POST", headers={"Content-Type": "application/json"}, body={"kind": "json", "value": {"user": "ann", "password": CANARY}}), op("list", "/list"),
    op("bad", "/bad/{id}", "POST", headers={"Content-Type": "application/json"}, body={"kind": "json", "value": {"total": "19.90", "currency": "EUR"}}),
    op("big", "/big"), op("page", "/page"), op("bin", "/bin"), op("slow", "/slow")]
def step(id, operation, **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def leaf(w, id):
    import hashlib
    return f"{w[:20]}_{id[:20]}_" + hashlib.sha256(json.dumps([w, id], separators=(",", ":")).encode()).hexdigest()

def plan(steps, debug=None, target=None, program=None, **x):
    flow = {"id": "checkout", "deploymentId": "d", "operationId": "checkout", "role": "load", "arrivals": {"kind": "once"}, "maxInFlight": 1, "drainSeconds": 10,
        "phases": [{"id": "s", "startsAfterSeconds": 0, "durationSeconds": 1, "startRateMilli": 1000, "rateMilli": 1000, "measure": True}],
        "program": program or {"id": "checkout", "name": "checkout", "steps": steps}}
    p = {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"},
        "targets": {"d": target or "http://127.0.0.1:%d" % PORT}, "operations": OPS, "workflows": [flow], **x}
    if debug: p["debug"] = debug; p["requires"] = ["debug.single-user"]
    return p

def run(name, p, *flags, journal=True, stop=0, code=0):
    for f in (name + ".jsonl", name + ".sum"):
        if os.path.exists(os.path.join(W, f)): os.remove(os.path.join(W, f))
    path = lambda ext: os.path.join(W, name + ext)
    json.dump(p, open(path(".json"), "w"))
    cmd = [ENGINE, "run", "--plan", path(".json"), "--summary", path(".sum"), *flags] + (["--debug-journal", path(".jsonl")] if journal else [])
    child = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if stop: time.sleep(stop); child.send_signal(signal.SIGTERM)
    out, err = child.communicate(timeout=60)
    assert child.returncode == code, "%s: код %d: %s%s" % (name, child.returncode, out[-300:], err[-600:])
    rows = []
    if journal and code != 2:
        text = open(path(".jsonl"), encoding="utf-8").read()
        assert text.endswith("\n")
        rows = [json.loads(x) for x in text.splitlines()]
        for i, r in enumerate(rows):
            valid(r, SCHEMA); valid(r, SCHEMA["$defs"][r["type"]], r["type"])
            assert r["seq"] == i, "seq %d на месте %d" % (r["seq"], i)
        assert CANARY not in text and CANARY not in out + err, "секрет виден"
        assert rows[-1]["type"] == "end" and rows[-1]["records"] == len(rows)
    summary = json.load(open(path(".sum"))) if os.path.exists(path(".sum")) else None
    return rows, summary, out + err
def kinds(rows): return [r["type"] for r in rows]
def requests(rows): return [r for r in rows if r["type"] == "request"]
def check(f):
    try: f(); passed.append(f.__name__)
    except Exception as e: failed.append(f.__name__); print("DIFF %s: %s: %s" % (f.__name__, type(e).__name__, e))

THREE = [step("login", "login", outputs={"token": "$response.body#/access_token", "id": "$response.body#/id"}), step("list", "list", parameters=[{"in": "header", "name": "Authorization", "value": "Bearer {$steps.login.outputs.token}"}]),
    step("pay", "bad", parameters=[{"in": "path", "name": "id", "value": "7"}])]

@check
def three_steps():
    rows, summary, _ = run("three", plan(THREE, {"mode": "full"}))
    assert kinds(rows) == ["journal", "iteration_start", "vars", "request", "step_end", "vars"] + ["request", "step_end"] * 2 + ["iteration_end", "end"], kinds(rows)
    kept = {v["name"]: v["value"] for v in rows[5]["set"]}
    assert kept.pop("$cookies.sid").startswith("[redacted:") and kept.pop("$steps.login.outputs.token").startswith("[redacted:") and kept == {"$steps.login.outputs.id": 7}, rows[5]
    assert stat.S_IMODE(os.stat(os.path.join(W, "three.jsonl")).st_mode) == 0o600
    login, first, pay = requests(rows)
    assert (pay["status"], pay["outcome"], pay["reason"], pay["template"]) == (400, "failed", "400", "/bad/{id}"), pay
    assert json.loads(pay["sent"]["body"]["text"]) == {"total": "19.90", "currency": "EUR"}, pay["sent"]
    assert "total must be a number" in pay["received"]["body"]["text"]
    assert [r["call"] for r in requests(rows)] == [1, 2, 3] and first["conn"]["reused"] and not login["conn"]["reused"]
    assert login["conn"] == {"reused": False, "protocol": "http/1.1", "remote": "127.0.0.1:%d" % PORT}, login["conn"]
    ends = [r for r in rows if r["type"] == "step_end"]
    assert ends[0]["outputs"]["id"] == 7 and ends[0]["outputs"]["token"].startswith("[redacted:"), ends[0]
    assert (ends[2]["outcome"], ends[2]["reason"]) == ("failed", "400"), ends[2]
    last = rows[-2]
    assert (last["outcome"], last["failed_step"]) == ("failed", "pay"), last

@check
def wire_headers():
    heads.clear()
    rows, _, _ = run("wire", plan(THREE, {"mode": "headers"}))
    assert len(heads) == 3
    for (_, sent, _), r in zip(heads, requests(rows)):
        got = [tuple(h) for h in r["sent"]["headers"]]
        assert [h[0] for h in got] == [h[0] for h in sent], (got, sent)
        for a, b in zip(got, sent): assert a == b or "[redacted:" in a[1], (a, b)
        assert "body" not in r["sent"] or r["sent"]["body"]["omitted"] == "mode"
        assert "text" not in r["received"]["body"]

def samples(hist):
    """Число замеров гистограммы, у набора гистограмм — каждой."""
    if isinstance(hist, dict) and "counts" in hist: return sum(hist["counts"]) + hist.get("zero", 0)
    return {k: samples(v) for k, v in hist.items()} if isinstance(hist, dict) else None

@check
def same_requests():
    def seen(debug):
        heads.clear()
        p = plan(THREE, debug); rows, s, _ = run("same", p, "--run-id", "run_same", journal=debug is not None)
        def bare(x):
            """Счётчики, статусы, причины и байты; у фаз точки вместо измеренных миллисекунд — сколько их (у одиночного числа — есть ли оно), у гистограмм времени — число замеров. Номер трассы у каждого прогона свой."""
            if isinstance(x, dict) and "phases" in x: x = {**x, "phases": {name: len(v) if isinstance(v, list) else v is not None for name, v in x["phases"].items()}}
            if isinstance(x, dict): return {**{k + " замеров": samples(v) for k, v in x.items() if "hist" in k}, **{k: bare(v) for k, v in x.items() if k != "trace_id" and not any(w in k for w in ("_ms", "hist", "_at", "cpu", "rss", "latency", "duration", "exemplars", "generator", "seconds", "series", "capabilities", "wall", "achieved", "rps"))}}
            return [bare(v) for v in x] if isinstance(x, list) else x
        return [(line, [h for h in pairs if h[0].lower() != "traceparent"], body) for line, pairs, body in heads], bare(s)
    a, b = seen(None), seen({"mode": "full"})
    assert a[0] == b[0], (a[0], b[0])
    assert a[1] == b[1], [(k, a[1].get(k), b[1].get(k)) for k in set(a[1]) | set(b[1]) if a[1].get(k) != b[1].get(k)]

@check
def big_body():
    rows, _, _ = run("big", plan([step("big", "big"), step("bin", "bin")], {"mode": "full"}))
    big, png = requests(rows)
    b = big["received"]["body"]
    assert (big["outcome"], b["bytes"], len(b["text"]), b["truncated"]) == ("ok", 5242880, 65536, True), {k: v for k, v in b.items() if k != "text"}
    assert png["received"]["body"]["omitted"] == "binary" and len(png["received"]["body"]["sha256"]) == 64

@check
def journal_limit():
    controls = {"maxVisits": 1000, "schedule": {"kind": "dependencies", "steps": []}, "repetition": {"kind": "times", "maxItems": 500, "times": 500}, "beforeSeconds": 0, "afterSeconds": 0, "onSuccess": [], "onFailure": []}
    node = {"kind": "request", "successCriteria": [], "controls": controls, "request": step("page", "page")}
    program = {"id": "checkout", "name": "checkout", "inputs": {}, "steps": [{**node["request"], "stepId": leaf("checkout", "page"), "maxExecutions": 1000}], "program": {"entry": "checkout",
        "workflows": {"checkout": {"inputs": {}, "inputSchema": {"type": "object", "properties": {}}, "steps": [node], "outputs": {}}},
        "limits": {"maxRequests": 1000, "maxTransitions": 10000, "maxDepth": 16, "maxConcurrency": 8, "maxDurationSeconds": 60, "maxValueBytes": 65536, "maxDataBytes": 1048576}}}
    rows, summary, _ = run("limit", plan([], {"mode": "full"}, program=program))
    size = os.path.getsize(os.path.join(W, "limit.jsonl"))
    assert size <= 10485760 and rows[-1]["dropped"] > 0 and rows[-1]["truncated"], (size, rows[-1])
    assert summary["requests"] == 500, summary["requests"]

@check
def interrupted():
    rows, _, _ = run("stop", plan([step("slow", "slow")], {"mode": "full"}), stop=1)
    assert rows[-1]["outcome"] == "stopped", rows[-1]
    assert requests(rows)[0]["outcome"] in ("interrupted", "ok"), requests(rows)

@check
def refusals():
    p = plan(THREE, {"mode": "full"})
    open(os.path.join(W, "old.jsonl"), "w").write("старое")
    json.dump(p, open(os.path.join(W, "old.json"), "w"))
    def go(p, *flags):
        json.dump(p, open(os.path.join(W, "old.json"), "w"))
        r = subprocess.run([ENGINE, "run", "--plan", os.path.join(W, "old.json"), "--summary", os.path.join(W, "old.sum"), *flags], capture_output=True, text=True)
        return r.returncode, r.stdout + r.stderr
    code, text = go(p, "--debug-journal", os.path.join(W, "old.jsonl"))
    assert code == 2 and "file exists" in text and open(os.path.join(W, "old.jsonl")).read() == "старое", (code, text)
    code, text = go(plan(THREE), "--debug-journal", os.path.join(W, "none.jsonl"))
    assert code == 2 and "no debug block" in text and not os.path.exists(os.path.join(W, "none.jsonl")), (code, text)
    p["workflows"][0]["arrivals"] = {"kind": "open"}
    code, text = go(p)
    assert code == 2 and "debug_needs_single_pass" in text, (code, text)

@check
def http2():
    key, cert, seen, server = (os.path.join(W, x) for x in ("h2.key", "h2.pem", "h2.seen", "h2"))
    subprocess.run(["go", "build", "-o", server, os.path.join(HERE, "h2.go")], check=True, env={**os.environ, "GOFLAGS": "", "GO111MODULE": "off"})
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", key, "-out", cert, "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], check=True, capture_output=True)
    if os.path.exists(seen): os.remove(seen)
    child = subprocess.Popen([server, "127.0.0.1:%d" % (PORT + 1), cert, key, seen]); time.sleep(0.5)
    try: rows, _, _ = run("h2", plan([step("list", "list", parameters=[{"in": "header", "name": "X-Many", "value": "one"}]), step("pay", "bad", parameters=[{"in": "path", "name": "id", "value": "7"}])], {"mode": "full"}, target="https://127.0.0.1:%d" % (PORT + 1)), "--ca-cert", cert)
    finally: child.terminate()
    got = [json.loads(x) for x in open(seen)]
    assert len(got) == 2 and all(g["proto"] == "HTTP/2.0" for g in got), got
    for g, r in zip(got, requests(rows)):
        assert r["conn"]["protocol"] == "h2"
        mine = {}
        for k, v in r["sent"]["headers"]: mine.setdefault(k, []).append(v)
        assert mine == g["headers"], (mine, g["headers"])

@check
def untraced():
    """Шаг с trace: off помечен: на сервере этой трассы нет."""
    rows, _, _ = run("untraced", plan([step("list", "list"), step("pay", "bad", parameters=[{"in": "path", "name": "id", "value": "7"}], http={"trace": "off"})], {"mode": "headers"}))
    assert [r.get("trace_sent") for r in requests(rows)] == [None, False]

print("%d прошли: %s" % (len(passed), " ".join(passed)))
if failed: print("упали: %s" % " ".join(failed))
sys.exit(1 if failed else 0)

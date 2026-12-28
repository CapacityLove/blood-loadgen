#!/usr/bin/env python3
"""Порог по проверкам (3.59): oracle/check-slo/check.py ДВИЖОК. Рабочая папка — WORK."""
import itertools, json, os, socket, subprocess, sys, threading

ENGINE, W = os.path.abspath(sys.argv[1]), os.path.abspath(os.environ.get("WORK", "/tmp/check-slo-oracle"))
PORT = 21743
os.makedirs(W, exist_ok=True)
failed, passed, turn = [], [], itertools.count()

def reply(path):
    """Каждый пятидесятый ответ без цены."""
    return 200, b'{"ok": true}' if next(turn) % 50 == 49 else b'{"price": 5}', ""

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

def slo(*limits, window=0, **x): return {"stopConditions": {"windowSeconds": window or 60, "conditions": [{"label": "c%d" % i, "bounds": [], **y, **x} for i, y in enumerate(limits)]}}
def share(value, check=None): return {"limits": [{"metric": "checks", "stat": "share", "op": "lt", "value": value, **({"check": check} if check else {})}]}
PRICE = {"checks": [{"kind": "json_pointer_equals", "pointer": "/price", "expected": 5, "name": "price", "severity": "warn"}, {"kind": "json_pointer_equals", "pointer": "/nothing", "expected": 1, "name": "never", "severity": "warn", "when": {"kind": "expression", "tokens": [{"kind": "reference", "expression": "$statusCode"}, {"kind": "literal", "value": 404}, {"kind": "operator", "op": "=="}]}}]}
SEGMENTS = {"executionSegmentSequence": "0,1/2,1"}

def sh(*args, threads=1):
    return subprocess.run([ENGINE, *args], capture_output=True, text=True, timeout=120, env={**os.environ, "LOADGEN_THREADS": str(threads)})

def run(name, p, *flags, threads=1):
    global turn
    turn = itertools.count()
    path = lambda ext: os.path.join(W, name + ext)
    json.dump(p, open(path(".json"), "w"))
    if os.path.exists(path(".sum")): os.remove(path(".sum"))
    out = sh("run", "--plan", path(".json"), "--summary", path(".sum"), "--fail-on-slo", *flags, threads=threads)
    assert os.path.exists(path(".sum")), out.stderr[-600:]
    return out.returncode, json.load(open(path(".sum")))

def check(f):
    try: f(); passed.append(f.__name__)
    except Exception as e: failed.append(f.__name__); print("DIFF %s: %s: %s" % (f.__name__, type(e).__name__, str(e)[:900]))

@check
def two_percent():
    for threads in (1, 4):
        code, s = run("checks", plan("/", 500, 6, PRICE, **slo(share(0.01))), threads=threads)
        assert code == 3 and s["failed_rate"] == 0 and s["stages"][0]["judged_checks"] == [{"passed": 2940, "failed": 60}], (threads, code, s["stages"][0].get("judged_checks"))
        code, s = run("errors", plan("/", 500, 6, PRICE, **slo({"errorRatio": 0.05})), threads=threads)
        assert code == 0 and "judged_checks" not in s, (threads, code)

@check
def named():
    code, s = run("named", plan("/", 500, 6, PRICE, **slo(share(0.05, "price"), share(0.01, "price"))))
    assert code == 3 and s["stages"][0]["judged_checks"] == [{"name": "price", "passed": 2940, "failed": 60}], (code, s["stages"][0].get("judged_checks"))

@check
def too_few_and_never():
    code, s = run("few", plan("/", 20, 5, PRICE, **slo(share(0.01, "price"))))
    assert code == 10, code
    code, s = run("never", plan("/", 200, 5, PRICE, **slo(share(0.01, "never"))))
    assert code == 10 and s["stages"][0]["judged_checks"] == [{"name": "never", "passed": 0, "failed": 0}], (code, s["stages"][0].get("judged_checks"))

@check
def soft_condition():
    code, s = run("soft", plan("/", 500, 6, PRICE, **slo(share(0.01), severity="warn")))
    assert code == 0, code

@check
def window_stops():
    for threads in (1, 4):
        code, s = run("window", plan("/", 500, 30, PRICE, **slo(share(0.01, "price"), window=5)), threads=threads)
        assert code == 3 and s["slo_stop"]["breached"] == ['c0: check "price" failed 2.00% > 1.00%'], (threads, code, s.get("slo_stop"))
        assert s["duration_s"] < 15, s["duration_s"]

@check
def adaptive_hold():
    """Полка нужной длины: провал виден по ходу, судит ведущий поток по счёту всех."""
    for threads in (1, 4):
        code, s = run("hold", plan("/", 500, 40, PRICE, adaptiveHold={"minSeconds": 20}, **slo(share(0.01))), threads=threads)
        assert code == 3 and s["stages"][0]["adaptive_hold"]["end"] == "fail", (threads, code, s["stages"][0].get("adaptive_hold"))
        assert s["duration_s"] < 25, s["duration_s"]

@check
def two_parts():
    p = plan("/", 500, 6, PRICE, **slo(share(0.01), share(0.01, "price"), {**share(0.01, "price"), "operations": ["op"]}))
    want = run("whole", p)[1]
    files = []
    for i, cut in enumerate(("0:1/2", "1/2:1")):
        run("part-%d" % i, {**p, **SEGMENTS, "executionSegment": cut}, "--run-id", "same")
        files.append(os.path.join(W, "part-%d.sum" % i))
    out = sh("merge", "--out", os.path.join(W, "sum.json"), *files)
    assert out.returncode == 0, out.stderr
    got = json.load(open(os.path.join(W, "sum.json")))
    assert [r.get("operation") for r in got["stages"][0]["judged_checks"]] == [None, None, "op"], got["stages"][0]["judged_checks"]
    for a, b in zip([got, *got["stages"]], [want, *want["stages"]]): assert a["judged_checks"] == b["judged_checks"], (a["judged_checks"], b["judged_checks"])

FOLDER = """arazzo: "1.1.0"
info: {title: shop, version: "1"}
sourceDescriptions:
  - {name: shop, url: ./a.yaml, type: openapi}
workflows:
  - workflowId: buy
    summary: buy
    steps:
      - {stepId: cart, operationPath: "{$sourceDescriptions.shop.url}#/paths/~1ok/get", successCriteria: [{condition: "$statusCode == 200"}]}
x-capacitylab-load:
  schema: capacitylab.workload-arazzo/1
  model: {kind: open, nominalRate: 2}
  mix: {buy: 1}
  objective: {kind: none}
  units: {buy: {one: order, many: orders}}
  correlation: {loadRunIdHeader: x-capacitylab-load-run-id, profile: capacitylab_target_telemetry, traceContext: w3c}
  checks:
    buy:
      cart: [{kind: json_pointer_equals, pointer: /price, expected: 5, name: has a price, severity: warn}]
  stop:
    when:
      - {name: price, checks: {name: %s, failed: 1%%}}
      - {name: errors, errors: 5%%}
"""

@check
def from_a_folder():
    """LOAD/ → requires → движок → сводка → вердикт CLI, одна машина и две; нужен EDGE."""
    if not os.environ.get("EDGE"): print("   пропуск: нужен EDGE"); return
    def folder(name, check):
        d = os.path.join(W, name); os.makedirs(d, exist_ok=True)
        open(d + "/s.arazzo.yaml", "w").write(FOLDER % check)
        open(d + "/README.md", "w").write('---\ncapacitylab: "load-folder/1"\napplication: "shop.example.com"\narazzo: "s.arazzo.yaml"\nopenapi: {kind: "none"}\nsecrets: []\n---\nx\n'); return d
    def cli(*args): return subprocess.Popen(["bun", os.environ["EDGE"] + "/cli/enterprise-cli.ts", *args], stdout=-1, stderr=-1, text=True, env={**os.environ, "CAPACITYLAB_ENGINE_BIN": ENGINE})
    target = ["--target", "http://127.0.0.1:%d" % PORT]
    p = cli("check", folder("bad", "has a pric"), *target); o, e = p.communicate()
    assert p.returncode == 2 and "known: has a price" in o + e, (p.returncode, o, e)
    good, code_file, file = folder("good", "has a price"), os.path.join(W, "code"), os.path.join(W, "folder.json")
    for machines in (1, 2):
        for x in (code_file, file):
            if os.path.exists(x): os.remove(x)
        # Окно длиннее прогона: судит конец ступени, а не остановка.
        p = cli("run", good, *target, "--rps", "300", "--duration", "12s", "--stop-window", "1m", "--summary", file, "--gate", *(["--machines", "2", "--listen", "127.0.0.1:21744", "--code-file", code_file] if machines == 2 else []))
        joined = []
        if machines == 2:
            while not os.path.exists(code_file): assert p.poll() is None, p.communicate(); threading.Event().wait(.05)
            joined = [subprocess.Popen([ENGINE, "join", "127.0.0.1:21744", "--code-file", code_file, "--name", "g%d" % i, "--allow-target", "127.0.0.1:%d" % PORT], stdout=-1, stderr=-1) for i in range(2)]
        o, e = p.communicate(timeout=90)
        for j in joined: j.communicate(timeout=30)
        got = json.load(open(file))["stages"][-1]["judged_checks"][0]
        assert p.returncode == 3 and got["name"] == "has a price" and got["passed"] + got["failed"] == 3600 and 60 <= got["failed"] <= 80, (machines, p.returncode, got, o[-900:], e[-900:])

print("%d прошли%s" % (len(passed), "" if not failed else ", расходятся: " + ", ".join(failed)))
sys.exit(1 if failed else 0)

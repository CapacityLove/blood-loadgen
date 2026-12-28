#!/usr/bin/env python3
"""Журнал движка (1.72): oracle/log/check.py ДВИЖОК [ПРЕЖНИЙ_ДВИЖОК]. Рабочая папка — WORK. Код не ноль — расхождение."""
import json, os, re, signal, socket, ssl, stat, subprocess, sys, threading, time

ENGINE, W = os.path.abspath(sys.argv[1]), os.path.abspath(os.environ.get("WORK", "/tmp/log-oracle"))
OLD = os.path.abspath(sys.argv[2]) if len(sys.argv) > 2 else None
PORTS = {"plain": 21750, "new": 21751, "old": 21752}
CANARY = "CANARY-7f3a91-secret"
os.makedirs(W, exist_ok=True)
failed, passed = [], []
CERT, KEY = W + "/cert.pem", W + "/key.pem"
subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-keyout", KEY, "-out", CERT], check=True, capture_output=True)

def serve(c, ctx):
    try:
        if ctx: c = ctx.wrap_socket(c, server_side=True)
        buf = b""
        while True:
            while b"\r\n\r\n" not in buf:
                part = c.recv(65536)
                if not part: return
                buf += part
            head, buf = buf.split(b"\r\n\r\n", 1)
            code = 500 if b"/bad" in head.split(b"\r\n")[0] else 200
            c.sendall(b"HTTP/1.1 %d X\r\nContent-Length: 2\r\n\r\n{}" % code)
    except OSError: pass

def listen(kind):
    ctx = None
    if kind != "plain":
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(CERT, KEY)
        if kind == "new": ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        else:
            ctx.maximum_version = ssl.TLSVersion.TLSv1_2; ctx.set_ciphers("ECDHE-RSA-AES256-GCM-SHA384")
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", PORTS[kind])); s.listen(256)
    while True: threading.Thread(target=serve, args=(s.accept()[0], ctx), daemon=True).start()
for k in PORTS: threading.Thread(target=listen, args=(k,), daemon=True).start()

def plan(kind, rate=5, seconds=1, path="/ok"):
    base = "%s://localhost:%d" % ("http" if kind == "plain" else "https", PORTS[kind])
    flow = {"id": "main", "deploymentId": "d", "operationId": "main", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 200, "drainSeconds": 10, "connections": "per-iteration",
        "phases": [{"id": "s", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": rate * 1000, "rateMilli": rate * 1000, "measure": True}],
        "program": {"id": "main", "name": "main", "steps": [{"stepId": "one", "operationId": "a", "parameters": [{"in": "query", "name": "token", "value": CANARY}], "replacements": [], "successCriteria": [], "outputs": {}}]}}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "targets": {"d": base},
        "operations": [{"id": "a", "deploymentId": "d", "method": "GET", "path": path, "expectedStatuses": [200], "headers": {}, "responseChecks": [], "businessRefusals": [], "maxResponseBytes": 1048576}], "workflows": [flow]}

def run(name, p, *flags, engine=ENGINE, threads=1):
    f, out = "%s/%s.plan.json" % (W, name), "%s/%s.summary.json" % (W, name)
    if os.path.exists(out): os.remove(out)
    json.dump(p, open(f, "w"))
    env = {"PATH": os.environ["PATH"], "LOADGEN_THREADS": str(threads)}
    r = subprocess.run([engine, "run", "--plan", f, "--summary", out, "--ca-cert", CERT, *flags], capture_output=True, text=True, timeout=90, env=env)
    return r, json.load(open(out)) if os.path.exists(out) else None

def check(name, ok, seen=""):
    (passed if ok else failed).append(name)
    print(("прошла  " if ok else "УПАЛА   ") + name + ("" if ok else ": %s" % (seen,)))

r, s = run("tls13", plan("new"), "--log-level", "warn,tls=debug")
lines = r.stderr.splitlines()
hands = [x for x in lines if "tls: handshake done" in x]
check("tls=debug: каждое рукопожатие TLS 1.3 с версией и шифром", r.returncode == 0 and len(hands) == 5 == s["requests"] and all("version=1.3 cipher=TLS_" in x for x in hands), r.stderr)
check("net молчит", not [x for x in lines if " debug " in x and " tls:" not in x], r.stderr)
r, s = run("tls12", plan("old"), "--log-level", "tls=debug", "--log-format", "json")
rows = [json.loads(x) for x in r.stderr.splitlines()]
hands = [x for x in rows if x["msg"] == "handshake done"]
check("TLS 1.2: AES_256_GCM, каждая строка json разбирается", len(hands) == 5 and all(x["version"] == "1.2" and x["cipher"] == "ECDHE_AES_256_GCM" and x["part"] == "tls" and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,3})?Z", x["t"]) for x in hands), r.stderr)

r, s = run("all", plan("plain", path="/bad"), "--log-level", "debug", "--log-format", "json", threads=2)
rows = [json.loads(x) for x in r.stderr.splitlines()]
kinds = {(x["part"], x["msg"]) for x in rows}
check("debug: имя, соединение, итерация", {("dns", "resolved"), ("net", "connected"), ("workflow", "iteration over")} <= kinds, kinds)
check("stdout — только снимки и итог, секрета в журнале нет", all(json.loads(x) for x in r.stdout.splitlines()) and "handshake" not in r.stdout and CANARY not in r.stderr, r.stderr[-300:])

path = W + "/engine.log"
if os.path.exists(path): os.remove(path)
r, s = run("file", plan("plain", rate=3000, seconds=3), "--log-level", "debug", "--log-format", "json", "--log-file", path)
rows = [json.loads(x) for x in open(path)]
debug = [x for x in rows if x["level"] == "debug"]
left = sum(int(x["msg"].split()[0]) for x in rows if "debug lines left out" in x["msg"])
check("файл 0600, stderr пуст", stat.S_IMODE(os.stat(path).st_mode) == 0o600 and r.stderr == "", (oct(os.stat(path).st_mode), r.stderr[:200]))
check("не больше 1000 отладочных строк в секунду, остаток счётчиком", 2000 <= len(debug) <= 6000 and left > 5000, (len(debug), left, s["requests"]))
r, s = run("full", plan("plain"), "--log-level", "debug", "--log-file", "/dev/full")
check("полный диск: сводка есть, код 0", r.returncode == 0 and s and s["requests"] == 5, (r.returncode, r.stderr))
r, s = run("wrong", plan("plain"), "--log-level", "loud")
check("неизвестный уровень — отказ до прогона", r.returncode == 2 and s is None and "unknown level" in r.stderr, (r.returncode, r.stderr))

# Остановка сигналом: две строки, которые были всегда.
def stopped(engine):
    p = plan("plain", seconds=20); json.dump(p, open(W + "/stop.json", "w"))
    c = subprocess.Popen([engine, "run", "--plan", W + "/stop.json", "--summary", W + "/stop.sum"], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    time.sleep(1.5); c.send_signal(signal.SIGTERM)
    return c.communicate(timeout=60)[1], c.returncode
now = stopped(ENGINE)
check("без флагов stderr прежний", now[0].startswith("engine: signal, stopping (a second signal exits at once)\nengine: stop, ") and (not OLD or stopped(OLD) == now), now)
print("прошли %d, упали %d" % (len(passed), len(failed)))
sys.exit(1 if failed else 0)

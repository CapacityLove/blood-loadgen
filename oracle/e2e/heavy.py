"""Тяжёлое сравнение: heavy.py BLOOD GO СЦЕНАРИЙ:ЧАСТОТА…. Генератор на ядрах 0-7, цель на 8-15, движки по очереди. Стенд ставит run.sh; E2E_DIR и E2E_PORT — те же.
Сценарии: keep (соединения живут), fresh (HTTP, соединение на итерацию), tls (HTTPS, соединение на итерацию), slow (ответ 200 мс), body (POST с JSON в 1 КБ и заменой), hold (полка до
вердикта), search (поиск от четверти частоты до неё)."""
import json, os, resource, subprocess, sys, time
blood, go = sys.argv[1:3]; D = os.environ.get("E2E_HEAVY", "/tmp/heavy"); os.makedirs(D, exist_ok=True)
E, PORT = os.environ.get("E2E_DIR", "/tmp/e2e"), int(os.environ.get("E2E_PORT", 19001)) + 4
SEC = 8
def plan(kind, rate, port):
    tls = kind == "tls"
    s = {"stepId": "a", "operationId": "ok", "parameters": [{"in": "query", "name": "ms", "value": "200" if kind == "slow" else "1"}], "replacements": [], "successCriteria": [], "outputs": {}}
    w = {"id": "w", "deploymentId": "target", "operationId": "ok", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 4000, "drainSeconds": 10,
         "phases": [{"id": "up", "startsAfterSeconds": 0, "durationSeconds": 2, "startRateMilli": 100000, "rateMilli": rate * 1000}, {"id": "top", "startsAfterSeconds": 2, "durationSeconds": SEC - 2, "startRateMilli": rate * 1000, "rateMilli": rate * 1000}],
         "program": {"id": "w", "name": "w", "steps": [s]}}
    if kind in ("fresh", "tls"): w["connections"] = "per-iteration"
    extra = {}
    ok = {"method": "GET"}
    if kind == "body":
        ok = {"method": "POST", "body": {"kind": "json", "value": {"user": None, "items": [{"id": i, "name": "товар"} for i in range(24)]}}}; s["replacements"] = [{"target": "/user", "value": "u1"}]
    if kind in ("hold", "search"):
        w["phases"] = [{"id": "top", "startsAfterSeconds": 0, "durationSeconds": 40, "startRateMilli": rate * 1000, "rateMilli": rate * 1000}]
        extra = {"adaptiveHold": {"minSeconds": 20}, "stopConditions": {"windowSeconds": 5, "conditions": [{"label": "p95<250", "bounds": [{"metric": "latency", "percentile": 95, "maxMs": 250}]}]}}
        if kind == "search": extra["search"] = {"fromMilli": rate * 250, "toMilli": rate * 1000, "precision": 0.1}
    return extra | {"schema": "capacitylab.load-plan/1", "compilerVersion": "t", "loadPlanDigest": "sha256:h", "targets": {"target": f"https://localhost:{port + 100}" if tls else f"http://127.0.0.1:{port}"},
        "operations": [{"id": "ok", **ok, "path": "/ok", "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": []}], "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-id"}, "workflows": [w]}
import atexit
t = subprocess.Popen(["taskset", "-c", os.environ.get("TARGET_CORES", "8-15"), f"{E}-target", str(PORT), f"{E}-cert.pem"], stderr=subprocess.DEVNULL); atexit.register(t.kill); time.sleep(.5)
print(f"{'сценарий':<14}{'движок':<8}{'ответов':>9}{'не ушло':>9}{'провал':>8}{'мс p50':>8}{'мс p99':>8}{'опозд. p99':>11}{'CPU с':>8}{'мкс CPU/запрос':>16}{'память МБ':>11}")
for a in sys.argv[3:]:
    kind, rate = a.split(":")
    for name, exe in (("go", go), ("blood", blood)):
        json.dump(plan(kind, int(rate), PORT), open(f"{D}/p.json", "w"))
        r0 = resource.getrusage(resource.RUSAGE_CHILDREN)
        try: p = subprocess.run(["taskset", "-c", os.environ.get("GEN_CORES", "0-7"), exe, "run", "--plan", f"{D}/p.json", "--summary", f"{D}/{kind}{rate}.{name}.json", "--ca-cert", f"{E}-ca.pem"], capture_output=True, text=True, timeout=100)
        except subprocess.TimeoutExpired as e: print(f"{a:<14}{name:<8}не закончил за 100 с:", (e.stderr or b"").decode()[-300:]); continue
        r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
        cpu = r1.ru_utime + r1.ru_stime - r0.ru_utime - r0.ru_stime
        s = json.load(open(f"{D}/{kind}{rate}.{name}.json")); top = s["stages"][-1]
        n = s["requests"]
        print(f"{a:<14}{name:<8}{n:>9}{s['unsent_dispatch'] + s['unsent_slot']:>9}{s['failed_rate']:>8.4f}{s['latency_ms']['med']:>8.2f}{s['latency_ms']['p99']:>8.2f}{top['dispatch_delay_p99_ms']:>11.2f}{cpu:>8.1f}{1e6 * cpu / max(n, 1):>16.1f}{s['generator']['rss_max_mb']:>11.0f}", [x["adaptive_hold"]["end"] for x in s["stages"] if "adaptive_hold" in x] or "", p.stderr.strip()[-120:], flush=True)

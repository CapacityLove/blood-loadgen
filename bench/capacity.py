#!/usr/bin/env python3
"""Лестницы ёмкости одной машины: python3 capacity.py ДВИЖОК ЦЕЛЬ МАШИНА РЕГИОН >> blood-<версия>.jsonl

ЦЕЛЬ — https-адрес своего сервера на другой, заведомо более крупной машине: `/small` отвечает 1 КиБ, `/big` — 100 КиБ,
`/hold` держит ответ 30 с. МАШИНА — имя машины: у пяти разных машин имена разные. Строку на ступень читает
`bun scripts/capacity-table.ts` сервиса. LADDERS, FROM (с чего начать, запросов/с на ядро), HOLD, GROWTH — для пробы."""
import datetime, json, os, subprocess, sys, tempfile
engine, target, machine, region = sys.argv[1:5]
cpus = os.cpu_count(); memory = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**20)
hold = int(os.environ.get("HOLD", 60)); growth = float(os.environ.get("GROWTH", 1.1)); start = float(os.environ.get("FROM", 500))
version = subprocess.run([engine, "version"], capture_output=True, text=True).stdout.strip() or "unknown"
# Лестница: путь, соединения, первая ступень на ядро в запросах/с.
LADDERS = {"keep": ("/small", "shared", start), "tls": ("/small", "per-iteration", start / 5), "hold": ("/hold", "shared", start / 5), "body": ("/big", "shared", start / 10)}

def plan(path, connections, rate):
    phase = lambda id, after, seconds, **x: {"id": id, "startsAfterSeconds": after, "durationSeconds": seconds, "startRateMilli": round(rate * 1000), "rateMilli": round(rate * 1000), **x}
    step = {"stepId": "a", "operationId": "a", "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}}
    warm = 35 if path == "/hold" else 5
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "bench", "loadPlanDigest": "sha256:capacity", "targets": {"target": target},
        "operations": [{"id": "a", "method": "GET", "path": path, "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": []}],
        "requiredSecretEnv": [], "secrets": [], "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"},
        "workflows": [{"id": "w", "deploymentId": "target", "operationId": "a", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 50000, "drainSeconds": 35, "connections": connections,
            "phases": [phase("warm", 0, warm, measure=False), phase("hold", warm, hold)], "program": {"id": "w", "name": "w", "steps": [step]}}]}

def rung(ladder, rate):
    """Показанное ступенью и почему она не засчитана."""
    path, connections, _ = LADDERS[ladder]
    with tempfile.TemporaryDirectory() as d:
        json.dump(plan(path, connections, rate), open(f"{d}/p", "w"))
        ran = subprocess.run([engine, "run", "--plan", f"{d}/p", "--summary", f"{d}/s", "--run-id", "capacity", *os.environ.get("ENGINE_FLAGS", "").split()], capture_output=True, text=True)
        if not os.path.exists(f"{d}/s"): return 0, "run: " + ran.stderr.strip()[-200:]
        s = json.load(open(f"{d}/s"))
    x = next((x for x in s.get("stages", []) if x["id"] == "hold"), None)
    if x is None: return 0, "run: " + ran.stderr.strip()[-200:]
    unsent = x.get("unsent_dispatch", 0) + x.get("unsent_slot", 0); tail = [t for t in s.get("timeline", []) if t["t_s"] >= hold / 2]
    value = {"keep": x["requests"] / x["duration_s"], "tls": x.get("new_conns", 0) / x["duration_s"], "hold": max((t.get("open_conns", 0) for t in tail), default=0), "body": x.get("bytes_in", 0) * 8e-6 / x["duration_s"]}[ladder]
    if x.get("causes"): return value, x["causes"][0]["code"]
    if x["failed_rate"] > 0.001: return value, "target"
    if unsent > 0.001 * x.get("planned", x["requests"]): return value, "unsent"
    if x.get("dispatch_delay_p99_ms", 0) > 5: return value, "dispatch"
    return value, None

for ladder in os.environ.get("LADDERS", ",".join(LADDERS)).split(","):
    rate = LADDERS[ladder][2] * cpus; bad = None
    while bad is None and rate < 100000:
        value, bad = rung(ladder, rate)
        print(json.dumps({"engine": "go" if os.environ.get("ENGINE") == "go" else "blood", "version": version, "measured_at": datetime.date.today().isoformat(), "region": region, "machine": machine, "cpus": cpus, "memory_mb": memory,
            "ladder": ladder, "value": round(value, 2), "valid": bad is None, **({"reason": bad} if bad else {})}), flush=True)
        rate *= growth
    # Кончилась цель, а не машина: замер ничего не говорит о генераторе.
    if bad == "target": sys.exit(f"{ladder}: the target gave out at {rate / growth:.0f}/s: take a larger one")

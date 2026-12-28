"""Приёмка этапа 0 на живом движке: check.py LOADGEN [имя…]. Go этого не умеет, поэтому сверять не с кем: цель и ожидания — здесь."""
import hashlib, subprocess, asyncio, json, os, sys, tempfile, threading, urllib.parse, collections
B = os.path.abspath(sys.argv[1]); only = sys.argv[2:]; tmp = tempfile.mkdtemp()
hits = []  # (время, путь, параметры)
seen = collections.Counter()

async def serve(r, w):
    try:
        while True:
            head = (await r.readuntil(b"\r\n\r\n")).decode()
            size = next((int(x.split(":")[1]) for x in head.split("\r\n") if x.lower().startswith("content-length:")), 0)
            if size: await r.readexactly(size)
            url = urllib.parse.urlsplit(head.split(" ")[1]); q = dict(urllib.parse.parse_qsl(url.query))
            hits.append((asyncio.get_running_loop().time(), url.path, q))
            if q.get("ms"): await asyncio.sleep(int(q["ms"]) / 1000)
            # `freeze=2-12`: цель замирает с 2-й по 12-ю секунду от первого запроса.
            if q.get("freeze"):
                f, t = map(float, q["freeze"].split("-")); at = asyncio.get_running_loop().time() - hits[0][0]
                if f <= at < t: await asyncio.sleep(t - at)
            # `codes` — ответы по кругу: для каждого `k` свой счёт.
            codes = q.get("codes", "200").split(","); seen[q.get("k")] += 1
            code = int(codes[(seen[q.get("k")] - 1) % len(codes)])
            body = b'{"ok":true,"id":7}'
            w.write(f"HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {len(body)}\r\n\r\n".encode() + body)
    except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
    finally: w.close()
loop = asyncio.new_event_loop(); server = loop.run_until_complete(asyncio.start_server(serve, "127.0.0.1", 0, backlog=4096)); port = server.sockets[0].getsockname()[1]
threading.Thread(target=loop.run_forever, daemon=True).start()

def step(id="a", operation="ok", **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def q(**kw): return [{"in": "query", "name": k, "value": v} for k, v in kw.items()]
def ph(id, after, dur, rate, **x): return {"id": id, "startsAfterSeconds": after, "durationSeconds": dur, "startRateMilli": int(rate * 1000), "rateMilli": int(rate * 1000), **x}
def flow(phases, steps, id="w", inputs=None, **x):
    program = {"id": id, "name": id, "steps": steps, **({"inputs": inputs} if inputs else {})}
    return {"id": id, "deploymentId": "target", "operationId": "ok", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 5, "phases": phases, "program": program, **x}
def plan(flows, **x):
    op = {"id": "ok", "method": "GET", "path": "/ok", "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": []}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": f"http://127.0.0.1:{port}"}, "operations": [op], "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": flows, **x}
async def one(i, p, threads, prefix, stop):
    a, s = f"{tmp}/{i}.json", f"{tmp}/{i}.out.json"
    json.dump(p, open(a, "w"))
    proc = await asyncio.create_subprocess_exec(*prefix, B, "run", "--plan", a, "--summary", s, "--run-id", "same", stdout=-1, stderr=-1, env={**os.environ, "LOADGEN_THREADS": str(threads)})
    if stop: asyncio.get_running_loop().call_later(stop, proc.terminate)
    out, err = await proc.communicate()
    got = json.load(open(s)) if os.path.exists(s) else {}
    if os.path.exists(s): os.remove(s)
    return got, proc.returncode, out.decode(), err.decode()
def run(*plans, threads=1, prefix=(), stop=0):
    """Прогоны разом; ответ — [(сводка, код, stdout, stderr)]. `hits` — запросы только этих прогонов."""
    hits.clear(); seen.clear()
    async def all(): return await asyncio.gather(*(one(i, p, threads, prefix, stop) for i, p in enumerate(plans)))
    return asyncio.run(all())
checks = {}
def check(f): checks[f.__name__] = f; return f
def same(name, got, want):
    if got != want: raise AssertionError(f"{name}: {got!r}, а нужно {want!r}")

@check
def split():
    """Две машины по четыре потока: номера итераций и строки таблицы не повторяются, частоты точны."""
    rows = [{"n": i} for i in range(10000)]
    def part(seg): return plan([flow([ph("s", 0, 20, 500)], [step(parameters=q(i="$inputs.i", r="$inputs.r#/n"))], inputs={"i": {"kind": "iteration"}, "r": {"kind": "row", "data": "t", "order": "sequential"}})],
        data={"t": rows}, executionSegment=seg, executionSegmentSequence="0,47/100,1")
    a, b = run(part("0:47/100"), part("47/100:1"), threads=4)
    same("запросов", (a[0]["requests"], b[0]["requests"]), (4700, 5300))
    same("разных номеров", len({h[2]["i"] for h in hits}), 10000)
    same("разных строк", len({h[2]["r"] for h in hits}), 10000)

@check
def users():
    """Номер пользователя закрытой модели и его итерации; в открытой модели — отказ."""
    inputs = {"u": {"kind": "user"}, "v": {"kind": "userIteration"}}
    closed = {"kind": "closed", "maxRateMilli": 1000000, "thinkMinMs": 100, "thinkMaxMs": 100, "rampUpSeconds": 0, "holdSeconds": 3}
    for n in (1, 4):
        run(plan([flow([ph("h", 0, 3, 10)], [step(parameters=q(u="$inputs.u", v="$inputs.v"))], inputs=inputs, arrivals=closed, maxInFlight=10)]), threads=n)
        users = collections.defaultdict(list)
        for h in hits: users[int(h[2]["u"])].append(int(h[2]["v"]))
        same("пользователи", sorted(users), list(range(10)))
        for u, v in users.items(): same(f"итерации {u}", sorted(v), list(range(len(v))))
    (_, code, out, err), = run(plan([flow([ph("h", 0, 1, 10)], [step(parameters=q(u="$inputs.u"))], inputs=inputs)]))
    if code == 0 or "user exists only in the closed model" not in out + err: raise AssertionError(f"открытая модель принята: {code} {out} {err}")

PARTS = [("0:47/100", "0,47/100,1"), ("47/100:1", "0,47/100,1")]
def layouts(make, stop=0):
    """Один и четыре потока одной машиной, затем две части: ответ — сводки каждой раскладки."""
    for n in (1, 4): yield f"потоков {n}", [run(make(), threads=n, stop=stop)[0][0]]
    yield "две части", [x[0] for x in run(*(make(executionSegment=a, executionSegmentSequence=b) for a, b in PARTS), threads=4, stop=stop)]
def total(sums, pick): return sum(pick(s) or 0 for s in sums)
def near(name, got, want, slack):
    if not abs(got - want) <= slack: raise AssertionError(f"{name}: {got!r}, а нужно {want!r} ± {slack}")
retry = lambda n: {"retry": {"maxAttempts": n, "on": ["5xx"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}

@check
def outcomes():
    """Первый шаг падает у шести из десяти: исходы, шаг провала и длительность дошедших."""
    codes = ",".join(["500"] * 6 + ["200"] * 4)
    for name, got in layouts(lambda **x: plan([flow([ph("s", 0, 10, 100)], [step("login", parameters=q(ms="100", codes=codes, k="first")), step("b", parameters=q(ms="100")), step("c", parameters=q(ms="100"))])], **x)):
        rows = [s["workflows"][0] for s in got]
        for r in rows: same(f"{name}: failed_at", r["failed_at"], [{"step": "login", "count": r["outcomes"]["failed"]}]); near(f"{name}: медиана", r["completed_ms"]["med"], 303, 12)
        ends = {k: sum(r["outcomes"][k] for r in rows) for k in ("completed", "failed", "refused", "interrupted")}
        same(f"{name}: исходы", ends, {"completed": 400, "failed": 600, "refused": 0, "interrupted": 0})
        same(f"{name}: iterations прежние", total(rows, lambda r: r["iterations"]), 1000)
        if len(rows) == 1: near(f"{name}: duration_ms прежний", rows[0]["duration_ms"]["med"], 101, 6)
        same(f"{name}: ступени", total(got, lambda s: s["stages"][0]["outcomes"]["failed"]), 600)

@check
def interrupted():
    """Прогон обрезан с двадцатью итерациями в полёте."""
    for name, got in layouts(lambda **x: plan([flow([ph("s", 0, 2, 10)], [step(parameters=q(ms="9000"))])], **x), stop=3.5):
        same(name, total(got, lambda s: s["workflows"][0]["outcomes"]["interrupted"]), 20)

@check
def client_retry():
    """503, 503, 200 при трёх попытках — прошёл; всегда 503 — исчерпан."""
    for codes, want in (("503,503,200", (150, 50, 50, 0)), ("503", (150, 50, 0, 50)), ("200", (50, 0, 0, 0))):
        for name, got in layouts(lambda **x: plan([flow([ph("s", 0, 5, 10)], [step(parameters=q(codes=codes, k="$inputs.i"), client=retry(3))], inputs={"i": {"kind": "iteration"}})], **x)):
            for where in (lambda s: s["client_retry"], lambda s: s["operations"][0]["client_retry"]):
                same(f"{codes} {name}", tuple(total(got, lambda s: where(s)[k]) for k in ("attempts", "retried", "recovered", "exhausted")), want)
    if "client_retry" in run(plan([flow([ph("s", 0, 1, 10)], [step()])]))[0][0]: raise AssertionError("client_retry без client.retry")

@check
def measured():
    """Разогрев медленный, полка быстрая: `measured` видит только полку, прежние поля — всё."""
    def make(**x):
        warm = {"kind": "row", "data": "t", "order": "sequential"}
        return plan([flow([ph("warmup", 0, 3, 100, measure=False), ph("main", 3, 10, 100)], [step(parameters=q(ms="$inputs.r#/ms"))], inputs={"r": warm})],
            data={"t": [{"ms": "900" if i < 300 else "100"} for i in range(1300)]}, **x)
    for name, got in layouts(make):
        same(f"{name}: requests", total(got, lambda s: s["requests"]), 1300)
        same(f"{name}: разделение", (total(got, lambda s: s["measured"]["requests"]), total(got, lambda s: s["measured"]["excluded"]["requests"])), (1000, 300))
        for s in got:
            m = s["measured"]
            near(f"{name}: p95 полки", m["latency_ms"]["p95"], 101, 6); near(f"{name}: p95 всего", s["latency_ms"]["p95"], 901, 12)
            same(f"{name}: время", (m["seconds"], m["excluded"]["seconds"], m["excluded"]["stages"]), (10, 3, ["warmup"]))
            same(f"{name}: строки", (m["operations"][0]["requests"], m["workflows"][0]["iterations"], m["workflows"][0]["outcomes"]["completed"]), (m["requests"],) * 3)
            same(f"{name}: ступени", [x.get("measure") for x in s["stages"]], [False, None])
    # Окна SLO судят только полку: те же медленные ответы без `measure: false` прогон останавливают.
    for flag, stopped in ((False, False), (True, True)):
        p = make(stopConditions={"windowSeconds": 1, "conditions": [{"label": "p95", "bounds": [{"metric": "latency", "percentile": 95, "maxMs": 300}]}]}); p["workflows"][0]["phases"][0]["measure"] = flag
        same(f"остановка при measure: {flag}", "slo_stop" in run(p)[0][0], stopped)
    # Ответ после границы всё равно принадлежит разогреву.
    late = run(plan([flow([ph("w", 0, 1, 1, measure=False), ph("m", 1, 3, 10)], [step(parameters=q(ms="$inputs.r#/ms"))], inputs={"r": {"kind": "row", "data": "t", "order": "sequential"}})], data={"t": [{"ms": "3000"}] + [{"ms": "0"}] * 40}))[0][0]
    same("поздний ответ", (late["measured"]["excluded"]["requests"], late["measured"]["requests"]), (1, 30))
    if late["measured"]["latency_ms"]["max"] > 1000: raise AssertionError("поздний ответ попал в замер")
    for phases, why in (([ph("a", 0, 1, 1, measure=False)], "every stage has measure: false"),):
        r = run(plan([flow(phases, [step()])]))[0]
        if why not in r[3]: raise AssertionError(f"нет отказа {why!r}: {r[1]} {r[3]}")

def leaf(w, id): return f"{w[:20]}_{id[:20]}_" + hashlib.sha256(json.dumps([w, id], separators=(",", ":")).encode()).hexdigest()
def node(id, after, ok=(), bad=(), kind="request", **x):
    controls = {"maxVisits": 20000, "schedule": {"kind": "dependencies", "steps": list(after)}, "repetition": {"kind": "once"}, "beforeSeconds": 0, "afterSeconds": 0, "onSuccess": list(ok), "onFailure": list(bad)}
    return {"kind": kind, "successCriteria": [], "controls": controls, **({"request": step(id, **x)} if kind == "request" else {"stepId": id, **x})}
def tree(id, phases, nodes, **limits):
    f = flow(phases, [], id=id)
    f["program"] = {"id": id, "name": id, "inputs": {}, "steps": [{**n["request"], "stepId": leaf(id, n["request"]["stepId"]), "maxExecutions": 20000} for n in nodes if n["kind"] == "request"],
        "program": {"entry": id, "workflows": {id: {"inputs": {}, "inputSchema": {"type": "object", "properties": {}}, "steps": nodes, "outputs": {}}},
            "limits": {"maxRequests": 1000, "maxTransitions": 10000, "maxDepth": 16, "maxConcurrency": 8, "maxDurationSeconds": 30, "maxValueBytes": 65536, "maxDataBytes": 1048576, **limits}}}
    return f
def goto(id, *when): return {"kind": "goto", "name": "to-" + id, "target": {"kind": "step", "stepId": id}, "criteria": list(when)}
END = {"kind": "end", "name": "end", "target": {"kind": "self"}, "criteria": []}
def cond(left, op, right): return {"kind": "expression", "tokens": [{"kind": "reference", "expression": left}, {"kind": "literal", "value": right}, {"kind": "operator", "op": op}]}

@check
def warnings():
    """По прогону на код и рядом — где кода быть не должно."""
    def codes(p, **x): return [(w["code"], w.get("step", "").split("_")[1] if "_" in w.get("step", "") else w.get("step", ""), w.get("count")) for w in run(p, **x)[0][0].get("warnings", [])]
    S = lambda n: [ph("s", 0, 1, n)]
    never = cond("$statusCode", "==", 418)
    gate = lambda n: plan([tree("w", S(n), [node("a", [], ok=[goto("pay", never), END]), node("pay", ["a"])])])
    for t in (1, 4):
        same(f"{t}: шаг за ложным условием", codes(gate(10), threads=t), [("step_never_ran", "pay", 10)])
        same(f"{t}: девять итераций", codes(gate(9), threads=t), [])
        same(f"{t}: шаг для onFailure", codes(plan([tree("w", S(20), [node("a", [], bad=[goto("fix")], ok=[END]), node("fix", ["a"])])]), threads=t), [])
        many = [node("a", [], ok=[*(goto(f"s{i}", never) for i in range(200)), END])] + [node(f"s{i}", ["a"]) for i in range(200)]
        same(f"{t}: предел строк", len(codes(plan([tree("w", S(10), many)]), threads=t)), 32)
        each = {"i": {"kind": "iteration"}, "u": {"kind": "row", "data": "t", "order": "sequential"}}
        one = lambda rows, n, use: plan([flow(S(n), [step(parameters=q(k=use))], inputs=each)], data={"t": [{"v": v} for v in rows]})
        same(f"{t}: сто одинаковых", codes(one(["x"], 100, "$inputs.u#/v"), threads=t), [("requests_identical", "a", 100)])
        same(f"{t}: девяносто девять", codes(one(["x"], 99, "$inputs.u#/v"), threads=t), [])
        same(f"{t}: два значения", codes(one(["x", "y"], 100, "$inputs.u#/v"), threads=t), [])
        same(f"{t}: без выражений", codes(one(["x"], 100, "const"), threads=t), [])
        crit = lambda n, want: plan([flow(S(n), [step(parameters=q(i="$inputs.i"), successCriteria=[{"left": "$response.body#/id", "op": "==", "right": want}])], inputs={"i": {"kind": "iteration"}})])
        same(f"{t}: проверка не прошла ни разу", codes(crit(10, 9), threads=t), [("check_never_passed", "a", 10)])
        same(f"{t}: девять ответов", codes(crit(9, 9), threads=t), [])
        same(f"{t}: проверка проходит", codes(crit(20, 7), threads=t), [])
        same(f"{t}: статус не проверка", codes(plan([flow(S(20), [step(parameters=q(codes="500"))])]), threads=t), [])
    header = lambda n: plan([flow(S(10), [step(parameters=[{"in": "header", "name": n, "value": "x"}])])])
    same("свой traceparent", codes(header("traceparent")), [("header_ignored", "a", None)]); same("свой заголовок", codes(header("x-my")), [])
    long = plan([flow(S(20), [step(parameters=q(ms="9000"))])])
    same("обрезан", codes(long, stop=2), [("no_iterations", "", 20), ("answers_abandoned", "", 20)])
    err = run(gate(10))[0][3]
    if "warning: step_never_ran" not in err or "0 of 10 iterations reached it" not in err: raise AssertionError(f"терминал молчит: {err}")

@check
def starvation():
    """Цикл на тысячи переходов без запросов рядом с обычной нагрузкой на одном потоке."""
    spin = lambda: tree("spin", [ph("s", 0, 5, 20)], [node("w", [], ok=[goto("w")], kind="wait", seconds=0, outputs={}), node("never", ["w"])], maxTransitions=9000)
    s = run(plan([flow([ph("s", 0, 5, 100)], [step()], id="probe"), spin()]))[0][0]
    rows = {w["workflow"]: w for w in s["workflows"]}
    same("итерации", (rows["probe"]["iterations"], rows["spin"]["iterations"]), (500, 100))
    print("   p99 опоздания, мс:", s["stages"][0]["dispatch_delay_p99_ms"], "итерация цикла, мс:", rows["spin"]["duration_ms"]["med"])
    if s["stages"][0]["dispatch_delay_p99_ms"] >= 5: raise AssertionError(f'опоздание p99 {s["stages"][0]["dispatch_delay_p99_ms"]} мс')

@check
def limits():
    """Половина ядра от cgroup: `check` её видит, а сводка показывает урезание."""
    seen = json.loads(subprocess.run([B, "check"], capture_output=True, text=True).stdout)["limits"]
    if seen["cpus"] < 1: raise AssertionError(f"без предела: {seen}")
    group = "/sys/fs/cgroup/%s/stage0-check"
    v2 = os.path.exists("/sys/fs/cgroup/cgroup.controllers")
    cpu, memory = (group.replace("%s/", ""),) * 2 if v2 else (group % "cpu,cpuacct", group % "memory")
    rows = [(cpu, "cpu.max", "50000 100000"), (memory, "memory.max", str(512 << 20))] if v2 else [(cpu, "cpu.cfs_period_us", "100000"), (cpu, "cpu.cfs_quota_us", "50000"), (memory, "memory.limit_in_bytes", str(512 << 20))]
    try:
        for d, name, value in rows:
            os.makedirs(d, exist_ok=True); open(f"{d}/{name}", "w").write(value)
    except OSError as e: print("   группу cgroup завести нельзя, пропуск:", e); return
    box = ("sh", "-c", f'echo $$ > {cpu}/cgroup.procs; echo $$ > {memory}/cgroup.procs; exec "$@"', "box")
    try: boxed(box, "cgroup2" if v2 else "cgroup1")
    finally: [os.rmdir(d) for d in {cpu, memory}]
def boxed(box, source):
    same("check", json.loads(subprocess.run([*box, B, "check"], capture_output=True, text=True).stdout)["limits"], {"cpus": .5, "memory_mb": 512, "source": source})
    g = run(plan([flow([ph("s", 0, 3, 100)], [step()]), tree("spin", [ph("s", 0, 3, 200)], [node("w", [], ok=[goto("w")], kind="wait", seconds=0, outputs={}), node("never", ["w"])], maxTransitions=9000)]), prefix=box)[0][0]["generator"]
    print("  ", {k: g[k] for k in ("cpus", "memory_mb", "cpu_pct_max", "throttled_ms_max", "throttled_seconds") if k in g})
    if g["cpus"] != .5 or not g.get("throttled_seconds"): raise AssertionError(g)

bad = 0
for name, f in checks.items():
    if only and name not in only: continue
    try: f(); print("same", name, flush=True)
    except AssertionError as e: bad += 1; print("DIFF", name, e, flush=True)
sys.exit(bad > 0)

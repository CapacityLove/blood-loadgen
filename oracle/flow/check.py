"""Структура сценария на живом движке: check.py LOADGEN [имя…]. Go этого не умеет: цель и ожидания — здесь.
Каждый случай идёт на 1 и 4 потоках. С EDGE_DIR (папка capacitylab-edge) часть случаев проходит и путь LOAD/ -> сводка."""
import asyncio, collections, hashlib, json, os, shutil, subprocess, sys, tempfile, threading, time, urllib.parse
B = os.path.abspath(sys.argv[1]); only = sys.argv[2:]; tmp = tempfile.mkdtemp(); EDGE = os.environ.get("EDGE_DIR")
GOODS = 9  # элементов в списке /goods
hits = []  # (время, путь, метка итерации, код, query, тело)

free = [0.0]  # когда освободится цель с `cap` ответами в секунду
def pause(q, at):
    """Мс до ответа: `ms`; `late=S:MS` — MS с S-й секунды прогона; `cap=N` — очередь к цели на N в секунду."""
    if "late" in q and at - hits[0][0] >= float(q["late"].split(":")[0]): return float(q["late"].split(":")[1])
    if "cap" not in q: return float(q.get("ms", 0))
    if len(hits) == 1: free[0] = at
    free[0] = max(free[0], at) + 1 / float(q["cap"]); return (free[0] - at) * 1000 + float(q.get("ms", 0))
async def serve(r, w):
    try:
        while True:
            head = (await r.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            headers = {k.lower(): v for k, v in (x.split(": ", 1) for x in head[1:] if x)}
            sent = await r.readexactly(int(headers.get("content-length", 0)))
            url = urllib.parse.urlsplit(head[0].split(" ")[1]); q = dict(urllib.parse.parse_qsl(url.query, keep_blank_values=True))
            at = time.monotonic(); code = int(q.get("code", 200))
            hits.append((at, url.path, headers.get("traceparent", "").split("-")[1:2], code, q, sent))
            await asyncio.sleep(pause(q, at) / 1000)
            out = json.dumps({"n": len(hits), "message": "empty", **({"items": [{"id": f"g{i}", "sales": 1 - i % 2} for i in range(GOODS)]} if url.path == "/goods" else {})}).encode()
            w.write(f"HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {len(out)}\r\n\r\n".encode() + out)
    except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
    finally: w.close()
loop = asyncio.new_event_loop()
server = loop.run_until_complete(asyncio.start_server(serve, "127.0.0.1", 0, backlog=4096)); port = server.sockets[0].getsockname()[1]
threading.Thread(target=loop.run_forever, daemon=True).start()

def leaf(step): return f"main_{step[:20]}_{hashlib.sha256(json.dumps(['main', step], separators=(',', ':')).encode()).hexdigest()}"
def controls(**x): return {"maxVisits": 100, "schedule": {"kind": "sequence"}, "repetition": {"kind": "once"}, "beforeSeconds": 0, "afterSeconds": 0, "onSuccess": [], "onFailure": [], **x}
def after(*ids): return {"schedule": {"kind": "dependencies", "steps": list(ids)}}
def get(id, ms=0, code=200, **c): return {"kind": "request", "request": {"stepId": id, "operationId": f"{id}?ms={ms}&code={code}", "parameters": [], "replacements": [], "successCriteria": [{"left": "$statusCode", "op": "==", "right": 200}], "outputs": {}}, "successCriteria": [], "controls": controls(**c)}
def wait(id, ms, **c): return {"kind": "wait", "stepId": id, "pause": {"minMs": ms, "maxMs": ms}, "controls": controls(**c)}
def block(id, steps, **c): return {"kind": "block", "stepId": id, "steps": steps, "successCriteria": [], "controls": controls(**c)}
def beside(steps, every, first=0, times=None, **c): return {"kind": "background", "stepId": "news", "steps": steps, "everyMs": every, "afterMs": first, **({"maxTimes": times} if times else {}), "controls": controls(**c)}
def requests(steps):
    for n in steps:
        if n["kind"] == "request": yield n["request"]
        yield from requests(n.get("steps", []))
def program_of(steps, inputs={}, id="main", outputs=None):
    out = {k: v for k, v in (outputs or {}).items()}
    for n in requests(steps): n["outputs"] = out.get(n["stepId"], {})
    limits = {"maxRequests": 1000, "maxTransitions": 10000, "maxDepth": 16, "maxConcurrency": 32, "maxDurationSeconds": 300, "maxValueBytes": 65536, "maxDataBytes": 1 << 20}
    schema = {"type": "object", "properties": {k: {} for k in inputs}}
    return {"id": id, "name": id, "steps": [{**s, "stepId": leaf(s["stepId"]), "maxExecutions": 1000} for s in requests(steps)],
        "program": {"entry": "main", "workflows": {"main": {"inputs": inputs, "inputSchema": schema, "steps": steps, "outputs": {}}}, "limits": limits}}
def role(id, steps, inputs={}, outputs=None, **x): return {"id": id, "deploymentId": "target", "program": program_of(steps, inputs, id, outputs), "required": True, "timeoutSeconds": 60, "dependsOn": [], **x}
def operations(steps): return [{"id": s["operationId"], "method": "GET", "path": "/" + s["operationId"], "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": []} for s in steps]
def with_roles(p, extra=(), **roles):
    """Дописывает `setups`/`teardowns` и сценарии `extra` = (id, шаги, входы, частота, секунд)."""
    have = {o["id"] for o in p["operations"]}; more = []
    for id, steps, inputs, rate, seconds in extra:
        ph = {"id": "s", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": rate * 1000, "rateMilli": rate * 1000}
        more.append({**p["workflows"][0], "id": id, "operationId": next(requests(steps))["operationId"], "phases": [ph], "program": program_of(steps, inputs, id)})
    p["workflows"] += more; p.update(roles)
    for e in [*more, *(r for v in roles.values() for r in (v if isinstance(v, list) else [v]))]:
        for o in operations(e["program"]["steps"]):
            if o["id"] not in have: have.add(o["id"]); p["operations"].append(o)
    return p
def plan(steps, rate, seconds):
    leaves = list(requests(steps))
    ops = [{"id": s["operationId"], "method": "GET", "path": "/" + s["operationId"], "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": []} for s in leaves]
    limits = {"maxRequests": 1000, "maxTransitions": 10000, "maxDepth": 16, "maxConcurrency": 32, "maxDurationSeconds": 300, "maxValueBytes": 65536, "maxDataBytes": 1 << 20}
    program = {"id": "main", "name": "main", "steps": [{**s, "stepId": leaf(s["stepId"]), "maxExecutions": 1000} for s in leaves],
        "program": {"entry": "main", "workflows": {"main": {"inputs": {}, "inputSchema": {"type": "object", "properties": {}}, "steps": steps, "outputs": {}}}, "limits": limits}}
    phase = {"id": "s", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": rate * 1000, "rateMilli": rate * 1000}
    flow = {"id": "main", "deploymentId": "target", "operationId": ops[0]["id"], "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 1000, "drainSeconds": 60, "phases": [phase], "program": program}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": f"http://127.0.0.1:{port}"}, "operations": ops, "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": [flow]}
def run(steps, rate=10, seconds=2, threads=1): return run_plan(plan(steps, rate, seconds), threads)
def run_plan(body, threads=1, args=(), stop_after=None):
    hits.clear(); a, s = f"{tmp}/plan.json", f"{tmp}/out.json"
    json.dump(body, open(a, "w"))
    c = subprocess.Popen([B, "run", "--plan", a, "--summary", s, "--run-id", "same", *args], stdout=-1, stderr=-1, text=True, env={**os.environ, "LOADGEN_THREADS": str(threads)})
    if stop_after: time.sleep(stop_after); c.terminate()
    out, err = c.communicate(timeout=150)
    p = subprocess.CompletedProcess([], c.returncode, out, err)
    if not os.path.exists(s): raise AssertionError(f"код {p.returncode}: {(p.stdout + p.stderr)[:600]}")
    out = json.load(open(s)); os.remove(s); out["log"] = p.stderr; return out, p.returncode
def run_whole(body, t):
    """Прогон, где начаты все проходы: опоздала машина стенда — `unsent_dispatch` не ноль, и точные числа не судятся."""
    for _ in range(4):
        s, code = run_plan(body, t)
        if not s.get("unsent_dispatch"): return s, code
    raise AssertionError(f"машина стенда не успевает: не начато {s['unsent_dispatch']} из {s['planned']}")
def polls(): return [h for h in hits if h[1].startswith("/poll")]
def near(got, want, off): return want - off <= got <= want + off
def row(rows, **want): return next((r for r in rows if all(r.get(k) == v for k, v in want.items())), {})
def by_trace():
    out = collections.defaultdict(list)
    for h in hits: out[h[2][0] if h[2] else ""].append(h)
    return out

CASES = {}
def case(f): CASES[f.__name__] = f; return f

@case
def background_clock(t):
    s, _ = run([beside([get("poll")], 1000, 500), wait("think", 5200), get("read")], 10, 1, t)
    n = row(s["flow_nodes"], step="news"); per = [[h[0] for h in v if h[1].startswith("/poll")] for v in by_trace().values()]
    assert n["passes"] == 50 and len(polls()) == 50 and "missed" not in n, (n, len(polls()))
    assert all(len(v) == 5 and all(near(b - a, 1, 0.1) for a, b in zip(v, v[1:])) for v in per), per
    assert near(s["workflows"][0]["duration_ms"]["med"], 5200, 80)
@case
def background_slow(t):
    s, _ = run([beside([get("poll", 1400)], 1000), wait("think", 4900)], 10, 1, t)
    n = row(s["flow_nodes"], step="news")
    assert n == {"workflow": "main", "step": "news", "passes": 30, "missed": 20} and near(s["workflows"][0]["duration_ms"]["med"], 4900, 80), (n, s["workflows"])
@case
def background_hung(t):
    begun = time.monotonic(); s, _ = run([beside([get("poll", 20000)], 1000), wait("think", 1000)], 10, 1, t); took = time.monotonic() - begun
    w = s["workflows"][0]
    assert w["outcomes"]["completed"] == 10 and near(w["duration_ms"]["med"], 1000, 60) and took < 9.5, (w, took)
@case
def background_stop(t):
    s, _ = run([beside([get("poll")], 300), wait("think", 1000), {"kind": "stop-background", "stepId": "bye", "target": "news", "controls": controls()}, wait("rest", 1500)], 10, 1, t)
    assert row(s["flow_nodes"], step="news")["passes"] == 40 == len(polls())
@case
def background_failure(t):
    s, _ = run([beside([get("poll", code=500)], 1000), wait("think", 1500)], 10, 1, t)
    assert s["workflows"][0]["outcomes"]["completed"] == 10 and s["failed_rate"] == 1
    s, _ = run([beside([get("poll", code=500)], 1000, affectsOutcome=True), wait("think", 1500)], 10, 1, t)
    w = s["workflows"][0]; assert w["outcomes"]["failed"] == 10 and w["duration_ms"]["med"] < 200, w
@case
def groups_page(t):
    s, _ = run([block("page", [get("home", 100), wait("think", 1000), get("img", 300, **after("think")), get("css", 300, **after("think"))], group="page")], 20, 2, t)
    g = s["groups"][0]
    assert g["runs"] == 40 and near(g["duration_ms"]["med"], 1400, 40) and near(g["response_ms"]["med"], 400, 30), g
@case
def groups_failure(t):
    s, _ = run([block("checkout", [get("cart"), block("payment", [get("pay", code=500)], group="pay")], group="checkout")], 20, 2, t)
    assert [(g["path"], g["runs"], g["failed"]) for g in s["groups"]] == [("checkout", 40, 40), ("checkout/pay", 40, 40)]
def ask(id, **q): return {**(g := get(id)), "request": {**g["request"], "operationId": id + "?" + "&".join(f"{k}={v}" for k, v in q.items())}}
def group_limit(name, groups, value, metric="group_duration", stat="p95", **x): return {"label": name, "bounds": [], "limits": [{"metric": metric, "stat": stat, "op": "le", "value": value, "groups": groups}], **x}
def judged(p, *conds, window=5): return {**p, "stopConditions": {"windowSeconds": window, "conditions": list(conds)}, "requires": ["metrics.groups", "slo.any-metric"]}
@case
def groups_stop(t):
    """Порог на группу останавливает прогон, когда замедлилась она, а не соседняя; проваленный проход — нарушение."""
    def body(**q): return plan([block("b", [ask("home", **q.get("browse", {}))], group="browse"), block("c", [get("cart"), wait("think", 100), block("p", [ask("pay", **q.get("pay", {}))], group="pay")], group="checkout")], 20, 20)
    slow = {"late": "6:500"}
    s, _ = run_plan(judged(body(pay=slow), group_limit("order", ["checkout"], 400), group_limit("pay", ["checkout/pay"], 5000)), t)
    assert [x.split(" ms")[0].rsplit(" ", 1)[0] for x in s["slo_stop"]["breached"]] == ["order: group duration p95 (checkout)"] and near(s["duration_s"], 10.5, 1.2), (s["slo_stop"], s["duration_s"])
    s, _ = run_plan(judged(body(pay=slow), group_limit("paying", ["checkout/pay"], 400, "group_response")), t)
    assert s["slo_stop"]["breached"][0].startswith("paying: group response p95 (checkout/pay) "), s["slo_stop"]
    s, _ = run_whole(judged(body(browse=slow), group_limit("order", ["checkout"], 400), group_limit("clock", ["checkout"], 90, "group_response")), t)
    r = {x["condition"]: x["limits"][0] for x in s["stages"][0]["scopes"]}
    assert "slo_stop" not in s and [r[k]["n"] for k in ("order", "clock")] == [400, 400], (s.get("slo_stop"), r)
    s, _ = run_plan(judged(body(pay={"code": 500}), group_limit("order", ["checkout"], 5000)), t)
    assert "passes failed" in s.get("slo_stop", {"breached": [""]})["breached"][0] and near(s["duration_s"], 5.5, 1.2), (s.get("slo_stop"), s["duration_s"])
    s, _ = run_plan(judged(plan([block("c", [get("pay", code=500)], group="checkout")], 20, 2), group_limit("mean", ["checkout"], 5000, stat="avg"), group_limit("tail", ["checkout"], 5000)), t)
    mean, tail = (x["limits"][0] for x in s["stages"][0]["scopes"]); assert (mean["n"], mean["left_out"], tail["n"], tail["missed"]) == (0, 40, 40, 40), (mean, tail)
@case
def groups_refused(t):
    """Предел без групп, группы у другой метрики и сужение, которого у прохода нет, движок не принимает."""
    p = plan([block("c", [get("pay")], group="checkout")], 5, 1); tls = {"label": "a", "bounds": [], "limits": [{"metric": "tls", "stat": "p95", "op": "le", "value": 1, "groups": ["checkout"]}]}
    for cond, want in ((group_limit("a", [], 1), "names 1 to 64 groups"), (tls, "groups goes only with"), (group_limit("a", ["checkout"], 1, operations=[p["operations"][0]["id"]]), "takes workflows"), (group_limit("a", ["checkout"], 1, group="checkout"), "takes workflows"), (group_limit("a", ["checkout"], 1, stat="count"), "has no count")):
        try: run_plan(judged(p, cond), t)
        except AssertionError as e: assert want in str(e), (want, str(e)); continue
        raise AssertionError(f"принят: {cond}")
@case
def groups_parts(t):
    """Две части: проходы складываются, и вердикту их хватает только вместе."""
    p = judged(plan([block("c", [get("pay", 20)], group="checkout")], 50, 2), group_limit("order", ["checkout"], 1000), group_limit("fast", ["checkout"], 5)); files = []
    for i, part in enumerate(("0:1/2", "1/2:1")):
        s, _ = run_whole({**p, "executionSegment": part, "executionSegmentSequence": "0,1/2,1"}, t); s.pop("log")
        assert s["stages"][0]["scopes"][0]["limits"][0]["n"] == 50, s["stages"][0]["scopes"]
        files.append(f"{tmp}/part-{i}.json"); json.dump(s, open(files[-1], "w"))
    out = f"{tmp}/whole.json"; r = subprocess.run([B, "merge", "--out", out, *files], capture_output=True, text=True); assert r.returncode == 0 and "left out" not in r.stderr, r.stderr
    row_ = json.load(open(out))["stages"][0]["scopes"][0]["limits"][0]; assert row_["n"] == 100 == sum(row_["value_hist"]["counts"]), row_
    if not EDGE: return
    code = f"""import {{stageVerdict}} from "{EDGE}/shared/analysis/verdict.ts"; const conditions = {json.dumps(p["stopConditions"]["conditions"])};
      for (const f of {json.dumps([*files, out])}) {{ const s = await Bun.file(f).json(); console.log(stageVerdict(s.stages[0], {{conditions}}).conditions.map((c) => c.outcome + c.n).join()) }}"""
    r = subprocess.run(["bun", "-e", code], capture_output=True, text=True, cwd=EDGE); assert r.stdout.split() == ["too_few50,too_few50"] * 2 + ["pass100,fail100"], r.stdout + r.stderr[-800:]
@case
def groups_search(t):
    """Поиск предела с условием на группу из одного запроса находит ту же ступень, что с условием на сам запрос."""
    def found(*conds):
        p = judged(plan([block("c", [ask("pay", cap=150, ms=5)], group="checkout")], 50, 60), *conds)
        s, _ = run_plan({**p, "adaptiveHold": {"minSeconds": 15}, "search": {"fromMilli": 50000, "toMilli": 400000, "precision": 0.5}}, t)
        return [(round(d.get("rps", 0)), d["outcome"]) for d in s["search"]["decisions"]]
    by_group = found(group_limit("a", ["checkout"], 200)); by_request = found({"label": "a", "bounds": [], "limits": [{"metric": "latency", "stat": "p95", "op": "le", "value": 200}]})
    assert by_group == by_request and {"pass", "fail"} <= {x[1] for x in by_group}, (by_request, by_group)
    # Прежняя запись `p95` шагает крупнее, пока до предела далеко, и ступени у неё другие; предел — тот же отрезок.
    old = found({"label": "a", "bounds": [{"metric": "latency", "percentile": 95, "maxMs": 200}]}); edge = lambda rows, end: [r for r, o in rows if o == end]
    assert max(edge(old, "pass")) < min(edge(by_group, "fail")) and max(edge(by_group, "pass")) < min(edge(old, "fail")), (old, by_group)
@case
def stop_graceful(t):
    stop = {"kind": "stop", "name": "off", "criteria": [], "stop": {"mode": "graceful", "after": 5, "verdict": "fail", "reason": "no money"}}
    s, code = run([get("pay", code=402, onFailure=[stop])], 50, 10, t)
    assert s["scenario_stop"]["count"] >= 5 and len(hits) < 12, (code, s.get("scenario_stop"), len(hits))

def paths(): return [h[1] for h in hits]
GIVE = {"make": {"n": "$response.body#/n"}}
def take(step="make", name="n", **x): return {"kind": "setup", "from": f"$steps.{step}.outputs.{name}", **x}
@case
def setups_parallel(t):
    for deps, want in (([], 2), (["a"], 4)):
        p = with_roles(plan([get("home")], 10, 1), setups=[role("a", [get("one", 2000)]), role("b", [get("two", 2000)], dependsOn=deps)], teardowns=[role("clean", [get("bye")])])
        s, code = run_plan(p, t); first = [h[0] for h in hits]
        assert code == 0 and near(first[2] - first[0], want, 0.35) and paths()[-1].startswith("/bye"), (want, first[2] - first[0])
        assert [(r["workflow"], r["outcome"], r["ok"]) for r in s["setups"] + s["teardowns"]] == [("a", "ok", True), ("b", "ok", True), ("clean", "ok", True)]
        assert near(s["setups"][1]["duration_ms"], 2000, 100) and "setup" not in s, s["setups"]
@case
def setups_timeout(t):
    for limit, want in ((3, "ok"), (1, "timeout")):
        p = with_roles(plan([get("home")], 10, 1), setups=[role("seed", [get("one", 2000)], timeoutSeconds=limit)], teardowns=[role("clean", [get("bye")])])
        s, code = run_plan(p, t)
        assert s["setups"][0]["outcome"] == want and (code == 0) == (want == "ok") and paths()[-1].startswith("/bye"), (s["setups"], code, paths())
        assert (s["requests"] > 0) == (want == "ok")
@case
def setups_optional(t):
    p = plan([get("home")], 20, 2)
    p = with_roles(p, extra=[("buy", [get("buy")], {}, 30, 2)], setups=[role("goods", [get("one")]), role("buyers", [get("two", code=500)], required=False, **{"for": ["buy"]})], teardowns=[role("clean", [get("bye")])])
    s, code = run_plan(p, t)
    assert code == 0 and s["requests"] == 40 and not [x for x in paths() if x.startswith("/buy")], (s["requests"], code, s["log"])
    assert s["workflows_dropped"] == [{"workflow": "buy", "reason": "setup buyers: failed"}] and s["setups"][1]["status"] == 500 and s["setups"][1]["required"] is False
@case
def setups_required_failure(t):
    p = with_roles(plan([get("home")], 20, 2), setups=[role("a", [get("one", 300, code=500)]), role("b", [get("two", 5000)]), role("c", [get("three")], dependsOn=["a"])],
        teardowns=[role("clean_c", [get("bye_c")], dependsOn=["c"]), role("clean_b", [get("bye_b")], dependsOn=["b"])])
    begun = time.monotonic(); s, code = run_plan(p, t)
    assert time.monotonic() - begun < 2 and code == 1 and [r["outcome"] for r in s["setups"]] == ["failed", "failed", "skipped"], s["setups"]
    assert [r["outcome"] for r in s["teardowns"]] == ["skipped", "ok"] and not [x for x in paths() if x.startswith(("/home", "/three", "/bye_c"))], (s["teardowns"], paths())
@case
def setups_stop(t):
    p = with_roles(plan([get("home")], 20, 20), setups=[role("a", [get("one")]), role("b", [get("two")])], teardowns=[role("clean_a", [get("bye_a")], dependsOn=["a"]), role("clean_b", [get("bye_b")], dependsOn=["b"])])
    s, code = run_plan(p, t, stop_after=3)
    assert [x.split("?")[0] for x in paths()[-2:]] == ["/bye_b", "/bye_a"] and all(r["ok"] for r in s["teardowns"]), (paths()[-3:], s.get("teardowns"))
@case
def setups_outputs(t):
    """Выходы двух подготовок с одинаковым именем шага; файл выходов, чужой файл, прогон без setup и одна уборка."""
    def body(rate=10, one="one"):
        s = get("home"); s["request"]["parameters"] = [{"name": "a", "in": "query", "value": "$inputs.a"}, {"name": "b", "in": "query", "value": "$inputs.b"}]
        e = get("bye"); e["request"]["parameters"] = [{"name": "a", "in": "query", "value": "$inputs.a"}]
        p = plan([s], rate, 1); p["workflows"][0]["program"] = program_of([s], {"a": take(workflow="x"), "b": take(workflow="y")})
        p = with_roles(p, setups=[role("x", [{**get("make"), "request": {**get(one)["request"], "stepId": "make"}}], outputs=GIVE), role("y", [{**get("make"), "request": {**get("two")["request"], "stepId": "make"}}], outputs=GIVE)],
            teardowns=[role("clean", [e], {"a": take(workflow="x")})])
        return p
    f = f"{tmp}/outputs.json"
    s, code = run_plan(body(), t, ["--save-setup-outputs", f]); sent = [h[4] for h in hits if h[1] == "/home"]
    kept = json.load(open(f)); got = {k: v["n"] for k, v in kept["outputs"].items() if k != "$setups"}
    assert code == 0 and oct(os.stat(f).st_mode & 0o777) == "0o600" and set(got) == {"x/make", "y/make"} and kept["run_id"] == "same", kept
    assert sent and all((q["a"], q["b"]) == (str(got["x/make"]), str(got["y/make"])) for q in sent) and "/bye" not in paths() and "teardowns" not in s, (sent[:1], got)
    s, code = run_plan(body(20), t, ["--no-setup", "--setup-outputs", f])
    assert code == 0 and set(paths()) == {"/home"} and s["setup_reused"] is True and all(h[4]["a"] == str(got["x/make"]) for h in hits)
    s, code = run_plan(body(), t, ["--only-teardown", "--setup-outputs", f])
    assert code == 0 and [(h[1], h[4]["a"]) for h in hits] == [("/bye", str(got["x/make"]))] and s["teardowns"][0]["ok"], (code, hits)
    for args, body_ in ((["--no-setup"], body()), (["--no-setup", "--setup-outputs", f], body(one="other")), (["--setup-outputs", f], body())):
        try: run_plan(body_, t, args); raise RuntimeError("отказа нет")
        except AssertionError as e: assert str(e).startswith("код 2"), e
        assert not hits
@case
def setup_single(t):
    p = with_roles(plan([get("home")], 10, 1), setup={k: v for k, v in role("a", [get("one")]).items() if k in ("id", "deploymentId", "program")}, teardown={k: v for k, v in role("z", [get("bye", code=500)]).items() if k in ("id", "deploymentId", "program")})
    s, code = run_plan(p, t)
    assert code == 0 and s["setup"] == {"ok": True} and s["teardown"]["ok"] is False and "setups" not in s and paths()[0].startswith("/one"), s

L = "x-capacitylab-load"
def step(id, **x): return {"stepId": id, "operationPath": "{$sourceDescriptions.shop.url}#/paths/~1%s/get" % id, "successCriteria": [{"condition": "$statusCode == 200"}], **x}
def run_folder(t, workflows, load={}, args=(), data={}):
    """LOAD/ -> requires -> движок -> сводка: (сводка, вывод CLI, код)."""
    d = f"{tmp}/LOAD"; os.makedirs(d, exist_ok=True)
    head = '---\ncapacitylab: "load-folder/1"\napplication: "shop.example.com"\narazzo: "shop.arazzo.yaml"\nopenapi: {kind: "none"}\nsecrets: []\n' + "".join(f"data: {{{k}: data/{k}.csv}}\n" for k in data) + "---\nx\n"
    shutil.rmtree(f"{d}/data", ignore_errors=True)
    if data: os.makedirs(f"{d}/data")
    for k, v in data.items(): open(f"{d}/data/{k}.csv", "w").write(v)
    mix = load.get("mix", {"buy": 1})
    load = {"schema": "capacitylab.workload-arazzo/1", "model": {"kind": "open", "nominalRate": 2}, "mix": mix, "objective": {"kind": "none"}, "units": {k: {"one": "order", "many": "orders"} for k in mix}, "correlation": {"loadRunIdHeader": "x-capacitylab-load-run-id", "profile": "capacitylab_target_telemetry", "traceContext": "w3c"}, **load}
    open(f"{d}/README.md", "w").write(head)
    json.dump({"arazzo": "1.1.0", "info": {"title": "shop", "version": "1"}, "sourceDescriptions": [{"name": "shop", "url": "./a.yaml", "type": "openapi"}], "workflows": [{"workflowId": k, "summary": k, **v} for k, v in workflows.items()], L: load}, open(f"{d}/shop.arazzo.yaml", "w"))
    hits.clear()
    path = f"{tmp}/load.json"
    p = subprocess.run(["bun", f"{EDGE}/cli/enterprise-cli.ts", "run", d, "--target", f"http://127.0.0.1:{port}", *([] if any(a.startswith(("--stages", "--debug")) for a in args) else ["--stages", "10:2s"]), "--summary", path, *args], capture_output=True, text=True, env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, "LOADGEN_THREADS": str(t)}, timeout=120)
    if not os.path.exists(path): return None, p.stdout + p.stderr, p.returncode
    s = json.load(open(path)); os.remove(path); return s.get("summary", s), p.stdout + p.stderr, p.returncode

@case
def load_folder(t):
    """Спутник в группе страницы."""
    if not EDGE: return
    steps = [{"stepId": "news", L: {"background": {"every": "500ms", "after": "100ms", "maxTimes": 3}, "steps": [step("poll")]}}, {"stepId": "page", L: {"group": "page", "steps": [step("home"), {"stepId": "think", L: {"pause": "2s"}}]}}, {"stepId": "bye", L: {"stopBackground": "news"}}]
    s, out, _ = run_folder(t, {"buy": {"steps": steps}})
    assert s, out[-1500:]
    assert row(s["flow_nodes"], step="news")["passes"] == 60 == len(polls()) and row(s["groups"], path="page")["runs"] == 20, (s.get("flow_nodes"), s.get("groups"), len(polls()))
    assert "Groups (" in out, out[-800:]
@case
def groups_folder(t):
    """Порог на группу из LOAD/ до вердикта: проходит, проваливается, судить не по чему; то же флагом."""
    if not EDGE: return
    rare = {"stepId": "often", L: {"pick": "cycle", "choose": [{"name": "no", "weight": 99, "steps": [step("home")]}, {"name": "yes", "weight": 1, "steps": [{"stepId": "r", L: {"group": "refund", "steps": [step("back")]}}]}]}}
    steps = [{"stepId": "c", L: {"group": "checkout", "steps": [step("cart"), {"stepId": "think", L: {"pause": "50ms"}}, {"stepId": "p", L: {"group": "pay", "steps": [step("pay")]}}]}}, rare]
    limit = lambda name, metric, at, path, **x: {"name": name, "metric": metric, "stat": "p95", "at_most": at, "groups": [path], **x}
    when = [limit("order", "group_duration", "3s", "checkout", workflows=["buy"]), limit("clock", "group_duration", "40ms", "checkout", severity="warn"), limit("wire", "group_response", "2s", "checkout/pay"), limit("rare", "group_duration", "3s", "refund")]
    def go(when, *args):
        v = f"{tmp}/verdict.json"; s, out, code = run_folder(t, {"buy": {"steps": steps}}, {"stop": {"when": when}} if when else {}, ("--stages", "200:10s", "--start-rps", "200", "--verdict", v, *args)); assert s, out[-1500:]
        return s, code, {c["name"]: (c["outcome"], c.get("scope"), c.get("n"), c["reason"]) for c in json.load(open(v))["conditions"]}
    s, code, got = go(when, "--gate"); n = 2000
    assert {k: x[0] for k, x in got.items() if "default" not in k} == {"order": "pass", "clock": "fail", "wire": "pass", "rare": "too_few"}, got
    assert got["order"][1] == {"workflows": ["buy"], "groups": ["checkout"]} and near(got["order"][2], n - 20, n) and got["rare"][2] == 20 and "needs 73" in got["rare"][3] and "(checkout)" in got["clock"][3], got
    assert code == 10, code
    s, code, got = go(when[:1] + when[2:3], "--gate"); assert code == 0, (code, got)
    s, code, got = go([limit("clock", "group_duration", "40ms", "checkout")], "--gate"); assert code == 3 and got["clock"][0] == "fail", (code, got)
    s, code, got = go([], "--stop-when", "group_duration_p95[checkout]>40ms", "--stop-window", "5s", "--gate"); assert "group duration p95 (checkout) " in s["slo_stop"]["breached"][0] and s["duration_s"] < 9 and code == 3, (s.get("slo_stop"), s["duration_s"], code)
    s, out, code = run_folder(t, {"buy": {"steps": steps}}, args=("--stop-when", "group_duration_p95[chekout]>40ms")); assert s is None and "checkout" in out, out[-600:]
@case
def order_folder(t):
    """Поля LOAD/ доходят до движка; предел виден в выводе CLI."""
    if not EDGE: return
    steps = [{"stepId": "next", L: {"pick": "cycle", "choose": [{"name": "a", "weight": 2, "steps": [step("a")]}, {"name": "b", "weight": 1, "steps": [step("b")]}]}}, {"stepId": "any", L: {"order": "random", "steps": [step("x"), step("y")]}}, {"stepId": "order", L: {"maxTotal": 5, "steps": [step("pay")]}}, step("token", **{L: {"atMostEvery": "1h"}})]
    s, out, code = run_folder(t, {"buy": {"steps": steps}})
    assert s and code == 0, (code, out[-1500:])
    assert (count("/a"), count("/b"), count("/x"), count("/y"), count("/pay")) == (14, 6, 20, 20, 5) and 1 <= count("/token") <= t, collections.Counter(paths())
    assert "buy.order  executed 5 of 5" in out, out[-900:]
@case
def simulate_folder(t):
    """Исход группы по последнему ответу; заглушка не входит в запросы; доля провалов."""
    if not EDGE: return
    steps = [{"stepId": "pay", L: {"group": "pay", "successWhen": "$statusCode == 200", "steps": [step("first", parameters=[{"name": "code", "in": "query", "value": 500}], **{L: {"onError": "continue"}}), step("second", parameters=[{"name": "n", "in": "query", "value": "v{$steps.play.outputs.id}"}])]}}]
    play = {"stepId": "play", L: {"simulate": {"duration": "50ms", "outputs": {"id": 7}}}}
    s, out, _ = run_folder(t, {"buy": {"steps": [play, *steps]}})
    g = s and row(s["groups"], path="pay")
    assert g and (g["runs"], g.get("failed", 0)) == (20, 0) and s["requests"] == 40 and abs(s["failed_rate"] - 0.5) < 1e-9, (g, out[-1500:])
    assert {h[4]["n"] for h in hits if h[1] == "/second"} == {"v7"} and "buy.play  20 simulated, 0 failed" in out, out[-900:]
    play[L]["simulate"].update(duration="1ms", outcome={"fail": 0.02})
    s, out, _ = run_folder(t, {"buy": {"steps": [play, step("never", **{L: {"probability": 0}})]}}, args=["--stages", "500:20s"])
    n = s and row(s["flow_nodes"], step="play")
    assert n and n["simulated"] == 10000 and 155 <= n["simulated_failed"] <= 245 and s["requests"] == 0 == len(hits), (n, out[-1500:])
@case
def debug_folder(t):
    """Ветви отладки, страница журнала, сохранённые ответы и сверка с ними."""
    if not EDGE: return
    pick = lambda id, *names: {"stepId": id, L: {"choose": [{"name": n, "weight": 1 if i else 99, "steps": [step(f"{id}-{n}")]} for i, n in enumerate(names)]}}
    d = tempfile.mkdtemp(dir=tmp)
    debug = lambda flow, *args: run_folder(t, {"buy": {"steps": flow}}, args=["--debug=full", "--debug-file", f"{d}/{time.time_ns()}.jsonl", *args])
    flow = [pick("three", "a", "b", "c"), pick("two", "d", "e"), pick("pair", "f", "g"), step("rare", **{L: {"probability": 0.01}})]
    s, out, code = debug(flow, "--all-branches")
    assert s and code == 0 and count("/three-a") == 1 and all(count(f"/{p}") >= 1 for p in ("three-b", "three-c", "two-d", "two-e", "pair-f", "pair-g", "rare")) and out.count("buy #") <= 7 and "every one was taken" in out, (collections.Counter(paths()), out[-1500:])
    s, out, code = debug(flow, "--branch", "three=c", "--branch", "rare=yes")
    assert s and code == 0 and count("/three-c") == count("/rare") == 1 and out.count("buy #") == 1, (paths(), out[-1500:])
    s, out, code = debug(flow, "--branch", "three=paypal")
    assert code == 2 and len(hits) == 0 and "three=a, three=b, three=c" in out and "rare=yes" in out, (code, out[-900:])
    hidden = [{**pick("deep", "x"), L: {"choose": [{"name": "x", "steps": [{**step("later"), L: {"when": "$statusCode == 404"}}], "weight": 1}]}}]
    s, out, code = debug([step("home"), *hidden], "--all-branches")
    assert s and "Not reached" in out and "step later" in out, out[-1500:]
    one = [step("home")]
    s, out, code = debug(one, "--html", f"{d}/page.html", "--save-responses", f"{d}/before")
    page = open(f"{d}/page.html").read()
    assert code == 0 and "<script" not in page and "iframe sandbox" in page and os.stat(f"{d}/before").st_mode & 0o777 == 0o700 and os.stat(f"{d}/page.html").st_mode & 0o777 == 0o600, out[-1500:]
    s, out, code = debug([step("warm"), *one], "--compare", f"{d}/before")
    assert code == 3 and "2 differences" in out and "buy.home /n: 1 → 2" in out and "buy.warm: not saved before" in out, (code, out[-1500:])
    s, out, code = debug([step("warm"), *one], "--compare", f"{d}/before", "--ignore", "/n")
    assert code == 3 and "1 difference" in out and "/n:" not in out, (code, out[-1500:])
    s, out, code = debug(one, "--compare", f"{d}/before")
    assert code == 0 and "no differences" in out, (code, out[-1500:])
    s, out, code = debug(one, "--save-responses", f"{d}/before")
    assert code == 2 and len(hits) == 0 and "not empty" in out, (code, out[-900:])

@case
def skew_folder(t):
    """Частые строки таблицы, вес 0, числа с zipf и доля десяти самых частых."""
    if not EDGE: return
    table = "id,sales\n" + "".join(f"p{i},{0 if i % 2 else 1}\n" for i in range(1000))
    q = lambda name, value: {"name": name, "in": "query", "value": value}
    steps = [step("item", parameters=[q("a", "$inputs.often#/id"), q("b", "$inputs.sold#/id"), q("c", "$inputs.low")])]
    row_ = {"kind": "row", "data": "goods", "order": "random"}
    inputs = {"often": {**row_, "skew": {"zipf": 1}}, "sold": {**row_, "weight": "sales"}, "low": {"kind": "random", "min": 1, "max": 1000, "distribution": "zipf"}}
    s, out, code = run_folder(t, {"buy": {"inputs": {"type": "object", "properties": {k: {} for k in inputs}}, "steps": steps}}, {"inputs": {"buy": inputs}}, ["--stages", "2000:20s"], {"goods": table})
    assert s and len(hits) == 40000, (code, len(hits), out[-1500:])
    total = sum(1 / k for k in range(1, 1001))
    for name, key in (("a", lambda k: f"p{k - 1}"), ("c", str)):
        seen = collections.Counter(h[4][name] for h in hits)
        for k in range(1, 6): assert abs(seen[key(k)] / 40000 * total * k - 1) < 0.08, (name, k, seen[key(k)])
    assert all(int(h[4]["b"][1:]) % 2 == 0 for h in hits) and len({h[4]["b"] for h in hits}) == 500
    assert [(x["input"], x["rows"], x["top10_share"]) for x in s["data_skew"]] == [("often", 1000, 0.391), ("sold", 1000, 0.02)] and "make 39% of the choices" in out, (s["data_skew"], out[-900:])
    # `pick`: список из ответа, частые — первые элементы; вес берётся из поля элемента.
    steps = [{**step("goods"), "outputs": {"items": "$response.body#/items"}}, step("item", parameters=[q("a", "$inputs.often#/id"), q("b", "$inputs.sold#/id")])]
    pick = {"kind": "pick", "from": "$steps.goods.outputs.items"}
    s, out, code = run_folder(t, {"buy": {"inputs": {"type": "object", "properties": {"often": {}, "sold": {}}}, "steps": steps}}, {"inputs": {"buy": {"often": {**pick, "skew": {"zipf": 1}}, "sold": {**pick, "weight": "sales"}}}}, ["--stages", "500:20s"])
    items = [h for h in hits if h[1] == "/item"]; assert s and code == 0 and len(items) == 10000, (code, len(items), out[-1500:])
    seen = collections.Counter(h[4]["a"] for h in items); total = sum(1 / k for k in range(1, GOODS + 1))
    for k in range(1, GOODS + 1): assert abs(seen[f"g{k - 1}"] / 10000 - 1 / k / total) < 0.02, (k, seen)
    sold = collections.Counter(h[4]["b"] for h in items); assert set(sold) == {f"g{i}" for i in range(0, GOODS, 2)} and all(abs(n / 10000 - 0.2) < 0.02 for n in sold.values()), sold
@case
def naughty_folder(t):
    """Каждая строка набора доходит через query, JSON и форму без порчи; провалы — по номерам."""
    if not EDGE: return
    want = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "naughty.json")))
    steps = [step("find", parameters=[{"name": "n", "in": "query", "value": "$inputs.odd"}]),
        {**step("save", requestBody={"contentType": "application/json", "payload": {"n": "$inputs.odd"}}), "operationPath": "{$sourceDescriptions.shop.url}#/paths/~1save/post"},
        {**step("form", requestBody={"contentType": "application/x-www-form-urlencoded", "payload": [{"name": "n", "value": "$inputs.odd"}]}), "operationPath": "{$sourceDescriptions.shop.url}#/paths/~1form/post"}]
    bad = step("bad", parameters=[{"name": "n", "in": "query", "value": "$inputs.odd"}, {"name": "code", "in": "query", "value": 500}])
    schema = {"type": "object", "properties": {"odd": {}}}
    n = len(want)
    s, out, code = run_folder(t, {"buy": {"inputs": schema, "steps": steps}}, {"inputs": {"buy": {"odd": {"kind": "naughty"}}}}, ["--stages", f"{n}:1s"])
    assert s and code == 0 and s["requests"] == 3 * n and "naughty" not in s, (code, s and s["requests"], out[-1500:])
    got = {"/find": [h[4]["n"] for h in hits if h[1] == "/find"], "/save": [json.loads(h[5])["n"] for h in hits if h[1] == "/save"], "/form": [dict(urllib.parse.parse_qsl(h[5].decode(), keep_blank_values=True))["n"] for h in hits if h[1] == "/form"]}
    for path, texts in got.items(): assert sorted(texts) == sorted(want), (path, [x for x in want if x not in texts][:5])
    s, out, code = run_folder(t, {"buy": {"inputs": schema, "steps": [bad]}}, {"inputs": {"buy": {"odd": {"kind": "naughty", "sets": ["unicode"]}}}}, ["--stages", "100:1s"])
    assert s and [(x["string"], x["failed"]) for x in s["naughty"]] == [(i, 2) for i in range(1, 51)] and "expression_failures" not in s and "string 1: 2 failed" in out, (s and s.get("naughty"), out[-1500:])
    # В журнале у запроса стоит номер строки, а не только она сама.
    f = f"{tempfile.mkdtemp(dir=tmp)}/journal.jsonl"
    s, out, code = run_folder(t, {"buy": {"inputs": schema, "steps": [bad]}}, {"inputs": {"buy": {"odd": {"kind": "naughty", "sets": ["unicode"]}}}}, ["--debug=full", "--debug-file", f])
    sent = [x for x in map(json.loads, open(f)) if x["type"] == "request"]
    assert [x["naughty"] for x in sent] == [{"odd": 1}] and [h[4]["n"] for h in hits] == [want[0]], (sent, hits, out[-900:])

@case
def setups_folder(t):
    """Списки setup и teardown: выход называет свою подготовку, снятый сценарий, файл выходов и одна уборка."""
    if not EDGE: return
    make = lambda code=200: {**step("make"), "outputs": {"n": "$response.body#/n"}, "parameters": [{"name": "code", "in": "query", "value": code}]}
    reader = lambda id: {"inputs": {"type": "object", "properties": {"n": {}}}, "steps": [step(id, parameters=[{"name": "n", "in": "query", "value": "$inputs.n"}])]}
    take_ = lambda id: {"n": {"kind": "setup", "workflow": id, "from": "$steps.make.outputs.n"}}
    def folder(code, args=(), required=False):
        return run_folder(t, {"browse": reader("home"), "buy": reader("pay"), "seed": {"steps": [make()]}, "buyers": {"steps": [make(code)]}, "clean": reader("bye")},
            {"mix": {"browse": 1, "buy": 1}, "setup": [{"workflow": "seed", "timeout": "2m"}, {"workflow": "buyers", "for": ["buy"], "required": required}], "teardown": ["clean"],
             "inputs": {"browse": take_("seed"), "buy": take_("buyers"), "clean": take_("seed")}}, args)
    count = lambda p: len([h for h in hits if h[1] == p])
    s, out, code = folder(500)
    assert s and code == 10 and (count("/home"), count("/pay"), count("/bye")) == (10, 0, 1), (code, paths()[:5], out[-1500:])
    assert [r["outcome"] for r in s["setups"]] == ["ok", "failed"] and s["workflows_dropped"][0]["workflow"] == "buy" and "buy did not run" in out, (s["setups"], out[-900:])
    s, out, code = folder(500, required=True)
    assert code == 5 and count("/home") == 0 and "Setup failed (buyers)" in out, (code, out[-900:])
    f = f"{tmp}/kept-{t}.json"
    s, out, code = folder(200, ["--save-setup-outputs", f]); assert code == 0 and count("/bye") == 0 and count("/pay") == 10, (code, out[-900:])
    n = str(json.load(open(f))["outputs"]["seed/make"]["n"])
    s, out, code = folder(200, ["--no-setup", "--setup-outputs", f])
    assert code == 0 and count("/make") == 0 and {h[4]["n"] for h in hits if h[1] == "/home"} == {n} and "the setup did not run" in out, (code, out[-900:])
    s, out, code = folder(200, ["--only-teardown", "--setup-outputs", f])
    assert code == 0 and [(h[1], h[4]["n"]) for h in hits] == [("/bye", n)], (code, paths(), out[-900:])

@case
def groups_otlp(t):
    """Приёмник с официальными описаниями protobuf (oracle/e2e/target.go): OTLP_TARGET — его порт, OTLP_DIR — приставка файлов стенда."""
    at, d = os.environ.get("OTLP_TARGET"), os.environ.get("OTLP_DIR")
    if not at: return
    import urllib.request
    report = lambda: json.load(urllib.request.urlopen(f"http://localhost:{at}/otlp/report"))
    before = report()
    p = plan([block("pay", [get("home", ms=30), wait("w", 100)], group="checkout")], 50, 3)
    p.update(telemetry={"otlp": {"endpoint": f"https://localhost:{int(at) + 100}/otlp", "headers": [{"name": "x-key", "env": "OTLP_KEY"}]}, "traces": {"exportRatio": 0, "propagateSampled": 0}}, requiredSecretEnv=["OTLP_KEY"])
    s, code = run_plan(p, t, ["--ca-cert", f"{d}-ca.pem", "--secrets", f"{d}-secrets"]); now = report()
    for name in ("duration", "response"):
        k = f"metric capacitylab.group.{name} s"
        assert now[k + " exp"] - before.get(k + " exp", 0) == 150 and all(now[f"{k} @capacitylab.{a}"] for a in ("workflow", "group", "outcome")), {x: y for x, y in now.items() if "group" in x}
    assert code == 0 and s["groups"][0]["runs"] == 150 and not s["otlp"].get("last_error"), (code, s.get("otlp"))

def pick_by(how, branches, scope="run"): return {"kind": "choose", "stepId": "next", "pick": how, "scope": scope, "branches": [{"name": n, "weight": w, "steps": st} for n, w, st in branches], "successCriteria": [], "controls": controls()}
def chooser(p, ops):
    """Операции веток: requests() их не видит."""
    prog = p["workflows"][0]["program"]; prog["steps"] += [{**s, "stepId": leaf(s["stepId"]), "maxExecutions": 1000} for s in requests(ops)]
    p["operations"] += [o for o in operations(list(requests(ops))) if o["id"] not in {x["id"] for x in p["operations"]}]; return p
def count(path): return len([h for h in hits if h[1] == path])
@case
def order_cycle(t):
    a, b = get("a"), get("b")
    p = chooser(plan([get("home"), pick_by("cycle", [("a", 2, [a]), ("b", 1, [b])])], 1000, 3), [a, b])
    run_whole(p, t); assert (count("/a"), count("/b")) == (2000, 1000), (count("/a"), count("/b"))
    got = [0, 0]
    for part in ("0:1/2", "1/2:1"):
        run_whole({**p, "executionSegment": part, "executionSegmentSequence": "0,1/2,1"}, t); got = [got[0] + count("/a"), got[1] + count("/b")]
    assert got == [2000, 1000], got
@case
def order_limit(t):
    s, _ = run_whole(plan([block("order", [get("pay")], limit={"total": 100}), get("home")], 2000, 5), t)
    n = row(s["flow_nodes"], step="order"); assert count("/pay") == 100 == n["executed"] == n["allowed"] and count("/home") == 10000, (count("/pay"), count("/home"), n)
@case
def order_shuffle(t):
    s, _ = run([block("any", [get("a"), get("b"), get("c")], shuffle=True)], 2000, 3, t)
    by = collections.defaultdict(str)
    for h in hits: by[h[2][0]] += h[1]
    seen = collections.Counter(by.values()); assert len(seen) == 6 and all(880 < n < 1120 for n in seen.values()), seen
@case
def order_every(t):
    """Общий срок — у потока; свой — у каждого из двух пользователей; между проходами блок отдаёт прежний выход."""
    token = get("token"); home = get("home", ms=50)
    def body(scope):
        p = plan([block("login", [token], every={"ms": 1000, "scope": scope}), home], 20, 5)
        for q in requests(p["workflows"][0]["program"]["program"]["workflows"]["main"]["steps"]):
            if q["stepId"] == "token": q["outputs"] = {"n": "$response.body#/n"}
            else: q["parameters"] = [{"name": "n", "in": "query", "value": "$steps.token.outputs.n"}]
        p["workflows"][0]["program"]["steps"] = [{**x, "stepId": leaf(x["stepId"]), "maxExecutions": 1000} for x in requests(p["workflows"][0]["program"]["program"]["workflows"]["main"]["steps"])]
        return p
    s, _ = run_plan(body("run"), t); assert 4 * t <= count("/token") <= 6 * t and count("/home") >= 95, (count("/token"), count("/home"), s.get("flow_nodes"))
    p = body("user"); w = p["workflows"][0]
    w["arrivals"] = {"kind": "closed", "maxRateMilli": 100000, "rampUpSeconds": 0, "holdSeconds": 5, "thinkMinMs": 50, "thinkMaxMs": 50}; w["maxInFlight"] = 2; w["phases"][0].update(startRateMilli=100000, rateMilli=100000)
    s, _ = run_plan(p, t); issued = [h for h in hits if h[1] == "/token"]; used = {h[4]["n"] for h in hits if h[1] == "/home"}
    assert 8 <= len(issued) <= 12 and 4 <= len(used) <= len(issued) and "" not in used and count("/home") > 60, (len(issued), used, count("/home"))

bad = 0
for name, f in CASES.items():
    if only and name not in only: continue
    for t in (1, 4):
        try: f(t); print(f"ok   {name} потоков {t}{'' if EDGE or name != 'load_folder' else ' (пропущен: нет EDGE_DIR)'}", flush=True)
        except Exception as e: bad += 1; print(f"FAIL {name} потоков {t}: {type(e).__name__} {str(e)[:900]}", flush=True)
sys.exit(1 if bad else 0)

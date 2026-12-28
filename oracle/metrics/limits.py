"""Сверки условий 3.17–3.20: движок сам останавливает прогон и пишет строки условий. Запуск: limits.py ДВИЖОК [ИМЕНА]"""
import asyncio, hashlib, json, os, subprocess, sys
from stand import *

def lim(metric, stat, op, value, **x): return {"metric": metric, "stat": stat, "op": op, "value": value, **x}
def cond(label, *limits, bounds=(), **x): return {"label": label, "bounds": list(bounds), **({"limits": list(limits)} if limits else {}), **x}
def stops(*conds, window=5, **x): return {"windowSeconds": window, "conditions": list(conds), **x}
def rows(s, i=0): return {(r["condition"], r.get("workflow", ""), r.get("operation", "")): r for r in s["stages"][i]["scopes"]}
def p95(b): return {"metric": "latency", "percentile": 95, "maxMs": b}

@check
def errors_count():
    """3.17: каждый десятый ответ — 500, предел 10 ошибок: остановка в ту же секунду; ниже предела прогон доходит до конца."""
    codes = ",".join(["200"] * 9 + ["500"])
    def make(most=10, k="e"): return plan([flow([ph("s", 0, 8, 100)], [step(parameters=q(codes=codes, k=k))])], stopConditions=stops(cond("no more", lim("errors", "count", "le", most))), requires=["slo.count-bounds"])
    for name, s in threads(make):
        same(f"{name}: причина", s["slo_stop"]["breached"][0][:24], "no more: errors count 20"[:21] + s["slo_stop"]["breached"][0][21:24]); near(f"{name}: когда", s["duration_s"], 2.0, 1.0)
        r = rows(s)[("no more", "", "")]["limits"][0]; same(f"{name}: счёт строки", r["so_far"], round(s["failed_rate"] * s["requests"]))
    s = summary(make(80, "f")); same("ровно предел", ("slo_stop" in s, rows(s)[("no more", "", "")]["limits"][0]["sum"]), (False, 80))
    s = summary(plan([flow([ph("s", 0, 6, 100)], [step(parameters=q(codes=codes, k="g"))])], stopConditions=stops(cond("no more", lim("errors", "count", "le", 10)), delaySeconds=4))); near("отсрочка", s["duration_s"], 4, .5)
    s = summary(plan([flow([ph("s", 0, 3, 100)], [step(parameters=q(codes=codes, k="h"))])], stopConditions=stops(cond("no more", lim("errors", "count", "le", 10), severity="warn"))))
    same("предупреждение", ("slo_stop" in s, len(s["slo_warned"])), (False, 1))

@check
def stages_add_up():
    """3.17: счёт идёт с начала прогона, ступень вне замера в него не входит."""
    def make(): return plan([flow([ph("w", 0, 1, 50, measure=False), ph("a", 1, 1, 50), ph("b", 2, 1, 50)], [step(parameters=q(codes="200,500", k="u"))])], stopConditions=stops(cond("e", lim("errors", "count", "le", 1000))))
    for name, s in threads(make): same(name, [rows(s, i)[("e", "", "")]["limits"][0]["so_far"] for i in range(3)], [0, 25, 50])

@check
def percentiles():
    """3.17: p99.9, среднее и наибольшее: 5 медленных из 2000 — в строках условия и в причине остановки."""
    def make(): return plan([flow([ph("s", 0, 4, 500)], [step(parameters=q(ms="2"))])], stopConditions=stops(cond("tail", lim("latency", "p99.9", "le", 3000), lim("latency", "avg", "lt", 300), lim("latency", "max", "le", 10000))), requires=["slo.percentile-bounds"])
    for name, s in threads(make):
        r = rows(s)[("tail", "", "")]; same(f"{name}: замеров", [x["n"] for x in r["limits"]], [2000] * 3); same(f"{name}: гистограмма", sum(r["limits"][0]["value_hist"]["counts"]) + r["limits"][0]["value_hist"].get("zero", 0), 2000)
        near(f"{name}: среднее", r["limits"][1]["sum"] / 2000, 3.0, 25); same(f"{name}: без остановки", "slo_stop" in s, False)
    s = summary(plan([flow([ph("s", 0, 12, 50)], [step(parameters=q(ms="50"))])], stopConditions=stops(cond("mean", lim("latency", "avg", "lt", 20)))))
    same("окно среднего", s["slo_stop"]["breached"][0].split(",")[1], " not below 20 ms"); near("после первого окна", s["duration_s"], 5, 1.5)

@check
def handshakes():
    """3.18: рукопожатие есть только у новых соединений: при повторном использовании замеров почти нет."""
    d = tempfile.mkdtemp(); subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-keyout", f"{d}/k", "-out", f"{d}/c"], check=True, capture_output=True)
    import ssl
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(f"{d}/c", f"{d}/k"); at = listen(serve, ssl=ctx)
    def make(**kw): return plan([flow([ph("s", 0, 2, 50)], [step(parameters=q(**kw))], maxInFlight=1)], targets={"target": f"https://127.0.0.1:{at}"}, insecureSkipTLSVerify=True, stopConditions=stops(cond("hs", lim("tls", "p95", "le", 100), lim("connect", "max", "le", 100))), requires=["slo.any-metric"])
    s = summary(make(close="1")); r = rows(s)[("hs", "", "")]["limits"]; same("новое на запрос", (r[0]["n"], r[1]["n"]), (s["new_conns"],) * 2); same("все новые", s["new_conns"], s["requests"])
    s = summary(make()); same("повторное", rows(s)[("hs", "", "")]["limits"][0]["n"], s["new_conns"])

@check
def sizes_and_own():
    """3.18: байты ответа, своя метрика и частота; счётчики равны ответу сервера."""
    def make():
        s_ = step(parameters=q(size="1000"), record=[{"metric": "big", "value": "$statusCode", "op": "==", "right": 200}])
        return plan([flow([ph("s", 0, 2, 100)], [s_])], metrics=[{"name": "big", "kind": "rate"}], stopConditions=stops(cond("c", lim("body_in", "avg", "between", 1000, high=200000), lim("custom:big", "share", "ge", .5), lim("requests", "rate", "ge", 1), lim("iterations", "count", "ge", 1))), requires=["metrics.custom", "slo.any-metric"])
    for name, s in threads(make):
        r = rows(s)[("c", "", "")]["limits"]; same(name, [(x["n"], x["sum"]) for x in r], [(200, 200000), (200, 200), (200, 200), (200, 200)]); same(f"{name}: без остановки", "slo_stop" in s, False)
    refused(plan([flow([ph("s", 0, 1, 1)], [step()])], stopConditions=stops(cond("c", lim("latncy", "p95", "le", 1)))), "no such metric")
    refused(plan([flow([ph("s", 0, 1, 1)], [step()])], stopConditions=stops(cond("c", lim("latency", "p99.999", "le", 1)))), "no such statistic")
    refused(plan([flow([ph("s", 0, 1, 1)], [step()])], stopConditions=stops(cond("c", lim("body_in", "p95", "le", 1)))), "body_in has no p95")

@check
def workflows():
    """3.19: два сценария с одной операцией, 20 и 200 мс: строки условия у каждого свои, останавливает только второй."""
    def make(names, secs=2):
        w = lambda id, ms: flow([ph("s", 0, secs, 50)], [step(parameters=q(ms=str(ms)))], id=id, maxInFlight=1000)
        return plan([w("fast", 20), w("slow", 200)], stopConditions=stops(*(cond(n, bounds=[p95(100)], workflows=[n]) for n in names)))
    for name, s in threads(lambda: make(["fast", "slow"])):
        r = rows(s); same(name, [(r[(n, n, "")]["requests"], r[(n, n, "")]["limits"][0]["n"]) for n in ("fast", "slow")], [(100, 100)] * 2)
    same("быстрый держит", "slo_stop" in summary(make(["fast"], 8)), False); same("медленный останавливает", summary(make(["slow"], 8))["slo_stop"]["breached"][0][:9], "slow: p95")

@check
def old_workflows():
    """3.19: план прежнего вида, где строк не хватает или имена совпали, по-прежнему принят и останавливает прогон."""
    w = lambda id: flow([ph("s", 0, 8, 50)], [step(parameters=q(ms="50"))], id=id, maxInFlight=1000)
    ops = ["a", *(f"x{i}" for i in range(40))]
    s = summary(plan([w("one"), w("two")], stopConditions=stops(cond("same", bounds=[p95(5000)], workflows=["one"]), cond("same", bounds=[p95(10)], workflows=["two"]), cond("wide", bounds=[p95(5000)], workflows=["one", "two"], operations=ops))))
    same("остановка", s["slo_stop"]["breached"][0][:9], "same: p95"); same("строки", [r["condition"] for r in s["stages"][0]["scopes"]], ["same"])

@check
def iteration():
    """3.19: 1 с, пауза 3 с, 1 с → active 2 с, full 5 с; проваленные итерации не входят, но сосчитаны."""
    times = [lim("iteration", "max", "le", 60000, time=t) for t in ("active", "full")]
    def make(): return plan([flow([ph("s", 0, 1, 4)], [step(parameters=q(ms="1000")), step("b", parameters=q(ms="1000"), client={"pause": {"beforeMinMs": 3000, "beforeMaxMs": 3000, "afterMinMs": 0, "afterMaxMs": 0}})], drainSeconds=10)], stopConditions=stops(cond("i", *times)), requires=["slo.iteration-duration"])
    for name, s in threads(make):
        r = rows(s)[("i", "", "")]["limits"]; same(f"{name}: итераций", [x["n"] for x in r], [4, 4]); near(f"{name}: active", r[0]["max"], 2000, 150); near(f"{name}: full", r[1]["max"], 5000, 200)
    s = summary(plan([flow([ph("s", 0, 2, 50)], [step(parameters=q(codes="200,500", k="i"))])], stopConditions=stops(cond("i", *times))))
    same("проваленные", [(x["n"], x["left_out"]) for x in rows(s)[("i", "", "")]["limits"]], [(50, 50)] * 2)

@check
def parallel_active():
    """3.19: два параллельных запроса по 500 мс → active 500 мс, а не секунда; группа считается отдельно."""
    leaf = lambda id: f"main_{id}_" + hashlib.sha256(json.dumps(["main", id], separators=(",", ":")).encode()).hexdigest()
    control = {"maxVisits": 10, "schedule": {"kind": "dependencies", "steps": []}, "repetition": {"kind": "once"}, "beforeSeconds": 0, "afterSeconds": 0, "onSuccess": [], "onFailure": []}
    steps = [step(id, parameters=q(ms="500")) for id in ("a", "b")]
    f = flow([ph("s", 0, 1, 4)], [{**x, "stepId": leaf(x["stepId"]), "maxExecutions": 10} for x in steps])
    f["program"]["program"] = {"entry": "main", "limits": {"maxRequests": 1000, "maxTransitions": 10000, "maxDepth": 16, "maxConcurrency": 32, "maxDurationSeconds": 300, "maxValueBytes": 65536, "maxDataBytes": 1 << 20},
        "workflows": {"main": {"inputs": {}, "inputSchema": {"type": "object", "properties": {}}, "outputs": {}, "steps": [{"kind": "request", "request": x, "successCriteria": [], "controls": control} for x in steps]}}}
    s = summary(plan([f], stopConditions=stops(cond("i", lim("iteration", "max", "le", 60000, time="active"), lim("iteration", "max", "le", 60000, time="full")))))
    r = rows(s)[("i", "", "")]["limits"]; same("итераций", [x["n"] for x in r], [4, 4]); near("active", r[0]["max"], 500, 100); near("full", r[1]["max"], 500, 100)

@check
def labels():
    """3.20: пятая часть запросов — premium и медленная: условие видит только их; 1000 чужих значений не мешают."""
    def make(top=100, values=["premium", "free", "free", "free", "free"]):
        s_ = step(parameters=[{"in": "query", "name": "ms", "value": "$inputs.ms"}], labels={"tier": "$inputs.tier"})
        return plan([flow([ph("s", 0, 8, 100)], [s_], inputs={"tier": {"kind": "row", "data": "tier", "order": "sequential"}, "ms": {"kind": "row", "data": "ms", "order": "sequential"}})], data={"tier": values, "ms": ["150" if v == "premium" else "5" for v in values]},
            labels=[{"name": "tier"}], stopConditions=stops(cond("premium", bounds=[p95(top)], labels={"tier": "premium"}), cond("all", lim("latency", "avg", "lt", 100))), requires=["metrics.labels", "slo.tag-filter"])
    for name, s in threads(make): same(f"{name}: остановка", (len(s["slo_stop"]["breached"]), s["slo_stop"]["breached"][0][:12]), (1, "premium: p95"))
    many = [f"v{i}" if i % 5 else "premium" for i in range(1000)]
    s = summary(make(1000, many)); r = rows(s)[("premium", "", "")]; same("только premium", (r["requests"], r["labels"], "slo_stop" in s), (160, {"tier": "premium"}, False))

@check
def parts():
    """Две части и один движок: сумма строк условий та же."""
    def make(**x): return plan([flow([ph("s", 0, 2, 100)], [step(parameters=q(codes="200,200,200,500", k="p"))])], **x, stopConditions=stops(cond("e", lim("errors", "count", "le", 1000), lim("latency", "p99.9", "le", 9000), lim("latency", "max", "le", 9000))))
    files = []
    for i, (at, bounds) in enumerate(PARTS):
        r = run(make(executionSegment=at, executionSegmentSequence=bounds))[0]
        if not r[0]: raise AssertionError(f"часть {i}: код {r[1]} {r[3][-400:]}")
        files.append(f"{tmp}/part-{i}.json"); json.dump(r[0], open(files[-1], "w"))
    out = f"{tmp}/whole.json"; r = subprocess.run([B, "merge", "--out", out, *files], capture_output=True, text=True); same("склейка", (r.returncode, "left out" in r.stderr), (0, False))
    r = rows(json.load(open(out)))[("e", "", "")]; same("сумма", (r["requests"], r["failed"], r["limits"][0]["sum"], r["limits"][0]["so_far"], r["limits"][1]["n"]), (200, r["failed"], r["failed"], r["failed"], 200)); near("ошибок", r["failed"], 50, 1)
    same("гистограмма", sum(r["limits"][1]["value_hist"]["counts"]), 200)

@check
def time_share():
    """3.22: 40 отрезков по секунде, цель 90 %: два плохих терпит, пять — останавливают; части складываются по отрезкам."""
    import time as clock
    slow = {"from": 0, "to": 0, "t0": 0}
    async def moody(r, w):
        try:
            while True:
                await r.readuntil(b"\r\n\r\n"); now = clock.monotonic(); slow["t0"] = slow["t0"] or now
                bad = slow["from"] <= now - slow["t0"] < slow["to"]
                if bad: await asyncio.sleep(.15)
                w.write(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
        except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
        finally: w.close()
    at = listen(moody)
    def make(a, b, secs=20, rate=200, share=.9, **x):
        slow.update({"from": a, "to": b, "t0": 0})
        return plan([flow([ph("up", 0, 1, rate / 2), ph("s", 1, secs, rate)], [step()], maxInFlight=1000)], targets={"target": f"http://127.0.0.1:{at}"}, requires=["slo.time-share"],
            stopConditions=stops(cond("steady", bounds=[p95(100)], timeShare={"share": share, "sliceSeconds": 1}, **x)))
    for name, s in threads(lambda: make(5, 7)):
        r = s["stages"][1]["time_share"][0]; same(f"{name}: дошёл", "slo_stop" in s, False)
        same(f"{name}: отрезков", (r["slices"], r["good"] + r["few"] + r["excluded"] in (17, 18), r["few"]), (20, True, 0)); near(f"{name}: худший", r["worst"]["t_s"], 5, 1); near(f"{name}: значение", r["worst"]["value"], 152, 15)
    for name, s in threads(lambda: make(4, 30)):
        same(f"{name}: остановка", s["slo_stop"]["breached"][0][:8], "steady: "); near(f"{name}: когда", s["duration_s"], 7.5, 1.5)
    s = summary(make(4, 30, 8, severity="warn")); same("предупреждение", ("slo_stop" in s, len(s["slo_warned"])), (False, 1))
    s = summary(make(99, 100, 6, rate=40)); r = s["stages"][1]["time_share"][0]; same("мало ответов", (r["slices"], r["few"], r["good"]), (6, 6, 0))
    files = []
    got = run(*({**make(2, 4, 8, rate=300), "executionSegment": a, "executionSegmentSequence": b} for a, b in PARTS))
    for i, r in enumerate(got): files.append(f"{tmp}/ts-{i}.json"); json.dump(r[0], open(files[-1], "w"))
    out = f"{tmp}/ts.json"; r = subprocess.run([B, "merge", "--out", out, *files], capture_output=True, text=True); same("склейка", (r.returncode, "left out" in r.stderr), (0, False))
    parts = [x[0]["stages"][1]["time_share"][0] for x in got]; whole = json.load(open(out))["stages"][1]["time_share"][0]
    same("части с отрезками, целое без них", (["part" in x for x in parts], "part" in whole), ([True, True], False)); same("целое", (whole["slices"], whole["good"] in (5, 6)), (8, True))

@check
def silent():
    """Без новых условий сводка прежняя: поля `scopes` нет."""
    s = summary(plan([flow([ph("s", 0, 1, 20)], [step()])], stopConditions=stops(cond("a", bounds=[p95(1000)], errorRatio=.5)))); same("поля нет", any("scopes" in x for x in s["stages"]), False)

main()

"""Приёмка данных и состояния (2.50–2.72) на живом движке: check.py LOADGEN [имя…]. Цель — здесь, каждый случай — на 1 и 4 потоках."""
import base64, email.utils, gzip, hashlib, hmac, ipaddress, re, subprocess, asyncio, json, os, sys, tempfile, threading, urllib.parse, collections, datetime, time
B = os.path.abspath(sys.argv[1]); only = sys.argv[2:]; tmp = os.environ.get("WORK") or tempfile.mkdtemp()
Hit = collections.namedtuple("Hit", "at path q cookie head conn body")
hits, conns, replies = [], [0], {}  # replies: путь → функция (Hit) → (код, тело, заголовки)

async def serve(r, w):
    conns[0] += 1; me = conns[0]
    try:
        while True:
            head = (await r.readuntil(b"\r\n\r\n")).decode()
            lines = head.split("\r\n")[1:]; h = {k.lower(): v.strip() for k, _, v in (x.partition(":") for x in lines if x)}
            body = await r.readexactly(int(h.get("content-length", 0)))
            url = urllib.parse.urlsplit(head.split(" ")[1])
            hit = Hit(asyncio.get_running_loop().time(), url.path, dict(urllib.parse.parse_qsl(url.query)), h.get("cookie", ""), h, me, body.decode())
            hits.append(hit)
            code, out, extra = replies.get(url.path, lambda _: (200, {"ok": True}, []))(hit)
            out = json.dumps(out).encode()
            if hit.q.get("ms"): await asyncio.sleep(int(hit.q["ms"]) / 1000)
            w.write((f"HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {len(out)}\r\n" + "".join(f"{k}: {v}\r\n" for k, v in extra) + "\r\n").encode() + out)
            if ("connection", "close") in extra: return
    except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
    finally: w.close()
loop = asyncio.new_event_loop(); server = loop.run_until_complete(asyncio.start_server(serve, "127.0.0.1", 0, backlog=4096)); port = server.sockets[0].getsockname()[1]
threading.Thread(target=loop.run_forever, daemon=True).start()

def step(id, operation="ok", **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def q(**kw): return [{"in": "query", "name": k, "value": v} for k, v in kw.items()]
def ph(dur, rate, id="s", after=0): return {"id": id, "startsAfterSeconds": after, "durationSeconds": dur, "startRateMilli": int(rate * 1000), "rateMilli": int(rate * 1000)}
def flow(phases, steps, id="w", inputs=None, program=None, **x):
    p = {"id": id, "name": id, "steps": steps, **({"inputs": inputs} if inputs else {}), **({"program": program} if program else {})}
    return {"id": id, "deploymentId": "target", "operationId": "ok", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 5, "phases": phases, "program": p, **x}
def closed(users, seconds, steps, think=100, **x):
    """`users` человек, у каждого итерация раз в `think` мс."""
    return flow([ph(seconds, users)], steps, arrivals={"kind": "closed", "maxRateMilli": 100000000, "thinkMinMs": think, "thinkMaxMs": think, "rampUpSeconds": 0, "holdSeconds": seconds}, maxInFlight=users, **x)
OPS = ["ok", "login", "cart", "add", "list", "flaky"]
def plan(flows, **x):
    ops = [{"id": i, "method": "GET", "path": f"/{i}", "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": []} for i in OPS]
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": f"http://127.0.0.1:{port}"}, "operations": ops, "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": flows, **x}
def node(id, operation="ok", controls=None, **x):
    """Узел-запрос структурной программы."""
    return {"kind": "request", "request": step(id, operation, successCriteria=[{"left": "$statusCode", "op": "==", "right": 200}], **x), "successCriteria": [], "controls": {"maxVisits": 100, "schedule": {"kind": "sequence"}, "repetition": {"kind": "once"}, "beforeSeconds": 0, "afterSeconds": 0, "onSuccess": [], "onFailure": [], **(controls or {})}}
def leaf(wf, id): return f"{wf[:20]}_{id[:20]}_" + hashlib.sha256(json.dumps([wf, id], separators=(",", ":")).encode()).hexdigest()
def tree(nodes, inputs=None, wf="w", more=None):
    """Структурная программа и список её шагов для `flow`."""
    limits = {"maxRequests": 100, "maxTransitions": 1000, "maxDepth": 16, "maxConcurrency": 8, "maxDurationSeconds": 300, "maxValueBytes": 65536, "maxDataBytes": 1048576}
    ids = [(wf, n["request"]["stepId"]) for n in nodes if n["kind"] == "request"]
    return {"steps": [step(leaf(*i), maxExecutions=100) for i in ids], "program": {"entry": wf, "limits": limits, "workflows": {wf: {"inputs": inputs or {}, "inputSchema": {}, "outputs": {}, "steps": nodes, **(more or {})}}}}

keys = {}  # слоты секретов прогонов
more = []  # ещё флаги прогона
async def one(i, p, threads):
    a, s, k = f"{tmp}/{i}.json", f"{tmp}/{i}.out.json", f"{tmp}/{i}.keys.json"
    json.dump(keys, open(k, "w"))
    json.dump(p, open(a, "w"))
    proc = await asyncio.create_subprocess_exec(B, "run", "--allow-parallel", "--plan", a, "--summary", s, "--run-id", "same", *(["--secrets", k] if keys else []), *more, stdout=-1, stderr=-1, env={**os.environ, "LOADGEN_THREADS": str(threads)})
    out, err = await proc.communicate()
    got = json.load(open(s)) if os.path.exists(s) else {}
    if os.path.exists(s): os.remove(s)
    return got, proc.returncode, out.decode() + err.decode()
def run(*plans, threads=1, reply=None, flags=()):
    """Прогоны разом; `hits` — запросы только этих прогонов, `conns` — их соединения."""
    hits.clear(); conns[0] = 0; replies.clear(); replies.update(reply or {}); own = list(more); more[:] = [*own, *flags]
    async def all(): return await asyncio.gather(*(one(i, p, threads) for i, p in enumerate(plans)))
    try: return asyncio.run(all())
    finally: more[:] = own
def refused(p, text):
    (_, code, out), = run(p)
    if code == 0 or text not in out: raise AssertionError(f"ожидался отказ «{text}»: {code} {out[-400:]}")
checks = {}
def check(f): checks[f.__name__] = f; return f
def same(name, got, want):
    if got != want: raise AssertionError(f"{name}: {got!r}, а нужно {want!r}")
def near(name, got, want, slack):
    if not abs(got - want) <= slack: raise AssertionError(f"{name}: {got!r}, а нужно {want!r} ± {slack}")
def at(path): return [h for h in hits if h.path == path]

# --- 2.50 data.user-state
def shop(users=10, seconds=2, think=99, failing=0, **x):
    """Вошедший идёт сразу к `cart`; 401 стирает токен."""
    known = [{"kind": "goto", "name": "known", "target": {"kind": "step", "stepId": "cart"}, "criteria": [{"kind": "expression", "tokens": [{"kind": "reference", "expression": "$user.token"}, {"kind": "literal", "value": None}, {"kind": "operator", "op": "!="}]}]}]
    nodes = [node("home", controls={"onSuccess": known}), node("login", "login", outputs={"token": "$response.body#/token"}, effects=[{"do": "user", "set": {"token": "$steps.login.outputs.token"}}]),
        node("cart", "cart", parameters=[{"in": "header", "name": "X-Session", "value": "$user.token"}, *q(u="$user.id", i="$user.iteration")], effects=[{"do": "user", "on": "failure", "reset": ["token"]}])]
    t = tree(nodes)
    return closed(users, seconds, t["steps"], think, program=t["program"], **{"user": {"keep": ["cookies"], "values": {"token": None}}, **x})
class Shop:
    def __init__(s, every=0): s.logins = 0; s.carts = 0; s.every = every; s.denied = []
    def login(s, h): s.logins += 1; return 200, {"token": f"t{s.logins}"}, [("Set-Cookie", f"sid=s{s.logins}; Path=/; Max-Age=600")]
    def cart(s, h):
        s.carts += 1
        if s.every and s.carts % s.every == 0: s.denied.append(h.q); return 401, {}, []
        return 200, {}, []
    def reply(s): return {"/login": s.login, "/cart": s.cart}

@check
def user_state(n):
    """Вход один на человека, `cart` всегда с cookie и своим токеном; номера людей 0…9."""
    s = Shop(); got, = run(plan([shop()]), threads=n, reply=s.reply()); w = got[0]["workflows"][0]
    total = w["outcomes"]["completed"]
    same("входов", s.logins, 10); same("cart на итерацию", s.carts, total)
    if total < 150: raise AssertionError(f"итераций мало: {total}")
    same("cart без cookie", [h for h in at("/cart") if not h.cookie.startswith("sid=")], [])
    same("люди", sorted({int(h.q["u"]) for h in at("/cart")}), list(range(10)))
    for u in range(10): same(f"итерации {u}", sorted(int(h.q["i"]) for h in at("/cart") if h.q["u"] == str(u)), list(range(sum(h.q["u"] == str(u) for h in at("/cart")))))
    same("токен на человека", max(len({h.head["x-session"] for h in at("/cart") if h.q["u"] == str(u)}) for u in range(10)), 1)
    same("сводка", (w["users"]["mode"], w["users"]["keep"], w["users"]["started"], w["users"]["started"] + w["users"]["returned"]), ("persistent", ["cookies", "values"], 10, total))

@check
def user_401(n):
    s = Shop(50); run(plan([shop()]), threads=n, reply=s.reply())
    last = {u: max(int(h.q["i"]) for h in at("/cart") if h.q["u"] == u) for u in {h.q["u"] for h in at("/cart")}}
    ended = sum(int(d["i"]) == last[d["u"]] for d in s.denied)
    if len(s.denied) < 3: raise AssertionError("401 не было")
    same("повторные входы", s.logins - 10, len(s.denied) - ended)

@check
def user_connections(n):
    s = Shop(); run(plan([shop(user={"keep": ["cookies", "connections"], "values": {"token": None}})]), threads=n, reply=s.reply())
    same("соединений", conns[0], 10)
    same("токенов на соединение", max(len({h.head["x-session"] for h in at("/cart") if h.conn == c}) for c in range(1, 11)), 1)
    s = Shop(); (got, _, _), = run(plan([shop(user={"values": {"token": None}}, connections="per-iteration")]), threads=n, reply=s.reply())
    same("per-iteration", conns[0], got["workflows"][0]["outcomes"]["completed"])
    refused(plan([shop(user={"keep": ["connections"]}, connections="per-iteration")]), "contradicts")

@check
def user_reopened(n):
    """Цель закрывает соединение после каждого ответа: новое соединение, а не ошибка."""
    s = Shop(); r = s.reply(); cart = r["/cart"]; r["/cart"] = lambda h: (*cart(h)[:2], [("connection", "close")])
    (got, _, _), = run(plan([shop(user={"keep": ["cookies", "connections"], "values": {"token": None}})]), threads=n, reply=r)
    same("провалов", got["workflows"][0]["outcomes"]["failed"], 0)

@check
def user_returning(n):
    steps = [step("a", "add", parameters=q(i="$user.iteration"))]
    reply = {"/add": lambda h: (200, {}, [("Set-Cookie", "c=1; Path=/")])}
    (got, _, _), = run(plan([closed(100, 5, steps, 40, user={"keep": ["cookies"], "returning": 0.5})]), threads=n, reply=reply)
    if len(hits) < 8000: raise AssertionError(f"итераций мало: {len(hits)}")
    fresh = [h for h in hits if not h.cookie]
    near("новых", len(fresh) / len(hits), 0.5, 0.02)
    same("номер прохода у нового", {h.q["i"] for h in fresh}, {"0"})
    u = got["workflows"][0]["users"]; same("сводка", (u["started"], u["returned"]), (len(fresh), len(hits) - len(fresh)))

@check
def user_limit(n):
    """Значение длиннее памяти проваливает шаг, прежнее остаётся; отказы плана."""
    steps = [step("a", "add", parameters=q(i="$user.iteration", v="$user.v"), effects=[{"do": "user", "set": {"v": "$response.body#/v"}}])]
    big = "x" * 66000; reply = {"/add": lambda h: (200, {"v": big if h.q["i"] == "1" else f"ok{h.q['i']}"}, [])}
    (got, _, _), = run(plan([closed(2, 1, steps, user={"values": {"v": "-"}})]), threads=n, reply=reply)
    for i, v in (("0", "-"), ("1", "ok0"), ("2", "ok0"), ("3", "ok2")): same(f"проход {i}", {h.q["v"] for h in hits if h.q["i"] == i}, {v})
    same("провалы", got["workflows"][0]["outcomes"]["failed"], 2)
    if "user_state_too_large" not in json.dumps(got): raise AssertionError("в сводке нет user_state_too_large")
    refused(plan([flow([ph(1, 1)], [step("a")], user={"values": {"v": 1}})]), "closed model")

# --- 2.51 data.rows-unique, rows-per-user, rows-batch
def table(n, **more): return {"t": [{"id": f"r{i}", **{k: f(i) for k, f in more.items()}} for i in range(n)]}
def row(**x): return {"r": {"kind": "row", "data": "t", "order": "sequential", **x}}
ROW = [step("a", "add", parameters=q(v="$inputs.r#/id"))]
def segment(p, seq, cut): return {**p, "executionSegment": cut, "executionSegmentSequence": seq}
def drawn(): return [h.q["v"] for h in hits]

@check
def rows_once(n):
    """1000 строк при 200/с: 1000 разных, конец на 5-й секунде ± 1, у двух частей 60:40 строки не пересекаются."""
    p = plan([flow([ph(12, 200)], ROW, inputs=row(order="once"))], data=table(1000))
    (got, code, out), = run(p, threads=n)
    same("строк", (len(hits), len(set(drawn()))), (1000, 1000)); near("длительность", got["duration_s"], 5, 1)
    d = got["data"][0]; same("сводка", (d["workflow"], d["input"], d["rows"], d["used"], d["left"], d["rounds"]), ("w", "r", 1000, 1000, 0, 1)); near("кончились", d["exhausted_at_s"], 5, 1)
    if "data_exhausted" not in out: raise AssertionError(out[-300:])
    run(segment(p, "0,3/5,1", "0:3/5"), segment(p, "0,3/5,1", "3/5:1"), threads=n)
    same("части", (len(hits), len(set(drawn()))), (1000, 1000))

@check
def rows_shuffle(n):
    p = plan([flow([ph(10, 300)], ROW, inputs=row(order="shuffle"))], data=table(1000))
    (got, _, _), = run(p, threads=n)
    same("каждая ровно 3 раза", set(collections.Counter(drawn()).values()), {3}); same("строк", len(set(drawn())), 1000); same("круги", got["data"][0]["rounds"], 3)
    if drawn()[:20] == [f"r{i}" for i in range(20)]: raise AssertionError("порядок файла")
    run(segment(p, "0,1/2,1", "0:1/2"), segment(p, "0,1/2,1", "1/2:1"), threads=n)
    same("две части", set(collections.Counter(drawn()).values()), {3})

@check
def rows_skip(n):
    (got, code, _), = run(plan([flow([ph(5, 300)], ROW, inputs=row(onExhausted="skip"))], data=table(1000)), threads=n)
    o = got["workflows"][0]["outcomes"]
    same("исходы", (len(hits), o["completed"], o["skipped"], got["failed_rate"], got["unsent_dispatch"] + got["unsent_slot"]), (1000, 1000, 500, 0, 0)); same("data", got["data"][0]["skipped"], 500)
    near("длительность", got["duration_s"], 5, 1)

@check
def rows_user(n):
    steps = [step("a", "add", parameters=q(v="$inputs.r#/id", u="$inputs.u", i="$inputs.k"))]
    who = {"u": {"kind": "user"}, "k": {"kind": "userIteration"}}
    (got, _, _), = run(plan([closed(50, 2, steps, 100, inputs={**row(scope="user"), **who})], data=table(50)), threads=n)
    by = collections.defaultdict(set)
    for h in hits: by[h.q["u"]].add(h.q["v"])
    same("по одной", {len(v) for v in by.values()}, {1}); same("разные", len(set().union(*by.values())), 50); same("used", got["data"][0]["used"], 50)
    (got, _, out), = run(plan([closed(10, 5, steps, 50, inputs={**row(scope="user", block=4, order="once"), **who})], data=table(40)), threads=n)
    same("блоками", (len(hits), len(set(drawn()))), (40, 40)); same("строка", all(int(h.q["v"][1:]) == int(h.q["u"]) * 4 + int(h.q["i"]) for h in hits), True)
    if "data_exhausted" not in out: raise AssertionError(out[-300:])
    run(plan([closed(10, 1, steps, 50, inputs={**row(scope="user", block=4), **who})], data=table(40)), threads=n)
    same("блок сначала", all(int(h.q["v"][1:]) == int(h.q["u"]) * 4 + int(h.q["i"]) % 4 for h in hits) and len(hits) > 60, True)
    refused(plan([flow([ph(1, 1)], ROW, inputs=row(scope="user"))], data=table(3)), "closed model")

@check
def rows_batch(n):
    three = [step("a", "add", parameters=q(v="{$inputs.r#/0/id},{$inputs.r#/1/id},{$inputs.r#/2/id}"))]
    for order in ("random", "shuffle", "sequential"):
        run(plan([flow([ph(2, 100)], three, inputs=row(order=order, count=3))], data=table(10)), threads=n)
        same(order, {len(set(v.split(","))) for v in drawn()}, {3})
    owners = table(8, owner=lambda i: "abbccccc"[i])
    ops = {"operations": [{**o, "method": "POST", "body": {"kind": "json", "value": {"list": None}}} if o["id"] == "add" else o for o in plan([])["operations"]]}
    whole = lambda at: [step("a", "add", replacements=[{"target": "/list", "value": at}])]
    run(plan([flow([ph(3, 1)], whole("$inputs.r"), inputs=row(groupBy="owner"))], data=owners, **ops), threads=1)
    same("группы", [(json.loads(h.body)["list"]["key"], len(json.loads(h.body)["list"]["rows"])) for h in hits], [("a", 1), ("b", 2), ("c", 5)])
    run(plan([flow([ph(1, 1)], whole("$inputs.r"), inputs=row(all=True))], data=owners, **ops), threads=n)
    same("вся таблица", json.loads(hits[0].body)["list"], owners["t"])

@check
def rows_step(n):
    """Новая строка на каждый заход в шаг, повтор запроса — та же."""
    v = q(v="$inputs.r#/id", i="$inputs.k")
    two = [step("a", "add", parameters=v), step("b", "list", parameters=v)]
    ins = {**row(scope="step"), "k": {"kind": "iteration"}}
    run(plan([flow([ph(1, 10)], two, inputs=ins)], data=table(100)), threads=n)
    same("два шага", {len({h.q["v"] for h in hits if h.q["i"] == str(i)}) for i in range(10)}, {2})
    loop = node("a", "add", {"repetition": {"kind": "times", "times": 3, "maxItems": 3}, "onFailure": [{"kind": "retry", "name": "again", "retryLimit": 1, "retryAfterSeconds": 0, "target": {"kind": "self"}, "criteria": []}]}, parameters=v)
    t = tree([loop], inputs=ins)
    run(plan([flow([ph(1, 10)], t["steps"], program=t["program"], inputs=ins)], data=table(100)), threads=n)
    same("цикл", {tuple(sorted(int(h.q["v"][1:]) - int(h.q["i"]) for h in hits if h.q["i"] == str(i))) for i in range(10)}, {(0, 1, 2)})

@check
def json_rows(n):
    """Строка таблицы — любой JSON: глубина, списки, разные наборы ключей; байты тела как у JSON.stringify."""
    rows = [{"address": {"city": "Омск"}, "items": [1, 2.5, "a\"b", None, True, {"z": 1, "a": []}]}, {"address": {"city": "Perm"}, "items": [], "note": "x"}]
    ops = {"operations": [{**o, "method": "POST", "body": {"kind": "json", "value": {"list": None}}} if o["id"] == "add" else o for o in plan([])["operations"]]}
    steps = [step("a", "add", parameters=q(v="$inputs.r#/address/city"), replacements=[{"target": "/list", "value": "$inputs.r#/items"}])]
    run({**plan([flow([ph(2, 1)], steps, inputs=row())], data={"t": rows}, **ops), "requires": ["data.json-rows"]}, threads=n)
    same("путь", sorted(drawn()), ["Perm", "Омск"])
    same("тело", sorted(h.body if isinstance(h.body, str) else h.body.decode() for h in hits), sorted(json.dumps({"list": r["items"]}, separators=(",", ":"), ensure_ascii=False) for r in rows))
    (got, _, _), = run(plan([flow([ph(2, 1)], [step("a", parameters=q(v="$inputs.r#/note"))], inputs=row())], data={"t": rows}), threads=n)
    same("нет столбца", (drawn(), sum(got["expression_failures"]) if isinstance(got.get("expression_failures"), list) else got["failed_iterations"] if "failed_iterations" in got else 1), (["x"], 1))

@check
def run_variables(n):
    """Параметры прогона движок только возвращает."""
    (got, _, _), = run(plan([flow([ph(1, 2)], [step("a")])], variables={"tenant": "big", "rate": "80"}, environment="staging", preview=["data.set"], requires=["cli.environments", "cli.params", "cli.preview-features"]), threads=n)
    same("variables", got["variables"], {"rate": "80", "tenant": "big"})
    same("environment", got["environment"], "staging")
    same("preview", got["preview"], ["data.set"])
    (got, _, _), = run(plan([flow([ph(1, 2)], [step("a")])]), threads=n)
    same("без них", "variables" in got, False)

# --- 2.57 data.context, data.counter
@check
def run_facts(n):
    """`$run.*` на проводе: ступень начала, номера без повтора, одно время начала, место машины."""
    pars = q(i="$run.iteration", run="$run.id", name="$run.name", at="$run.started_at", s="$run.stage.id", k="$run.stage.index", ms="", e="$run.elapsed_ms", p="$run.progress", place="{$run.region}/{$run.machine}/{$run.machines}", w="$workflow.id", step="$step.id")
    late = [step("a", parameters=[x if x["name"] != "ms" else {**x, "value": "400"} for x in pars]), step("b", parameters=q(i="$run.iteration", s="$run.stage.id"))]
    phases = [ph(1, 20, "s1"), ph(1, 20, "s2", 1)]
    p = plan([flow(phases, late, id=i, maxInFlight=200) for i in ("one", "two")])
    (got, code, out), = run(p, threads=n)
    a = [h.q for h in hits if "name" in h.q]
    same("число", (len(a), len({x["i"] for x in a})), (80, 80))
    same("постоянные", {(x["run"], x["name"], x["place"], x["step"]) for x in a}, {("same", w, "local/0/1", "a") for w in ("one", "two")})
    same("одно начало", len({x["at"] for x in a}), 1)
    same("workflow", {(x["name"], x["w"]) for x in a}, {("one", "one"), ("two", "two")})
    same("ступени", {(x["s"], x["k"]) for x in a}, {("s1", "0"), ("s2", "1")})
    first = {x["i"]: x["s"] for x in a}
    same("оба шага видят начало", [h.q for h in hits if "name" not in h.q and first[h.q["i"]] != h.q["s"]], [])
    for x in a: near("доля", float(x["p"]), int(x["e"]) / 2000, 0.002)
    parts = [{**p, "executionSegment": s, "executionSegmentSequence": "0,1/3,1"} for s in ("0:1/3", "1/3:1")]
    run(*parts, threads=n)
    a = [h.q for h in hits if "name" in h.q]
    same("две части", (len(a), len({x["i"] for x in a}), {x["place"] for x in a}), (80, 80, {"local/0/2", "local/1/2"}))
    refused(plan([flow(phases, [step("a", parameters=q(v="$run.stge"))])]), "$run.stge")
@check
def roles_facts(n):
    """setup, teardown и фон называют себя, номера ступени у них нет."""
    s = [step("a", parameters=q(s="$run.stage.id", k="$fn.json($run.stage.index)"))]
    role = lambda i: {"id": i, "deploymentId": "target", "program": {"id": i, "name": i, "steps": s}}
    run(plan([flow([ph(1, 2)], s, maxInFlight=200), flow([ph(1, 2)], s, id="bg", role="background", maxInFlight=200)], setup=role("before"), teardown=role("after")), threads=n)
    same("номер", {(h.q["s"], h.q["k"]) for h in hits}, {("setup", "null"), ("teardown", "null"), ("background", "null"), ("s", "0")})
    same("роли", {x: sum(h.q["s"] == x for h in hits) for x in ("setup", "teardown", "background", "s")}, {"setup": 1, "teardown": 1, "background": 2, "s": 2})
@check
def counter(n):
    """Счётчик: формула от номера, части и потоки не повторяются, предел тремя способами."""
    def go(c, steps=None, rate=20, **x): return run(plan([flow([ph(1, rate)], steps or [step("a", parameters=q(v="$inputs.c", w="$inputs.c"))], inputs={"c": {"kind": "counter", **c}}, **x)]), threads=n)[0]
    go({"start": 5000, "pad": 8})
    same("ряд", sorted(h.q["v"] for h in hits), [f"{5000 + i:08}" for i in range(20)])
    same("одно за итерацию", [h.q for h in hits if h.q["v"] != h.q["w"]], [])
    go({"start": 5000, "max": 5009, "onMax": "wrap"})
    same("wrap", collections.Counter(h.q["v"] for h in hits), collections.Counter({str(5000 + i): 2 for i in range(10)}))
    (got, _, _) = go({"start": 5000, "max": 5009})
    same("fail", (sorted(int(h.q["v"]) for h in hits), "counter_exhausted" in json.dumps(got)), (list(range(5000, 5010)), True))
    (got, _, out) = go({"max": 9, "onMax": "stop"})
    same("stop", (sorted(int(h.q["v"]) for h in hits), "data_exhausted" in json.dumps(got) + out), (list(range(10)), True))
    base = plan([flow([ph(1, 90)], [step("a", parameters=q(v="$inputs.c"))], inputs={"c": {"kind": "counter", "step": 3}})])
    run(*({**base, "executionSegment": s, "executionSegmentSequence": "0,1/3,1"} for s in ("0:1/3", "1/3:1")), threads=n)
    same("части", sorted(int(h.q["v"]) for h in hits), [3 * i for i in range(90)])
    two = [step("a", parameters=q(v="$inputs.c")), step("b", parameters=q(v="$inputs.c"))]
    go({"scope": "iteration", "start": 1}, two, 5)
    same("iteration", collections.Counter(h.q["v"] for h in hits), collections.Counter({"1": 5, "2": 5}))
    run(plan([closed(3, 1, [step("a", parameters=q(v="$inputs.c", u="$inputs.u"))], think=200, inputs={"c": {"kind": "counter", "scope": "user"}, "u": {"kind": "user"}})]), threads=n)
    for u in "012":
        seen = sorted(int(h.q["v"]) for h in hits if h.q["u"] == u)
        same(f"user {u}", seen, list(range(len(seen))))
    refused(plan([flow([ph(1, 1)], two, inputs={"c": {"kind": "counter", "step": 0}})]), "step cannot be 0")

# --- 2.63 data.random-decimal, random-string, choice
@check
def random_values(n):
    """Дробь, строка, байты и выбор: края, формы, доли, неповторимость."""
    import base64
    def go(rate=1000, seconds=3, steps=None, **inputs):
        names = {k: f"$fn.json($inputs.{k})" for k in inputs}
        run(plan([flow([ph(seconds, rate)], steps or [step("a", parameters=q(**names))], inputs=inputs, maxInFlight=2000)]), threads=n)
        got = [{k: json.loads(v) for k, v in h.q.items()} for h in hits if h.q]
        same("число", len(got), rate * seconds)
        return got
    pay = {"kind": "choice", "values": ["card", "sbp", "cash"], "weights": [70, 25, 5]}
    a = go(d={"kind": "random", "min": 1, "max": 1.02, "digits": 2}, t={"kind": "random", "min": 1, "max": 1.02, "digits": 2, "as": "string"},
        neg={"kind": "random", "min": -0.5, "max": -0.5, "digits": 2, "as": "string"}, s={"kind": "string", "length": [8, 20]}, mine={"kind": "string", "length": 4, "chars": "яё"},
        hexed={"kind": "string", "length": 6, "charset": "hex"}, uni={"kind": "string", "length": 5, "charset": "unicode"},
        b={"kind": "bytes", "size": 32, "encoding": "base64url"}, b2={"kind": "bytes", "size": 5, "encoding": "hex"}, b3={"kind": "bytes", "size": 4, "encoding": "base64"},
        pay=pay, two={"kind": "choice", "values": [{"id": 1}, [2]], "unique": 2}, some={"kind": "choice", "values": ["a", "b", "c", "d"], "weights": [5, 0, 1, 1], "unique": 3})
    c = collections.Counter(x["d"] for x in a); same("дробь", set(c), {1, 1.01, 1.02})
    for v in c.values(): near("доля дроби", v / len(a), 1 / 3, 0.035)
    same("строкой", {x["t"] for x in a}, {"1.00", "1.01", "1.02"}); same("минус", {x["neg"] for x in a}, {"-0.50"})
    same("длины", {len(x["s"]) for x in a}, set(range(8, 21))); same("алфавит", all(x["s"].isascii() and x["s"].isalnum() for x in a), True)
    same("свои знаки", (set("".join(x["mine"] for x in a)), {len(x["mine"]) for x in a}), (set("яё"), {4}))
    same("hex", set("".join(x["hexed"] for x in a)), set("0123456789abcdef"))
    same("unicode", ({len(x["uni"]) for x in a}, all(ord(ch) > 32 and not 0x7f <= ord(ch) < 0xa1 and not 0xd800 <= ord(ch) < 0xe000 for x in a for ch in x["uni"])), ({5}, True))
    same("байты", {(len(base64.urlsafe_b64decode(x["b"] + "=")), len(bytes.fromhex(x["b2"])), len(base64.b64decode(x["b3"]))) for x in a}, {(32, 5, 4)})
    same("без повторов", len({x["b"] for x in a}), len(a))
    for k, v in {"card": 0.7, "sbp": 0.25, "cash": 0.05}.items(): near(k, sum(x["pay"] == k for x in a) / len(a), v, 0.035)
    same("оба", {json.dumps(x["two"]) for x in a}, {'[{"id": 1}, [2]]', '[[2], {"id": 1}]'})
    same("без нулевого", {tuple(sorted(x["some"])) for x in a}, {("a", "c", "d")})
    def colors(h): return (200, {"colors": ["red", "green", "blue"]}, [])
    steps = [step("list", "list", outputs={"colors": "$response.body#/colors"}, successCriteria=[{"left": "$statusCode", "op": "==", "right": 200}]), step("a", parameters=q(c="$fn.json($inputs.c)"))]
    run(plan([flow([ph(1, 50)], steps, inputs={"c": {"kind": "choice", "values": "$steps.list.outputs.colors", "unique": 2}})]), threads=n, reply={"/list": colors})
    got = [json.loads(h.q["c"]) for h in at("/ok")]
    same("из ответа", (len(got), {len(set(x)) for x in got}, {y for x in got for y in x}), (50, {2}, {"red", "green", "blue"}))
    refused(plan([flow([ph(1, 1)], [step("a", parameters=q(v="$inputs.c"))], inputs={"c": {"kind": "choice", "values": [1, 2], "unique": 3}})]), "unique 3 is more than 2")

@check
def functions_time(n):
    """Повтор заново считает now(), но не случайное; перемешивание у итераций разное."""
    first = {}
    def flaky(h):
        again = h.q["r"] in first; first.setdefault(h.q["r"], h)
        return (200 if again else 503), {"list": [1, 2, 3, 4, 5]}, []
    retry = {"retry": {"maxAttempts": 2, "on": ["503"], "delayMs": 1000, "maxDelayMs": 1000, "backoff": "fixed"}}
    params = q(t="$fn.now()", e="$fn.epoch()", d="$fn.now('rfc3339', '+03:00')", r="$inputs.r", s="$fn.json($fn.shuffle($fn.parse_json('[1,2,3,4,5]')))", h="$fn.hex($fn.sha256($fn.now('YYYY-MM-DDTHH:mm:ss.SSS')))")
    inputs = {"r": {"kind": "uuid"}}
    run(plan([flow([ph(1, 40)], [step("a", "flaky", parameters=params, client=retry)], inputs=inputs)]), threads=n, reply={"/flaky": flaky})
    by = collections.defaultdict(list)
    for h in at("/flaky"): by[h.q["r"]].append(h)
    same("попыток", (len(by), {len(x) for x in by.values()}), (40, {2}))
    for a, b in by.values():
        near("сдвиг", (int(b.q["t"]) - int(a.q["t"])) / 1000, 1, 0.1); near("сервер", int(b.q["t"]) / 1000, b.at + time.time() - time.monotonic(), 0.15)
        same("случайное", (a.q["r"], a.q["s"]), (b.q["r"], b.q["s"])); same("подпись", a.q["h"] != b.q["h"], True)
        same("секунды", int(int(a.q["t"]) / 1000), int(a.q["e"])); same("зона", datetime.datetime.fromisoformat(a.q["d"]).timestamp(), int(a.q["e"]))
    same("перестановки", len({x[0].q["s"] for x in by.values()}) > 20 and {tuple(sorted(json.loads(x[0].q["s"]))) for x in by.values()} == {(1, 2, 3, 4, 5)}, True)
    refused(plan([flow([ph(1, 1)], [step("a", parameters=q(v="$fn.now('date', 'Europe/Moscow')"))])]), "not a zone")

# --- 2.61 data.set, data.replace-structure, data.literal-escape, data.output-size
def posting(p, doc):
    """Операция `add` с телом JSON."""
    p["operations"] = [{**o, "method": "POST", "headers": {"content-type": "application/json"}, "body": {"kind": "json", "value": doc}} if o["id"] == "add" else o for o in p["operations"]]
    return p
def setter(id, **values): return {"kind": "set", "stepId": id, "set": values, "successCriteria": [], "controls": node(id)["controls"]}

@check
def body_edit(n):
    """Списки и объекты в замене, `add` и `remove`, экранирование: тело байт в байт."""
    def put(target, value=None, **x): return {"target": target, "value": value, **x}
    doc = {"items": [], "tags": ["a", "b"], "coupon": "x", "gone": 1, "kept": 2, "n": {"z": 1}, "list": [1, 2, 3]}
    edits = [put("/items", [{"sku": "$inputs.item#/sku", "qty": 1, "note": "№{$inputs.item#/n}"}]), put("/tags/-", "loadtest", mode="add"), put("/tags/0", "first", mode="add"), put("/coupon", "$inputs.none", mode="remove", when="empty"),
        put("/kept", "$inputs.item#/sku", mode="remove", when="empty"), put("/gone", mode="remove"), put("/missing/deep", mode="remove"), put("/n/new", {"a": ["$inputs.item"]}, mode="add"), put("/list/1", mode="remove"), put("/list/1", "$inputs.cell")]
    rows = {"t": [{"sku": "{$steps.a.outputs.b}", "n": 7}]}
    inputs = {"item": {"kind": "row", "data": "t", "order": "sequential"}, "none": {"kind": "template", "parts": [None]}, "cell": {"kind": "template", "parts": ["$inputs.item#/sku"]}}
    inputs.pop("none"); edits[3]["value"] = None
    raw = plan([flow([ph(1, 5)], [step("a", "add", replacements=edits, parameters=q(a="{$$name}", b="$$5", c="x{$$y}-{$inputs.item#/n}", d="$$inputs.item"))], inputs=inputs)], data=rows)
    run(posting(raw, doc), threads=n)
    want = {"items": [{"sku": "{$steps.a.outputs.b}", "qty": 1, "note": "№7"}], "tags": ["first", "a", "b", "loadtest"], "kept": 2, "n": {"z": 1, "new": {"a": [{"sku": "{$steps.a.outputs.b}", "n": 7}]}}, "list": [1, "{$steps.a.outputs.b}"]}
    same("тела", {h.body for h in hits}, {json.dumps(want, ensure_ascii=False, separators=(",", ":"))}); same("число", len(hits), 5)
    same("экранирование", {(h.q["a"], h.q["b"], h.q["c"], h.q["d"]) for h in hits}, {("{$name}", "$5", "x{$y}-7", "$inputs.item")})

@check
def set_values(n):
    """`set` без запроса: значения по порядку, в цикле — последний проход, провал — `expression_failed` без запроса."""
    loop = {"repetition": {"kind": "times", "maxItems": 3, "times": 3, "indexInput": "k"}}
    nodes = [node("cart", "cart", outputs={"price": "$response.body#/price"}), setter("sum", total="$fn.calc($steps.cart.outputs.price * 2)", text="Итого {$steps.sum.outputs.total}"),
        {**setter("last", n="$inputs.k"), "controls": {**node("x")["controls"], **loop}}, node("a", parameters=q(t="$steps.sum.outputs.total", s="$steps.sum.outputs.text", k="$steps.last.outputs.n"))]
    price = {"/cart": lambda h: (200, {"price": 21}, [])}
    got = run(plan([flow([ph(1, 10)], **tree(nodes))]), threads=n, reply=price)[0][0]
    same("значения", ({(h.q["t"], h.q["s"], h.q["k"]) for h in at("/ok")}, len(at("/cart")), len(at("/ok"))), ({("42", "Итого 42", "2")}, 10, 10)); same("запросов", got["requests"], 20)
    nodes[1] = setter("sum", total="$fn.calc($steps.cart.outputs.price / 0)", text="x")
    got = run(plan([flow([ph(1, 10)], **tree(nodes))]), threads=n, reply=price)[0][0]
    same("без запроса", (len(at("/ok")), len(at("/cart")), got["workflows"][0]["outcomes"]["failed"]), (0, 10, 10)); same("причина", [(x["step"], x["fn"], x["kind"]) for x in got["expression_failures"]], [("sum", "/", "range")])

@check
def output_size(n):
    """Выход 5 000 байт: без настройки — провал, со своим пределом — размер в сводке."""
    def go(limits):
        p = plan([flow([ph(1, 5)], [step("list", "list", outputs={"v": "$response.body#/v"}), step("a", parameters=q(n="$fn.len($steps.list.outputs.v)"))])])
        if limits: p["workflows"][0]["program"]["outputLimits"] = limits
        return run(p, threads=n, reply={"/list": lambda h: (200, {"v": "x" * 5000}, [])})[0][0]
    got = go(None); same("без настройки", (len(at("/ok")), "outputs_max_bytes" in json.dumps(got)), (0, False))
    go({"maxOutputBytes": 8192}); same("один предел", {h.q["n"] for h in at("/ok")}, {"5000"})
    got = go({"maxOutputBytes": 8192, "maxOutputsBytes": 65536})
    same("с настройкой", ({h.q["n"] for h in at("/ok")}, {o["operation"]: o.get("outputs_max_bytes") for o in got["operations"]}["list"]), ({"5000"}, 5000))

# --- 2.68 auth.totp
def otp(seed, n, digits=6, alg="sha1"):
    mac = hmac.new(base64.b32decode(seed), n.to_bytes(8, "big"), alg).digest(); at = mac[-1] & 15
    return str((int.from_bytes(mac[at:at + 4], "big") & 0x7fffffff) % 10 ** digits).zfill(digits)
def seeds(count): return [{"login": f"u{i}", "seed": base64.b32encode(hashlib.sha1(str(i).encode()).digest()).decode()} for i in range(count)]
def totp(**x): return {"kind": "totp", "secret": "$inputs.who#/seed", **x}

@check
def totp_codes(n):
    """Сервер без допуска окон: каждому свой ключ, ни одного отказа, никто не пришёл в конце окна; повтор — с новым кодом."""
    rows = seeds(400); known = {r["login"]: r["seed"] for r in rows}; bad, late, tries = [], [], collections.defaultdict(list)
    def login(h):
        now = time.time(); want = otp(known[h.q["u"]], int(now // 5), 8, "sha256")
        if h.q["c"] != want: bad.append((h.q, want, now % 5))
        if now % 5 > 3.2: late.append(now % 5)
        return 200, {}, [("Date", email.utils.formatdate(now, usegmt=True))]
    def flaky(h):
        now = time.time(); tries[h.q["u"]].append((h.q["c"], otp(known[h.q["u"]], int(now // 5), 8, "sha256")))
        return (503 if len(tries[h.q["u"]]) == 1 else 200), {}, []
    who = {"kind": "row", "data": "t", "order": "once"}; code = totp(digits=8, period=5, algorithm="sha256")
    retry = {"retry": {"maxAttempts": 2, "on": ["503"], "delayMs": 6000, "maxDelayMs": 6000, "backoff": "fixed"}}
    params = q(u="$inputs.who#/login", c="$inputs.code")
    (got, _, out), _ = run(plan([flow([ph(7, 50)], [step("a", "login", parameters=params)], inputs={"who": who, "code": code})], data={"t": rows}),
        plan([flow([ph(2, 10)], [step("a", "flaky", parameters=params, client=retry)], inputs={"who": who, "code": code}, drainSeconds=15)], data={"t": rows}), threads=n, reply={"/login": login, "/flaky": flaky})
    same("отказы", bad[:3], []); same("в конце окна", late[:3], []); same("входы", len({h.q["u"] for h in at("/login")}), 350); same("часы верны", "clock_skew" in {w["code"] for w in got.get("warnings", [])}, False)
    same("попыток", {len(v) for v in tries.values()}, {2}); same("коды повторов", [v for v in tries.values() if any(a != b for a, b in v) or v[0][0] == v[1][0]][:3], [])

@check
def totp_counter(n):
    """HOTP по номеру итерации; чужие часы видны предупреждением; негодный ключ — отказ без значения; ключ и код не печатаются."""
    seed = seeds(1)[0]["seed"]; inputs = {"seed": {"kind": "secret", "name": "SEED"}, "n": {"kind": "iteration"}, "c": {"kind": "totp", "secret": "$inputs.seed", "counter": "$inputs.n"}}
    body = plan([flow([ph(1, 40)], [step("a", "add", parameters=q(i="$inputs.n", c="$inputs.c"))], inputs=inputs)], inputSecretEnvironment={"SEED": "CAPACITYLAB_SECRET_0"}, requiredSecretEnv=["CAPACITYLAB_SECRET_0"])
    old = email.utils.formatdate(time.time() - 90, usegmt=True); keys["CAPACITYLAB_SECRET_0"] = seed.lower()
    try: (got, _, out), = run(body, threads=n, reply={"/add": lambda h: (200, {}, [("Date", old)])})
    finally: keys.clear()
    if not hits: raise AssertionError(out[-400:])
    same("коды", {h.q["i"]: h.q["c"] for h in hits}, {str(i): otp(seed, i) for i in range(40)})
    skew, = [w for w in got["warnings"] if w["code"] == "clock_skew"]; near("часы", skew["count"], 90, 2)
    if seed.lower() in out + json.dumps(got): raise AssertionError("ключ напечатан")
    p = plan([flow([ph(1, 1)], [step("a", parameters=q(c="$inputs.code"))], inputs={"who": {"kind": "row", "data": "t", "order": "once"}, "code": totp()})], data={"t": [{"login": "a", "seed": "not-base-32!"}]})
    refused(p, "row 1"); same("значение в отказе", "not-base-32" in run(p)[0][2], False)

# --- 2.64 data.fake
def luhn(s): return sum(sum(divmod(int(c) * (1 + i % 2), 10)) for i, c in enumerate(reversed(s))) % 10 == 0
def inn(s):
    w = [3, 7, 2, 4, 10, 3, 5, 9, 4, 6, 8]; tail = lambda k: sum(int(c) * x for c, x in zip(s, w[-k:])) % 11 % 10
    return tail(9) == int(s[9]) if len(s) == 10 else len(s) == 12 and tail(10) == int(s[10]) and tail(11) == int(s[11])
def snils(s): d = s.replace("-", "").replace(" ", ""); return len(d) == 11 and sum(int(c) * (9 - i) for i, c in enumerate(d[:9])) % 101 % 100 == int(d[9:])
def iban(s): return len(s) == 22 and int("".join(str(int(c, 36)) for c in s[4:] + s[:4])) % 97 == 1

@check
def fake_values(n):
    """Люди согласованы, почты и телефоны не повторяются у двух частей, номера проходят контрольные суммы, все сети — из документации."""
    F = lambda **x: {"kind": "fake", **x}
    names = ["first_name", "last_name", "full_name", "email", "phone", "gender", "birthdate", "username"]
    def go(locale, extra, seconds=2, rate=1000, **more):
        inputs = {"p": F(type="person", locale=locale, **more), "t": F(type="phone", locale=locale, unique=True), **{k: F(type=k, locale=locale) for k in extra}}
        p = plan([flow([ph(seconds, rate)], [step("a", "add", parameters=q(**{k: "$inputs.p#/" + k for k in names + (["middle_name"] if locale == "ru" else [])}, tel="$inputs.t", **{"x_" + k: "$inputs." + k for k in extra}))], inputs=inputs)])
        run(segment(p, "0,1/2,1", "0:1/2"), segment(p, "0,1/2,1", "1/2:1"), threads=n)
        got = [h.q for h in hits]; near("запросов", len(got), seconds * rate, 1)  # последний такт на краю ступени может опоздать
        for k in ("email", "username", "tel"): same(k, len({h[k] for h in got}), len(got))
        for h in got: same("логин в почте", h["email"].split("@")[0], h["username"])
        same("оба пола", {h["gender"] for h in got}, {"male", "female"}); same("разные люди", len({h["full_name"] for h in got}) > len(got) / 4, True)
        for h in got:
            if not "1950-01-01" <= h["birthdate"] <= "2005-12-31": raise AssertionError(h["birthdate"])
        return got
    for h in go("en", ["ipv4", "ipv6", "card", "iban", "url", "postcode", "sentence", "company", "user_agent"], seconds=5, rate=2000):
        same("домен", h["email"].split("@")[1] in ("example.com", "example.org"), True); same("имя", h["username"].startswith(f"{h['first_name']}.{h['last_name']}.".lower()), True); same("полное", h["full_name"], f"{h['first_name']} {h['last_name']}")
        for t in (h["phone"], h["tel"]): same("555-01xx", bool(re.fullmatch(r"\+1[2-9](?!11)\d\d55501\d\d", t)), True)
        nets = [ipaddress.ip_network(x) for x in ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24", "2001:db8::/32")]
        for k in ("x_ipv4", "x_ipv6"): same(k + h[k], any(ipaddress.ip_address(h[k]) in x for x in nets), True)
        same("карта", luhn(h["x_card"]), True); same("IBAN", iban(h["x_iban"]), True); same("почтовый код", len(h["x_postcode"]), 5); same("адрес", h["x_url"].startswith("https://example.com/"), True)
    for h in go("ru", ["inn", "inn_org", "kpp", "ogrn", "snils", "postcode", "city", "street", "company"], domain="load.test"):
        same("домен", h["email"].split("@")[1], "load.test"); same("полное", h["full_name"], f"{h['last_name']} {h['first_name']} {h['middle_name']}")
        same("род", (h["last_name"].endswith("а"), h["middle_name"].endswith("на")), (h["gender"] == "female",) * 2); same("телефон", bool(re.fullmatch(r"\+75\d{9}", h["tel"])), True)
        same("ИНН", (inn(h["x_inn"]), inn(h["x_inn_org"])), (True, True)); same("СНИЛС", snils(h["x_snils"]), True); same("ОГРН", int(h["x_ogrn"][:12]) % 11 % 10, int(h["x_ogrn"][12])); same("КПП", len(h["x_kpp"]), 9); same("индекс", len(h["x_postcode"]), 6)
    refused(plan([flow([ph(1, 1)], [step("a")], inputs={"p": F(type="inn")})]), "locale ru")

# --- 2.67 auth.secret-table
@check
def secret_rows(n):
    """10 000 записей на две части: логин всегда со своим паролем, без повтора; ни одного пароля в сводке, образцах, журнале и выводе, хотя цель их вернула."""
    rows = [[f"login-{i:05}", f"pw-{hashlib.md5(str(i).encode()).hexdigest()[:12]}"] for i in range(10000)]; known = dict(rows); slot = "CAPACITYLAB_DATA_0"
    def body(flows, public=(), **x): return plan(flows, secretData={"accounts": {"env": slot, "columns": ["login", "password"], **({"public": list(public)} if public else {})}}, requires=["auth.secret-table"], requiredSecretEnv=[slot], **x)
    who = lambda **x: {"who": {"kind": "row", "data": "accounts", "order": "once", **x}}; params = q(u="$inputs.who#/login", p="$inputs.who#/password")
    def echo(h): return (500 if int(h.q["u"][6:]) % 50 == 0 else 200), {"text": f"wrong {h.q['p']} for {h.q['u']}"}, []
    def clean(what, text, open_names=False):
        found = [w for pair in rows for w in (pair[1:] if open_names else pair) if w in text]; same("утечки: " + what, found[:3], [])
    keys[slot] = json.dumps(rows)
    try:
        p = body([flow([ph(12, 1000)], [step("a", "add", parameters=params, capture={"perStep": 20}, successCriteria=[{"left": "$response.body#/text", "op": "!=", "right": "$inputs.who#/password"}])], inputs=who())])
        for got, code, out in run(segment(p, "0,1/2,1", "0:1/2"), segment(p, "0,1/2,1", "1/2:1"), threads=n, reply={"/add": echo}):
            if not got: raise AssertionError(out[-300:])
            clean("сводка", json.dumps(got)); clean("вывод", out)
        same("входов", len(hits), 10000); same("разных", len({h.q["u"] for h in hits}), 10000); same("чужие пароли", [h.q for h in hits if known[h.q["u"]] != h.q["p"]][:3], [])
        for public in ((), ("login",)):
            once = body([flow([ph(1, 1)], [step("a", "add", parameters=params)], inputs=who(order="sequential"), arrivals={"kind": "once"})], public, debug={"mode": "full"})
            keyfile, planfile, journal, summary = (f"{tmp}/{x}" for x in ("s.json", "p.json", f"j{n}{len(public)}", "s.out")); json.dump(keys, open(keyfile, "w")); json.dump(once, open(planfile, "w")); os.path.exists(journal) and os.remove(journal)
            replies.update({"/add": echo}); done = subprocess.run([B, "run", "--allow-parallel", "--plan", planfile, "--summary", summary, "--secrets", keyfile, "--debug-journal", journal, "--run-id", "x"], capture_output=True, text=True)
            text = open(journal).read()
            if len(text) < 200: raise AssertionError("журнал пуст: " + done.stderr[-300:])
            clean("журнал", text, bool(public)); clean("вывод", done.stdout + done.stderr); os.remove(journal)
        refused(body([flow([ph(1, 1)], [step("a")], inputs=who(order="random", count=2))]), "count does not go with the secret table")
        keys[slot] = json.dumps([["only-login-value"]]); (_, code, out), = run(p); same("столбцы", (code != 0, "2 texts" in out, "only-login" in out), (True, True, False))
        keys.pop(slot); keys["OTHER"] = "abcdefgh"; refused(p, "no rows given")
    finally: keys.clear()

# --- 2.65 data.external-files
def table_file(text, name="t", pack="", rows=None, **x):
    """Файл таблицы в папке `--data-dir` и его строка в плане."""
    raw = text.encode(); folder = f"{tmp}/tables"; os.makedirs(folder, exist_ok=True)
    held = {"": lambda: raw, "gzip": lambda: gzip.compress(raw), "zstd": lambda: subprocess.run(["zstd", "-qc"], input=raw, stdout=-1, check=True).stdout}[pack]()
    open(f"{folder}/{name}", "wb").write(held); more[:] = ["--data-dir", folder]
    return {"bytes": len(held), "sha256": "sha256:" + hashlib.sha256(held).hexdigest(), "format": "csv", "rows": rows or text.count("\n") - 1, "columns": [{"name": "id", "type": "integer"}, {"name": "who"}], **({"compression": pack, "unpackedBytes": len(raw)} if pack else {}), **x}
@check
def data_files(n):
    """Файл рядом: одинаковые строки без сжатия, в gzip и zstd; `once` на две части без повтора; подмена, бомба и негодная строка."""
    text = "id,who\r\n" + "".join(f'{i},"имя, {i}"\r\n' for i in range(3000)); params = q(i="$inputs.r#/id", w="$inputs.r#/who", t="$fn.json($inputs.r#/id)")
    def body(spec, seconds=6, rate=1000, steps=None, **x): return plan([flow([ph(seconds, rate)], steps or [step("a", parameters=params)], inputs={"r": {"kind": "row", "data": "t", "order": "once", **x}})], dataFiles={"t": spec}, requires=["data.external-files"])
    try:
        for pack in ("", "gzip", "zstd"):
            p = body(table_file(text, pack=pack)); got = run(segment(p, "0,1/2,1", "0:1/2"), segment(p, "0,1/2,1", "1/2:1"), threads=n)
            if len(hits) != 3000: raise AssertionError(f"{pack}: {len(hits)} {got[0][2][-400:]}")
            same("строки " + pack, {(h.q["i"], h.q["w"], h.q["t"]) for h in hits}, {(str(i), f"имя, {i}", str(i)) for i in range(3000)})
        run(body(table_file(text), 1, 50, groupBy="who", order="sequential", steps=[step("a", parameters=q(k="$inputs.r#/key"))]), threads=n); same("группы", {h.q["k"] for h in hits}, {f"имя, {i}" for i in range(50)})
        # Больше 64 МиБ: свой предел распаковщика gzip.
        run(body(table_file("id,who\n" + "".join(f"{i},{'y' * 60000}\n" for i in range(1200)), pack="gzip"), 1, 50), threads=n); same("большая сжатая", len({h.q["i"] for h in hits}), 50)
        spec = table_file(text); at = f"{tmp}/tables/t"; raw = bytearray(open(at, "rb").read()); raw[5000] ^= 1; open(at, "wb").write(raw)
        refused(body(spec), "data_file_hash_mismatch"); same("запросов", len(hits), 0)
        os.remove(at); refused(body(spec), "data_file_missing"); more.clear(); refused(body(spec), "--data-dir")
        refused(body(table_file("x" * 9_000_000, pack="gzip", rows=1, unpackedBytes=1_000_000)), "data_file_too_large")
        refused(body({**table_file(text), "rows": 2999}), "has 3000 rows")
        (got, _, out), = run(body(table_file('{"id":1,"who":"a"}\n{"id":2\n{"id":3,"who":"c"}\n', format="jsonl", rows=3), 1, 3, order="sequential"), threads=n)
        same("негодная строка", (sorted(h.q["i"] for h in hits), "data_row_invalid:t:2" in json.dumps(got["workflows"])), (["1", "3"], True))
    finally: more.clear()

# --- 2.58 data.queue
def put(store="q", **x): return {"do": "put", "store": store, **x}
def queue(capacity=10000, **x): return {"kind": "queue", "capacity": capacity, **x}
def taker(phases, id="use", take=None, **x): return flow(phases, [step(f"{id}s", "list", parameters=q(i=x.pop("sent", "$inputs.x")))], id=id, inputs={"x": {"kind": "take", "store": "q", **(take or {})}}, **{"maxInFlight": 1000, **x})
def maker(phases, **x): return flow(phases, [step("m", "add", outputs={"id": "$response.body#/id"}, effects=[put(value="$response.body#/id", **x)])], id="make", maxInFlight=1000)
@check
def queue_lateness(n):
    """Пары через очередь не сдвигают тики: опоздание — как у тех же запросов без неё."""
    rate = int(os.environ.get("PAIRS", "500")); reply, _ = numbered()
    pair = [maker([ph(4, rate)]), taker([ph(4, rate)], take={"waitMs": 5000})]
    alone = [flow([ph(4, rate)], [step("m", "add", outputs={"id": "$response.body#/id"})], id="make", maxInFlight=1000), flow([ph(4, rate)], [step("s", "list", parameters=q(i="1"))], id="use", maxInFlight=1000)]
    (a, _, _), = run(plan(alone), threads=n, reply=reply); (b, _, _), = run(plan(pair, stores={"q": queue()}), threads=n, reply=reply)
    late = [x["stages"][0]["dispatch_delay_p99_ms"] for x in (a, b)]; x = balance(b)
    print(f"     опоздание p99 {late}, взято {x['taken']} из {x['put']}, в секунду {b['rps_actual']}")
    if late[1] > late[0] * 1.05 + 1: raise AssertionError(late)

def numbered():
    """Каждый ответ `/add` — свой номер; когда выдан, помнит `born`."""
    count = [0]; born = {}
    def add(h): count[0] += 1; born[count[0]] = h.at; return 200, {"id": count[0]}, []
    return {"/add": add}, born
def balance(s, i=0):
    x = s["stores"][i]; same("баланс", x["put"] + x["seeded"], x["taken"] + x["dropped"] + x["left"]); return x

@check
def queue_pairs(n):
    """50 создано и 50 взято в секунду: каждый номер взят ровно один раз."""
    secs = int(os.environ.get("QUEUE_SECONDS", "6")); reply, _ = numbered()
    (s, _, out), = run(plan([maker([ph(secs, 50)]), taker([ph(secs, 50)], take={"waitMs": 5000})], stores={"q": queue()}, requires=["data.queue"]), threads=n, reply=reply)
    if not s: raise AssertionError(out[-600:])
    got = [int(h.q["i"]) for h in at("/list")]; same("взято", sorted(got), list(range(1, secs * 50 + 1))); x = balance(s)
    same("строка", (x["name"], x["kind"], x["put"], x["taken"], x["dropped"], x["left"]), ("q", "queue", secs * 50, secs * 50, 0, 0))

@check
def queue_overflow(n):
    """Производитель вдвое быстрее, места 100: старое вытеснено, счёт сходится."""
    reply, _ = numbered()
    (s, _, out), = run(plan([maker([ph(5, 200)]), taker([ph(5, 100)])], stores={"q": queue(100, onFull="drop-oldest")}), threads=n, reply=reply)
    x = balance(s); got = [int(h.q["i"]) for h in at("/list")]
    if not (x["left"] <= 100 and x["max"] == 100 and x["dropped"] > 300 and len(got) == len(set(got)) == x["taken"]): raise AssertionError(x)

@check
def queue_empty(n):
    """Пусто: через 2 с итерация пропущена, запроса нет; `fail` — провал `store_empty`."""
    once = [ph(1, 1)]
    (s, _, _), (f, _, _) = run(plan([taker(once, take={"waitMs": 2000, "onEmpty": "skip"})], stores={"q": queue()}), plan([taker(once, take={"waitMs": 100})], stores={"q": queue()}), threads=n)
    same("запросов", len(hits), 0); o = s["stages"][0]["outcomes"]; same("пропущено", (o["skipped"], o["completed"], o["failed"]), (1, 0, 0))
    near("ждал", s["stores"][0]["wait_ms"]["med"], 2000, 50); same("ушёл ни с чем", s["stores"][0]["waited_out"], 1)
    if "store_empty" not in json.dumps(f["workflows"]) or f["workflows"][0]["outcomes"]["failed"] != 1: raise AssertionError(json.dumps(f["workflows"])[:500])

@check
def queue_wakes(n):
    """Ждущие получают положенное через секунду за 5 мс, по очереди."""
    reply, born = numbered()
    (s, _, _), = run(plan([maker([ph(1, 20, after=1)]), taker([ph(1, 20)], take={"waitMs": 10000}, drainSeconds=15)], stores={"q": queue()}), threads=n, reply=reply)
    late = sorted(h.at - born[int(h.q["i"])] for h in at("/list")); same("взято", len(late), 20)
    if late[10] > .005: raise AssertionError(f"медиана передачи {late[10] * 1000:.1f} мс")

@check
def queue_waits_room(n):
    """`onFull: wait`: место появляется — элемент ложится, ничего не потеряно."""
    reply, _ = numbered()
    (s, _, _), = run(plan([maker([ph(1, 20)]), taker([ph(2, 20)], take={"waitMs": 5000})], stores={"q": queue(5, onFull="wait")}), threads=n, reply=reply)
    x = balance(s); same("счёт", (x["put"], x["taken"] + x["left"], x["dropped"], x["max"] <= 5), (20, 20, 0, True))

@check
def queue_seeded(n):
    """Тысяча номеров из setup на две части: каждый взят один раз."""
    setup = {"id": "setup", "deploymentId": "target", "program": {"id": "setup", "name": "setup", "steps": [step("create", "add", outputs={"ids": "$response.body#/ids"})]}}
    p = plan([taker([ph(5, 200)])], stores={"q": queue(seed={"from": "$steps.create.outputs.ids"})}, setup=setup)
    got = run(segment(p, "0,1/2,1", "0:1/2"), segment(p, "0,1/2,1", "1/2:1"), threads=n, reply={"/add": lambda h: (200, {"ids": list(range(1000))}, [])})
    if not got[0][0]: raise AssertionError(got[0][2][-600:])
    same("взято", sorted(int(h.q["i"]) for h in at("/list")), list(range(1000)))
    same("посев", sum(balance(g[0])["seeded"] for g in got), 1000)
    rows = plan([taker([ph(1, 50)], sent="$inputs.x#/n")], stores={"q": queue(seed={"data": "t"})}, data={"t": [{"n": i} for i in range(50)]})
    run(rows, threads=n); same("из таблицы", len({h.q["i"] for h in at("/list")}), 50)

# --- 2.59 data.store
def kept(capacity=1000, **x): return {"kind": "map", "capacity": capacity, **x}
def getter(key="k", **x): return {"kind": "get", "store": "m", "key": key, **x}

@check
def map_add(n):
    """`add: 1` из каждой итерации: последнее число — их счёт, повторов нет."""
    total = int(os.environ.get("ADDS", "4000")); rate = int(os.environ.get("RATE", "1000"))
    nodes = [step("a", effects=[put("m", key="n", add=1, **{"as": "n"})]), step("b", "list", parameters=q(i="$steps.a.outputs.n"))]
    (s, _, out), = run(plan([flow([ph(total // rate, rate)], nodes)], stores={"m": kept()}), threads=n)
    got = sorted(int(h.q["i"]) for h in at("/list")); same("чисел", (len(got), got[-1], len(set(got))), (total, total, total)); same("счёт", s["stores"][0]["put"], total)

@check
def map_token(n):
    """Токен меняется каждую секунду, цель помнит два последних: отказов нет."""
    known = []
    def login(h): known.append(f"t{len(known)}"); return 200, {"token": known[-1]}, []
    old = []
    def use(h):
        if h.q["i"] not in known[-2:]: old.append(h.q["i"]); return 401, {}, []
        return 200, {}, []
    renew = flow([ph(4, 1)], [step("r", "login", outputs={"t": "$response.body#/token"}, effects=[put("m", key="k", value="$steps.r.outputs.t")])], id="renew", role="background", maxInFlight=10)
    (s, _, _), = run(plan([renew, flow([ph(4, 200)], [step("u", "cart", parameters=q(i="$inputs.t"))], id="use", inputs={"t": getter(waitMs=5000)}, maxInFlight=1000)], stores={"m": kept()}), threads=n, reply={"/login": login, "/cart": use})
    same("по старому токену", old, []); same("запросов", len(at("/cart")), 800); same("токенов", len(known), 4)

@check
def map_ttl(n):
    """Срок 2 с вышел: чтение ждёт секунду, затем `store_missing`; до срока — значение."""
    write = flow([ph(1, 1)], [step("w", effects=[put("m", key="k", value="v")])], id="write", maxInFlight=10)
    def read(id, after): return flow([ph(1, 1, after=after)], [step("r", "list", parameters=q(i="$inputs.t"))], id=id, inputs={"t": getter(waitMs=1000)}, maxInFlight=10)
    (s, _, _), = run(plan([write, read("early", 1), read("late", 3)], stores={"m": kept(ttlMs=2000)}), threads=n)
    same("прочитано", drawn_ids(), ["v"]); rows = {w["workflow"]: w["outcomes"] for w in s["workflows"]}
    same("исходы", (rows["early"]["completed"], rows["late"]["failed"]), (1, 1)); near("ждал", s["stores"][0]["wait_ms"]["med"], 1000, 50)
    if "store_missing" not in json.dumps(s["workflows"]): raise AssertionError(s["workflows"])
def drawn_ids(): return [h.q["i"] for h in at("/list")]

@check
def map_own_write(n):
    """Кладёт и сразу читает следующим шагом: всегда своё; вытесняются записанные раньше всех; удалённого ключа нет."""
    nodes = [step("a", effects=[put("m", key="k{$run.iteration}", value="$run.iteration")]), step("b", "list", parameters=q(i="$inputs.t", n="$run.iteration"))]
    (s, _, _), = run(plan([flow([ph(2, 500)], nodes, inputs={"t": getter("k{$run.iteration}")}, maxInFlight=1000)], stores={"m": kept(100)}), threads=n)
    same("чужих", [h.q for h in at("/list") if h.q["i"] != h.q["n"]], []); x = s["stores"][0]; same("счёт", (len(at("/list")), x["put"], x["dropped"], x["left"]), (1000, 1000, 900, 100))
    gone = [step("a", effects=[put("m", key="k", value=1), put("m", key="k", delete=True)]), step("b", "list", parameters=q(i="$inputs.t"))]
    run(plan([flow([ph(1, 5)], gone, inputs={"t": getter(default="нет")}, maxInFlight=10)], stores={"m": kept()}), threads=n); same("удалён", drawn_ids(), ["нет"] * 5)

# --- 2.60 data.capture-file
def save(file="orders", on=None, **fields): return {"do": "save", "file": file, "fields": fields, **({"on": on} if on else {})}
def written(d, name): return open(f"{d}/{name}", newline="").read()

@check
def capture_rows(n):
    """Строка на итерацию, ни одна не потеряна; id в файле — те, что выдала цель."""
    total = int(os.environ.get("ROWS", "4000")); made = []
    def make(h): made.append(len(made)); return 200, {"id": made[-1]}, []
    nodes = [step("a", outputs={"id": "$response.body#/id"}, effects=[save(id="$steps.a.outputs.id", run="$run.id")])]
    d = tempfile.mkdtemp()
    (s, _, _), = run(plan([flow([ph(total // 500, 500)], nodes)], captures={"orders": {"format": "jsonl"}}), threads=n, reply={"/ok": make}, flags=["--captures", d])
    rows = [json.loads(x) for x in written(d, "orders.jsonl").splitlines()]
    same("строк", (len(rows), sorted(r["id"] for r in rows) == sorted(made), len({r["run"] for r in rows})), (total, True, 1))
    same("сводка", s["captures"], [{"name": "orders", "format": "jsonl", "rows": total, "bytes": os.path.getsize(d + "/orders.jsonl"), "dropped": 0}])

@check
def capture_limit(n):
    """1 МиБ при 3 МиБ данных: файл не больше предела, остальные строки сосчитаны."""
    nodes = [step("a", effects=[save(text="x" * 1000, n="$run.iteration")])]
    d = tempfile.mkdtemp()
    (s, _, _), = run(plan([flow([ph(6, 500)], nodes)], captures={"orders": {"format": "csv", "maxBytes": 1 << 20}}), threads=n, flags=["--captures", d])
    row = s["captures"][0]; size = os.path.getsize(d + "/orders.csv")
    same("предел", (size <= 1 << 20, size > 1_000_000, row["bytes"] == size, row["rows"] + row["dropped"]), (True, True, True, 3000))

@check
def capture_csv(n):
    """Кавычки, запятые, переводы строк, пробелы и пусто читаются обратно теми же."""
    import csv, io
    odd = ['a"b', "a,b", "a\nb", "a\r\nb", " a ", "", "я", "null"]
    nodes = [step("a", outputs={"v": "$response.body#/v"}, effects=[save(v="$steps.a.outputs.v", list=["$steps.a.outputs.v", 1], none=None)])]
    turn = iter(odd)
    d = tempfile.mkdtemp()
    run(plan([flow([ph(1, len(odd))], nodes)], captures={"orders": {"format": "csv"}}), threads=n, reply={"/ok": lambda h: (200, {"v": next(turn)}, [])}, flags=["--captures", d + "/run."])
    rows = list(csv.DictReader(io.StringIO(written(d, "run.orders.csv"), newline="")))
    same("значения", sorted(r["v"] for r in rows), sorted(odd)); same("список — JSON", all(json.loads(r["list"]) == [r["v"], 1] and r["none"] == "" for r in rows), True)

@check
def capture_cut(n):
    """Файл не записался: прогон тот же, причина — в сводке. Секрет и разные столбцы — отказ."""
    p = plan([flow([ph(1, 5)], [step("a", effects=[save(id=1)])])], captures={"orders": {"format": "csv"}})
    (s, code, _), = run(p, threads=n, flags=["--captures", "/нет/такой/"])
    same("код и строки", (s["captures"][0]["rows"], "no such file" in s["captures"][0]["error"]), (5, True))
    refused(plan([flow([ph(1, 5)], [step("a", effects=[save(password="$run.id")])])], captures={"orders": {"format": "csv"}}), "is a secret")
    refused(plan([flow([ph(1, 5)], [step("a", effects=[save(id=1)]), step("b", effects=[save(no=1)])])], captures={"orders": {"format": "csv"}}), "the same fields")

# --- 2.69 scripting.helper-step
def aided(rate, seconds, own=None, tail=None, target=20, **x):
    """Помощник `signer` — второй адрес того же сервера, операция `sign`; потом цель."""
    p = plan([flow([ph(seconds, rate)], [step("sign", "sign", parameters=q(ms="200")), step("buy", "ok", parameters=q(ms=str(target)))], maxInFlight=2000, **(tail or {}))], helpers={"signer": own or {}}, **x)
    p["targets"]["signer"] = f"http://127.0.0.1:{port}"
    p["operations"].append({**p["operations"][0], "id": "sign", "deploymentId": "signer", "path": "/sign"})
    for o in p["operations"][:-1]: o["deploymentId"] = "target"
    return p
def most(path, ms):
    """Сколько запросов держал сервер разом, по их началу и длине."""
    t = [h.at for h in at(path)]; return max(sum(a <= b < a + ms / 1000 for a in t) for b in t)

@check
def helper_apart(n):
    """Помощник 200 мс, цель 20 мс: p95 цели и длительность итерации — без помощника."""
    (s, _, out), = run(aided(50, 4, {"concurrency": 64}), threads=n)
    ops = {o["operation"]: o for o in s["operations"]}
    near("p95 цели", ops["ok"]["latency_ms"]["p95"], 21, 2.1); near("итерация", s["workflows"][0]["duration_ms"]["med"], 21, 4)
    same("запросов цели", s["requests"], 200); same("sign в итогах", ops.get("sign", {}).get("requests", 0), 0)
    h = s["helpers"][0]; same("помощник", (h["name"], h["requests"], h["failed"]), ("signer", 200, 0)); near("его p95", h["latency_ms"]["p95"], 202, 8)
    same("цели не мешает", s.get("warnings", []), [])

@check
def helper_failed(n):
    (s, _, _), = run(aided(50, 2), threads=n, reply={"/sign": lambda h: (500, {}, [])})
    w = s["workflows"][0]["outcomes"]
    same("исходы", (w["helper_failed"], w["failed"], w["completed"]), (100, 0, 0)); same("цель", (s["requests"], s["failed_rate"]), (0, 0)); same("дошло", len(at("/ok")), 0)
    if "helper_failed" not in [x["code"] for x in s["warnings"]]: raise AssertionError(s["warnings"])

@check
def helper_one_place(n):
    (s, _, out), = run(aided(50, 3, {"concurrency": 1}), threads=n)
    h = s["helpers"][0]; same("разом", most("/sign", 195), 1)
    if h["wait_ms"]["p95"] < 1000 or h["busy_share"] < .9: raise AssertionError(h)
    if "helper_busy" not in [x["code"] for x in s["warnings"]]: raise AssertionError(s["warnings"])
    if n > 1 and "instead of 4" not in out: raise AssertionError(out[-500:])

@check
def helper_shared_places(n):
    """Места делятся между потоками, повтор занимает место заново."""
    fails = [0]
    def sign(h): fails[0] += 1; return (503 if fails[0] % 5 == 0 else 200), {}, []
    (s, _, _), = run(aided(60, 3, {"concurrency": 6}), threads=n, reply={"/sign": sign})
    if most("/sign", 190) > 6: raise AssertionError(most("/sign", 190))
    refused(plan([flow([ph(1, 5)], [step("a")])], helpers={"other": {}}), "is not in targets")

if __name__ == "__main__":
    bad = 0
    for name, f in checks.items():
        if only and name not in only: continue
        for n in (1, 4):
            try: f(n); print(f"ok   {name} потоков {n}", flush=True)
            except Exception as e: bad += 1; print(f"FAIL {name} потоков {n}: {type(e).__name__} {str(e)[:600]}", flush=True)
    sys.exit(1 if bad else 0)

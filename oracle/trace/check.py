"""Трасса запроса и span итерации (1.73) на живом движке: check.py LOADGEN [случай…]. Спаны читает Go по схеме OTLP (main.go)."""
import base64, gzip, os, re, subprocess, sys, urllib.parse
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "http"))
from stand import *
import stand

here = os.path.dirname(os.path.abspath(__file__))
reader = f"{stand.tmp}/otlp-read"
subprocess.run(["go", "build", "-o", reader, "."], cwd=here, check=True)
bodies = []
bodies_m = []

@route("/otlp/v1/traces")
async def traces(req, rep):
    bodies.append(req.body); await rep.send(200, [("content-type", "application/x-protobuf")], b"")
@route("/otlp/v1/metrics")
async def metrics(req, rep): bodies_m.append(req.body); await rep.send(200, [("content-type", "application/x-protobuf")], b"")

def spans():
    out = []
    for b in bodies:
        for rs in json.loads(subprocess.run([reader], input=b, capture_output=True, check=True).stdout).get("resourceSpans", []):
            for x in (x for ss in rs["scopeSpans"] for x in ss["spans"]):
                one = lambda k: base64.b64decode(x.get(k, "")).hex()
                attrs = {a["key"]: next(iter(a["value"].values()), "") for a in x.get("attributes", [])}
                out.append({"name": x["name"], "trace": one("traceId"), "id": one("spanId"), "parent": one("parentSpanId"), "from": int(x["startTimeUnixNano"]), "to": int(x["endTimeUnixNano"]), "bad": x.get("status", {}).get("code") == "STATUS_CODE_ERROR", **attrs})
    return out

def told(p, ratio=1.0, flag=1.0, iterations=True, **x):
    """План с экспортом на этот же стенд: (сводка, спаны итераций и запросов без отметок прогона)."""
    bodies.clear(); bodies_m.clear()
    p["telemetry"] = {"otlp": {"endpoint": HTTPS + "/otlp", "headers": []}, "traces": {"exportRatio": ratio, "propagateSampled": flag}}
    if iterations: p["trace"] = {"iterations": True}
    s = run(p, **x)
    return s, [x for x in spans() if not x["name"].startswith(("stage ", "capacitylab run"))]
def asked(path=None): return [r for r in reqs if not r.path.startswith("/otlp") and path in (None, r.path)]
def trees(got):
    out = collections.defaultdict(list)
    for x in got: out[x["trace"]].append(x)
    return out

retry = {"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delayMs": 50, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}
def three(http=None):
    """Три шага: второй с паузой 100 мс перед ним, у третьего первая попытка — 503."""
    extra = {"http": http} if http else {}
    a = step("a", "ok", client={"pause": {"afterMinMs": 100, "afterMaxMs": 100}}, **extra)
    return [a, step("b", "ok", **extra), step("c", "flaky", client=retry, parameters=q(k="$inputs.k"), **extra)]
FLAKY = op("flaky", path="/flaky")
first = set()
@route("/flaky")
async def flaky(req, rep):
    again = req.q["k"] in first; first.add(req.q["k"]); await rep.send(200 if again else 503)
def shop(http=None, rate=5, dur=1, **x):
    return plan([flow(three(http), [ph(rate=rate, dur=dur)], inputs={"k": {"kind": "uuid"}}, **x)], ops=[op(), FLAKY])

@check
@threads
def tree(n):
    """Итерация — одно дерево: корень, 4 запроса и 2 ожидания, родитель — корень, id совпадают с теми, что на проводе."""
    s, got = told(shop(), threads=n)
    same("итерации", len(trees(got)), 5)
    wire = {tuple(r.h("traceparent").split("-")[1:3]) for r in asked()}
    for trace, xs in trees(got).items():
        roots = [x for x in xs if not x["parent"]]
        same("корень", [(x["name"], x["capacitylab.workflow"], x["capacitylab.stage"], x["capacitylab.outcome"], x["bad"]) for x in roots], [("iteration w", "w", "s", "completed", False)])
        kids = collections.Counter(x["name"] for x in xs if x["parent"] == roots[0]["id"])
        same("дети", kids, {"GET /ok": 2, "GET /flaky": 2, "pause": 1, "retry": 1})
        same("id", len({x["id"] for x in xs}), 7)
        for x in xs:
            if x["name"].startswith("GET") and (trace, x["id"]) not in wire: raise AssertionError(f"на проводе нет {x}")
            if not roots[0]["from"] <= x["from"] <= x["to"] <= roots[0]["to"]: raise AssertionError(f"вне итерации: {x} {roots[0]}")
        near("пауза", next(x["to"] - x["from"] for x in xs if x["name"] == "pause") / 1e6, 100, 20)
        near("повтор", next(x["to"] - x["from"] for x in xs if x["name"] == "retry") / 1e6, 50, 20)
    same("номера", sorted(int(x["capacitylab.iteration"]) for x in got if not x["parent"]), [1, 2, 3, 4, 5])
    same("отброшено", s["otlp"]["dropped"]["spans"], 0)

@check
def ends():
    """Провал называет шаг, оборванная концом прогона — `interrupted` без ошибки; переход — внутри своего запроса."""
    _, got = told(plan([flow([step("a", "ok"), step("b", "bad")], [ph(rate=3)])], ops=[op(), op("bad", path="/bad")]))
    same("провал", {(x["capacitylab.outcome"], x["capacitylab.failed_step"], x["bad"]) for x in got if not x["parent"]}, {("failed", "b", True)})
    p = plan([flow([step("a", "slow"), step("b", "ok")], [ph(rate=3, dur=10)])], ops=[op(), op("slow", path="/slow")])
    _, got = told(p, stop=3); ends = [(x["capacitylab.outcome"], x["bad"], "capacitylab.failed_step" in x) for x in got if not x["parent"]]
    same("оборваны", (set(ends), len(ends) > 3), ({("interrupted", False, False)}, True))
    _, got = told(plan([flow([step("a", "go", http={"redirects": {"max": 3}})], [ph(rate=2)])], ops=[op("go", path="/away")]))
    for xs in trees(got).values():
        by = {x["name"]: x for x in xs}
        same("переход", (by["redirect"]["parent"], by["GET /away"]["parent"], by["redirect"]["http.response.status_code"]), (by["GET /away"]["id"], by["iteration w"]["id"], "302"))
@route("/slow")
async def slow(req, rep): await asyncio.sleep(60)
@route("/bad")
async def bad(req, rep): await rep.send(500)
@route("/away")
async def away(req, rep): await rep.send(302, [("location", req.q.get("to", "/ok"))])

@check
@threads
def share(n):
    """Доля 0.1 на 10 000 итераций: 10 ± 1 % целых трасс, ни одного спана без корня; ошибки вне доли — вместе с корнем."""
    p = plan([flow([step("a", "ok"), step("b", "ok")], [ph(rate=1000, dur=10)])])
    s, got = told(p, ratio=.1, flag=.1, threads=n)
    whole = [xs for xs in trees(got).values() if trace_low(xs[0]["trace"])]
    near("доля", len(whole) / 10000, .1, .01)
    for xs in whole: same("целая", sorted(x["name"] for x in xs), ["GET /ok", "GET /ok", "iteration w"])
    for xs in trees(got).values(): same("корень", sum(not x["parent"] for x in xs), 1)
    p = plan([flow([step("a", "ok"), step("b", "bad")], [ph(rate=20)])], ops=[op(), op("bad", path="/bad")])
    _, got = told(p, ratio=1e-9, flag=0.0, threads=n)
    same("ошибки", (len(trees(got)), collections.Counter(x["name"] for x in got)["iteration w"], collections.Counter(x["name"] for x in got)["GET /bad"]), (20, 20, 20))
    same("флаг", {r.h("traceparent")[-2:] for r in asked()}, {"00"})
def trace_low(trace): return int(trace[:16], 16) < .1 * 2**64

@check
def headers():
    """Виды заголовков, `off`, свои поля baggage; без `trace` — те же заголовки, что всегда."""
    def sent(http, **x):
        s = run(plan([flow([step(http=http) if http else step()], [ph(rate=1)], inputs={"k": {"kind": "uuid"}})]), **x); return s, asked()[-1]
    order = [k for k, _ in sent(None)[1].headers]; base = set(order)
    form = re.compile("00-([0-9a-f]{32})-([0-9a-f]{16})-01")
    _, r = sent(None); assert form.fullmatch(r.h("traceparent"))
    bag = r.h("baggage"); same("прежние", [k.lower() for k, _ in r.headers if k.lower() in ("traceparent", "baggage", "b3")], ["traceparent", "baggage"])
    _, r = sent({"trace": {}}); same("пустой блок", ([k for k, _ in r.headers], bool(form.fullmatch(r.h("traceparent"))), r.h("baggage")), (order, True, bag))
    _, r = sent({"trace": {"propagation": ["b3", "b3multi", "jaeger"], "baggage": {"tenant": "ю, a=b;%", "big": "x" * 1100, "k": "u {$inputs.k}"}}})
    trace, span = re.fullmatch("([0-9a-f]{32})-([0-9a-f]{16})-1", r.h("b3")).groups()
    same("b3multi", (r.h("x-b3-traceid"), r.h("x-b3-spanid"), r.h("x-b3-sampled")), (trace, span, "1"))
    same("jaeger", (r.h("uber-trace-id"), r.h("traceparent")), (f"{trace}:{span}:0:1", None))
    if not re.fullmatch(re.escape(bag + ",tenant=%D1%8E%2C%20a=b%3B%25,k=u%20") + "[0-9a-f-]{36}", r.h("baggage")): raise AssertionError(r.h("baggage"))
    s, r = sent({"trace": "off"}); same("off", {k for k, _ in r.headers}, base - {"traceparent", "baggage"})
    p = simple({"trace": "off"}, ops=[op(path="/bad")], rate=2); s = run(p)
    same("в сводке", {(len(x["trace_id"]), x["trace_sent"]) for x in s["exemplars"]}, {(32, False)})
    s = run(simple(None, ops=[op(path="/bad")], rate=2)); same("в прежней сводке", {"trace_sent" in x for x in s["exemplars"]}, {False})
    refuses(simple({"trace": {"propagation": ["zipkin"]}}), "trace.propagation"); refuses(simple({"trace": {"baggage": {"a b": "1"}}}), "header token")

@check
def strangers():
    """Чужому хосту трасса не уходит — ни переходом, ни по адресу из ответа, — пока он не назван в `trace.hosts`."""
    other = listen(); far = f"http://127.0.0.1:{other}/ok"
    def seen(trace, straight):
        http = {"trace": trace} if trace else {}
        if straight:
            p = plan([flow([step("a", "page", outputs={"u": "$response.body#/u"}), step("b", "ok", http={**http, "url": "$steps.a.outputs.u"})], [ph(rate=1)])], ops=[op("page", path="/page"), op()])
        else: p = plan([flow([step("a", "go", parameters=q(to=far), http={**http, "redirects": {"max": 2}})], [ph(rate=1)])], ops=[op("go", path="/away")])
        stand.routes["/page"] = lambda req, rep: rep.send(200, [("content-type", "application/json")], json.dumps({"u": far}).encode())
        run({**p, "allowHosts": [f"127.0.0.1:{other}"]}); r = [r for r in reqs if r.port == other]
        return [bool(r[0].h(k)) for k in ("traceparent", "b3", "baggage")]
    for straight in (False, True):
        same("прежний план", seen(None, straight), [True, False, True])
        same("чужой", seen({"propagation": ["w3c", "b3"]}, straight), [False] * 3)
        same("названный", seen({"propagation": ["w3c", "b3"], "hosts": [f"127.0.0.1:{other}"]}, straight), [True] * 3)

@route("/echo")
async def echo(req, rep):
    """Ошибка с паролем в тексте, переход с паролем в адресе: всё, что цель может вернуть."""
    if req.q.get("go"): return await rep.send(302, [("location", f"/echo?p={req.q['p']}")])
    await rep.send(500, [("content-type", "application/json")], json.dumps({"text": "wrong " + req.q.get("p", "")}).encode())
@check
@threads
def secret_values(n):
    """Записи таблицы секретов не попадают ни в спаны, ни в метрики OTLP, хотя цель их возвращает. Те же строки обычной таблицей в них видны: искать есть где."""
    rows = [[f"login-{i:03}", f"pw/{i:03}+Ж{'z' * 9}"] for i in range(40)]; slot = "CAPACITYLAB_DATA_0"; keys = f"{stand.tmp}/keys.json"
    json.dump({slot: json.dumps(rows)}, open(keys, "w")); os.chmod(keys, 0o600)
    def leaks(secret):
        who = "$inputs.who#/"; label = {"labels": {"who": who + "login"}, "metadata": {"pw": who + "password"}}
        def one(id, **q_): return step(id, "echo", parameters=q(p=who + "password", u=who + "login", **q_), replacements=[], http={"redirects": {"max": 2}}, **label)
        flows = [flow([step("a", "echo", parameters=q(p=who + "password", go="1"), http={"redirects": {"max": 2}}, client=retry, **label)], [ph(rate=20, dur=2)], id="w", inputs={"who": {"kind": "row", "data": "accounts", "order": "once"}}),
                 flow([one("b")], [ph(rate=20, dur=1)], id="v", inputs={"who": {"kind": "row", "data": "accounts", "order": "sequential"}})]
        table = {"secretData": {"accounts": {"env": slot, "columns": ["login", "password"]}}, "requiredSecretEnv": [slot], "requires": ["auth.secret-table"]} if secret else {"data": {"accounts": [{"login": a, "password": b} for a, b in rows]}}
        s, got = told(plan(flows, ops=[op("echo", path="/echo")], labels=[{"name": "who", "values": []}], **table), threads=n, args=("--secrets", keys) if secret else ())
        if len([r for r in asked("/echo")]) < 100: raise AssertionError(f"запросов {len(asked('/echo'))}")
        if len(got) < 60 or not bodies_m: raise AssertionError(f"экспорта нет: {len(got)} {len(bodies_m)}")
        texts = [b"".join(gzip.decompress(b) for b in x).decode("utf-8", "replace") for x in (bodies, bodies_m)]
        forms = lambda v: {v, urllib.parse.quote(v, safe=""), urllib.parse.quote(v), urllib.parse.quote_plus(v), base64.b64encode(v.encode()).decode()}
        return [sorted({w for pair in rows for w in pair if any(f in text for f in forms(w))}) for text in texts]
    traces, metrics = leaks(False); print(f"     обычных значений в спанах {len(traces)}, в метриках {len(metrics)}", flush=True)
    if not traces or not metrics: raise AssertionError("обычные строки не видны: проверка ничего не доказывает")
    same("утечки", leaks(True), [[], []])

@route("/token")
async def token(req, rep): await rep.send(200, [("content-type", "application/json")], json.dumps({req.q["as"]: req.q["is"]}).encode())
@check
@threads
def secret_anywhere(n):
    """Секрет сценария и токен из ответа — в метаданных, метках, адресе и тексте ошибки: в OTLP их нет. Те же значения не секретом видны."""
    key, tok = "CANARY-7f3a91/Ж+key", "CANARY-tok/55+Ж"; keys = f"{stand.tmp}/keys2.json"
    json.dump({"CAPACITYLAB_SECRET_0": key}, open(keys, "w")); os.chmod(keys, 0o600)
    def leaks(secret):
        inputs = {"k": {"kind": "secret", "name": "TOKEN"} if secret else {"kind": "choice", "values": [key]}}
        use = {"labels": {"who": "$inputs.k"}, "metadata": {"k": "$inputs.k", "t": "$steps.t.outputs.t", "both": "x {$inputs.k} {$steps.t.outputs.t}"}}
        steps = [step("t", "token", parameters=q(**{"as": "access_token" if secret else "colour", "is": tok}), outputs={"t": "$response.body#/access_token" if secret else "$response.body#/colour"}),
                 step("b", "echo", parameters=[*q(p="$inputs.k", u="$steps.t.outputs.t"), {"name": "X-Api-Key", "in": "header", "value": "$inputs.k"}], http={"redirects": {"max": 2}}, client=retry, **use)]
        more = {"requiredSecretEnv": ["CAPACITYLAB_SECRET_0"], "inputSecretEnvironment": {"TOKEN": "CAPACITYLAB_SECRET_0"}} if secret else {}
        s, got = told(plan([flow(steps, [ph(rate=20, dur=2)], inputs=inputs)], ops=[op("token", path="/token"), op("echo", path="/echo")], labels=[{"name": "who", "values": []}], **more), threads=n, args=("--secrets", keys) if secret else ())
        if len(asked("/echo")) < 40 or len(got) < 40 or not bodies_m: raise AssertionError(f"искать негде: {len(asked('/echo'))} {len(got)} {len(bodies_m)} {json.dumps(s['workflows'][0])[:500]} {json.dumps(s.get('failures'))[:900]} {[r.target for r in asked()][:3]}")
        texts = [b"".join(gzip.decompress(b) for b in x).decode("utf-8", "replace") for x in (bodies, bodies_m)] + [json.dumps(s, ensure_ascii=False)]
        forms = lambda v: {v, urllib.parse.quote(v, safe=""), urllib.parse.quote(v), urllib.parse.quote_plus(v), base64.b64encode(v.encode()).decode(), json.dumps(v)[1:-1]}
        return [sorted(v for v in (key, tok) if any(f in text for f in forms(v))) for text in texts]
    open_ = leaks(False); same("обычные видны в спанах", open_[0], sorted([key, tok])); same("и в метриках", key in open_[1], True)
    same("утечки", leaks(True), [[], [], []])

if __name__ == "__main__": main(sys.argv[2:])

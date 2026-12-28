"""Планы сквозной сверки: plans.py ПАПКА ПОРТ МЕТКА. Метка разводит счётчики цели у движков."""
import hashlib, json, sys, os
out, port, tag = sys.argv[1:4]
os.makedirs(out, exist_ok=True)
OPEN = {"kind": "open"}

def op(id, method, path, statuses=(200,), body=None, **x):
    o = {"id": id, "method": method, "path": path, "headers": {}, "expectedStatuses": list(statuses), "responseChecks": [], "businessRefusals": []}
    if body is not None: o["body"] = {"kind": "json", "value": body}
    return {**o, **x}
def step(id, operation, **x):
    return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def q(**kw): return [{"in": "query", "name": k, "value": v} for k, v in kw.items()]
def ph(id, after, dur, a, b): return {"id": id, "startsAfterSeconds": after, "durationSeconds": dur, "startRateMilli": int(a * 1000), "rateMilli": int(b * 1000)}
def flow(id, phases, steps, role="load", arrivals=OPEN, **x):
    return {"id": id, "deploymentId": "target", "operationId": steps[0]["operationId"], "role": role, "arrivals": arrivals, "maxInFlight": 10000,
        "drainSeconds": 10, "phases": phases, "program": {"id": id, "name": id, "steps": steps}, **x}
def role(id, *steps): return {"id": id, "deploymentId": "target", "program": {"id": id, "name": id, "steps": list(steps)}}
def plan(name, ops, flows, **x):
    p = {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:" + name, "targets": {"target": f"http://127.0.0.1:{port}"},
        "operations": ops, "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": flows, **x}
    json.dump(p, open(f"{out}/{name}.json", "w"))
def slo(ms, pct=95): return {"windowSeconds": 5, "conditions": [{"label": f"p{pct}<{ms}", "bounds": [{"metric": "latency", "percentile": pct, "maxMs": ms}]}]}
ok = op("ok", "GET", "/ok")
S = lambda rate, dur=6: [ph("s1", 0, dur, rate, rate)]

plan("steady", [ok], [flow("w", S(100), [step("a", "ok")])])
plan("ramp", [ok], [flow("w", [ph("up", 0, 3, 10, 200), ph("top", 3, 3, 200, 200), ph("down", 6, 2, 200, 0)], [step("a", "ok")])])
plan("fresh", [ok], [flow("w", S(50), [step("a", "ok"), step("b", "ok")], connections="per-iteration")])
plan("mix", [ok, op("slow", "GET", "/ok")], [flow("w", S(40), [step("a", "ok")]), flow("v", S(20), [step("a", "slow", parameters=q(ms="50"))]),
    flow("bg", [ph("background", 0, 6, 5, 5)], [step("a", "ok")], role="background")])
plan("poisson", [ok], [flow("w", S(100), [step("a", "ok")], arrivals={"kind": "open", "intervals": "poisson"})])
plan("slots", [op("ok", "GET", "/ok")], [flow("w", S(50), [step("a", "ok", parameters=q(ms="200"))], maxInFlight=5)])
plan("closed", [ok], [flow("w", S(20, 8), [step("a", "ok", parameters=q(ms="50"))], arrivals={"kind": "closed", "maxRateMilli": 20000, "thinkMinMs": 200, "thinkMaxMs": 400, "rampUpSeconds": 2, "holdSeconds": 6}, maxInFlight=10)])
plan("once", [ok], [flow("w", S(1), [step("a", "ok")], arrivals={"kind": "once"})])
plan("flaky", [op("f", "GET", "/flaky"), ok], [flow("w", S(50), [step("a", "f", parameters=q(k=tag + "flaky"), successCriteria=[{"left": "$statusCode", "op": "==", "right": 200}]), step("b", "ok")])])
plan("retry", [op("f", "GET", "/flaky")], [flow("w", S(50), [step("a", "f", parameters=q(k=tag + "retry"), client={"retry": {"maxAttempts": 3, "on": ["5xx"], "backoff": "fixed", "delayMs": 20, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": True}})])])
plan("pause", [ok], [flow("w", S(30), [step("a", "ok", client={"pause": {"beforeMinMs": 100, "beforeMaxMs": 100}}), step("b", "ok", client={"pause": {"beforeMinMs": 50, "beforeMaxMs": 50}})])])
plan("refusal", [op("b", "GET", "/busy", businessRefusals=[{"id": "sold", "statuses": [409], "match": {"kind": "json_pointer_equals", "pointer": "/code", "expected": "sold_out"}}])], [flow("w", S(40), [step("a", "b", parameters=q(k=tag + "busy"))])])
plan("timeout", [op("h", "GET", "/hang")], [flow("w", S(10, 4), [step("a", "h", timeoutMilliseconds=300)])])
plan("cut", [op("c", "GET", "/cut", responseChecks=[])], [flow("w", S(10, 4), [step("a", "c")])])
plan("big", [op("b", "GET", "/big", maxResponseBytes=1000), ok], [flow("w", S(10, 4), [step("a", "b", outputs={"x": "$response.body#/x"}), step("b", "ok")])])
plan("cached", [op("c", "GET", "/cached")], [flow("w", S(40), [step("a", "c", parameters=[{"in": "header", "name": "x-k", "value": tag}])])])
plan("login", [op("login", "POST", "/login", body={"user": None}), op("item", "GET", "/item/{id}")],
    [flow("w", S(30), [step("login", "login", replacements=[{"target": "/user", "value": "u1"}], outputs={"token": "$response.body#/token", "id": "$response.body#/items/1/id"}),
        step("item", "item", parameters=[{"in": "path", "name": "id", "value": "$steps.login.outputs.id"}, {"in": "header", "name": "Authorization", "value": "Bearer {$steps.login.outputs.token}"}],
            successCriteria=[{"left": "$response.body#/id", "op": "==", "right": "9"}])])])
plan("setup", [op("login", "POST", "/login", body={"user": "adm"}), op("item", "GET", "/item/{id}"), ok],
    [{**(w := flow("w", S(20, 4), [step("item", "ok", parameters=q(t="$inputs.t"))])), "program": {**w["program"], "inputs": {"t": {"kind": "setup", "from": "$steps.login.outputs.token"}}}}],
    setup=role("setup", step("login", "login", outputs={"token": "$response.body#/token"})), teardown=role("teardown", step("bye", "ok")))
plan("setupfail", [op("f", "GET", "/item/1"), ok], [flow("w", S(20, 4), [step("a", "ok")])], setup=role("setup", step("s", "f")))
ws = op("ws", "GET", "/ws", (101,), ["hello", "again"])
plan("ws", [ws], [flow("w", S(20), [step("chat", "ws", websocket={"messages": [{"reply": {"contains": "hello"}, "timeoutMs": 2000}, {"reply": {"contains": "again"}, "timeoutMs": 2000}]})])])
plan("wsclose", [op("ws", "GET", "/wsclose", (101,), [None])], [flow("w", S(10, 4), [step("chat", "ws", websocket={"messages": [{"holdMs": 1000}]})])])
plan("wsrefused", [op("ws", "GET", "/ok", (101,), [None])], [flow("w", S(10, 4), [step("chat", "ws", websocket={"messages": [{"holdMs": 1000}]})])])
plan("rooms", [op("create", "POST", "/ok"), op("join", "POST", "/ok"), op("ws", "GET", "/ws", (101,), [None, "go", None])],
    [flow("game", S(3), [step("create", "create", seats=[0], outputs={"lobby": "$statusCode"}),
        step("join", "join", seats=[1, 2], parameters=q(lobby="$room.steps.create.outputs.lobby", seat="$room.seat")),
        step("play", "ws", websocket={"messages": [{"barrier": "seated", "timeoutMs": 10000}, {"reply": {"contains": "go"}, "timeoutMs": 2000}, {"holdMs": 500}]})], room={"size": 3}, maxInFlight=30)])
# Поиск по числу комнат: цель ломается после 6 партий по двое. С ценой ответа ступень ждёт три окна по 30 с — это минут десять.
def games(name, how, slo, hold):
    # Цели только по ошибкам нужна выборка, а партия держит сессии всю игру: её дают запросы при рассадке.
    plan(name, [ok, op("ws", "GET", "/wsgame", (101,), [None, None])], [flow("game", [ph("h", 0, 180, 1, 1)], [*(step(f"seat{i}", "ok") for i in range(40)), step("play", "ws", parameters=q(limit="12", how=how), websocket={
        "messages": [{"barrier": "seated", "timeoutMs": 60000}, {"holdMs": 3600000}],
        "answers": [{"when": {"pointer": "/type", "equals": "ping"}, "value": {"type": "move"}, "reply": {"match": {"pointer": "/type", "equals": "move"}, "timeoutMs": 3000}}]})],
        room={"size": 2}, maxInFlight=32)], adaptiveHold={"minSeconds": hold}, stopConditions={"windowSeconds": 10, "conditions": slo},
        search={"fromMilli": 2000, "toMilli": 16000, "precision": 0.1, "unit": "rooms", "units": {"one": "game", "many": "games"}})
few_errors = {"label": "errors<5%", "errorRatio": 0.05}
games("roomSearch", "refuse", [few_errors], 10)
if os.environ.get("E2E_LONG"): games("roomSearchLong", "slow", [{"label": "reply_p95<800ms", "bounds": [{"metric": "reply", "percentile": 95, "maxMs": 800}]}, few_errors], 60)
plan("sse", [op("chat", "POST", "/sse", body={"stream": True})], [flow("w", S(20), [step("chat", "chat", stream="sse")])])
plan("feed", [op("feed", "GET", "/feed")], [flow("w", S(10, 4), [step("feed", "feed", stream="sse", streamHoldMs=1000)])])
plan("sloNull", [ok], [flow("w", S(20, 20), [step("a", "ok")])], stopConditions={"windowSeconds": 5, "conditions": [{"label": "e", "bounds": None, "errorRatio": 0.05, "workflows": None}]})
plan("sloStop", [ok], [flow("w", S(50, 20), [step("a", "ok", parameters=q(ms="60"))])], stopConditions=slo(30))
# 1,25 в секунду: остановка по 10 секундам без ответа приходится на 10,4 с. На ровной секунде Go то успевает напечатать снимок, то нет.
plan("down", [op("d", "GET", "/ok")], [flow("w", S(1.25, 20), [step("a", "d")])])
p = json.load(open(f"{out}/down.json")); p["targets"]["target"] = "http://127.0.0.1:1"; json.dump(p, open(f"{out}/down.json", "w"))
plan("segment", [ok], [flow("w", S(90), [step("a", "ok")])], executionSegment="1/3:2/3", executionSegmentSequence="0,1/3,2/3,1")
cap = op("cap", "GET", "/cap")
lat = slo(100)
plan("hold", [cap], [flow("w", [ph("h", 0, 60, 100, 100)], [step("a", "cap", parameters=q(k=tag + "hold", n="10"))])], stopConditions=lat, adaptiveHold={"minSeconds": 20})
plan("search", [cap], [flow("w", [ph("h", 0, 60, 50, 50)], [step("a", "cap", parameters=q(k=tag + "search", n="10"))])], stopConditions=lat, adaptiveHold={"minSeconds": 15},
    search={"fromMilli": 100000, "toMilli": 1600000, "precision": 0.5})
plan("otlp", [ok, op("f", "GET", "/flaky")], [flow("w", S(50), [step("a", "ok"), step("b", "f", parameters=q(k=tag + "otlp"))])],
    telemetry={"otlp": {"endpoint": f"https://localhost:{int(port) + 100}/otlp", "headers": [{"name": "x-key", "env": "OTLP_KEY"}]}, "traces": {"exportRatio": 1, "propagateSampled": 1}},
    requiredSecretEnv=["OTLP_KEY"], secrets=[])

# TLS: порт + 100 — сертификат стенда, порт + 200 — самоподписанный на чужое имя.
HTTPS = {"target": f"https://localhost:{int(port) + 100}"}
# Порт + 300 — TLS 1.2 с обязательным сертификатом клиента.
OLD = {"target": f"https://localhost:{int(port) + 300}"}
SELF = {"target": f"https://localhost:{int(port) + 200}"}
def eq(left, right): return {"left": left, "op": "==", "right": right}
echo = op("echo", "POST", "/echo", body={"n": "x" * 200_000})
h2 = lambda *a: [eq("$response.body#/proto", "HTTP/2.0"), *a]
plan("h2", [op("proto", "GET", "/proto"), echo, op("chat", "POST", "/sse", body={"stream": True})], targets=HTTPS, flows=[flow("w", S(20), [
    step("a", "proto", successCriteria=h2()), step("b", "echo", successCriteria=h2(eq("$response.body#/size", 200_008))), step("c", "chat", stream="sse")])])
plan("h2fresh", [op("proto", "GET", "/proto")], targets=HTTPS, flows=[flow("w", S(30), [step("a", "proto", successCriteria=h2()), step("b", "proto", successCriteria=h2())], connections="per-iteration")])
plan("h2multi", [op("chat", "POST", "/sse", body={"stream": True})], targets=HTTPS, flows=[flow("w", S(20), [step("a", "chat", stream="sse", streamConfig={"transport": "h2-multiplex"})])])
plan("h2timeout", [op("h", "GET", "/hang"), op("proto", "GET", "/proto")], targets=HTTPS, flows=[flow("w", S(10, 4), [step("a", "proto"), step("b", "h", timeoutMilliseconds=300)])])
plan("tls1", [op("chat", "POST", "/sse", body={"stream": True})], targets=HTTPS, flows=[flow("w", S(10, 4), [step("a", "chat", stream="sse", streamConfig={"transport": "http1"})])])
plan("mtls", [op("proto", "GET", "/proto"), echo, op("chat", "POST", "/sse", body={"stream": True}), ws], targets=OLD, flows=[flow("w", S(20), [
    step("a", "proto", successCriteria=h2()), step("b", "echo", successCriteria=h2(eq("$response.body#/size", 200_008))), step("c", "chat", stream="sse"),
    step("d", "ws", websocket={"messages": [{"reply": {"contains": "hello"}, "timeoutMs": 2000}, {"reply": {"contains": "again"}, "timeoutMs": 2000}]})], connections="per-iteration")])
strangers = [flow("w", S(20, 4), [step("a", "ok"), step("chat", "ws", websocket={"messages": [{"reply": {"contains": "hello"}, "timeoutMs": 2000}, {"reply": {"contains": "again"}, "timeoutMs": 2000}]})], connections="per-iteration")]
plan("insecure", [ok, ws], strangers, targets=SELF, insecureSkipTLSVerify=True)
plan("untrusted", [ok, ws], strangers, targets=SELF)
# Приёмник OTLP проверяется и при флаге: пропуск — только для целей.
plan("insecureOtlp", [ok], [flow("w", S(20, 4), [step("a", "ok")])], targets=SELF, insecureSkipTLSVerify=True, requiredSecretEnv=["OTLP_KEY"],
    telemetry={"otlp": {"endpoint": f"https://localhost:{int(port) + 200}/otlp", "headers": [{"name": "x-key", "env": "OTLP_KEY"}]}, "traces": {"exportRatio": 1, "propagateSampled": 1}})

def parts(id, value, kind="multipart"): return {**op(id, "POST", "/form"), "body": {"kind": kind, "value": value}}
text = "строка\r\n--capacitylab\r\n\"&=+%"
fields = [{"name": "note", "value": text}, {"name": "имя", "value": 7}, {"name": "flag", "value": True}, {"name": "note", "value": "second"}, {"name": "empty", "value": ""}]
seen = [eq("$response.body#/parts", 5), eq("$response.body#/fields/note/0", "u1"), eq("$response.body#/fields/note/1", "second"), eq("$response.body#/fields/имя/0", "7"),
    eq("$response.body#/fields/flag/0", "true"), eq("$response.body#/fields/empty/0", ""), eq("$response.body#/files", 0)]
whole = [eq("$response.body#/fields/note/0", text), eq("$response.body#/parts", 5)]
put = [{"target": "/0/value", "value": "u1"}]
plan("multipart", [parts("m", fields), parts("u", fields, "urlencoded")], [flow("w", S(20), [
    step("a", "m", successCriteria=whole + [eq("$response.body#/kind", "multipart/form-data")]), step("b", "m", replacements=put, successCriteria=seen),
    step("c", "u", successCriteria=whole + [eq("$response.body#/kind", "application/x-www-form-urlencoded")]), step("d", "u", replacements=put, successCriteria=seen)])])
plan("multipartFile", [parts("m", [{"name": "doc", "file": "LOAD/a.txt"}]), ok], [flow("w", S(10, 4), [step("a", "m"), step("b", "ok")])],
    files={"LOAD/a.txt": {"format": "base64", "filename": "a.txt", "contentType": "text/plain", "content": "aGk="}})
plan("multipartBadName", [parts("m", [{"name": "a\"b", "value": "x"}]), ok], [flow("w", S(10, 4), [step("a", "m"), step("b", "ok")])])

# Структурные программы: шаги без общих предков идут вместе.
def node(id, operation, after=(), repeat=None, ok=(), bad=(), before=0, visits=100, **x):
    return {"kind": "request", "request": step(id, operation, **x), "successCriteria": [], "controls": {"maxVisits": visits, "schedule": {"kind": "dependencies", "steps": list(after)},
        "repetition": repeat or {"kind": "once"}, "beforeSeconds": before, "afterSeconds": 0, "onSuccess": list(ok), "onFailure": list(bad)}}
def leaf(workflow, id): return f"{workflow[:20]}_{id[:20]}_" + hashlib.sha256(json.dumps([workflow, id], separators=(",", ":")).encode()).hexdigest()
def tree(id, phases, nodes, others=None, inputs=None, **limits):
    w = lambda steps, inputs, outputs: {"inputs": inputs, "inputSchema": {"type": "object", "properties": {}}, "steps": steps, "outputs": outputs}
    first = next(n["request"]["operationId"] for n in nodes if n["kind"] == "request")
    f = flow(id, phases, [step("a", first)])
    every = [(k, n["request"]) for k, ns in ((id, nodes), *((k, v[0]) for k, v in (others or {}).items())) for n in ns if n["kind"] == "request"]
    f["program"] = {"id": id, "name": id, "inputs": inputs or {}, "steps": [{**r, "stepId": leaf(k, r["stepId"]), "maxExecutions": 100} for k, r in every], "program": {"entry": id, "workflows": {id: w(nodes, inputs or {}, {}), **{k: w(*v) for k, v in (others or {}).items()}},
        "limits": {"maxRequests": 1000, "maxTransitions": 1000, "maxDepth": 16, "maxConcurrency": 8, "maxDurationSeconds": 30, "maxValueBytes": 65536, "maxDataBytes": 1048576, **limits}}}
    return f
def act(kind, name, target={"kind": "self"}, when=(), **x): return {"kind": kind, "name": name, "target": target, "criteria": list(when), **x}
def to(id): return {"kind": "step", "stepId": id}
def wait(ms): return q(ms=str(ms))
login = op("login", "POST", "/login", body={"user": None})
item = op("item", "GET", "/item/{id}")
who = [{"target": "/user", "value": "u1"}]
auth = [{"in": "path", "name": "id", "value": "$steps.login.outputs.id"}, {"in": "header", "name": "Authorization", "value": "Bearer {$steps.login.outputs.token}"}]
plan("fork", [login, item, ok], [tree("w", S(20), [node("login", "login", replacements=who, outputs={"token": "$response.body#/token", "id": "$response.body#/items/1/id"}),
    node("item", "item", ["login"], parameters=auth, successCriteria=[eq("$response.body#/id", "9")]), node("slow", "ok", ["login"], parameters=wait(100)), node("quick", "ok", ["login"], parameters=wait(20)),
    node("join", "ok", ["item", "slow", "quick"], parameters=wait(5))])])
# Пять шагов по 100 мс при двух сразу: 300 мс на итерацию.
plan("forkTwo", [ok], [tree("w", S(10), [node(f"n{i}", "ok", parameters=wait(100)) for i in range(5)], maxConcurrency=2)])
plan("forkFails", [ok, op("missing", "GET", "/nope")], [tree("w", S(20, 4), [node("a", "ok", parameters=wait(50)), node("b", "missing"), node("c", "ok", ["a", "b"])])])
plan("foreach", [login, op("get", "GET", "/number/{id}"), ok], [tree("w", S(10), [node("login", "login", replacements=who, outputs={"list": "$response.body#/items"}),
    node("each", "get", ["login"], repeat={"kind": "foreach", "from": "$steps.login.outputs.list", "input": "one", "maxItems": 5}, parameters=[{"in": "path", "name": "id", "value": "$inputs.one#/id"}], outputs={"id": "$response.body#/id"}),
    node("last", "get", ["each"], parameters=[{"in": "path", "name": "id", "value": "$steps.each.outputs.items#/1/id"}], successCriteria=[eq("$response.body#/id", 9)])])])
plan("foreachTooMany", [login, op("get", "GET", "/number/{id}")], [tree("w", S(10, 4), [node("login", "login", replacements=who, outputs={"list": "$response.body#/items"}),
    node("each", "get", ["login"], repeat={"kind": "foreach", "from": "$steps.login.outputs.list", "input": "one", "maxItems": 1}, parameters=[{"in": "path", "name": "id", "value": "$inputs.one#/id"}])])])
busy = {"kind": "expression", "tokens": [{"kind": "reference", "expression": "$response.body#/state"}, {"kind": "literal", "value": "done"}, {"kind": "operator", "op": "!="}]}
job = [{"in": "path", "name": "id", "value": "$steps.start.outputs.id"}]
plan("goto", [op("start", "POST", "/job"), op("poll", "GET", "/job/{id}"), ok], [tree("w", S(10), [node("start", "start", outputs={"id": "$response.body#/id"}),
    node("poll", "poll", ["start"], before=.05, parameters=job, ok=[act("goto", "again", to("poll"), [busy])]), node("end", "ok", ["poll"])])])
plan("gotoForever", [ok], [tree("w", S(5, 4), [node("a", "ok", ok=[act("goto", "again", to("a"))])], maxRequests=7)])
plan("onFailure", [op("f", "GET", "/flaky"), op("missing", "GET", "/nope"), ok], [tree("w", S(20), [
    node("a", "f", parameters=q(k=tag + "onFailure"), successCriteria=[eq("$statusCode", 200)], bad=[act("retry", "again", retryLimit=2, retryAfterSeconds=.02)]),
    node("b", "missing", ["a"], bad=[act("goto", "skip", to("d"))]), node("c", "ok", ["b"]), node("d", "ok", ["c"], parameters=wait(20))])])
plan("retryOut", [op("missing", "GET", "/nope"), ok], [tree("w", S(10, 4), [node("a", "missing", bad=[act("retry", "again", retryLimit=2, retryAfterSeconds=.05), act("end", "stop")]), node("b", "ok", ["a"])])])
call = {"kind": "call", "stepId": "auth", "workflowId": "enter", "arguments": {"user": "bob"}, "outputs": {"token": "$outputs.token"}, "successCriteria": [], "controls": node("x", "ok")["controls"]}
plan("call", [login, ok], [tree("w", S(20), [call, node("b", "ok", ["auth"], parameters=q(t="$steps.auth.outputs.token"))],
    {"enter": ([node("in", "login", replacements=[{"target": "/user", "value": "$inputs.user"}], outputs={"token": "$response.body#/token"})], {}, {"token": "$steps.in.outputs.token"})})])

# Кодек protobuf: цель разбирает и собирает кадры сама (protowire), кадр не по схеме закрывает сессию.
F = lambda name, number, type, **x: {"name": name, "number": number, "type": type, **x}
codec = {"send": "t.Ask", "receive": "t.Reply", "enums": {"t.Mood": {"CALM": 0, "ANGRY": 1}}, "messages": {
    "t.Ask": {"fields": [F("id", 1, "uint32"), F("text", 2, "string"), F("delta", 3, "sint32"), F("big", 4, "fixed64"), F("marks", 5, "int32", repeated=True, packed=True), F("mood", 6, "enum", enum="t.Mood")]},
    "t.Point": {"fields": [F("x", 1, "double"), F("tags", 2, "string", repeated=True)]},
    "t.Reply": {"fields": [F("id", 1, "uint32"), F("text", 2, "string"), F("point", 3, "message", message="t.Point"), F("mood", 4, "enum", enum="t.Mood"), F("total", 5, "sint64")]}}}
asks = [{"id": 1, "text": "привет", "delta": -3, "big": "18446744073709551615", "marks": [1, -1, 300], "mood": "ANGRY"}, {"id": 2, "text": "", "delta": 5, "big": 1, "marks": [], "mood": 0}]
def heard(p, v): return {"pointer": p, "equals": v}
plan("proto", [op("ws", "GET", "/wsproto", (101,), asks)], [flow("w", S(20), [step("chat", "ws", websocket={"codec": {"protobuf": codec}, "tallies": [{"name": "angry", "match": heard("/mood", "ANGRY")}],
    "messages": [{"reply": heard("/total", "298"), "timeoutMs": 2000}, {"reply": [heard("/id", 2), heard("/point/tags/0", "calm")], "timeoutMs": 2000}, {"holdMs": 100}]})])])
plan("protoText", [op("ws", "GET", "/ws", (101,), ["hello"])], [flow("w", S(10, 4), [step("chat", "ws", websocket={"codec": {"protobuf": codec}, "messages": [{"reply": heard("/id", 1), "timeoutMs": 500}]})])])

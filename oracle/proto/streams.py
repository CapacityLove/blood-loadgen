"""Поток SSE между шагами и команды с переподключением (4.17) из LOAD/: streams.py ./loadgen [случаи]; окружение — как у check.py."""
import asyncio, json, sys
from aiohttp import web
import check as c
from check import LX, authored, check, load, same, trace_of, true
SX = "x-capacitylab-stream"
feeds, box = {}, {"n": 0, "opened": 0, "posts": 0, "last": []}

async def write(r, data, event="", id=""): await r.write(((f"id: {id}\n" if id else "") + (f"event: {event}\n" if event else "") + f"data: {data if isinstance(data, str) else json.dumps(data)}\n\n").encode())
async def sse(q):
    """`/feed` держится, пока клиент не уйдёт; `/mcp/…` — старый MCP: адрес команд свой у каждого соединения."""
    r = web.StreamResponse(headers={"content-type": "text/event-stream", "cache-control": "no-store"}); await r.prepare(q); box["opened"] += 1
    t = trace_of(q); old = feeds.get(t, {}); feeds[t] = mine = {"r": r, "q": q, "lost": old.get("lost")}
    if q.path.startswith("/mcp"):
        await write(r, f"{q.path}/{box['opened']}", "endpoint", "e1")
        if (last := q.headers.get("Last-Event-ID")) is not None:
            box["last"].append(last)
            if q.path == "/mcp/replay" and mine["lost"]: await write(r, mine["lost"], id="r1")
    try:
        while not q.transport is None and not q.transport.is_closing(): await asyncio.sleep(0.05)
    finally:
        if feeds.get(t) is mine and q.path == "/feed": feeds.pop(t)
    return r
async def post(q):
    f = feeds.get(trace_of(q)); box["posts"] += 1; box["n"] += 1; n = box["n"]
    if q.path == "/orders":
        await write(f["r"], {"order_id": n}); await asyncio.sleep(0.005); return web.json_response({"id": n})
    if q.path == "/cut": f["q"].transport.abort(); await asyncio.sleep(0.02); return web.json_response({"id": n})
    if q.path == "/pause": await asyncio.sleep(0.3); return web.json_response({})
    body = await q.json(); answer = {"id": body["id"], "result": {}}
    if q.path.startswith("/mcp/plain") or body["id"] != 1: await write(f["r"], answer)
    else: f["lost"] = answer; asyncio.get_running_loop().call_later(0.02, f["q"].transport.abort) # 202 ушёл, ответа в потоке не было
    return web.Response(status=202)
async def serve():
    app = web.Application(); app.router.add_get("/{rest:.*}", sse); app.router.add_post("/{rest:.*}", post)
    runner = web.AppRunner(app, access_log=None); await runner.setup(); await web.TCPSite(runner, "127.0.0.1", 0, backlog=4096).start(); return runner.addresses[0][1]
def host(): return f"http://127.0.0.1:{c.ports['sse']}"
def on(id, op, name="feed", path="/feed", more={}, stream={"format": "sse"}, **session): return authored(path, id=id, **{LX: {"session": {op: name, **session}}, **({} if op == "close" else {SX: stream}), **more})
def reasons(s): return [f["reasons"] for f in s.get("failures") or []]
def clean(p):
    for n in (1, 4): feeds.clear(); box.update(opened=0, posts=0, last=[]); yield f"потоков {n}", *c.run(p, n)

ORDER = authored("/orders", "post", id="order", outputs={"id": "$response.body#/id"})
WAIT = {"commands": [{"expect": {"pointer": "/order_id", "equals": "$steps.order.outputs.id"}, "timeout": "10s"}]}
RATE = ("--rps", "50", "--duration", "2s")

@check
def load_background_stream():
    """Событие за 5 мс до ответа на POST: 10 000 итераций с просмотром назад; без него — срок."""
    steps = [on("feed", "open", lookback={"messages": 100, "age": "30s"}), ORDER, on("confirmed", "use", stream=WAIT), on("bye", "close")]
    p = load(host(), steps, flags=("--rps", "250", "--duration", "40s")); same("requires", sorted(p["requires"]), ["streaming.background-stream", "websocket.lookback"])
    for name, s, code, err in clean(p):
        w = s["stream"]; same(name, (s.get("failures"), w["requests"], w["endings"], {**w["named"], "lookback_hits": 0}), (None, 10_000, {"done": 10_000}, {"opened": 10_000, "dropped_idle": 0, "forgotten": 0, "lookback_hits": 0, "lookback_evicted": 0}))
        true(f"{name}: из буфера", w["named"]["lookback_hits"] > 9_900, w["named"]); same(f"{name}: шаги", {o["operation"]: o["requests"] for o in s["operations"]}, dict.fromkeys(("feed", "order", "confirmed", "bye"), 10_000))
    p = load(host(), [on("feed", "open"), ORDER, on("confirmed", "use", stream={"commands": [{**WAIT["commands"][0], "timeout": "300ms"}]})], flags=RATE)
    for name, s, code, err in clean(p): true(f"{name}: без просмотра назад", s["failures"][0]["reasons"].get("timeout", 0) > 90, reasons(s)); same(f"{name}: провал шага сессию не рвёт", (s["stream"]["named"]["dropped_idle"], s["stream"]["named"]["forgotten"]), (0, 100))

@check
def load_stream_breaks():
    """Обрыв между шагами: никто не ждал — счёт, ждали — session_closed; с reconnect сессия возвращается."""
    cut = authored("/cut", "post", id="cut")
    for name, s, code, err in clean(load(host(), [on("feed", "open"), cut], flags=RATE)): same(f"никто не ждал {name}", (s.get("failures"), s["stream"]["named"]["dropped_idle"], s["stream"]["endings"]), (None, 100, {"broken": 100}))
    for name, s, code, err in clean(load(host(), [on("feed", "open"), cut, on("late", "use", stream={"commands": [{"hold": "1s"}]})], flags=RATE)): same(f"ждали {name}", reasons(s), [{"session_closed": 100}])
    back = {"format": "sse", "reconnect": {"maxAttempts": 3, "delay": "20ms"}}
    for name, s, code, err in clean(load(host(), [on("feed", "open", stream=back, lookback={"messages": 10, "age": "10s"}), cut, authored("/pause", "post", id="p"), {**ORDER}, on("got", "use", stream=WAIT), on("bye", "close")], flags=RATE)):
        same(f"вернулась {name}", (s.get("failures"), s["stream"]["reconnects"], s["stream"]["named"]["opened"], s["stream"]["endings"]), (None, 100, 100, {"done": 100}))

def mcp(path, timeout="1s", **x): return authored(path, id="mcp", **{SX: {"capture": [{"when": {"event": "endpoint"}, "set": {"endpoint": "$data"}}], "commands": [{"expect": {"event": "endpoint"}},
    *({"send": {"path": "$session.endpoint", "body": {"id": n}}, "statuses": [202], "reply": {"pointer": "/id", "equals": n}, "name": f"call_{n}", "timeout": timeout} for n in (1, 2))], **x}})
@check
def load_commands_reconnect():
    """Обрыв между send и ответом: с повтором по Last-Event-ID ответ найден, без него — неотвечен; команду заново не шлют."""
    again = {"reconnect": {"maxAttempts": 3, "delay": "20ms"}}; p = load(host(), [mcp("/mcp/replay", **again)], flags=RATE); same("requires", p["requires"], ["streaming.commands"])
    for name, s, code, err in clean(p):
        w = s["stream"]; same(f"повтор {name}", (s.get("failures"), w["endings"], w["reconnects"], {k: (m["sent"], m["replies"], m["unanswered"]) for k, m in w["moves"].items()}, box["posts"], set(box["last"])), (None, {"done": 100}, 100, {"call_1": (100, 100, 0), "call_2": (100, 100, 0)}, 200, {"e1"}))
    for name, s, code, err in clean(load(host(), [mcp("/mcp/lossy", "500ms", **again)], flags=RATE)):
        w = s["stream"]; same(f"без повтора {name}", (reasons(s), {k: (m["sent"], m["replies"], m["unanswered"]) for k, m in w["moves"].items()}, box["posts"]), ([{"timeout": 100}], {"call_1": (100, 0, 100)}, 100))

@check
def load_commands_structured():
    """Цикл из трёх заходов в шаг с командами в структурном workflow; запросы команд идут в предел итерации."""
    loop = {"stepId": "loop", LX: {"repeat": 3, "steps": [{**mcp("/mcp/plain"), "outputs": {"at": "$session.endpoint"}}, authored("/pause", "post", id="kept", requestBody={"contentType": "application/json", "payload": {"at": "$steps.mcp.outputs.at"}})]}}; last = {**authored("/pause", "post", id="last"), "onSuccess": [{"name": "stop", "type": "end"}]}
    for name, s, code, err in clean(load(host(), [loop, last], flags=RATE)): same(name, (s.get("failures"), s["stream"]["requests"], s["stream"]["endings"], s["stream"]["moves"]["call_1"]["replies"]), (None, 300, {"done": 300}, 300))
    # Проход — открытие и две команды: 9 запросов на три прохода, на пределе 8 третий не идёт.
    p = load(host(), [loop, last], workload={"execution": {"limits": {"w": {"maxRequests": 8}}}}, flags=RATE)
    for name, s, code, err in clean(p): same(f"предел {name}", (s["stream"]["requests"], s["workflows"][0]["outcomes"]["completed"]), (200, 0))

def main():
    c.ports["sse"] = c.call(serve()); bad = 0
    for name, f in c.checks.items():
        if f.__module__ != __name__ or c.only and name not in c.only: continue
        try: f(); print("same", name, flush=True)
        except Exception as e: bad += 1; print("DIFF", name, f"{type(e).__name__} (строка {e.__traceback__.tb_next.tb_lineno if e.__traceback__.tb_next else 0}): {e}"[:2500], flush=True)
    sys.exit(1 if bad else 0)
if __name__ == "__main__": main()

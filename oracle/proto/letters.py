"""Переписка сессий в журнале и образцах (4.24) из LOAD/: letters.py ./loadgen [случаи]; окружение — как у check.py."""
import asyncio, atexit, base64, json, os, subprocess, sys, time
from aiohttp import web, WSMsgType
import check as c
from check import B, CA, authored, check, load, rpc, same, stream, tail, tmp, true, with_testing
HERE = os.path.dirname(os.path.abspath(__file__)); IO_PORT = 40791
TOKEN = "CANARY-7f3a91-secret"; SECRET = {"secrets": ["TOKEN"], "inputs": {"w": {"token": {"kind": "secret", "name": "TOKEN"}}}}
FORMS = {TOKEN, TOKEN.encode().hex(), *(base64.b64encode(b"\0" * k + TOKEN.encode())[(k * 8 + 5) // 6:-4].decode() for k in range(3))}
wire = []

async def chat(q):
    """Сокет: пишет всё, что видел и отправил, как есть."""
    ws = web.WebSocketResponse(max_msg_size=0); await ws.prepare(q); quiet = q.path == "/quiet"
    async def say(m): wire.append(("in", m)); await (ws.send_bytes(m) if isinstance(m, bytes) else ws.send_str(m))
    async for m in ws:
        if m.type not in (WSMsgType.TEXT, WSMsgType.BINARY): continue
        wire.append(("out", m.data))
        if m.type is WSMsgType.BINARY: await say(b"\x01\x02" + TOKEN.encode() + b"\xff"); continue
        kind = json.loads(m.data)["type"]
        if kind == "connection_init": await say('{"type":"connection_ack"}')
        if kind == "join": await say('{"type":"welcome","v":3}'); quiet or await say(json.dumps({"type": "joined", "token": TOKEN}))
        if kind == "echo": await say(json.dumps({"type": "echo", "b64": base64.b64encode(TOKEN.encode()).decode(), "hex": TOKEN.encode().hex(), "said": f"Bearer {TOKEN}"}))
        if kind == "big": await say('{"type":"big","x":"' + "x" * 1048555 + '"}')
        if kind == "many": [await say(json.dumps({"type": "n", "n": n})) for n in range(1500)]; await say('{"type":"end"}')
        if kind == "bye": await ws.close(code=4001, message=b"enough")
    return ws
feeds = {}
async def events(q):
    r = web.StreamResponse(headers={"content-type": "text/event-stream"}); await r.prepare(q); feeds["r"] = r
    await r.write(b'event: hello\ndata: {"v":1}\n\n'); wire.append(("in", '{"v":1}'))
    try:
        while q.transport and not q.transport.is_closing(): await asyncio.sleep(0.02)
    finally: return r
async def command(q):
    wire.append(("out", await q.text())); answer = json.dumps({"id": 1, "ok": q.path == "/cmd"}); wire.append(("in", answer))
    await feeds["r"].write(f"data: {answer}\n\n".encode()); return web.Response(status=202)
async def serve():
    app = web.Application(); app.router.add_get("/events", events); app.router.add_get("/{rest:.*}", chat); app.router.add_post("/{rest:.*}", command)
    runner = web.AppRunner(app, access_log=None); await runner.setup(); await web.TCPSite(runner, "127.0.0.1", 0, backlog=4096).start(); return runner.addresses[0][1]

def play(plan, *flags, threads=1, once=True, code=None):
    if once: plan["debug"] = {"mode": "full"}; plan["requires"] = sorted({*plan.get("requires", []), "debug.single-user"})
    for f in plan["workflows"] if once else []: f["arrivals"] = {"kind": "once"}; f["maxInFlight"] = 1
    names = {k: f"{tmp}/{k}" for k in ("plan.json", "sum.json", "log.jsonl", "secrets.json")}
    for f in names.values(): os.path.exists(f) and os.remove(f)
    json.dump(plan, open(names["plan.json"], "w")); json.dump({"CAPACITYLAB_SECRET_0": TOKEN}, open(os.open(names["secrets.json"], os.O_WRONLY | os.O_CREAT, 0o600), "w"))
    wire.clear(); r = subprocess.run([B, "run", "--plan", names["plan.json"], "--summary", names["sum.json"], "--run-id", "same", "--ca-cert", CA, "--secrets", names["secrets.json"], "--debug-journal" if once else "--failures", names["log.jsonl"], *flags],
        capture_output=True, text=True, env={**os.environ, "LOADGEN_LOCK": "off", "LOADGEN_THREADS": str(threads)}, timeout=120)
    if not os.path.exists(names["log.jsonl"]): raise AssertionError(f"файла нет, код {r.returncode}: {r.stderr[-1500:]}")
    text = open(names["log.jsonl"]).read(); rows = [json.loads(x) for x in text.splitlines()]; true("журнал не пуст", rows, (r.returncode, r.stderr[-1500:]))
    same("токен нигде", [f for f in FORMS if f in text + r.stderr + r.stdout], []); same("номера", [x["seq"] for x in rows], list(range(len(rows)))); same("записей", rows[-1]["records"], len(rows))
    return rows, json.load(open(names["sum.json"]))
def letters(rows): return [r for r in rows if r["type"] == "message"]
def talk(rows): return [r for r in letters(rows) if "dir" in r and r["kind"] not in ("close", "status")]
def sizes(): return [(d, len(m.encode() if isinstance(m, str) else m)) for d, m in wire]
def ws(path, messages, **x): return authored(path, status=101, **{"x-capacitylab-websocket": {"messages": messages, **x}})
def host(): return f"http://127.0.0.1:{c.ports['chat']}"
def secret(steps, target=None, **k): return load(target or host(), steps, workload=SECRET, inputs={"token": {"type": "string"}}, front={"secrets": ["TOKEN"]}, **k)
def on(kind): return {"pointer": "/type", "equals": kind}
INIT = {"send": {"type": "connection_init", "payload": {"any": "$inputs.token", "short": "ab1"}}, "reply": on("connection_ack")}
JOIN = {"send": {"type": "join", "room": "r1"}, "reply": on("joined"), "timeout": "600ms"}

@check
def load_letters_socket():
    """Запись сходится с записью сервера; вход скрыт целиком; двоичное, большое и закрытие сервером видны."""
    p = secret([ws("/chat", [INIT, JOIN, {"send": {"type": "echo"}, "reply": on("echo")}, {"sendBytes": {"hex": "0102" + TOKEN.encode().hex()}}, {"hold": "50ms"}, {"send": {"type": "big"}, "reply": on("big")}, {"send": {"type": "bye"}}, {"hold": "300ms"}])])
    rows, s = play(p); got = talk(rows)
    same("строки сервера", [(r["dir"], r["bytes"]) for r in got], sizes())
    true("вход скрыт", "ab1" not in json.dumps(got[0]) and "redacted" in got[0]["text"], got[0])
    same("подошло", [r.get("matched") for r in got if r["dir"] == "in"], ["reply", None, "reply", "reply", None, "reply"])
    same("почему нет", got[3]["missed"], {"waits": "reply", "test": '/type equals "joined"', "found": "welcome"})
    big = next(r for r in got if r["bytes"] > 1e6); true("большое", len(big["text"]) <= 4096 and big["truncated"] and big["bytes"] == 1048576, (len(big["text"]), big["bytes"]))
    bins = [r for r in got if r["kind"] == "binary"]; true("двоичное", bins[0]["hex"].startswith("0102[redacted:") and bins[1]["hex"].startswith("0102[redacted:") and bins[1]["hex"].endswith("ff"), bins)
    end = [r for r in letters(rows) if r["kind"] == "close"]; same("закрытие", (end[0]["dir"], end[0]["name"], end[0]["text"]), ("in", "4001", "enough"))
    true("раньше своего запроса", rows.index(got[-1]) < next(i for i, r in enumerate(rows) if r["type"] == "request"))
@check
def load_letters_late():
    """Не пришло нужное: срок, сколько получено и ближайшее; ping и keepalive одной строкой; тысяча сообщений — предел."""
    rows, s = play(secret([ws("/quiet", [JOIN], ping={"every": "1s"}, heartbeat={"every": "100ms", "send": {"type": "beat"}})])); got = letters(rows)
    late = next(r for r in got if r["kind"] == "timeout"); same("срок", (late["count"], late["missed"]), (1, {"waits": "reply", "test": '/type equals "joined"', "found": "welcome"}))
    beats = [r["count"] for r in got if r["kind"] == "beats"]; true("ping одной строкой", len(beats) == 1 and 4 <= beats[0] <= 8, beats)
    rows, s = play(secret([ws("/chat", [{"send": {"type": "many"}, "reply": on("end"), "timeout": "10s"}])])); got = letters(rows)
    same("предел", (len(got), got[-1]["kind"], got[-1]["count"]), (1001, "omitted", 503))
@check
def load_letters_stream():
    """SSE: событие, команда с адресом и телом, её статус и ответ; не дождалась — почему."""
    for path, end in (("/cmd", None), ("/wrong", "timeout")):
        step = authored("/events", **{"x-capacitylab-stream": {"format": "sse", "commands": [{"send": {"path": path, "body": {"id": 1, "token": "$inputs.token"}}, "statuses": [202], "reply": {"pointer": "/ok", "equals": True}, "timeout": "400ms"}]}})
        rows, s = play(secret([step])); got = talk(rows)
        true(f"{path}: переписка есть", len(got) > 0, (rows, s.get("failures"))); side = lambda way, rows: [x for x in rows if x[0] == way]
        for way in ("in", "out"): same(f"{path}: строки сервера", side(way, [(r["dir"], r["bytes"]) for r in got]), side(way, sizes()))
        sent = [r for r in got if r["dir"] == "out"]; got = [r for r in got if r["dir"] == "in"]; same(f"{path}: виды", [r["kind"] for r in sent + got], ["command", "event", "event"])
        true(f"{path}: адрес", sent[0]["name"].startswith("POST http") and sent[0]["name"].endswith(path), sent[0]); same(f"{path}: имя события", got[0]["name"], "hello")
        true(f"{path}: статус", any(r["kind"] == "status" and r["name"] == "HTTP 202" for r in letters(rows)), letters(rows))
        if end: same(f"{path}: срок", [r["missed"] for r in letters(rows) if r["kind"] == "timeout"], [{"waits": "reply", "test": "/ok equals true", "found": False}])
        else: same(f"{path}: подошло", got[1]["matched"], "reply")
@check
def load_letters_grpc():
    """gRPC: сообщения по схеме, последней строкой — статус с трейлерами; токен в метаданных скрыт."""
    say = lambda n, **k: {"send": {"payload": {"body": tail(n)}}, **k}; token = {"name": "authorization", "in": "header", "value": "Bearer {$inputs.token}"}
    for case, want in (("good", tail(1)), ("bad", tail(9))):
        step = stream("FullDuplexCall", "", messages=[say(1, reply={"pointer": "/payload/body", "equals": want}, timeout="300ms")]); step["parameters"] = [*step["parameters"], token]
        p = load(f"http://127.0.0.1:{c.ports['grpc']}", [step], with_testing(["TOKEN"]), SECRET, {"token": {"type": "string"}})
        rows, s = play(p); got = letters(rows); same(f"{case}: по схеме", [(r["dir"], r["value"]["payload"]["body"]) for r in talk(rows)], [("out", tail(1)), ("in", tail(1))])
        same(f"{case}: последняя", (got[-1]["kind"], got[-1]["name"]), ("status", "OK" if case == "good" else "DEADLINE_EXCEEDED"))
        if case == "bad": same("срок", [r["missed"]["found"] for r in got if r["kind"] == "timeout"], [tail(1)])
    step = stream("StreamingOutputCall", "short", payload={"response_parameters": [{"size": 3}, {"size": 5}]}); p = load(f"http://127.0.0.1:{c.ports['grpc']}", [step], with_testing())
    rows, s = play(p); same("поток сервера", [r["dir"] for r in talk(rows)], ["out", "in", "in", "in"])
@check
def load_letters_socketio():
    """Socket.IO: пакеты с номером, подтверждение своими аргументами, вход скрыт, ping самого протокола свёрнут."""
    server = subprocess.Popen(["node", HERE + "/socketio.mjs", str(IO_PORT)], stdout=subprocess.PIPE, text=True); atexit.register(server.kill); server.stdout.readline()
    for room, end in ((7, None), (8, "check")):
        step = authored("/socket.io/", status=101, **{"x-capacitylab-load": {"socketio": {"namespace": "/chat", "auth": {"token": "secret", "pass": "$inputs.token"}, "messages": [{"emit": ["join", {"room": room}], "ack": {"args": {"pointer": "/0/ok", "equals": True}}}, {"hold": "500ms"}]}}})
        rows, s = play(secret([step], f"http://127.0.0.1:{IO_PORT}")); got = talk(rows); out = [r["text"] for r in got if r["dir"] == "out"]
        true(f"{room}: вход", out[0].startswith("40/chat,") and "redacted" in out[0] and '"secret"' not in out[0], out); same(f"{room}: событие", out[1], '42/chat,0["join",{"room":%d}]' % room)
        ack = [r for r in got if r["dir"] == "in"][-1]; same(f"{room}: подтверждение", (ack["text"], ack.get("matched"), ack.get("missed")), ('43/chat,0[{"ok":%s}]' % ("true" if room == 7 else "false"), None if end else "ack", {"waits": "ack", "test": "/1/ok equals true", "found": False} if end else None))
    step = authored("/socket.io/", status=101, **{"x-capacitylab-load": {"socketio": {"namespace": "/", "messages": [{"emit": ["blob"]}, {"expect": {"event": "blob"}}]}}})
    rows, s = play(secret([step], f"http://127.0.0.1:{IO_PORT}")); got = [r for r in talk(rows) if r["dir"] == "in"][-2:]
    same("вложение", [(r["kind"], r["bytes"], r.get("matched")) for r in got], [("text", len(got[0].get("text", "")), None), ("binary", 3, "expect")]); true("событие с вложением", got[0]["text"].startswith('451-["blob"'), got)
@check
def load_letters_samples():
    """Под нагрузкой: у образца счёт сообщений, у одной сессии из ста — последние двадцать перед запросом; `missed` нет."""
    step = ws("/quiet", [INIT, *[{"send": {"type": "echo"}, "reply": on("echo")}] * 15, {**JOIN, "timeout": "200ms"}]); step["x-capacitylab-load"] = {"capture": {"on": "failure", "perStep": 3}}
    for threads in (1, 4):
        rows, s = play(secret([step], flags=("--rps", "40", "--duration", "3s")), threads=threads, once=False); asked = [r for r in rows if r["type"] == "request"]; got = letters(rows)
        same(f"{threads}: счёт", [r["messages"] for r in asked], [{"sent": 17, "received": 17}] * len(asked)); true(f"{threads}: кольцо", 20 <= len(got) <= 20 * threads and len(got) % 20 == 0, len(got))
        true(f"{threads}: последнее", got[-1]["kind"] == "close" and got[-2]["kind"] == "timeout" and not any("found" in r.get("missed", {}) for r in got), got[-2:]); true(f"{threads}: место", rows.index(got[-1]) + 1 in [rows.index(r) for r in asked])
@check
def load_letters_memory():
    """Тысячи сессий со сбором образцов: кольца почти ничего не стоят. NO_TAPE — тот же движок без ленты; без него числа только печатаются."""
    seen = {}
    for name, x in int(os.environ.get("ROUNDS", "3")) * (("без", os.environ.get("NO_TAPE", B)), ("с кольцом", B)):
        step = {**ws("/chat", [*[{"send": {"type": "echo"}, "reply": on("echo")}] * 5, {"hold": os.environ.get("HOLD", "3s")}]), "x-capacitylab-load": {"capture": {"on": "failure", "perStep": 3}}}; p = secret([step], flags=("--rps", os.environ.get("RATE", "1000"), "--duration", os.environ.get("SPAN", "5s"))); f = f"{tmp}/m.json"; json.dump(p, open(f, "w"))
        r = subprocess.run(["python3", "-c", "import resource,subprocess,sys; r=subprocess.run(sys.argv[1:],capture_output=True); sys.stderr.write(r.stderr.decode()[-1500:]); u=resource.getrusage(resource.RUSAGE_CHILDREN); print(u.ru_maxrss//1024, u.ru_utime+u.ru_stime)", x, "run", "--plan", f, "--summary", f"{tmp}/m.sum", "--run-id", "m", "--secrets", f"{tmp}/secrets.json"], capture_output=True, text=True, timeout=120)
        w = json.load(open(f"{tmp}/m.sum")); true("сессии были", "websocket" in w, (r.stderr[-1500:], w.get("failures"))); seen.setdefault(name, []).append((float(r.stdout.split()[0]), float(r.stdout.split()[1]), w["websocket"]["sessions"]))
    peak = {k: tuple(sorted(column)[1] for column in zip(*v)) for k, v in seen.items()}; print("   МиБ, с процессора, сессий:", peak, seen); (a, ca, _), (b, cb, _) = peak.values(); "NO_TAPE" in os.environ and (true("память", b <= a + 5, peak), true("процессор", cb <= ca * 1.05, peak))

def main(module=__name__):
    server, got = c.go_server(); c.ports.update(got); c.ports["chat"] = c.call(serve()); bad = 0
    try:
        for name, f in c.checks.items():
            if f.__module__ != module or c.only and name not in c.only: continue
            try: f(); print("same", name, flush=True)
            except Exception as e: bad += 1; print("DIFF", name, f"{type(e).__name__} (строка {e.__traceback__.tb_next.tb_lineno if e.__traceback__.tb_next else 0}): {e}"[:2500], flush=True)
    finally: server.kill()
    sys.exit(1 if bad else 0)
if __name__ == "__main__": main()

"""Приёмка возможностей сокета против сервера на пакете websockets: sockets.py LOADGEN [случай…]. Папка LOAD/ собирается CLI из EDGE_DIR."""
import asyncio, json, re, subprocess, sys, time
import check as c
from check import LX, WX, authored, check, load, run, same, true, threads
import base64, hashlib, os, resource
import websockets
from websockets.extensions.permessage_deflate import ServerPerMessageDeflateFactory
c.checks.clear()
paths, seen = {}, {"got": [], "codes": [], "at": [], "crowd": 0}
def on(path): return lambda f: paths.__setitem__(path, f) or f
async def handler(w):
    try: await paths[w.request.path.split("?")[0]](w)
    except websockets.ConnectionClosed: pass
    finally: seen["codes"].append((w.close_code, w.close_reason))
def at(port="sock"): return f"http://127.0.0.1:{c.ports[port]}"
def socket(path, messages, id="a", load_=None, **ws):
    """Шаг сокета; `ws` — прочие ключи блока."""
    return authored(path, status=101, id=id, **{WX: {"messages": messages, **ws}}, **({LX: load_} if load_ else {}))
def sent(p, before=lambda: None, **flags):
    for n in (1, 4): before(); seen["got"].clear(); seen["codes"].clear(); yield f"потоков {n}", *run(p, n, **flags)
def reasons(s): return [f["reasons"] for f in s.get("failures") or []]
def refused(steps, text, **k):
    try: load(at(), steps, **k)
    except AssertionError as e: return true(f"отказ «{text}»", text in str(e), str(e)[-900:])
    raise AssertionError(f"не отвергнуто: {text}")
FIFTY = ("--rps", "50", "--duration", "2s")

@on("/quotes")
async def quotes(w):
    """На подписку — статус, heartbeat, цена до порога, цена с номером, список."""
    await w.recv(); await w.send('{"status":"already"}'); await w.send("heartbeat")
    for m in ('{"price":100}', '{"price":"150"}', '{"price":150,"seq":"seq=123456"}', '{"items":[{"sku":"A-1"}]}'): await w.send(m)
    await w.wait_closed()
@on("/echo")
async def echo(w):
    async for m in w: seen["got"].append(m); await w.send(m)

@check
def load_conditions():
    """Сценарий ТЗ: any, границы, отрицание, выражение, JSONPath; число строкой — не число."""
    p = load(at(), [socket("/quotes", [
        {"send": {"op": "subscribe", "id": 7}, "reply": {"any": [{"pointer": "/status", "equals": "ok"}, {"pointer": "/status", "equals": "already"}]}},
        {"expect": [{"pointer": "/price", "gt": 100, "lte": 200}, {"pointer": "/error", "present": False}, {"not": {"contains": "heartbeat"}}, {"matches": "seq=[0-9]{6}"}], "timeout": "2s"},
        {"expect": {"jsonpath": "$.items[?@.sku == 'A-1']"}, "severity": "warn", "name": "has_a1", "timeout": "2s"}], tally={"quotes": {"pointer": "/price", "present": True}, "texts": {"pointer": "/price", "length": {"min": 3}}})], flags=FIFTY)
    same("requires", sorted(p["requires"]), ["websocket.rich-conditions"])
    for name, s, code, err in sent(p):
        w = s["websocket"]; same(name, (s.get("failures"), w["endings"], w["tally"], w["messages"]), (None, {"done": 100}, {"quotes": 300, "texts": 100}, 600))
        same(f"{name}: мягкое", s["operations"][0]["checks"], [{"name": "has_a1", "severity": "warn", "passed": 100, "failed": 0}])

@check
def load_soft_expect():
    """Мягкое ожидание проваливается 100 раз из 100: прогон зелёный; не то сообщение не теряется для следующего ожидания."""
    p = load(at(), [socket("/quotes", [{"send": "s", "reply": {"contains": "already"}}, {"expect": {"contains": "nothing"}, "severity": "warn", "name": "has_a1", "timeout": "100ms"}, {"expect": {"exactly": "heartbeat"}, "timeout": "1s"}])], flags=FIFTY)
    for name, s, code, err in sent(p):
        same(name, (code, s.get("failures"), s["websocket"]["endings"], s["operations"][0]["checks"]), (0, None, {"done": 100}, [{"name": "has_a1", "severity": "warn", "passed": 0, "failed": 100}]))

@check
def load_binary():
    """Эхо 1000 двоичных кадров: из hex, base64 и файла; сервер получил те же байты."""
    raw = bytes(range(256)); half = {"bytes": {"prefix": "0a", "minLength": 4, "at": {"offset": 2, "hex": "ff"}}}
    list_ = [{"sendBytes": {"hex": "0a1bff00"}, "reply": half}, {"sendBytes": {"base64": "ChsA"}, "reply": {"bytes": {"length": 3}}}, {"sendBytes": {"file": "frame1"}, "reply": {"bytes": {"length": 256}}}, {"sendBytes": {"hex": "00"}, "reply": {"not": {"bytes": {"minLength": 2}}}}] * 5
    p = load(at(), [socket("/echo", list_)], files={"data/frame1.bin": raw}, front={"data": {"frame1": {"path": "data/frame1.bin", "filename": "frame1.bin", "contentType": "application/octet-stream"}}}, flags=("--rps", "25", "--duration", "2s"))
    same("requires", sorted(p["requires"]), ["websocket.binary", "websocket.rich-conditions"])
    for name, s, code, err in sent(p):
        w = s["websocket"]; same(name, (s.get("failures"), w["messages"], w["binary"]), (None, 1000, 1000)); same(f"{name}: байты", {m: seen["got"].count(m) for m in set(seen["got"])}, {b"\x0a\x1b\xff\0": 250, b"\x0a\x1b\0": 250, raw: 250, b"\0": 250}); seen["got"].clear()

@check
def load_condition_refusals():
    one = lambda m: [socket("/echo", [{"expect": m}])]
    for bad in ({"matches": "(?=x)"}, {"jsonpath": "items["}, {"pointer": "/a", "near": 1}, {"any": [{"contains": "x"}]}): refused(one(bad), "messages/0/expect")
    deep = {"contains": "x"}
    for _ in range(5): deep = {"not": deep}
    refused(one(deep), "at most 4 deep"); refused([socket("/echo", [{"sendBytes": {"file": "none"}}])], "No binary file"); refused([socket("/echo", [{"expect": {"contains": "x"}, "severity": "warn"}])], "name")
    p = load(at(), one({"pointer": "/a", "gt": 1})); step = p["workflows"][0]["program"]["steps"][0]
    step["websocket"]["messages"][0]["expect"] = {"pointer": "/a", "near": 1}
    s, code, err = run(p, refused=True); true("движок отверг до запросов", code != 0 and "near" in err, err)

@on("/slow")
async def slow(w):
    """Приложение отвечает через секунду, библиотека — на ping сразу."""
    async for m in w: await asyncio.sleep(1); await w.send(m)
async def bye(w):
    """Закрывает кодом из адреса, как только получит сообщение."""
    await w.recv(); await w.close(int(w.request.path.rpartition("/")[2]), "boom")
paths.update({f"/bye/{code}": bye for code in (1000, 1011, 4000)})
@on("/made")
async def made(w):
    async for m in w:
        made_ids[0] += 1
        await w.send(json.dumps({"type": "created", "id": made_ids[0]})); await w.send(json.dumps({"type": "created", "id": -1}))
made_ids, asked = [0], []

async def proxy(delay=0.0, mute=False):
    """Байты к `sock` и обратно; ответы — на `delay` позже (весь круг); `mute` после рукопожатия молчит."""
    async def pump(src, dst, wait, quiet):
        first = True
        try:
            while data := await src.read(65536):
                if quiet and not first: continue
                first = False
                loop = asyncio.get_running_loop(); loop.call_later(wait, lambda d=data: dst.is_closing() or dst.write(d))
        except ConnectionError: pass
        asyncio.get_running_loop().call_later(wait, dst.close)
    async def one(r, w):
        far, out = await asyncio.open_connection("127.0.0.1", c.ports["sock"]); await asyncio.gather(pump(r, out, 0, False), pump(far, w, delay, mute))
    s = await asyncio.start_server(one, "127.0.0.1", 0); return s.sockets[0].getsockname()[1]

@check
def load_ping():
    """Прокси с задержкой 50 мс: ping видит сеть, а не приложение; молчащий собеседник — потерянные ping или `pong_timeout`."""
    port = c.call(proxy(0.05)); echo_ = [{"send": "x", "reply": {"exactly": "x"}, "timeout": "5s"}] * 3
    p = load(f"http://127.0.0.1:{port}", [socket("/slow", echo_, ping={"every": "1s", "timeout": "3s"})], flags=("--rps", "20", "--duration", "2s"), workload={"stop": {"when": [{"name": "сеть", "metric": "ws_ping", "stat": "p95", "at_most": "70ms"}]}})
    same("requires", sorted(p["requires"]), ["slo.any-metric", "websocket.ping-rtt"])
    for name, s, code, err in sent(p):
        w = s["websocket"]; same(name, (s.get("failures"), w["endings"], w.get("ping_lost", 0)), (None, {"done": 40}, 0)); true(f"{name}: сеть", 50 <= w["ping_ms"]["med"] <= 60 and w["reply_ms"]["med"] >= 1000, (w["ping_ms"], w["reply_ms"]))
    port = c.call(proxy(mute=True)); quiet = lambda **x: load(f"http://127.0.0.1:{port}", [socket("/echo", [{"hold": "6s"}], ping={"every": "1s", "timeout": "3s", **x})], flags=("--rps", "5", "--duration", "2s"))
    for name, s, code, err in sent(quiet()):
        w = s["websocket"]; same(f"молчит {name}", (s.get("failures"), w["endings"]), (None, {"done": 10})); true(f"молчит {name}: потеряно", 20 <= w["ping_lost"] <= 40 and "ping_ms" not in w, w)
    for name, s, code, err in sent(quiet(onTimeout="close")):
        w = s["websocket"]; same(f"рвёт {name}", (reasons(s), w["endings"]), ([{"pong_timeout": 10}], {"pong_timeout": 10})); true(f"рвёт {name}: через срок", 3000 <= w["session_ms"]["med"] <= 4100, w["session_ms"])

@check
def load_close():
    """Код и причина закрытия с обеих сторон."""
    at_ = lambda code, **x: load(at(), [socket(f"/bye/{code}", [{"send": "x", "reply": {"contains": "never"}}], close={"code": 3001, "reason": "я" * 41, "timeout": "2s", "expect": [1000, 4000]}, **x)], flags=FIFTY)
    for code, why in ((4000, None), (1011, [{"closed_early": 100}]), (1000, None)):
        for name, s, _, err in sent(at_(code)):
            w = s["websocket"]; same(f"{code} {name}", (reasons(s) or None, w["closed"], w["endings"]), (why, {f"r{code}": 100}, {"closed_early" if why else "done": 100})); same(f"{code} {name}: без ответа", w["answer_unanswered"], 100)
    ours = load(at(), [socket("/echo", [{"send": "x", "reply": {"exactly": "x"}}], close={"code": 3001, "reason": "я" * 41, "timeout": "2s"})], flags=FIFTY)
    same("requires", ours["requires"], ["websocket.close-code"])
    for name, s, _, err in sent(ours):
        same(f"сами {name}", (s.get("failures"), s["websocket"]["closed"], set(seen["codes"])), (None, {"s3001": 100}, {(3001, "я" * 41)}))
    refused([socket("/echo", [{"hold": "1s"}], close={"code": 1005})], "1000 or 3000 to 4999"); refused([socket("/echo", [{"hold": "1s"}], close={"reason": "x" * 124})], "at most 123 bytes")

@check
def load_outputs():
    """Сокет дал id — дочитали по HTTP: `first` держит первое значение; не пришедшее — `output_missing`."""
    from aiohttp import web
    async def order(q): asked.append(int(q.match_info["id"])); return web.json_response({"id": asked[-1]})
    async def ws(q):
        w = web.WebSocketResponse(); w.headers["x-node"] = "n1"; await w.prepare(q)
        async for m in w:
            if m.type != 1: break
            made_ids[0] += 1; await w.send_json({"type": "created", "id": made_ids[0]}); await w.send_json({"type": "created", "id": -1}); await w.send_str("end")
        return w
    async def serve():
        app = web.Application(); app.router.add_get("/ws", ws); app.router.add_get("/orders/{id}", order); r = web.AppRunner(app, access_log=None); await r.setup(); await web.TCPSite(r, "127.0.0.1", 0, backlog=4096).start(); return r.addresses[0][1]
    port = c.call(serve()); created = {"pointer": "/type", "equals": "created"}
    steps = lambda pointer: [{**socket("/ws", [{"send": "x", "reply": {"exactly": "end"}}], id="made", capture=[{"when": created, "on": "first", "set": {"order": pointer}}]), "outputs": {"order": "$session.order", "node": "$response.header.x-node"}},
        authored("/orders/{id}", id="read", parameters=[{"name": "id", "in": "path", "value": "$steps.made.outputs.order"}])]
    p = load(f"http://127.0.0.1:{port}", steps("/id"), flags=("--rps", "500", "--duration", "2s"))
    same("requires", sorted(p["requires"]), ["websocket.capture-outputs"])
    for name, s, code, err in sent(p):
        same(name, (s.get("failures"), len(asked), len(set(asked)), min(asked) > 0), (None, 1000, 1000, True)); asked.clear()
    for name, s, code, err in sent(load(f"http://127.0.0.1:{port}", steps("/none"))):
        same(f"нет значения {name}", (reasons(s), asked), ([{"output_missing": 10}], []))
    refused([{**socket("/ws", [{"hold": "1s"}]), "outputs": {"x": "$response.body#/x"}}], "no body"); refused([{**socket("/ws", [{"hold": "1s"}]), "outputs": {"x": "$session.x"}}], "not declared")

@on("/late")
async def late(w):
    async for m in w: await asyncio.sleep(0.3); await w.send(m)
@on("/third")
async def third(w):
    """На третье сообщение — `done`."""
    n = 0
    async for m in w: n += 1; await w.send(json.dumps({"n": n, "done": n == 3}))

@check
def load_repeat():
    """Счёт, срок и условие; опоздавший круг не догоняет; номер круга и случайность — свои у каждого."""
    chat = [{"send": {"type": "chat", "n": "$repeat.index"}, "reply": {"pointer": "/n", "equals": "$repeat.index"}, "name": "chat"}]
    p = load(at(), [socket("/echo", [{"send": "join"}, {"repeat": {"count": 200, "every": "50ms", "messages": chat}}, {"hold": "10ms-30ms"}])], flags=("--rps", "1", "--duration", "2s"))
    same("requires", p["requires"], ["websocket.script-control"])
    for name, s, code, err in sent(p):
        w = s["websocket"]; same(f"count {name}", (s.get("failures"), w["moves"]["chat"]["replies"], w["repeats"]["rounds"], w["repeats"]["unmet"]), (None, 400, 400, 0)); true(f"count {name}: время", 9950 <= w["session_ms"]["med"] <= 10_150, w["session_ms"])
        same(f"count {name}: номера", sorted(json.loads(m)["n"] for m in seen["got"] if m != "join"), sorted(list(range(200)) * 2))
    late_ = load(at(), [socket("/late", [{"repeat": {"for": "2s", "every": "100ms", "messages": [{"send": "x", "reply": {"exactly": "x"}}]}}])], flags=("--rps", "1", "--duration", "1s"))
    for name, s, code, err in sent(late_):
        r = s["websocket"]["repeats"]; same(f"for {name}", (s.get("failures"), r["rounds"], r["late"] in (6, 7)), (None, 7, True))
    until = lambda most: load(at(), [socket("/third", [{"repeat": {"until": {"pointer": "/done", "equals": True}, "max": most, "every": "20ms", "messages": [{"send": "x"}, {"hold": "10ms"}]}}, {"send": "after"}])], flags=FIFTY)
    for name, s, code, err in sent(until(10)): same(f"until {name}", (s.get("failures"), s["websocket"]["repeats"]), (None, {"rounds": 300, "late": 0, "unmet": 0}))
    for name, s, code, err in sent(until(2)): same(f"until мимо {name}", (reasons(s), s["websocket"]["repeats"]["unmet"]), ([{"timeout": 100}], 100))
    refused([socket("/echo", [{"repeat": {"for": "61m", "every": "1s", "messages": chat}}])], "60m"); refused([socket("/echo", [{"repeat": {"until": {"contains": "x"}, "messages": chat}}])], "max"); refused([socket("/echo", [{"repeat": {"count": 1, "messages": [{"repeat": {"count": 1, "messages": chat}}]}}])], "repeat")
    refused([socket("/echo", [{"repeat": {"count": 7200, "every": "1s", "messages": chat}}])], "60 minutes")

@check
def load_repeat_paces():
    """Один засев — те же паузы; круги без ожиданий не держат поток и не копятся."""
    pace = lambda: load(at(), [socket("/echo", [{"repeat": {"count": 20, "every": "5ms-40ms", "messages": [{"send": {"r": {"random": {"min": 0, "max": 1_000_000}}}}]}}])], flags=("--rps", "1", "--duration", "1s", "--seed", "one"))
    runs = []
    for _ in range(2): seen["got"].clear(); s = run(pace())[0]; runs.append((sorted(seen["got"]), s["websocket"]["session_ms"]["med"]))
    same("засев", runs[0][0], runs[1][0]); true("паузы", abs(runs[0][1] - runs[1][1]) < 15, [r[1] for r in runs]); same("случайные разные", len(set(runs[0][0])) > 15, True)
    for name, s, code, err in sent(load(at(), [socket("/echo", [{"repeat": {"count": 5000, "messages": [{"send": "$repeat.index"}]}}, {"hold": "2s"}])], flags=("--rps", "1", "--duration", "1s"))):
        same(f"без пауз {name}", (s.get("failures"), s["websocket"]["messages"]), (None, 5000))

USAGE = (sys.executable, "-c", "import resource,subprocess,sys; r = subprocess.run(sys.argv[1:]); u = resource.getrusage(resource.RUSAGE_CHILDREN); print('USED', u.ru_utime + u.ru_stime, u.ru_maxrss // 1024, file=sys.stderr); sys.exit(r.returncode)")
def used(err): cpu, rss = re.search(r"USED (\S+) (\d+)", err).groups(); return float(cpu), int(rss)

@on("/long")
async def long(w):
    for _ in range(200): await w.send("a" * 65_535 + "b")
    await w.send("end"); await w.wait_closed()
@check
def load_pattern_cost():
    """Выражение со вложенным повтором на 64 КиБ — меньше 5 мс на сообщение; 1000 сессий с повтором — ровная память."""
    cost = {}
    for name, extra in (("без", {}), ("с", {"tally": {"odd": {"matches": "(a+)+$"}}})):
        s, code, err = run(load(at(), [socket("/long", [{"expect": {"exactly": "end"}, "timeout": "60s"}], **extra)], flags=("--rps", "1", "--duration", "1s")), wrap=USAGE); same(name, s.get("failures"), None); cost[name] = used(err)[0]
    print("    на сообщение, мс", (cost["с"] - cost["без"]) * 1000 / 200); true("время выражения", (cost["с"] - cost["без"]) / 200 < 0.005, cost)
    rss = []
    for seconds in (5, 60):
        s, code, err = run(load(at("storm"), [socket("/storm", [{"repeat": {"for": f"{seconds}s", "every": "100ms-300ms", "messages": [{"send": "x", "reply": {"exactly": "x"}, "name": "x", "timeout": "5s"}]}}])], flags=("--rps", "500", "--duration", "2s")), wrap=USAGE); rss.append(used(err)[1]); same(f"{seconds} с", s.get("failures"), None)
    print("    память 5 с и 60 с, МиБ", rss); true("память ровная", rss[1] - rss[0] < 12, rss)

def moments(name): return [t for n, t in seen["at"] if n == name]
class Storm(asyncio.Protocol):
    """Дешёвый сокет: тысяча рукопожатий websockets сама заняла бы секунду. Первая тысяча соединений рвётся разом, через 1.5 с."""
    def connection_made(self, t):
        self.t, self.up, self.data = t, False, b""; seen["at"].append(("hello", time.monotonic())); n = moments("hello")
        if len(n) <= seen["crowd"] and n[-1] < n[0] + 1.4: asyncio.get_running_loop().call_at(n[0] + 1.5, self.cut)
    def cut(self): self.t.abort(); seen['at'].append(('lost', time.monotonic()))
    def data_received(self, data):
        self.data += data
        if not self.up:
            if b"\r\n\r\n" not in self.data: return
            head, self.data = self.data.split(b"\r\n\r\n", 1); key = re.search(rb"Sec-WebSocket-Key: (.*)\r\n", head)[1]; self.up = True
            self.t.write(b"HTTP/1.1 101 x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + base64.b64encode(hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest()) + b"\r\n\r\n")
        while len(self.data) >= 6 and len(self.data) >= 6 + (self.data[1] & 127):
            n = self.data[1] & 127; mask = self.data[2:6]; text = bytes(b ^ mask[i % 4] for i, b in enumerate(self.data[6:6 + n])); op = self.data[0] & 15; self.data = self.data[6 + n:]
            if op == 8: self.t.write(b"\x88\x02\x03\xe8"); self.t.close(); return
            said = b"ready" if text == b"hi" else text; self.t.write(bytes([0x81, len(said)]) + said)

@check
def load_compression():
    """1000 сообщений от байта до мегабайта туда и обратно; сервер без сжатия и сервер с памятью между сообщениями."""
    sizes = [1, 200, 256, 5000, 70_000]; text = lambda n: ("слово и ещё слово " * (n // 18 + 1))[:n]
    list_ = [{"send": text(n), "reply": {"exactly": text(n)}} for n in sizes if n <= 1024] + [{"sendBytes": {"file": f"f{n}"}, "reply": {"bytes": {"length": n}}} for n in (5000, 70_000, 1 << 20)]
    files = {f"data/f{n}.bin": (b"0123456789abcdef" * (n // 16 + 1))[:n] for n in (5000, 70_000, 1 << 20)}; front = {"data": {f"f{n}": {"path": f"data/f{n}.bin", "filename": f"f{n}.bin", "contentType": "application/octet-stream"} for n in (5000, 70_000, 1 << 20)}}
    plan = lambda port, **x: load(at(port), [socket("/echo", list_, compression="deflate", **x)], files=files, front=front, flags=("--rps", "20", "--duration", "2s"))
    p = plan("packed"); same("requires", sorted(p["requires"]), ["websocket.binary", "websocket.compression", "websocket.rich-conditions"])
    for name, s, code, err in sent(p):
        w = s["websocket"]; z = w["compression"]; same(name, (s.get("failures"), w["messages"], z["negotiated"], z["refused"]), (None, 40 * len(list_), 40, 0)); same(f"{name}: байты", z["sent_raw"], z["received_raw"]); true(f"{name}: сжато", z["sent_wire"] < z["sent_raw"] / 10 and z["received_wire"] < z["received_raw"] / 10, z)
    for name, s, code, err in sent(plan("sock")): same(f"не взял {name}", (s.get("failures"), s["websocket"]["compression"]["refused"], s["websocket"]["compression"]["sent_raw"]), (None, 40, 0))
    for name, s, code, err in sent(plan("memory")): same(f"с памятью {name}", (reasons(s), s["websocket"]["endings"]), ([{"bad_extension": 40}], {"bad_extension": 40}))

@check
def load_reconnect():
    """Сервер рвёт всех разом: все вернулись, по числу; при jitter 0 — вместе, при 0.5 — размазаны."""
    for jitter in (0, 0.5):
        p = load(at("storm"), [socket("/storm", [{"hold": "4s"}, {"send": "x", "reply": {"exactly": "x"}}], reconnect={"jitter": jitter}, onConnected=[{"send": "hi", "reply": {"exactly": "ready"}}])], flags=("--rps", "1000", "--duration", "1s"))
        same("requires", p["requires"], ["websocket.reconnect"])
        for name, s, code, err in sent(p, before=lambda: seen.update(at=[], crowd=1000)):
            r = s["websocket"]["reconnect"]; n = s["websocket"]["sessions"]; true("тысяча", n >= 990, n); same(f"{jitter} {name}", (s.get("failures"), r["drops"], r["restored"], r["attempts"], r["gave_up"], s["websocket"]["closed"]["r1006"]), (None, n, n, n, 0, n))
            back = sorted(moments("hello"))[n:]; wide = back[979] - back[9]; down = r["downtime_ms"]
            # Тысячу принятых соединений сам Python разбирает ~0.2 с, поэтому «разом» видно по простоям, а разброс — по серверу.
            true(f"{jitter} {name}: разброс", down["p99"] - down["med"] <= 50 if jitter == 0 else 0.3 <= wide <= 0.75, (wide, r)); true(f"{jitter} {name}: простой", (990 if jitter == 0 else 500) <= down["med"] <= 1400, r)

@check
def load_reconnect_down():
    """Сервер лёг совсем: попытки кончились; код не из списка — без попыток; обрыв между send и reply — один ход без ответа."""
    steps = lambda path, messages, **x: [socket(path, messages, reconnect={"delay": "20ms", "maxDelay": "100ms", "jitter": 0, "maxAttempts": 5, **x})]
    port = c.call(once()); p = load(f"http://127.0.0.1:{port}", steps("/ws", [{"hold": "10s"}]), flags=("--rps", "1", "--duration", "1s"))
    p2 = load(at(), steps("/bye/1000", [{"send": "x", "reply": {"exactly": "y"}}], on=["broken", 1012]), flags=FIFTY); p3 = load(at(), steps("/twice", [{"send": "a", "reply": {"exactly": "A"}}, {"send": "b", "reply": {"exactly": "B"}}]), flags=FIFTY)
    s, code, err = run(p); r = s["websocket"]["reconnect"]; same("лёг", (reasons(s), r["attempts"], r["gave_up"], r["restored"]), ([{"reconnect_exhausted": 1}], 5, 1, 0)); true("паузы 20+40+80+100+100", 330 <= s["websocket"]["session_ms"]["med"] <= 460, s["websocket"]["session_ms"])
    for name, s, code, err in sent(p2): same(f"1000 {name}", (reasons(s), s["websocket"].get("reconnect")), ([{"closed_early": 100}], None))
    for name, s, code, err in sent(p3): same(f"обрыв хода {name}", (s.get("failures"), s["websocket"]["answer_unanswered"], s["websocket"]["reconnect"]["restored"], s["websocket"]["messages"]), (None, 100, 100, 100))
@on("/twice")
async def twice(w):
    """На `a` рвёт соединение, на `b` отвечает."""
    async for m in w:
        if m == "a": w.transport.abort(); return
        await w.send(m.upper())
async def once():
    """Принимает одно рукопожатие, рвёт его и больше не слушает."""
    async def one(w): s[0].close(False); await asyncio.sleep(0.1); w.transport.abort()
    s = [await websockets.serve(one, "127.0.0.1", 0)]; return s[0].sockets[0].getsockname()[1]

async def strict():
    """Сервер, который согласился на сжатие, но память между сообщениями оставил себе."""
    async def one(r, w):
        head = (await r.readuntil(b"\r\n\r\n")).decode(); key = re.search(r"Sec-WebSocket-Key: (.*)\r\n", head)[1]
        w.write(f"HTTP/1.1 101 x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Extensions: permessage-deflate\r\nSec-WebSocket-Accept: {base64.b64encode(hashlib.sha1((key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest()).decode()}\r\n\r\n".encode()); await r.read(100); w.close()
    return await asyncio.start_server(one, "127.0.0.1", 0)

async def raw_server(): return await asyncio.get_running_loop().create_server(Storm, "127.0.0.1", 0, backlog=4096)

def main():
    resource.setrlimit(resource.RLIMIT_NOFILE, (1 << 18 if os.geteuid() == 0 else resource.getrlimit(resource.RLIMIT_NOFILE)[1],) * 2)
    server, got = c.go_server(); c.ports.update(got)
    async def serve(**x): return await websockets.serve(handler, "127.0.0.1", 0, max_size=None, max_queue=None, **x)
    c.ports["sock"] = c.call(serve(compression=None)).sockets[0].getsockname()[1]
    lean = lambda memory: [ServerPerMessageDeflateFactory(server_no_context_takeover=memory, client_no_context_takeover=memory)]
    c.ports["packed"] = c.call(serve(extensions=lean(True))).sockets[0].getsockname()[1]; c.ports["memory"] = c.call(strict()).sockets[0].getsockname()[1]
    c.ports["storm"] = c.call(raw_server()).sockets[0].getsockname()[1]
    bad = 0
    try:
        for name, f in c.checks.items():
            if c.only and name not in c.only: continue
            try: f(); print("same", name, flush=True)
            except Exception as e: bad += 1; print("DIFF", name, f"{type(e).__name__} (строка {e.__traceback__.tb_next.tb_lineno if e.__traceback__.tb_next else 0}): {e}"[:2500], flush=True)
    finally: server.kill()
    sys.exit(1 if bad else 0)
if __name__ == "__main__": main()

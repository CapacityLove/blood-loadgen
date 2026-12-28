"""7.1: шаг по TCP и TLS со своими границами сообщений."""
import struct
from wires import *

LINES = {"framing": {"kind": "until", "mark": "\r\n"}}
def ask(send="PING\r\n", expect=None, ms=2000): return [{"send": send}, {"expect": expect or {"any": True}, "timeoutMs": ms}]

class Tcp:
    """Сервер на сокетах: считает соединения и сообщения. `talk(сокет, сервер)` — разговор."""
    def __init__(self, talk, tls=None):
        self.conns = self.messages = 0; self.lock = threading.Lock(); self.talk, self.tls = talk, tls; self.alpn = set()
        self.s = socket.create_server(("127.0.0.1", 0), backlog=512); self.port = self.s.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()
    def accept(self):
        while True:
            try: c, _ = self.s.accept()
            except OSError: return
            with self.lock: self.conns += 1
            threading.Thread(target=self.one, args=(c,), daemon=True).start()
    def one(self, c):
        try:
            c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if self.tls: c = self.tls.wrap_socket(c, server_side=True); self.alpn.add(c.selected_alpn_protocol())
            self.talk(c, self)
        except (OSError, ValueError): pass
        finally: c.close()
    def count(self, n=1):
        with self.lock: self.messages += n
    @property
    def url(self): return f"{'tls' if self.tls else 'tcp'}://127.0.0.1:{self.port}"
def lines(c, srv, answer=lambda x: b"+" + x):
    f = c.makefile("rb")
    for x in f: srv.count(); c.sendall(answer(x))

@check
@threads
def tcp_echo_socat(n):
    """Настоящий socat: эхо строк, ответ сходится с запросом, счётчики равны."""
    port = free(); p = up(["socat", f"TCP-LISTEN:{port},bind=127.0.0.1,fork,reuseaddr,backlog=256", "EXEC:cat"], port)
    s = run(wplan("socket", f"tcp://127.0.0.1:{port}", [("a", LINES, ask(expect={"exactly": "PING"}))], rate=100), threads=n); down(p)
    good(s, 100); same("счёт", wire(s), {"sent": 100, "received": 100, "bytes_out": 600, "bytes_in": 600, "opened": 100})
    same("не HTTP", (s["statuses"], "wire" in s["operations"][0]), ({}, True))

@check
@threads
def tcp_drip(n):
    """Ответ по байту и две порции в одном куске; длина до последнего нужного байта."""
    def talk(c, srv):
        while True:
            h = c.recv(2, socket.MSG_WAITALL)
            if len(h) < 2: return
            body = c.recv(struct.unpack(">H", h)[0], socket.MSG_WAITALL); srv.count()
            c.sendall(struct.pack(">H", 1) + b"\xff" + h)
            for b in body: c.sendall(bytes([b])); time.sleep(.01)
    srv = Tcp(talk)
    s = run(wplan("socket", srv.url, [("a", {"framing": {"kind": "length", "bytes": 2}}, [{"send": {"hex": "0005" + "00ff0102fe"}}, {"expect": {"hex": "00ff0102fe"}, "timeoutMs": 2000}])], rate=20), threads=n)
    good(s, 20); same("счёт", wire(s), {"sent": 20, "received": 40, "bytes_out": 140, "bytes_in": 200, "opened": 20}); near("время", s["latency_ms"]["med"], 45, 15); same("сервер", srv.messages, 20)

@check
@threads
def tcp_half_close(n):
    """`wc -c` отвечает только после закрытия нашей половины."""
    port = free(); p = up(["socat", f"TCP-LISTEN:{port},bind=127.0.0.1,fork,reuseaddr", "EXEC:'wc -c'"], port)
    s = run(wplan("socket", f"tcp://127.0.0.1:{port}", [("a", {"framing": {"kind": "close"}}, [{"send": "12345"}, {"close": "write"}, {"expect": {"contains": "5"}, "timeoutMs": 3000}])]), threads=n); down(p)
    good(s, 10)

@check
@threads
def tcp_silence(n):
    """Время шага — до последнего байта, пауза тишины в него не входит."""
    srv = Tcp(lambda c, srv: [srv.count() or c.sendall(b"ok") for _ in iter(lambda: c.recv(64), b"")])
    s = run(wplan("socket", srv.url, [("a", {"framing": {"kind": "silence", "ms": 300}}, ask(expect={"exactly": "ok"}))]), threads=n)
    good(s, 10); near("время", s["latency_ms"]["med"], 5, 20)

@check
@threads
def tcp_pool(n):
    """Общие соединения: их не больше предела, а ожидание — не время шага."""
    def talk(c, srv):
        for x in c.makefile("rb"): srv.count(); time.sleep(.05); c.sendall(x)
    srv = Tcp(talk)
    s = run(wplan("socket", srv.url, [("a", LINES, ask())], endpoint={"pool": {"size": 4, "waitMs": 5000}}, rate=100), threads=n)
    good(s, 100); same("соединения", (srv.conns, wire(s)["opened"], srv.messages), (4, 4, 100)); near("время", s["operations"][0]["latency_ms"]["med"], 51, 12)
    s = run(wplan("socket", srv.url, [("a", LINES, ask())], endpoint={"pool": {"size": 4, "waitMs": 100}}, rate=200), threads=n)
    if set(reasons(s)["a"]) != {"pool_wait"}: raise AssertionError(reasons(s))
    if sum(reasons(s)["a"].values()) + wire(s)["received"] != 200: raise AssertionError("потерянные шаги")

@check
@threads
def tcp_named(n):
    """Именованное соединение живёт до конца итерации; у каждой итерации своё."""
    srv = Tcp(lines)
    two = [("a", {**LINES, "connection": "main"}, ask("one\r\n", {"exactly": "+one"})), ("b", {**LINES, "connection": "main"}, ask("two\r\n", {"exactly": "+two"}))]
    s = run(wplan("socket", srv.url, two), threads=n)
    good(s, 20); same("соединения", (srv.conns, wire(s, "a")["opened"], wire(s, "b")["opened"], srv.messages), (10, 10, 0, 20))

@check
@threads
def tcp_tls(n):
    """TLS с проверкой цепочки и без ALPN."""
    srv = Tcp(lines, tls=context(alpn=()))
    s = run(wplan("socket", srv.url, [("a", LINES, ask())]), threads=n)
    good(s, 10); same("ALPN", srv.alpn, {None})

@check
@threads
def tcp_values(n):
    """Значение ответа — в следующий шаг; between режет текст, код отказа роняет шаг и виден в сводке."""
    srv = Tcp(lambda c, srv: lines(c, srv, lambda x: b"id=[7:42];st=" + (b"00" if b"two" in x or b"one" in x else b"51") + b";" + x))
    fail = {**LINES, "failWhen": {"left": "st=", "right": ";", "allowed": True, "codes": ["00"]}}
    out = {"outputs": {"code": {"context": "$response.body", "type": "between", "selector": {"left": "id=[", "right": "]"}}}}
    p = wplan("socket", srv.url, [("a", fail, ask("one\r\n"), out), ("b", fail, [{"send": "x\r\n"}, {"expect": {"contains": "two 7:42"}, "timeoutMs": 2000}], {"replacements": [{"target": "/0/send", "value": "two {$steps.a.outputs.code}\r\n"}]}), ("c", fail, ask("three\r\n"))], caps=["extract.boundary", "other-protocol.tcp"])
    s = run(p, threads=n)
    same("причины", reasons(s), {"c": {"protocol_error": 10}}); same("коды", (wire(s, "a")["codes"], wire(s, "c")["codes"]), ({"00": 10}, {"51": 10}))

@check
@threads
def tcp_failures(n):
    """Каждый провал — своя причина."""
    early, mute, huge = Tcp(lambda c, _: c.recv(3)), Tcp(lambda c, _: time.sleep(5)), Tcp(lambda c, _: (c.recv(9), c.sendall(b"\x7f\xff\xff\xff"), time.sleep(5)))
    def why(url, spec=LINES, items=None, **x): return reasons(run(wplan("socket", url, [("a", spec, items or ask(ms=300))], **x), threads=n))["a"]
    same("закрыл", why(early.url), {"closed_early": 10}); same("молчит", why(mute.url), {"timeout": 10})
    same("длина", why(huge.url, {"framing": {"kind": "length", "bytes": 4}}), {"message_too_large": 10})
    s = run(wplan("socket", f"tcp://127.0.0.1:{free()}", [("a", LINES, ask())]), threads=n)
    same("некому", (reasons(s), faults(s)), ({"a": {"no_response": 10}}, {("connect_refused", "connect"): 10}))
    refuses(wplan("socket", "tcp://127.0.0.1", [("a", LINES, ask())]), "tcp://host:port")

@check
def tcp_dead():
    """Мёртвая цель останавливает прогон, как у HTTP; отказ протокола — нет."""
    s = run(wplan("socket", f"tcp://127.0.0.1:{free()}", [("a", LINES, ask())], rate=50, dur=40))
    if "target_stop" not in json.dumps(s): raise AssertionError("прогон не остановлен")

@check
@threads
def tcp_protobuf(n):
    """`{protobuf}` со схемой: байты проверяет разбор вручную, ответ — выражением."""
    F = lambda name, number, type: {"name": name, "number": number, "type": type}
    codec = {"send": "t.Ask", "receive": "t.Reply", "enums": {}, "messages": {"t.Ask": {"fields": [F("id", 1, "uint32"), F("text", 2, "string")]}, "t.Reply": {"fields": [F("total", 1, "uint32")]}}}
    got = []
    def talk(c, srv):
        while True:
            h = c.recv(1)
            if not h: return
            got.append(c.recv(h[0], socket.MSG_WAITALL)); c.sendall(b"\x03\x08\xac\x02")
    srv = Tcp(talk); wants = {"successCriteria": [{"left": "$response.body#/total", "op": "==", "right": 300}]}
    s = run(wplan("socket", srv.url, [("a", {"framing": {"kind": "length", "bytes": 1}, "codec": codec}, [{"send": {"protobuf": {"id": 150, "text": "ы"}}}, {"expect": {"pointer": "/total", "equals": 300}, "timeoutMs": 2000}], wants)]), threads=n)
    good(s, 10); same("байты", set(got), {b"\x08\x96\x01\x12\x02\xd1\x8b"})

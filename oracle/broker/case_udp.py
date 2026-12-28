"""7.3: датаграммы — ответ, потери, повторы, опоздавшие, чужие."""
import random
from wires import *

class Udp:
    """`talk(датаграмма, ответить, сервер)`; ответить можно позже и из другого потока."""
    def __init__(self, talk):
        self.s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); self.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 22); self.s.bind(("127.0.0.1", 0))
        self.port, self.got, self.ports, self.talk = self.s.getsockname()[1], 0, set(), talk; threading.Thread(target=self.go, daemon=True).start()
    def go(self):
        while True:
            b, a = self.s.recvfrom(65536); self.got += 1; self.ports.add(a[1])
            self.talk(b, lambda x, a=a: self.s.sendto(x, a), self)
    @property
    def url(self): return f"udp://127.0.0.1:{self.port}"
def uplan(url, wire_=None, value=None, **x): return wplan("udp", url, [("a", {"timeoutMs": 500, "maxBytes": 1200, **(wire_ or {})}, value or {"send": "PING", "expect": {"any": True}}, x.pop("more", {}))], **x)

@check
@threads
def udp_echo(n):
    srv = Udp(lambda b, say, _: say(b + b"!"))
    s = run(uplan(srv.url, value={"send": {"hex": "00 ff"}, "expect": {"hex": "00ff21"}}, rate=100), threads=n)
    good(s, 100); same("счёт", {k: wire(s)[k] for k in ("sent", "received", "bytes_out", "bytes_in", "opened")}, {"sent": 100, "received": 100, "bytes_out": 200, "bytes_in": 300, "opened": 0}); same("сервер", srv.got, 100)

@check
@threads
def udp_lossy(n):
    """Сервер теряет 10 %: столько же `lost`; с двумя повторами — почти ничего."""
    dice = random.Random(7); drop = lambda b, say, _: dice.random() < .1 or say(b)
    srv = Udp(drop); s = run(uplan(srv.url, {"timeoutMs": 200}, rate=2000, dur=5), threads=n)
    w = wire(s); lost = w["counts"]["lost"]; near("потери", lost, 1000, 100); total = s["requests"]; same("сверка", (total + s["unsent_dispatch"], w["sent"], w["received"], srv.got, reasons(s)["a"]), (10000, total, total - lost, total, {"timeout": lost}))
    srv = Udp(drop); s = run(uplan(srv.url, {"timeoutMs": 200, "retries": 2}, rate=2000, dur=5), threads=n)
    w = wire(s); lost = w["counts"].get("lost", 0); near("с повторами", lost, 10, 12); same("повторы", (w["sent"], srv.got), (s["requests"] + w["counts"]["retried"],) * 2); near("доля повторов", w["counts"]["retried"], 1100, 120)

@check
@threads
def udp_match(n):
    """Ответы в обратном порядке; одинаковые номера в полёте идут с разных портов."""
    held, lock = [], threading.Lock()
    def talk(b, say, _):
        with lock:
            held.append((b, say))
            if len(held) < 10: return
            for x, y in reversed(held): y(x + b"=")
            held.clear()
    srv = Udp(talk)
    s = run(uplan(srv.url, {"match": {"offset": 0, "length": 2}, "timeoutMs": 2000}, {"send": "00", "expect": {"any": True}}, rate=100, dur=2), threads=n)
    if len(srv.ports) < 5: raise AssertionError("одинаковые номера в полёте обязаны идти с разных портов")
    good(s, 200)
    srv = Udp(talk); p = uplan(srv.url, {"match": {"offset": 0, "length": 4}, "timeoutMs": 2000}, {"send": "", "expect": {"exactly": ""}}, rate=100, dur=2)
    prog = p["workflows"][0]["program"]; prog["inputs"] = {"n": {"kind": "iteration"}}
    prog["steps"][0]["replacements"] = [{"target": "/send", "value": "{$fn.calc($inputs.n + 1000)}rest"}, {"target": "/expect/exactly", "value": "{$fn.calc($inputs.n + 1000)}rest="}]
    s = run(p, threads=n); good(s, 200); same("порт общий", len(srv.ports) <= n, True)

@check
@threads
def udp_late(n):
    """Ответ после срока — `late`, шаг остаётся проваленным."""
    srv = Udp(lambda b, say, _: threading.Timer(.4, say, [b]).start())
    s = run(uplan(srv.url, {"timeoutMs": 200}, rate=20, dur=2), threads=n)
    w = wire(s); same("причина", reasons(s), {"a": {"timeout": 40}}); same("потеряно", w["counts"]["lost"], 40); near("опоздали", w["counts"]["late"], 36, 4)

@check
@threads
def udp_stranger(n):
    """Датаграмма с другого порта не принимается; закрытый порт — `connect_refused`; без ответа шаг успешен и без времени."""
    other = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    srv = Udp(lambda b, say, me: None)
    def go(b, say, me):
        a = say.__defaults__[0]; other.sendto(b"fake", a)
    srv.talk = go
    s = run(uplan(srv.url, {"timeoutMs": 200}), threads=n); same("чужая", (reasons(s), wire(s)["received"]), ({"a": {"timeout": 10}}, 0))
    s = run(uplan(f"udp://127.0.0.1:{free()}"), threads=n); same("закрыт", (reasons(s), faults(s)), ({"a": {"no_response": 10}}, {("connect_refused", "wait"): 10}))
    srv = Udp(lambda b, say, _: None); s = run(uplan(srv.url, value={"send": "x"}, rate=50), threads=n)
    good(s, 50); same("без ответа", (srv.got, wire(s)["counts"], s["latency_ms"]["med"]), (50, {"untimed": 50}, 0))
    s = run(uplan(srv.url, value={"send": "x" * 1201}), threads=n); same("длинная", (reasons(s), srv.got), ({"a": {"value_rejected": 10}}, 50))

@check
@threads
def udp_repeated(n):
    """Ответ на первую отправку пришёл после второй: ответ на вторую — `late`, а не ответ следующему запросу."""
    for match in ({}, {"match": {"offset": 0, "length": 2}}):
        # Ответ опаздывает на попытку, поэтому на каждый запрос их два.
        srv = Udp(lambda b, say, _: threading.Timer(.15, say, [b + b"="]).start())
        p = uplan(srv.url, {"timeoutMs": 100, "retries": 2, **match}, {"send": "", "expect": {"any": True}}, rate=4, dur=5)
        prog = p["workflows"][0]["program"]; prog["inputs"] = {"n": {"kind": "iteration"}}
        prog["steps"][0]["replacements"] = [{"target": "/send", "value": "{$fn.calc($inputs.n % 10)}!" if match else "{$inputs.n}"}]
        s = run(p, threads=n); w = wire(s); good(s, 20)
        same("отправлено", (srv.got, w["sent"], w["received"]), (40, 40, 20)); late = w["counts"].get("late", 0)
        # После своего последнего запроса поток опоздавших не ждёт.
        if not 20 - n <= late < 20: raise AssertionError(f"опоздали: {late}")
        if s["operations"][0]["latency_ms"]["med"] < 140: raise AssertionError(f"чужой ответ: {s['operations'][0]['latency_ms']}")

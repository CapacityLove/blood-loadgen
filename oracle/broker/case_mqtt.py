"""7.4–7.8: MQTT 3.1.1 и 5 — вход, завещание, публикации, подписки, ожидания, WebSocket."""
import re
import paho.mqtt.client as paho
from wires import *

EMQX, nodes = os.environ.get("EMQX"), iter(range(1, 1000))
def emqx(*conf, tls, ws, passwords):
    """EMQX из каталога `EMQX`, с теми же настройками: каждая — переменной окружения."""
    port = free(); k = next(nodes); name = f"{tmp}/emqx-{port}"; os.makedirs(f"{name}/data"); kind = ("wss" if tls else "ws") if ws else ("ssl" if tls else "tcp")
    env = {"NODE__NAME": f"emqx{k}@127.0.0.1", "NODE__COOKIE": "stand", "NODE__DATA_DIR": f"{name}/data", "LOG_DIR": name, "DASHBOARD__LISTENERS__HTTP__BIND": "0", "AUTHORIZATION__NO_MATCH": "allow",
           **{f"LISTENERS__{x.upper()}__DEFAULT__ENABLE": str(x == kind).lower() for x in ("tcp", "ssl", "ws", "wss")}, f"LISTENERS__{kind.upper()}__DEFAULT__BIND": f"127.0.0.1:{port}"}
    if tls: env |= {f"LISTENERS__{kind.upper()}__DEFAULT__SSL_OPTIONS__{f}FILE": f"{tmp}/server.{e}" for f, e in (("CERT", "pem"), ("KEY", "key"))}
    if passwords:
        open(f"{name}/users.csv", "w").write("user_id,password,is_superuser\n" + "".join(f"{u},{w},false\n" for u, w in passwords.items()))
        env["AUTHENTICATION"] = f'[{{mechanism = password_based, backend = built_in_database, user_id_type = username, password_hash_algorithm {{name = plain, salt_position = disable}}, bootstrap_file = "{name}/users.csv", bootstrap_type = plain}}]'
    for line in conf:
        key, value = line.split(" ", 1)
        if key == "acl_file":
            open(f"{name}/acl.conf", "w").write('{deny, all, all, ["no/#"]}.\n{allow, all}.\n'); env["AUTHORIZATION__SOURCES"] = f'[{{type = file, enable = true, path = "{name}/acl.conf"}}]'
        else: env[{"max_qos": "MQTT__MAX_QOS_ALLOWED", "max_inflight_messages": "MQTT__MAX_INFLIGHT"}[key]] = value
    env = {f"EMQX_{a}": b for a, b in env.items()}
    p = up([f"{EMQX}/bin/emqx", "foreground"], port, f"emqx-{port}", env=env, wait=60); p.env = env
    end = time.time() + 30  # порт открыт раньше, чем готовы пользователи
    while "is running now" not in open(p.log, errors="replace").read():
        if time.time() > end: raise AssertionError("EMQX не поднялся")
        time.sleep(.1)
    return port, p
def pings(p):
    """Сколько PINGREQ принял брокер."""
    if not EMQX: return open(p.log).read().count("Received PINGREQ")
    r = subprocess.run([f"{EMQX}/bin/emqx", "ctl", "broker", "metrics"], capture_output=True, text=True, timeout=60, env={**os.environ, **p.env})
    found = re.search(r"packets\.pingreq\.received\s*:\s*(\d+)", r.stdout)
    if not found: raise AssertionError(f"нет счётчиков EMQX: {r.returncode} {r.stdout[-300:]} {r.stderr[-300:]}")
    return int(found[1])
def broker(*conf, tls=False, ws=False, passwords=None):
    """Mosquitto (или EMQX) на свободном порту; `passwords` — {имя: пароль}."""
    if EMQX: return emqx(*conf, tls=tls, ws=ws, passwords=passwords)
    port = free(); name = f"{tmp}/mosquitto-{port}"
    os.makedirs(name); auth = ["allow_anonymous true"]
    if passwords:
        for i, (u, w) in enumerate(passwords.items()): subprocess.run(["mosquitto_passwd", "-b", *(["-c"] if i == 0 else []), f"{name}/pass", u, w], check=True, capture_output=True)
        auth = ["allow_anonymous false", f"password_file {name}/pass"]
    lines = ["user root", "per_listener_settings false", "sys_interval 1", *auth, f"listener {port} 127.0.0.1"]
    if ws: lines.append("protocol websockets")
    if tls: lines += [f"certfile {tmp}/server.pem", f"keyfile {tmp}/server.key"]
    open(f"{name}/conf", "w").write("\n".join([*lines, *conf]) + "\n")
    p = up(["mosquitto", "-c", f"{name}/conf", "-v"], port, f"mosquitto-{port}"); return port, p
class Ear:
    """Независимый подписчик paho: всё, что дошло."""
    def __init__(self, port, *filters, qos=2, version=paho.MQTTv5):
        self.got = []; self.ready = threading.Event(); made = {"callback_api_version": paho.CallbackAPIVersion.VERSION2} if hasattr(paho, "CallbackAPIVersion") else {}
        self.c = c = paho.Client(client_id=f"ear{free()}", protocol=version, **made)
        c.on_message = lambda _c, _u, m: self.got.append(m); c.on_subscribe = lambda *_: self.ready.set()
        c.connect("127.0.0.1", port); c.loop_start(); c.subscribe([(f, qos) for f in filters]); assert self.ready.wait(5)
    def wait(self, n, s=5):
        end = time.time() + s
        while len(self.got) < n and time.time() < end: time.sleep(.02)
        time.sleep(.1); return self.got
    def topics(self): return collections.Counter(m.topic for m in self.got)
    def close(self): self.c.disconnect(); self.c.loop_stop()

class Chop:
    """Посредник: ответы сервера уходят кусками по `size` байт."""
    def __init__(self, port, size):
        self.s = socket.create_server(("127.0.0.1", 0)); self.port = self.s.getsockname()[1]; threading.Thread(target=self.take, args=(port, size), daemon=True).start()
    def take(self, port, size):
        while True:
            a = self.s.accept()[0]; b = socket.create_connection(("127.0.0.1", port)); a.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=self.pipe, args=(a, b, 65536), daemon=True).start(); threading.Thread(target=self.pipe, args=(b, a, size), daemon=True).start()
    def pipe(self, a, b, size):
        try:
            while x := a.recv(65536):
                for i in range(0, len(x), size): b.sendall(x[i:i + size])
            b.shutdown(socket.SHUT_WR)
        except OSError: pass

def act(id, action, value=None, step=None, **wire): return (id, {"action": action, "connection": "mqtt", **wire}, value or {}, step or {})
def hello(value=None, **wire): return act("in", "connect", value, readMs=3000, **wire)
def pub(id, topic, payload="x", qos=0, step=None, props=None, **wire): return act(id, "publish", {"topic": topic, "payload": payload, **({"properties": props} if props else {})}, step, qos=qos, **({"readMs": 3000} if qos else {}), **wire)
def subs(id, *filters, value=None, step=None, **wire): return act(id, "subscribe", {"filters": [f for f, _ in filters], **(value or {})}, step, filters=[q for _, q in filters], readMs=3000, **wire)
def want(id, topic, when=None, ms=2000, step=None, **wire): return act(id, "expect", {"topic": topic, **({"when": when} if when else {})}, step, readMs=ms, **wire)
def mplan(port, steps, scheme="tcp", endpoint=None, path="", **x): return wplan("mqtt", f"{scheme}://127.0.0.1:{port}{path}", steps, endpoint=endpoint, **x)
def each(*targets):
    """Номер итерации в значениях шага."""
    return {"replacements": [{"target": t, "value": v} for t, v in targets]}
NUM = {"flow_": {"inputs": {"n": {"kind": "iteration"}}}}
def count(s, id, name): return wire(s, id).get("counts", {}).get(name, 0)

@check
@threads
def mqtt_connect(n):
    """Вход именем и паролем по TCP и TLS; неверный пароль — `auth_failed`; пароля нет в выводе."""
    word, bad = "s3cr3t-Пароль", "wr0ng-pass"
    for tls in (False, True):
        port, _ = broker(tls=tls, passwords={"app": word}); scheme = "tls" if tls else "tcp"
        s = clean(mplan(port, [hello()], scheme, {"username": "app", "password": {"secret": "P"}}), word, secrets={"P": word}, threads=n)
        good(s, 10); same("открыто", wire(s)["opened"], 10)
        s = clean(mplan(port, [hello()], scheme, {"username": "app", "password": {"secret": "P"}}), bad, secrets={"P": bad}, threads=n)
        same("причина", reasons(s), {"in": {"auth_failed": 10}}); same("код", wire(s)["codes"], {"bad_user_name_or_password" if EMQX else "not_authorized": 10})
        s = run(mplan(port, [hello({"username": "app", "password": word}, version=5)], scheme), threads=n); good(s, 10)

@check
@threads
def mqtt_pings(n):
    """Соединения держатся паузой дольше keepAlive: пинги идут, брокер никого не выгнал."""
    port, p = broker()
    steps = [hello(keepAliveMs=1000), pub("late", "t", qos=1, step={"client": {"pause": {"beforeMinMs": 3500, "beforeMaxMs": 3500}}})]
    s = run(mplan(port, steps, rate=20), threads=n); good(s, 40)
    log = open(p.log).read()
    if "exceeded timeout" in log: raise AssertionError("брокер выгнал")
    same("пинги брокера", pings(p), count(s, "in", "pings"))
    if count(s, "in", "pings") < 60: raise AssertionError(f"пингов {count(s, 'in', 'pings')}")
    top = max(x.get("mqtt_open", 0) for x in s["timeline"])
    if top != 20: raise AssertionError(f"mqtt_open {top}")

@check
@threads
def mqtt_will(n):
    """`abort` — завещание сработало, обычный конец и `disconnect` — нет."""
    port, _ = broker(); ear = Ear(port, "state/#")
    will = {"topic": "state/x", "payload": "offline"}
    for last, times in ((act("bye", "abort"), 10), (act("bye", "disconnect"), 0), (pub("bye", "other"), 0)):
        for tls in (False,):
            ear.got.clear(); s = run(mplan(port, [hello({"will": will}, willQos=1, willRetain=False), last]), threads=n); good(s, 20)
            got = ear.wait(times, 3); same(f"завещаний после {last[1]['action']}", len(got), times)
            if got: same("тело и qos", (got[0].payload, got[0].qos), (b"offline", 1))
    ear.close()

@check
@threads
def mqtt_publish(n):
    """QoS 0, 1, 2: дошло всё, по одному разу; счёт сходится с независимым подписчиком."""
    for version in (4, 5):
        port, _ = broker(); ear = Ear(port, "tele/#")
        steps = [hello(version=version)] + [pub(f"q{q}", f"tele/{q}/#n", {"t": 21.5, "n": 0}, q, version=version, step=each(("/topic", f"tele/{q}/{{$inputs.n}}"), ("/payload/n", "$inputs.n"))) for q in (0, 1, 2)]
        for x in steps[1:]: x[2]["topic"] = "tele/x"
        s = run(mplan(port, steps, rate=100, **NUM), threads=n); good(s, 400)
        got = ear.wait(300); same("дошло", len(got), 300); same("разных", len(ear.topics()), 300)
        same("тела", all(json.loads(m.payload)["n"] == int(m.topic.split("/")[2]) and json.loads(m.payload)["t"] == 21.5 for m in got), True)
        same("qos", collections.Counter(m.qos for m in got), {0: 100, 1: 100, 2: 100})
        same("счёт", [count(s, f"q{q}", f"published_{q}") for q in (0, 1, 2)], [100] * 3)
        same("у QoS 0 времени нет", count(s, "q0", "untimed"), 100); ear.close()

@check
@threads
def mqtt_subscribe(n):
    """Приём QoS 0–2, ожидания до и после прихода, `later`, tally, answer, вытеснение счётом."""
    port, _ = broker()
    steps = [hello(), subs("on", ("cmd/x/#", 2), value={"tally": {"eco": {"pointer": "/mode", "equals": "eco"}}, "capture": [{"set": {"m": "/mode"}}], "answer": [{"when": {"pointer": "/mode", "equals": "eco"}, "publish": {"topic": "echo", "payload": {"mode": "$session.m"}}}]}, step=each(("/filters/0", "cmd/{$inputs.n}/#")))]
    steps += [want("ahead", "cmd/+/late", {"pointer": "/mode", "equals": "auto"}, later=True, name="set")]
    for q in (0, 1, 2): steps.append(pub(f"p{q}", "x", {"mode": "eco", "q": q}, q, step=each(("/topic", f"cmd/{{$inputs.n}}/{q}"))))
    steps += [want("three", "cmd/+/+", {"pointer": "/mode", "in": ["eco", "dry"]}, count=3, step={"outputs": {"q": "$response.messages#/2/payload/q"}}),
              pub("last", "x", {"mode": "auto"}, 1, step=each(("/topic", "cmd/{$inputs.n}/late"))), act("got", "await", name="set", step={"outputs": {"m": "$response.body#/mode"}}),
              pub("proof", "proof", "?", 1, step=each(("/payload", "{$steps.three.outputs.q}{$steps.got.outputs.m}")))]
    ear = Ear(port, "proof", "echo")
    s = run(mplan(port, steps, rate=50, **NUM), threads=n); good(s, 50 * len(steps))
    got = ear.wait(200); same("итог в шаге", collections.Counter(m.payload for m in got if m.topic == "proof"), {b"2auto": 50})
    same("ответы", collections.Counter(m.payload for m in got if m.topic == "echo"), {b'{"mode":"eco"}': 150})
    same("счёт приёма", (count(s, "on", "received"), count(s, "on", "tally_eco"), count(s, "on", "answers"), count(s, "on", "evicted")), (200, 150, 150, 0)); ear.close()

@check
@threads
def mqtt_refusals(n):
    """Отвергнутый фильтр, понижение QoS, недождавшееся ожидание, обрыв брокером, работа до входа."""
    port, _ = broker("max_qos 1", f"acl_file {tmp}/acl") if open(f"{tmp}/acl", "w").write("topic readwrite ok/#\ntopic deny no/#\n") else None
    s = run(mplan(port, [hello(version=5), subs("low", ("ok/a", 2), version=5)]), threads=n); good(s, 20)
    if not EMQX: same("понижен", wire(s, "low")["codes"], {"qos_downgraded": 10})  # EMQX подтверждает QoS 2 и при пределе 1
    for version in (4, 5) if EMQX else ():  # Mosquitto подтверждает и закрытый правами фильтр
        s = run(mplan(port, [hello(version=version), subs("no", ("no/a", 1), version=version)]), threads=n); same(f"отвергнут, версия {version}", (reasons(s), wire(s, "no")["codes"]), ({"no": {"protocol_error": 10}}, {"not_authorized" if version == 5 else "subscription_refused": 10}))
    s = run(mplan(port, [hello(), want("never", "ok/#", ms=300)]), threads=n); same("не дождались", reasons(s), {"never": {"timeout": 10}})
    s = run(mplan(port, [hello(), want("ahead", "ok/#", ms=300, later=True, name="z"), act("got", "await", name="z")]), threads=n); same("later", reasons(s), {"got": {"timeout": 10}})
    s = run(mplan(port, [pub("early", "ok/a")]), threads=n); same("до входа", wire(s)["codes"], {"not_connected": 10})
    port, _ = broker(); s = run(mplan(port, [hello({"clientId": "one"}), pub("later", "t", qos=1, step={"client": {"pause": {"beforeMinMs": 1500, "beforeMaxMs": 1500}}})], rate=2), threads=n)
    if reasons(s).get("later", {}).get("closed_early", 0) != 1: raise AssertionError(f"один clientId выбивает: {reasons(s)}")

@check
@threads
def mqtt_v5(n):
    """Свойства туда и обратно, общая подписка, окно Receive Maximum, причины отказа именами."""
    port, _ = broker("max_inflight_messages 10"); ear = Ear(port, "p/#")
    props = {"contentType": "text/plain", "messageExpiry": 60, "responseTopic": "back", "correlationData": {"hex": "00ff"}, "userProperties": {"a": "1", "б": "2"}}
    steps = [hello({"properties": {"sessionExpiry": 5, "receiveMaximum": 10}}, version=5), subs("on", ("p/x", 1 | 8), value={"properties": {"subscriptionIdentifier": 7}}, version=5, step=each(("/filters/0", "p/{$inputs.n}"))),
             pub("out", "x", "тело", 1, props=props, version=5, step=each(("/topic", "p/{$inputs.n}"))), want("back", "p/+", step={"outputs": {"p": "$response.messages#/0/properties"}}, version=5), pub("proof", "p/proof", "?", 1, version=5, step=each(("/payload", "$steps.back.outputs.p")))]
    s = run(mplan(port, steps, **NUM), threads=n); good(s, 50); got = ear.wait(20)
    m = next(m for m in got if m.payload == "тело".encode()); q = m.properties
    same("у подписчика", (q.ContentType, q.ResponseTopic, q.CorrelationData, q.UserProperty, 55 < q.MessageExpiryInterval <= 60), ("text/plain", "back", b"\0\xff", [("a", "1"), ("б", "2")], True))
    back = json.loads(next(m for m in got if m.topic == "p/proof").payload)
    same("вернулось", {k: v for k, v in back.items() if k != "messageExpiry"}, {"contentType": "text/plain", "responseTopic": "back", "correlationData": {"hex": "00ff"}, "subscriptionIdentifier": 7, "userProperties": {"a": "1", "б": "2"}}); ear.close()
    # Четыре места одной группы делят поток поровну между собой: каждое сообщение — одному.
    port, _ = broker()
    p = mplan(port, [hello(version=5), subs("on", ("$share/g/jobs", 1), version=5), act("stay", "expect", {"topic": "never"}, readMs=4000, version=5)], rate=4, dur=1)
    pubs = []
    def feed():
        time.sleep(2.5); c = Ear(port, "none")
        for i in range(200): pubs.append(c.c.publish("jobs", str(i), 1))
        for x in pubs: x.wait_for_publish(5)
        c.close()
    t = threading.Thread(target=feed); t.start(); s = run(p, threads=n); t.join()
    same("общая подписка: принято", count(s, "on", "received"), 200)

@check
@threads
def mqtt_ws(n):
    """Поверх WebSocket, и когда посредник режет поток по байту."""
    steps = [hello(), subs("on", ("a/x", 1), step=each(("/filters/0", "a/{$inputs.n}"))), pub("out", "x", "y" * 3000, 2, step=each(("/topic", "a/{$inputs.n}"))), want("back", "a/+")]
    for tls, cut in ((False, 0), (True, 0), (False, 1), (False, 7)):
        port, _ = broker(ws=True, tls=tls)
        if cut: port = Chop(port, cut).port
        s = run(mplan(port, steps, "wss" if tls else "ws", {"ws": True, "headers": {"X-Custom-Header": "b"}}, "/mqtt?x=1", **NUM), threads=n); good(s, 40)
    port, _ = broker()
    s = run(mplan(port, [hello()], "ws", {"ws": True, "headers": {}}, "/mqtt"), threads=n); same("не WebSocket", set(reasons(s)["in"]) <= {"no_response", "protocol_error", "closed_early", "timeout"}, True)

if "mqtt_crowd" in sys.argv:
    @check
    def mqtt_crowd():
        """10 000 соединений держатся 3 минуты при keepAlive 30 с; только по имени: прогон на четыре минуты."""
        port, p = broker()
        steps = [hello(keepAliveMs=30000), act("bye", "disconnect", step={"client": {"pause": {"beforeMinMs": 180000, "beforeMaxMs": 180000}}})]
        s = run(mplan(port, steps, rate=500, dur=20, flow_={"maxInFlight": 12000, "drainSeconds": 200}), threads=4); good(s, 20000)
        same("mqtt_open", max(x.get("mqtt_open", 0) for x in s["timeline"]), 10000); same("пинги брокера", pings(p), count(s, "in", "pings"))
        print("пингов", pings(p), "connect", oprow(s, "in").get("latency_ms"), flush=True)
        if not EMQX and "exceeded timeout" in open(p.log).read(): raise AssertionError("брокер выгнал")

class Liar:
    """Брокер, который подтверждает чужим видом пакета: `kind` в ответ на `want`; вход и остальное — честно."""
    def __init__(self, want, kind):
        self.s = socket.create_server(("127.0.0.1", 0), backlog=64); self.port = self.s.getsockname()[1]; self.want, self.kind = want, kind; threading.Thread(target=self.take, daemon=True).start()
    def take(self):
        while True: threading.Thread(target=self.talk, args=(self.s.accept()[0],), daemon=True).start()
    def talk(self, c):
        f = c.makefile("rb")
        while head := f.read(1):
            size = shift = 0
            while True:
                x = f.read(1)[0]; size |= (x & 127) << shift; shift += 7
                if x < 128: break
            body, kind = f.read(size), head[0] >> 4
            if kind == 1: c.sendall(b"\x20\x02\0\0"); continue
            at = 2 + int.from_bytes(body[:2]) if kind == 3 else 0
            if kind in (3, 8): c.sendall(bytes([(self.kind if kind == self.want else {3: 4, 8: 9}[kind]) << 4]) + (b"\x03" + body[at:at + 2] + b"\0" if (self.kind if kind == self.want else {3: 4, 8: 9}[kind]) == 9 else b"\x02" + body[at:at + 2]))

@check
@threads
def mqtt_wrong_ack(n):
    """Подтверждение не того вида — отказ протокола на одном соединении, а не падение и не утёкшее окно."""
    for want, kind in ((8, 4), (8, 7), (8, 11), (3, 9), (3, 11)):
        srv = Liar(want, kind); steps = [hello(), subs("on", ("a", 1)), pub("p", "b", qos=1)]
        s = run(mplan(srv.port, steps), threads=n); same(f"ответ {kind} на {want}", reasons(s)["on" if want == 8 else "p"], {"protocol_error": 10})
    s = run(mplan(Liar(0, 0).port, steps), threads=n); good(s, 30)

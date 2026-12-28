"""7.6: сквозная доставка. Посредник paho держит сообщение 200 мс, теряет номера на 00, дублирует на 25 и 75."""
import heapq, http.server
import paho.mqtt.client as paho
from wires import *
from case_mqtt import broker, hello, pub, each, act, NUM
from case_kafka import Cluster, kplan

class Between:
    """Переносит `new` в `done`. Свой поток с кучей сроков: задержка не копится от очереди."""
    def __init__(self, port, delay=.2, lose=lambda n: n % 100 == 0, twice=lambda n: n % 100 in (25, 75), late=lambda n: 0):
        self.heap, self.lock, self.on, self.seen = [], threading.Condition(), True, 0
        self.c = c = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id=f"between{free()}"); ready_ = threading.Event()
        def took(_c, _u, m):
            n = int(json.loads(m.payload)["id"]); self.seen += 1
            if lose(n): return
            with self.lock:
                for _ in range(2 if twice(n) else 1): heapq.heappush(self.heap, (time.monotonic() + delay + late(n), n, m.payload))
                self.lock.notify()
        c.on_message = took; c.on_subscribe = lambda *_: ready_.set(); c.max_queued_messages_set(0)
        c.connect("127.0.0.1", port); c.loop_start(); c.subscribe("new", 0); assert ready_.wait(5); threading.Thread(target=self.go, daemon=True).start()
    def go(self):
        while self.on:
            with self.lock:
                now = time.monotonic()
                if not self.heap or self.heap[0][0] > now: self.lock.wait(self.heap[0][0] - now if self.heap else .2); continue
                _, _, body = heapq.heappop(self.heap)
            self.c.publish("done", body, 0)
    def close(self): self.on = False; self.c.disconnect(); self.c.loop_stop()

def book(s, name="order"): return next(d for d in s["deliveries"] if d["name"] == name)
def facts(d, *names): return {k: d.get(k, 0) for k in names}
def order(**x): return {"deliveries": {"order": {"key": {"pointer": "/id"}, "target": "target", "topic": "done", "timeoutMs": 2000, **x}}}
def sends(hold=False, key="$inputs.n", topic="new"):
    """Вход и отправка; `hold` — итерация ждёт доставки."""
    fx = [{"do": "deliver", "delivery": "order", "key": key}, *([{"do": "await", "delivery": "order"}] if hold else [])]
    return [hello(), pub("p", topic, {"id": 0}, step={**each(("/payload/id", "$inputs.n")), "effects": fx})]
def dplan(port, steps, more=None, **x): return wplan("mqtt", f"tcp://127.0.0.1:{port}", steps, **{**NUM, **order(), **(more or {}), **x})

@check
@threads
def delivery_ten_thousand(n):
    """10 000 сообщений: потеряно 100, повторов 200, время 200–210 мс."""
    port, _ = broker("max_queued_messages 0"); m = Between(port)
    cond = [{"label": "дошло", "bounds": [], "limits": [{"metric": "delivery:order", "stat": "share", "op": "lt", "value": .05}, {"metric": "delivery:order", "stat": "p95", "op": "lt", "value": 1500}]}]
    s = run(dplan(port, sends(), rate=500, dur=20, stopConditions={"conditions": cond}), threads=n); m.close(); good(s, 20000)
    d = book(s); print("       ", {k: v for k, v in d.items() if k != "latency_hist"})
    same("счёт", facts(d, "sent", "delivered", "lost", "late", "duplicates", "foreign", "evicted"), {"sent": 10000, "delivered": 9900, "lost": 100, "late": 0, "duplicates": 200, "foreign": 0, "evicted": 0})
    if not 200 <= d["latency_ms"]["med"] <= 210: raise AssertionError(f"медиана {d['latency_ms']}")
    rows = [l for r in s["stages"][0]["scopes"] for l in r["limits"]]; same("условие видит все", rows[0]["n"], 10000)
    near("нагрузка не длиннее", s["duration_s"], 20, .5)

@check
@threads
def delivery_late(n):
    """Пришло после срока: остаётся потерянным и добавляется в опоздавшие; чужой ключ назван чужим."""
    port, _ = broker(); m = Between(port, lose=lambda k: False, twice=lambda k: k == 3, late=lambda k: .5 if k < 10 else 0)
    s = {}; t = threading.Timer(1.5, lambda: m.c.publish("done", b'{"id":"nobody"}')); t.start()
    s = run(dplan(port, sends(), order(timeoutMs=400), rate=20, dur=2), threads=n); m.close()
    d = facts(book(s), "sent", "delivered", "lost", "foreign"); same("опоздавшие потеряны", (d["sent"], d["lost"], d["foreign"]), (40, 10, 1)); same("late", book(s)["late"], 10); same("повтор опоздавшего", book(s)["duplicates"], 1)

@check
@threads
def delivery_early(n):
    """Сервис публикует раньше, чем отвечает: сообщение приходит до записи об отправке."""
    port, _ = broker(); c = paho.Client(paho.CallbackAPIVersion.VERSION2); c.connect("127.0.0.1", port); c.loop_start()
    class Web(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def do_POST(self):
            body = self.rfile.read(int(self.headers["content-length"])); c.publish("done", body); time.sleep(.15)
            code = 500 if json.loads(body)["id"] % 10 == 0 else 200; self.send_response(code); self.send_header("content-length", "0"); self.end_headers()
        def log_message(self, *_): pass
    web = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Web); threading.Thread(target=web.serve_forever, daemon=True).start()
    one = op(id="send", path="/send", method="POST", body={"kind": "json", "value": {"id": 0}}, deploymentId="web")
    p = plan([flow([step(id="send", operation="send", replacements=[{"target": "/id", "value": "$inputs.n"}], effects=[{"do": "deliver", "delivery": "order", "key": "$inputs.n"}])], [ph(dur=2, rate=50)], **NUM["flow_"])], ops=[one], endpoints={"target": {"protocol": "mqtt"}}, **order())
    p["targets"] = {"target": f"tcp://127.0.0.1:{port}", "web": f"http://127.0.0.1:{web.server_port}"}
    s = run(p, threads=n); d = book(s); web.shutdown(); c.disconnect(); c.loop_stop()
    same("из буфера", facts(d, "sent", "delivered", "lost", "foreign"), {"sent": 90, "delivered": 90, "lost": 0, "foreign": 10})
    if d["latency_ms"]["med"] >= 100: raise AssertionError(f"время взято не с прихода: {d['latency_ms']}")

@check
@threads
def delivery_await(n):
    """`await`: потеря — провал шага delivery_lost, второй такой же ключ в полёте — duplicate_key."""
    port, _ = broker(); m = Between(port, lose=lambda k: k % 10 == 0, twice=lambda k: False)
    s = run(dplan(port, [*sends(True), pub("after", "other", "x")], order(timeoutMs=700), rate=20, dur=2), threads=n); m.close()
    d = book(s); same("счёт", facts(d, "sent", "delivered", "lost"), {"sent": 40, "delivered": 36, "lost": 4})
    same("дальше пошли дошедшие", oprow(s, "after")["requests"], 36); same("причина", "delivery_lost" in json.dumps(s), True)
    m = Between(port, lose=lambda k: False, twice=lambda k: False)
    s = run(dplan(port, sends(True, key="same"), order(timeoutMs=700), rate=20, dur=1), threads=n); m.close()
    d = book(s); same("повторный ключ", d["duplicate_keys"] + d["sent"], 20); same("назван", "duplicate_key" in json.dumps(s.get("outcomes", s)), True)

@check
@threads
def delivery_silent(n):
    """Получатель не подписался за 10 с: нагрузки нет."""
    port, _ = broker(); dead = socket.create_server(("127.0.0.1", 0)); p = dplan(port, sends(), order(target="ear"), rate=10, dur=1)
    p["targets"]["ear"] = f"tcp://127.0.0.1:{dead.getsockname()[1]}"; p["endpoints"]["ear"] = {"protocol": "mqtt"}
    began = time.time(); s, code, out, err = runs(p, threads=n)[0]; took = time.time() - began; dead.close()
    same("отказ", (code != 0, s.get("requests", 0)), (True, 0)); near("ждали", took, 10.5, 1.5); same("назван", "receiver of delivery order" in json.dumps(s) + out + err, True)

@check
@threads
def delivery_two_machines(n):
    """Две машины: чужие ключи — норма, `foreign` не показан, дошедшие в сумме сходятся с отправленным."""
    port, _ = broker(); m = Between(port, lose=lambda k: False, twice=lambda k: False); half = lambda part: {**dplan(port, sends(), rate=100, dur=3), "executionSegment": part, "executionSegmentSequence": "0,1/2,1"}
    two = [book(x[0]) for x in runs(half("0:1/2"), half("1/2:1"), threads=n)]; m.close()
    same("сумма", (sum(d["sent"] for d in two), sum(d["delivered"] for d in two), sum(d["lost"] for d in two)), (300, 300, 0)); same("foreign нет", [("foreign" in d, d["evicted"]) for d in two], [(False, 0)] * 2)

@check
@threads
def delivery_kafka(n):
    """Kafka: ключ записи и заголовок; читатель стоит на конце темы до первой отправки."""
    k = Cluster(); k.topic("done", 3)
    for key, value in (({"messageKey": True}, {"key": "k", "value": "v"}), ({"header": "id"}, {"value": "v", "headers": [["id", "k"]]})):
        at = "/key" if "messageKey" in key else "/headers/0/1"
        s = run(kplan(k, [("a", "done", value, {**each((at, "n{$inputs.n}")), "effects": [{"do": "deliver", "delivery": "order", "key": "n{$inputs.n}"}]})], rate=100, dur=2, **order(key=key)), threads=n); good(s, 200)
        same("дошло", facts(book(s), "sent", "delivered", "lost", "duplicates", "foreign"), {"sent": 200, "delivered": 200, "lost": 0, "duplicates": 0, "foreign": 0})

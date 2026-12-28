"""7.12: Kafka — запись в темы, пачки, вход, смена лидера, чужой адрес. Настоящая Apache Kafka в KRaft."""
import collections, glob
from wires import *

ENV = {"KAFKA_HEAP_OPTS": "-Xms128m -Xmx384m", "KAFKA_JVM_PERFORMANCE_OPTS": "-XX:+UseSerialGC -XX:TieredStopAtLevel=1"}
def home():
    """Каталог Kafka: `KAFKA_HOME` или распакованный рядом архив."""
    found = os.environ.get("KAFKA_HOME") or next(iter(sorted(glob.glob("/opt/k/kafka_*[0-9]/bin")[::-1])), "").removesuffix("/bin")
    if not found: raise AssertionError("нет Kafka: распакуй архив в /opt/k")
    return found
def tool(name, *args, input=None, wait=90):
    r = subprocess.run([f"{home()}/bin/{name}", *args], input=input, capture_output=True, text=True, timeout=wait, env={**os.environ, "KAFKA_HEAP_OPTS": "-Xmx256m"})
    if r.returncode: raise AssertionError(f"{name}: {(r.stderr or r.stdout)[-500:]}")
    return r.stdout
RED = os.environ.get("REDPANDA")
class Panda:
    """То же на Redpanda из каталога `REDPANDA`; инструменты и клиент-образец — от Apache Kafka."""
    def __init__(k, n=1, sasl=False, tls=False, advertised=None):
        k.ports, inner, k.admin, k.rpc = ([free() for _ in range(n)] for _ in range(4)); k.scheme = "tls" if tls else "tcp"
        k.brokers = [f"{k.scheme}://127.0.0.1:{p}" for p in k.ports]; k.nodes = []; k.dirs = []; k.boot = f"127.0.0.1:{inner[0]}"; k.inner = ",".join(f"127.0.0.1:{p}" for p in inner)
        at = lambda p, **x: {"address": "127.0.0.1", "port": p, **x}
        for i in range(n):
            d = f"{tmp}/panda{k.ports[i]}"; os.makedirs(f"{d}/data"); k.dirs.append(d); host, port = (advertised or [f"127.0.0.1:{p}" for p in k.ports])[i].split(":")
            node = {"data_directory": f"{d}/data", "developer_mode": True, "empty_seed_starts_cluster": False, "seed_servers": [{"host": at(p)} for p in k.rpc], "rpc_server": at(k.rpc[i]), "advertised_rpc_api": at(k.rpc[i]), "admin": [at(k.admin[i])],
                    "kafka_api": [at(k.ports[i], name="out", **({"authentication_method": "sasl"} if sasl else {})), at(inner[i], name="in")], "advertised_kafka_api": [{"name": "out", "address": host, "port": int(port)}, at(inner[i], name="in")]}
            if tls: node["kafka_api_tls"] = [{"name": "out", "enabled": True, "cert_file": f"{tmp}/server.pem", "key_file": f"{tmp}/server.key", "require_client_auth": False}]
            json.dump({"redpanda": node}, open(f"{d}/redpanda.yaml", "w"))  # JSON — тоже YAML
            json.dump({"auto_create_topics_enabled": True, "group_initial_rebalance_delay": 0, "kafka_enable_authorization": False, "sasl_mechanisms": ["SCRAM", "PLAIN"], "enable_metrics_reporter": False, "raft_heartbeat_interval_ms": 100, "raft_election_timeout_ms": 700}, open(f"{d}/.bootstrap.yaml", "w"))
        for i in range(n): k.start(i, wait=0)
        for i, p in enumerate((*k.ports, *inner)): ready(p, k.nodes[i % n], 90)
        end = time.time() + 60
        while k.ask("/v1/cluster/health_overview").get("is_healthy") is not True:
            if time.time() > end: raise AssertionError("Redpanda не собралась")
            time.sleep(.2)
        for m in ("SCRAM-SHA-256", "SCRAM-SHA-512") if sasl else (): k.ask("/v1/security/users", {"username": k.user(m), "password": "p=ss", "algorithm": m})
    def ask(k, path, body=None):
        from urllib.request import Request, urlopen
        try: return json.loads(urlopen(Request(f"http://127.0.0.1:{k.admin[0]}{path}", json.dumps(body).encode() if body else None, {"Content-Type": "application/json"}), timeout=10).read() or b"{}")
        except OSError:
            if body: raise
            return {}
    def user(k, mechanism): return "app512" if mechanism.lower().endswith("512") else "app"  # у имени здесь один вид пароля
    def start(k, i, wait=60):
        p = subprocess.Popen([f"{RED}/bin/redpanda", "--redpanda-cfg", f"{k.dirs[i]}/redpanda.yaml", "--smp", "1", "--memory", "1500M", "--reserve-memory", "0M", "--overprovisioned", "--unsafe-bypass-fsync", "1", "--default-log-level", "warn"], stdout=open(f"{k.dirs[i]}/out.log", "ab"), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True, cwd=k.dirs[i])
        p.log = f"{k.dirs[i]}/out.log"; servers.append(p); k.nodes.append(p)
        if wait: ready(k.ports[i], p, wait)
class Kafka:
    """`n` узлов. Клиенты ходят на PLAINTEXT (или SASL), узлы между собой — на INTERNAL."""
    def __init__(k, n=1, sasl=False, tls=False, advertised=None):
        k.ports = [free() for _ in range(n)]; inner = [free() for _ in range(n)]; ctl = [free() for _ in range(n)]
        k.scheme = "tls" if tls else "tcp"; k.brokers = [f"{k.scheme}://127.0.0.1:{p}" for p in k.ports]; k.nodes = []; k.dirs = []
        k.boot = f"127.0.0.1:{inner[0]}"; k.inner = ",".join(f"127.0.0.1:{p}" for p in inner)
        kind = "SASL_SSL" if sasl and tls else "SASL_PLAINTEXT" if sasl else "SSL" if tls else "PLAINTEXT"
        uuid = tool("kafka-storage.sh", "random-uuid").strip()
        for i in range(n):
            d = f"{tmp}/kafka{k.ports[i]}"; os.makedirs(d); k.dirs.append(d)
            mine = (advertised or [f"127.0.0.1:{p}" for p in k.ports])[i]
            conf = {"process.roles": "broker,controller", "node.id": i + 1, "controller.quorum.voters": ",".join(f"{j + 1}@127.0.0.1:{c}" for j, c in enumerate(ctl)),
                    "listeners": f"OUT://127.0.0.1:{k.ports[i]},IN://127.0.0.1:{inner[i]},CTL://127.0.0.1:{ctl[i]}", "advertised.listeners": f"OUT://{mine},IN://127.0.0.1:{inner[i]}",
                    "listener.security.protocol.map": f"OUT:{kind},IN:PLAINTEXT,CTL:PLAINTEXT", "controller.listener.names": "CTL", "inter.broker.listener.name": "IN", "log.dirs": f"{d}/data",
                    "offsets.topic.replication.factor": 1, "transaction.state.log.replication.factor": 1, "transaction.state.log.min.isr": 1, "group.initial.rebalance.delay.ms": 0, "auto.create.topics.enable": "true",
                    "replica.lag.time.max.ms": 3000, "broker.session.timeout.ms": 3000, "broker.heartbeat.interval.ms": 500, "controller.quorum.fetch.timeout.ms": 1000, "controller.quorum.election.timeout.ms": 500, "log.segment.bytes": 16777216}
            if sasl: conf |= {"sasl.enabled.mechanisms": "PLAIN,SCRAM-SHA-256,SCRAM-SHA-512", "listener.name.out.plain.sasl.jaas.config": 'org.apache.kafka.common.security.plain.PlainLoginModule required user_app="p=ss";',
                              **{f"listener.name.out.scram-sha-{x}.sasl.jaas.config": "org.apache.kafka.common.security.scram.ScramLoginModule required;" for x in (256, 512)}}
            if tls:
                open(f"{d}/pair.pem", "w").write(open(f"{tmp}/server.key").read() + open(f"{tmp}/server.pem").read())
                conf |= {"listener.name.out.ssl.keystore.type": "PEM", "listener.name.out.ssl.keystore.location": f"{d}/pair.pem"}
            open(f"{d}/server.properties", "w").write("".join(f"{a}={b}\n" for a, b in conf.items()))
            users = [x for m in (256, 512) for x in ("--add-scram", f"SCRAM-SHA-{m}=[name=app,password=p=ss]")] if sasl else []
            tool("kafka-storage.sh", "format", "-t", uuid, "-c", f"{d}/server.properties", *users)
        for i in range(n): k.start(i, wait=0)
        for p in (*k.ports, *inner): ready(p, None, 90)
    def user(k, mechanism): return "app"
    def start(k, i, wait=60):
        p = subprocess.Popen([f"{home()}/bin/kafka-server-start.sh", f"{k.dirs[i]}/server.properties"], stdout=open(f"{k.dirs[i]}/out.log", "ab"), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True, env={**os.environ, **ENV, "LOG_DIR": k.dirs[i]})
        servers.append(p); k.nodes.append(p)
        if wait: ready(k.ports[i], p, wait)
class Cluster(Panda if RED else Kafka):
    def topic(k, name, parts=1, copies=1, **conf): tool("kafka-topics.sh", "--bootstrap-server", k.boot, "--create", "--topic", name, "--partitions", str(parts), "--replication-factor", str(copies), *(x for a, b in conf.items() for x in ("--config", f"{a.replace('_', '.')}={b}")))
    def read(k, name, n):
        """Записи темы официальным чтецом: (раздел, смещение, ключ, значение, заголовки)."""
        out = tool("kafka-console-consumer.sh", "--bootstrap-server", k.inner, "--topic", name, "--from-beginning", "--timeout-ms", "6000",
                   *(x for p in ("print.key", "print.partition", "print.offset", "print.headers") for x in ("--property", f"{p}=true")))
        rows = []
        for l in out.splitlines():
            part, off, heads, key, value = l.split("\t", 4); rows.append((int(part.split(":")[1]), int(off.split(":")[1]), key, value, heads))
        if n is not None: same(f"записей в {name}", len(rows), n)
        return rows
def kplan(k, steps, brokers=None, **x):
    """`steps` — (имя, тема, значения, поля шага)."""
    ep = {"acks": "all", "lingerMs": 5, "batchBytes": 16384, "connectMs": 10000, **x.pop("endpoint", {})}; brokers = brokers or k.brokers
    x.setdefault("flow_", {})["inputs"] = {"n": {"kind": "iteration"}}
    return wplan("kafka", brokers[0], [(s[0], {"action": "produce", "topic": s[1], "readMs": x.get("wait", 30000)}, s[2], s[3] if len(s) > 3 else {}) for s in steps], endpoint={**ep, "brokers": brokers}, **{a: b for a, b in x.items() if a != "wait"})
def refused(p, n, *words, unlike=(), **x):
    """Отказ до нагрузки: причина названа, секретов в выводе нет."""
    got = runs(p, threads=n, **x)[0]; text = json.dumps(got[0]) + got[2] + got[3]
    for w in words:
        if w not in text: raise AssertionError(f"нет «{w}»: {text[:500]}")
    if got[1] == 0 or (got[0] or {}).get("requests") or any(w in text for w in unlike): raise AssertionError(f"нагрузка пошла или секрет в выводе: {text[:300]}")
def codes(s, id="a"): return wire(s, id).get("codes", {})

@check
@threads
def kafka_count(n):
    """100 000 записей: в теме ровно они, без потерь и повторов; пачек много меньше записей."""
    k = Cluster(); k.topic("orders", 6)
    p = kplan(k, [("a", "orders", {"key": "k{$inputs.n}", "value": {"n": "{$inputs.n}"}}, {"replacements": [{"target": "/key", "value": "k{$inputs.n}"}, {"target": "/value/n", "value": "$inputs.n"}]})], rate=10000, dur=10)
    s = run(p, threads=n); sent = s["planned"] - s["unsent_dispatch"] - s["unsent_slot"]; good(s, sent)
    rows = k.read("orders", sent); same("повторов нет", len({r[3] for r in rows}), sent)
    w = wire(s); same("счёт", (w["sent"], w["received"]), (sent, sent))
    if w["counts"]["batches"] > sent / 2: raise AssertionError(f"пачек {w['counts']['batches']} на {sent} записей")
    if "linger" not in w["commands"]: raise AssertionError("нет времени в пачке")

@check
def kafka_keys():
    """1000 ключей ложатся в те же разделы, что у официального клиента."""
    k = Cluster(); k.topic("ours", 7); k.topic("java", 7)
    s = run(kplan(k, [("a", "ours", {"key": "", "value": "v"}, {"replacements": [{"target": "/key", "value": "ключ-{$inputs.n}"}]})], rate=500, dur=2), threads=2); good(s, 1000)
    keys = [r[2] for r in k.read("ours", 1000)]
    tool("kafka-console-producer.sh", "--bootstrap-server", k.boot, "--topic", "java", "--property", "parse.key=true", input="".join(f"{x}\tv\n" for x in keys))
    def spread(t): return {r[2]: r[0] for r in k.read(t, 1000)}
    same("разделы", spread("ours"), spread("java"))
    if len(set(spread("ours").values())) != 7: raise AssertionError("ключи не разошлись")

@check
@threads
def kafka_record(n):
    """Tombstone, повторный заголовок, байты, явный раздел; ответ — тема, раздел, смещение."""
    k = Cluster(); k.topic("t", 3); outs = {"outputs": {"where": "$response.body#/partition", "off": "$response.body#/offset"}}
    s = run(kplan(k, [("a", "t", {"key": "gone", "value": None}), ("b", "t", {"key": {"hex": "31"}, "value": {"base64": "0L/RgNC40LLQtdGC"}, "headers": [["h", "1"], ["h", "два"]], "partition": 2}, outs),
                      ("c", "t", {"key": "x", "value": "{$steps.b.outputs.where}", "partition": 0}, {"replacements": [{"target": "/value", "value": "p={$steps.b.outputs.where}"}]})], rate=10), threads=n)
    good(s, 30); rows = k.read("t", 30)
    same("пустых", sum(r[2] == "gone" and r[3] == "null" for r in rows), 10)
    same("с заголовками", [(r[0], r[2], r[3], r[4]) for r in rows if r[2] == "1"], [(2, "1", "привет", "h:1,h:два")] * 10)
    same("ответ", {r[3] for r in rows if r[2] == "x"}, {"p=2"})

@check
@threads
def kafka_auth(n):
    """PLAIN поверх TLS и оба SCRAM; неверный пароль — отказ до нагрузки без пароля в выводе."""
    k = Cluster(sasl=True, tls=True); k.topic("t")
    for mechanism in ("plain", "scram-sha-256", "scram-sha-512"):
        def p(): return kplan(k, [("a", "t", {"value": mechanism})], endpoint={"mechanism": mechanism, "username": k.user(mechanism), "password": {"secret": "PW"}})
        s = clean(p(), "p=ss", secrets={"PW": "p=ss"}, threads=n); good(s, 10)
        json.dump({"PW": "wr0ng-pass"}, open(f"{tmp}/keys.json", "w")); refused(locked(p(), ["PW"]), n, "auth_failed", unlike=["wr0ng-pass"], args=("--secrets", f"{tmp}/keys.json"))
    k.read("t", 30)

@check
@threads
def kafka_leader(n):
    """Лидер упал посреди прогона: пачки уходят новому, провалов не больше 5 с нагрузки, подтверждённое не потеряно."""
    k = Cluster(3); k.topic("t", 6, 3, min_insync_replicas=2)
    # Redpanda по SIGTERM сама отдаёт лидерство до остановки, и повторять нечего: ей — обрыв.
    go = threading.Timer(6, lambda: os.killpg(k.nodes[2].pid, signal.SIGKILL) if RED else down(k.nodes[2])); go.start()
    s = run(kplan(k, [("a", "t", {"value": ""}, {"replacements": [{"target": "/value", "value": "$inputs.n"}]})], rate=200, dur=20, wait=20000), threads=n); go.join()
    sent = s["planned"] - s["unsent_dispatch"] - s["unsent_slot"]; failed = sum(reasons(s).get("a", {}).values())
    if failed > 1000: raise AssertionError(f"провалов {failed}: {reasons(s)}")
    if not wire(s)["counts"].get("retried"): raise AssertionError("повторов нет, а лидер падал")
    kept = len({r[3] for r in k.read("t", None)})
    if kept < sent - failed: raise AssertionError(f"подтверждено {sent - failed}, в теме {kept}")

@check
@threads
def kafka_foreign(n):
    """Кластер называет адрес не из списка: отказ до нагрузки, к чужому адресу ни одного соединения."""
    trap = socket.socket(); trap.bind(("127.0.0.1", free())); trap.listen(); trap.settimeout(.2); port = trap.getsockname()[1]
    k = Cluster(advertised=[f"127.0.0.1:{port}"]); k.topic("t")
    refused(kplan(k, [("a", "t", {"value": "v"})]), n, "address_not_allowed", str(port))
    try: trap.accept(); raise AssertionError("соединение к чужому адресу")
    except TimeoutError: pass

@check
@threads
def kafka_refused(n):
    """Нет темы и нет брокера — отказ до нагрузки; слишком большая запись роняет только свой шаг."""
    k = Cluster(); k.topic("small", max_message_bytes=2000)
    refused(kplan(k, [("a", "opechatka", {"value": "v"})]), n, "UNKNOWN_TOPIC_OR_PARTITION")
    if "opechatka" in tool("kafka-topics.sh", "--bootstrap-server", k.boot, "--list"): raise AssertionError("тема создана опечаткой")
    s = run(kplan(k, [("a", "small", {"value": "x" * 5000}), ("b", "small", {"value": "y"}), ("c", "small", {"value": "y", "partition": 9})], flow_={}, endpoint={"lingerMs": 50}), threads=n)
    same("причины", reasons(s).get("a"), {"message_too_large": 10}); same("код", codes(s), {"MESSAGE_TOO_LARGE": 10})
    s = run(kplan(k, [("c", "small", {"value": "y", "partition": 9})], flow_={}, endpoint={"lingerMs": 50}), threads=n)
    w = wire(s, "c"); same("нет раздела", (reasons(s).get("c"), codes(s, "c"), w["sent"], w["received"], w.get("counts", {}).get("batches", 0)), ({"value_rejected": 10}, {"UNKNOWN_TOPIC_OR_PARTITION": 10}, 0, 0, 0))
    long = oprow(s, "c")["latency_ms"]["med"]
    if long > 5000: raise AssertionError(f"неотправленная запись длилась {long} мс")
    refused(kplan(k, [("a", "small", {"value": "v"})], brokers=[f"tcp://127.0.0.1:{free()}"], endpoint={"connectMs": 1000}), n, "connect_refused 127.0.0.1")

@check
def kafka_acks():
    """acks 0: шаги без времени; acks 1: время есть."""
    k = Cluster(); k.topic("t")
    for acks in ("0", "1"):
        s = run(kplan(k, [("a", "t", {"value": "v"})], endpoint={"acks": acks}, rate=100), threads=2); good(s, 100)
        same("ответов", wire(s)["received"], 0 if acks == "0" else 100)
    time.sleep(1); k.read("t", 200)

# --- 7.13: чтение
def expects(k, topic, input, **x): return topic, {"action": "expect", "topic": topic, "readMs": x.pop("wait", 5000)}, input, x
def rplan(k, steps, **x):
    """Шаги записи — как у `kplan`, шаги ожидания — из `expects`."""
    p = kplan(k, [(s[0], "", {}) if isinstance(s[1], tuple) else s for s in steps], **x)
    for s in steps:
        if isinstance(s[1], tuple):
            _, w, v, more = s[1]
            for op in p["operations"]:
                if op["id"] == s[0]: op["body"]["value"] = v
            for one in p["workflows"][0]["program"]["steps"]:
                if one["stepId"] == s[0]: one["wire"].update(w); one.update(more)
    return p
class Carrier:
    """Посредник `orders` → `done`: каждая сотая запись теряется, остальные уходят с тем же ключом. Настоящий клиент."""
    def __init__(m, k, lose=100, **conf):
        from confluent_kafka import Consumer, Producer
        m.stop = False; m.seen = m.lost = 0; m.ready = threading.Event()
        c = Consumer({"bootstrap.servers": k.inner, "group.id": "carrier", "log_level": 0, "auto.offset.reset": "earliest", "fetch.wait.max.ms": 10}); c.subscribe(["orders"], on_assign=lambda *_: m.ready.set())
        p = Producer({"bootstrap.servers": k.inner, "linger.ms": 1, "log_level": 0, **conf})
        def go():
            while not m.stop:
                x = c.poll(.05); p.poll(0)
                if x is None or x.error(): continue
                m.seen += 1
                if lose and m.seen % lose == 0: m.lost += 1; continue
                p.produce("done", x.value(), x.key(), headers=[("source", b"old"), ("source", b"load")])
            p.flush(5); c.close()
        m.t = threading.Thread(target=go, daemon=True); m.t.start()
        if not m.ready.wait(30): raise AssertionError("посредник не подключился")
    def end(m): m.stop = True; m.t.join(10)
SEND = ("a", "orders", {"key": "", "value": {"id": 0, "status": "paid"}}, {"replacements": [{"target": "/key", "value": "k{$inputs.n}"}, {"target": "/value/id", "value": "$inputs.n"}]})
MINE = [{"target": "/key", "value": "k{$inputs.n}"}]
def groups(k): return tool("kafka-consumer-groups.sh", "--bootstrap-server", k.boot, "--list").split()

@check
@threads
def kafka_lossy(n):
    """Посредник теряет каждую сотую: ровно столько шагов ожидания кончились сроком, своей группы у генератора нет."""
    k = Cluster(); k.topic("orders", 3); k.topic("done", 5); m = Carrier(k)
    s = run(rplan(k, [SEND, ("b", expects(k, "done", {"key": "", "header": {"source": "load"}, "when": {"pointer": "/status", "equals": "paid"}}, replacements=MINE))], rate=200, dur=5, flow_={"drainSeconds": 15}), threads=n); m.end()
    same("потери", reasons(s).get("b"), {"timeout": m.lost}); same("дошло", m.seen, 1000); w = wire(s, "b")
    same("прочитано", (w["received"], w["counts"]["consumed"]), (1000 - m.lost, 1000 - m.lost)); same("группы", groups(k), ["carrier"])
    med = next(o for o in s["operations"] if o["operation"] == "b")["latency_ms"]["med"]
    if not .1 < med < 100: raise AssertionError(f"доставка {med} мс")

@check
@threads
def kafka_seen(n):
    """Запись раньше ожидания берётся из прочитанного; tombstone, повторный заголовок, байты и ответ шага."""
    k = Cluster(); k.topic("t", 3); wait = {"client": {"pause": {"beforeMinMs": 300, "beforeMaxMs": 300}}}
    outs = {"outputs": {"all": "$response.body"}}
    steps = [("a", "t", {"key": "", "value": None, "headers": [["h", "1"], ["h", "два"]], "partition": 2}, {"replacements": MINE}), ("b", expects(k, "t", {"key": ""}, replacements=MINE, **wait, **outs)),
             ("c", "t", {"key": "x", "value": "", "partition": 0}, {"replacements": [{"target": "/value", "value": "$steps.b.outputs.all"}]}),
             ("d", expects(k, "t", {"when": [{"pointer": "/headers/h", "equals": "два"}, {"pointer": "/value", "equals": None}], "header": None, "key": "x"})), ("e", expects(k, "t", {"key": "nobody"}, wait=200))]
    s = run(rplan(k, steps, rate=5, dur=2), threads=n); same("причины", reasons(s), {"e": {"timeout": 10}})
    got = [json.loads(r[3]) for r in k.read("t", 20) if r[2] == "x"]; same("ответы", sorted(x["offset"] for x in got), list(range(10)))
    for x in got: same("ответ", (x["topic"], x["partition"], x["value"], x["headers"], x["key"][0], abs(x["timestamp"] / 1000 - time.time()) < 60), ("t", 2, None, {"h": "два"}, "k", True))
    early = next(o for o in s["operations"] if o["operation"] == "b")["latency_ms"]["med"]
    if early > 1: raise AssertionError(f"запись уже была прочитана, а шаг длился {early} мс")

@check
@threads
def kafka_flood(n):
    """Чужой поток 50 000 записей в секунду: свои все найдены, процессор читателя записан."""
    k = Cluster(); k.topic("orders", 1); k.topic("done", 6); m = Carrier(k, lose=0)
    noise = subprocess.Popen([f"{home()}/bin/kafka-producer-perf-test.sh", "--topic", "done", "--num-records", "750000", "--record-size", "100", "--throughput", "50000", "--producer-props", f"bootstrap.servers={k.boot}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env={**os.environ, "KAFKA_HEAP_OPTS": "-Xmx256m"}); servers.append(noise)
    time.sleep(3); s = run(rplan(k, [SEND, ("b", expects(k, "done", {"key": ""}, replacements=MINE))], rate=100, dur=8, flow_={"drainSeconds": 10}), threads=n); m.end(); down(noise)
    good(s, 1600); w = wire(s, "b"); print(f"  прочитано {w['counts']['consumed']}, вытеснено {w['counts'].get('evicted', 0)}, генератор {s.get('generator')}", flush=True)
    if w["counts"]["consumed"] < 300000: raise AssertionError(f"прочитано {w['counts']['consumed']}")
    if w["counts"].get("lagged"): raise AssertionError("читатель отстал")

@check
def kafka_codecs():
    """gzip читается, snappy, lz4 и zstd — отказ с именем кодека, а не «потеря»."""
    for codec in ("gzip", "snappy", "lz4", "zstd"):
        k = Cluster(); k.topic("orders", 1); k.topic("done", 1); m = Carrier(k, lose=0, **{"compression.type": codec})
        # Короткую запись клиент шлёт без сжатия: оно её только удлинит.
        long = ("a", "orders", {**SEND[2], "value": {"id": 0, "pad": "x" * 500}}, SEND[3])
        s = run(rplan(k, [long, ("b", expects(k, "done", {"key": ""}, replacements=MINE))]), threads=2); m.end()
        if codec == "gzip": good(s, 20)
        else: same(codec, (reasons(s).get("b"), codes(s, "b")), ({"protocol_error": 10}, {f"unsupported_codec_{codec}": 10}))

@check
@threads
def kafka_reader_moves(n):
    """Лидер упал: чтение продолжается с того же места, ни одна запись не потеряна."""
    k = Cluster(3); k.topic("orders", 3, 3, min_insync_replicas=2); k.topic("done", 3, 3, min_insync_replicas=2)
    go = threading.Timer(6, lambda: down(k.nodes[2])); go.start()
    s = run(rplan(k, [("a", "done", *SEND[2:]), ("b", expects(k, "done", {"key": ""}, replacements=MINE, wait=20000))], rate=100, dur=15, wait=20000, flow_={"drainSeconds": 25}), threads=n); go.join()
    bad = reasons(s); sent = 1500 - sum(bad.get("a", {}).values())
    if sent < 1000 or bad.get("b"): raise AssertionError(f"{bad}")

class Lost:
    """Посредник перед брокером: один ответ Fetch отвечает OFFSET_OUT_OF_RANGE, как после удаления старых записей."""
    def __init__(self, port):
        self.s = socket.create_server(("127.0.0.1", port), backlog=64); self.to = None; self.at = time.time() + 1e9; self.done = 0; threading.Thread(target=self.take, daemon=True).start()
    def take(self):
        while True:
            a = self.s.accept()[0]; b = socket.create_connection(("127.0.0.1", self.to)); asked = set()
            for x in (a, b): x.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=self.pipe, args=(a, b, asked, True), daemon=True).start(); threading.Thread(target=self.pipe, args=(b, a, asked, False), daemon=True).start()
    def pipe(self, a, b, asked, up):
        f = a.makefile("rb")
        try:
            while head := f.read(4):
                x = bytearray(f.read(int.from_bytes(head)))
                if up and x[:2] == b"\0\1": asked.add(bytes(x[4:8]))
                if not up and bytes(x[:4]) in asked and not self.done and time.time() > self.at:
                    n = int.from_bytes(x[12:14]); self.done += 1; x[22 + n:24 + n] = b"\0\1"  # corr, throttle, тем, имя, разделов, раздел, код
                b.sendall(head + x)
        except OSError: pass

@check
@threads
def kafka_out_of_range(n):
    """Место чтения стёрто на брокере: чтение идёт с конца, но пропуск посчитан и назван."""
    door = free(); gate = Lost(door); k = Cluster(advertised=[f"127.0.0.1:{door}"]); gate.to = k.ports[0]; k.topic("t"); gate.at = time.time() + 6
    p = rplan(k, [("a", "t", {"key": "", "value": 1}, {"replacements": MINE}), ("b", expects(k, "t", {"key": ""}, replacements=MINE, wait=2000))], brokers=[f"tcp://127.0.0.1:{door}"], rate=20, dur=12)
    s, code, out, err = runs(p, threads=n)[0]; same("подменён", gate.done, 1)
    same("посчитан", wire(s, "b").get("counts", {}).get("offset_resets"), 1)
    if "OFFSET_OUT_OF_RANGE" not in out + err + json.dumps(s): raise AssertionError("нет предупреждения")

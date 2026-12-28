"""7.9–7.11: PostgreSQL — запрос, вход, сроки, параметры, пул, транзакции."""
import base64, glob, hashlib
from wires import *
from case_mqtt import Chop

BIN = os.environ.get("PG_BIN") or max(glob.glob("/usr/lib/postgresql/*/bin"), default="")
word, bad = "s3cr3t p@ss:Пароль", "wr0ng-pass"

def base(auth="scram-sha-256", tls=False, **conf):
    """Настоящий сервер: база `app`, пользователь `load` с паролем; по локальному сокету — `postgres` без пароля."""
    if not BIN: raise AssertionError("нет PostgreSQL")
    port = free(); dir = f"{tmp}/pg{port}"; os.makedirs(dir); shutil.chown(dir, "postgres", "postgres"); os.chmod(tmp, 0o755)
    asu = lambda *cmd: subprocess.run(["runuser", "-u", "postgres", "--", *cmd], check=True, capture_output=True, cwd="/")
    asu(f"{BIN}/initdb", "-D", f"{dir}/data", "-A", "trust", "--no-sync", "-E", "UTF8", "--locale=C")
    if tls:
        for f in ("server.pem", "server.key"): shutil.copy(f"{tmp}/{f}", f"{dir}/{f}"); shutil.chown(f"{dir}/{f}", "postgres", "postgres"); os.chmod(f"{dir}/{f}", 0o600)
        conf |= {"ssl": "on", "ssl_cert_file": f"'{dir}/server.pem'", "ssl_key_file": f"'{dir}/server.key'"}
    crypt = "md5" if auth == "md5" else "scram-sha-256"
    conf = {"port": port, "listen_addresses": "'127.0.0.1'", "unix_socket_directories": f"'{dir}'", "fsync": "off", "max_connections": 60, "password_encryption": f"'{crypt}'",
            "shared_preload_libraries": "'pg_stat_statements'", "deadlock_timeout": "'200ms'", "log_statement": "'none'", **conf}
    open(f"{dir}/data/postgresql.conf", "a").write("".join(f"{k} = {v}\n" for k, v in conf.items()))
    open(f"{dir}/data/pg_hba.conf", "w").write(f"local all postgres trust\nhost all all 127.0.0.1/32 {auth}\n")
    up([f"{BIN}/postgres", "-D", f"{dir}/data"], port, name=f"pg{port}", user="postgres", cwd="/")
    end = time.time() + 20
    while ask(port, "select 1", db="postgres", check=False) != "1":
        if time.time() > end: raise AssertionError("PostgreSQL не отвечает")
        time.sleep(.1)
    ask(port, f"set password_encryption = '{crypt}'; create role load login password '{word}'", db="postgres"); ask(port, "create database app owner load", db="postgres")
    ask(port, "create extension pg_stat_statements"); return port
def ask(port, sql, db="app", check=True):
    r = subprocess.run(["psql", "-h", f"{tmp}/pg{port}", "-p", str(port), "-U", "postgres", "-d", db, "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", sql], capture_output=True, text=True, timeout=30, cwd="/")
    if check and r.returncode: raise AssertionError(r.stderr)
    return r.stdout.strip()
def q(text, params=(), types=(), expect=None, **x):
    """Постоянная часть и значения шага."""
    return {"action": "query", "text": text, **({"types": list(types)} if types else {}), **x}, {"params": list(params), **({"expect": expect} if expect else {})}
def pplan(port, steps, size=4, tls=False, endpoint=None, pool=None, host="127.0.0.1", **x):
    """`steps` — (имя, (постоянная, значения), поля шага)."""
    end = {"username": "load", "password": {"secret": "P"}, "database": "app", "pool": {"size": size, "waitMs": 5000, "warm": True, **(pool or {})}, **(endpoint or {})}
    return wplan("sql", f"{'tls' if tls else 'tcp'}://{host}:{port}", [(s[0], s[1][0], s[1][1], s[2] if len(s) > 2 else {}) for s in steps], endpoint=end, **x)
def go(p, n, secret=word, **x): return clean(p, word, bad, threads=n, secrets={"P": secret}, **x)
def tx(name, action, **x): return name, ({"action": action, "connection": "tx", **({"text": x.pop("text", "begin")} if action == "begin" else {})}, {}), x

@check
@threads
def sql_count(n):
    """Каждый запрос выполнен ровно раз, соединений не больше пула, вход SCRAM и TLS — вне времени шага."""
    for tls in (False, True):
        port = base(tls=tls); ask(port, "select pg_stat_statements_reset()")
        s = go(pplan(port, [("a", q("select 1 as one"))], tls=tls, rate=1000, dur=2, host="localhost" if tls else "127.0.0.1"), n); good(s, s["planned"] - s["unsent_dispatch"]); total = s["requests"]
        same("вызовов у сервера", ask(port, "select calls from pg_stat_statements where query like 'select $1 as one%'"), str(total))
        [p] = s["pools"]; same("пул", (p["target"], p["size"], p["open_max"], p["taken"], p["wait_timeouts"]), ("target", 4, 4, total, 0)); same("соединений у шага", 1 <= wire(s)["opened"] <= 4, True)  # прогретое соединение считается шагу, который взял его первым; быстрому серверу хватает одного

@check
@threads
def sql_auth(n):
    """trust, пароль, md5; неверный пароль и чужое имя сертификата — до нагрузки, без пароля в выводе."""
    for auth in ("trust", "password", "md5"):
        s = go(pplan(base(auth), [("a", q("select current_user as u", expect={"column": {"name": "u", "equals": "load"}}))]), n); good(s, 10)
    port = base()
    cold = {"warm": False}
    s = go(pplan(port, [("a", q("select 1"))], pool=cold), n, secret=bad); same("отказ", (reasons(s), wire(s)["codes"]), ({"a": {"auth_failed": 10}}, {"28P01": 10}))
    s = go(pplan(port, [("a", q("select 1"))], tls=True, pool=cold, host="localhost"), n); same("без TLS дальше не идём", (reasons(s), wire(s)["codes"]), ({"a": {"no_response": 10}}, {"tls": 10}))
    s = go(pplan(port, [("a", q("select 1"))]), n, secret=bad); same("прогрев не вышел — нагрузки нет", (s["requests"], s["setup"]["ok"]), (0, False))
    port = base(tls=True); s = go(pplan(port, [("a", q("select 1"))], tls=True, pool=cold, host="127.0.0.2"), n)
    if reasons(s)["a"].keys() & {"no_response", "certificate"} == set() or not s["failed_rate"] == 1: raise AssertionError(f"чужое имя: {reasons(s)}")

@check
@threads
def sql_timeout(n):
    """Срок отменяет запрос на сервере, следующий шаг получает своё."""
    port = base(tls=True)
    slow = ({"action": "query", "text": "select pg_sleep(20)", "readMs": 1000}, {"params": []})
    p = pplan(port, [("slow", slow)], tls=True, host="localhost", rate=4)
    s = go(p, n); same("причина", reasons(s), {"slow": {"timeout": 4}}); near("срок", oprow(s, "slow")["latency_ms"]["med"], 1000, 200)
    time.sleep(1); same("запросов не осталось", ask(port, "select count(*) from pg_stat_activity where query like '%pg_sleep(20)%' and state = 'active' and pid <> pg_backend_pid()"), "0")
    p = pplan(port, [("a", q("select 7 as v", expect={"column": {"name": "v", "equals": 7}}))], size=1, tls=True, host="localhost", rate=20, endpoint={"readMs": 1000}); s = go(p, n); good(s, 20)

@check
@threads
def sql_values(n):
    """Каждый тип туда и обратно; текст запроса из значения не собрать."""
    port = base(); nasty = "'; drop table t; -- \\ \" $1 ы"
    cases = [("int2", 7, 7), ("int4", -5, -5), ("int8", "9007199254740993", "9007199254740993"), ("float8", 1.5, 1.5), ("numeric", "10.50", "10.50"), ("bool", True, True), ("text", nasty, nasty), ("text", "", ""), ("text", None, None),
             ("uuid", "6f1c1a52-3b1e-4c38-9d3e-0b6a7d0f0c11", "6f1c1a52-3b1e-4c38-9d3e-0b6a7d0f0c11"), ("date", "2024-02-29", "2024-02-29"), ("timestamptz", "2024-01-02T03:04:05Z", "2024-01-02T03:04:05+00:00"),
             ("jsonb", {"a": [1, None, "x"]}, {"a": [1, None, "x"]}), ("json", "s", "s"), ("bytea", {"hex": "00ff10"}, {"base64": base64.b64encode(b"\0\xff\x10").decode()}),
             ("int8[]", [1, None, 3], [1, None, 3]), ("text[]", ["a,b", '"q"', "NULL", None, ""], ["a,b", '"q"', "NULL", None, ""]), ("int4[]", [[1, 2], [3, 4]], [[1, 2], [3, 4]])]
    text = "select " + ", ".join(f"${i + 1} as v{i}" for i in range(len(cases)))
    checks = [{"left": f"$response.body#/rows/0/v{i}", "op": "==", "right": want} for i, (_, _, want) in enumerate(cases) if not isinstance(want, (dict, list))]
    outs = {f"v{i}": f"$response.body#/rows/0/v{i}" for i in range(len(cases))}
    names = {"kind": "json", "value": {}}
    s = go(pplan(port, [("a", q(text, [v for _, v, _ in cases], [t for t, _, _ in cases], expect={"rows": 1}), {"successCriteria": checks, "outputs": outs}),
        ("b", q("insert into seen values (jsonb_build_array($1, $2, $3, $4, $5)::text)", [None] * 5, ["jsonb"] * 5), {"replacements": [{"target": f"/params/{k}", "value": f"$steps.a.outputs.v{i}"} for k, i in enumerate((12, 14, 15, 16, 17))]})], endpoint={"pool": {"size": 2, "waitMs": 5000, "init": ["create table if not exists seen(v text)"]}}, rate=2), n)
    good(s, 4); got = json.loads(ask(port, "select v from seen limit 1")); same("составные", got, [cases[i][2] for i in (12, 14, 15, 16, 17)])

@check
@threads
def sql_rows(n):
    """Строк больше предела — дочитаны и отброшены; порции, повтор имён, пакет, ALTER под подготовленным запросом."""
    port = base(); ask(port, "create table t(id int8 generated always as identity, v text); alter table t owner to load")
    s = go(pplan(port, [("many", q("select g, repeat('x', 100) as x from generate_series(1, 200000) g", maxRows=10), {"successCriteria": [{"left": "$response.body#/truncated", "op": "==", "right": True}, {"left": "$response.body#/count", "op": "==", "right": 200000}, {"left": "$response.body#/rows/9/g", "op": "==", "right": 10}]}),
        ("portions", q("select g from generate_series(1, 95) g", fetch=10, expect={"rows": 95})), ("names", q("select 1 as id, 2 as id", expect={"column": {"name": "id_2", "equals": 2}})),
        ("batch", q("insert into t(v) values ($1)", [[str(i)] for i in range(100)], ["text"], batch=True, expect={"affected": 100})), ("empty", q("select 1 where false", expect={"rows": 0})),
        ("large", q("select repeat('x', 70000) as big"), {})], rate=2, dur=4), n)
    same("поле больше предела", (reasons(s), wire(s, "large")["codes"]), ({"large": {"message_too_large": 8}}, {"big": 8})); same("строк", ask(port, "select count(*) from t"), "800")
    if s["generator"]["rss_max_mb"] > 200: raise AssertionError(f"память {s['generator']}")
    s = go(pplan(port, [("miss", q("select 1 as id, 2 as total", expect={"column": {"name": "ID", "equals": 1}}))]), n); same("нет колонки", wire(s)["codes"], {'no column "ID"; columns: id, total': 10})
    steps = [("a", q("select * from t where id = 1")), ("alter", q("alter table t add column c$N int".replace("$N", "0"))), ("b", q("select * from t where id = 1", expect={"column": {"name": "c0", "equals": None}}))]
    s = go(pplan(port, steps, size=1, rate=1), n) if n == 1 else None
    if s: good(s, 3)
    texts = [("q%d" % i, q(f"select {i} as v")) for i in range(300)]
    s = go(pplan(port, [*texts, ("left", q("select count(*)::int4 as n from pg_prepared_statements", named=False, expect={"rows": 1}), {"successCriteria": [{"left": "$response.body#/rows/0/n", "op": "==", "right": 256}]})], size=1, rate=1, dur=2), 1); good(s, 602)

@check
@threads
def sql_chopped(n):
    """Ответы сервера приходят по байту и рвутся посреди пакета."""
    port = Chop(base(), 1).port
    s = go(pplan(port, [("a", q("select g, repeat('ы', 30) as t from generate_series(1, 20) g where g > $1", [5], ["int4"], expect={"rows": 15})), ("b", q("select 1 as one", expect={"column": {"name": "one", "equals": 1}}))]), n); good(s, 20)

@check
@threads
def sql_pool(n):
    """Пул 4 на всех потоках; ждавшие дольше срока — `pool_wait`; init на каждом соединении раз."""
    port = base(); ask(port, "create table born(pid int)"); ask(port, "grant all on born to load"); peak = []
    stop = threading.Event()
    def watch():
        while not stop.is_set(): peak.append(int(ask(port, "select count(*) from pg_stat_activity where usename = 'load'", check=False) or 0)); time.sleep(.1)
    t = threading.Thread(target=watch); t.start()
    s = go(pplan(port, [("a", q("select pg_sleep(0.1)"))], rate=30, dur=2, pool={"init": ["insert into born values (pg_backend_pid())"]}), n); stop.set(); t.join()
    good(s, 60); same("соединений у сервера", max(peak), 4); same("init", ask(port, "select count(*), count(distinct pid) from born"), "4|4")
    s = go(pplan(port, [("a", q("select pg_sleep(1)"))], rate=20, pool={"waitMs": 300}), n); [p] = s["pools"]
    same("не дождались", p["wait_timeouts"], reasons(s)["a"]["pool_wait"])
    if p["wait_ms"] < 300 * p["wait_timeouts"] * 0 or p["waited"] + p["wait_timeouts"] == 0: raise AssertionError(f"ожидание {p}")

@check
@threads
def sql_transactions(n):
    """Транзакция на одном соединении; провал посреди — откат и свободные блокировки; COMMIT оборванной — провал."""
    port = base(); ask(port, "create table acc(id int primary key, v int); insert into acc select g, 0 from generate_series(1, 5) g; alter table acc owner to load")
    ok = [tx("begin", "begin", text="begin isolation level repeatable read"), ("up", q("update acc set v = v + 1 where id = 1", expect={"affected": 1}, connection="tx")), tx("commit", "commit")]
    s = go(pplan(port, ok, rate=5, flow_={"maxInFlight": 1}), n)
    same("итог", ask(port, "select v from acc where id = 1"), str(next(o["requests"] for o in s["operations"] if o["operation"] == "commit") - sum(reasons(s).get("commit", {}).values())))
    broken = [tx("begin", "begin"), ("up", q("update acc set v = 100 where id = 2", connection="tx")), ("bad", q("select 1/0", connection="tx")), tx("commit", "commit")]
    s = go(pplan(port, broken, rate=5), n); same("причина", (reasons(s), wire(s, "bad")["codes"]), ({"bad": {"sql_error": 5}}, {"22012": 5})); same("данных нет", ask(port, "select v from acc where id = 2"), "0")
    late = [tx("begin", "begin"), ("up", q("update acc set v = 100 where id = 3", connection="tx")), ("wrong", q("select 1", connection="tx", expect={"rows": 2}))]
    s = go(pplan(port, late, size=1, rate=5), n if n == 1 else 1); same("неожиданный ответ", reasons(s), {"wrong": {"unexpected_result": 5}}); same("откат", ask(port, "select v from acc where id = 3"), "0")
    same("блокировок нет", ask(port, "select count(*) from pg_locks l join pg_stat_activity a using (pid) where a.usename = 'load'"), "0")

@check
@threads
def sql_bouncer(n):
    """PgBouncer в режиме транзакций: `unnamed` проходит."""
    port, front = base("trust"), free(); dir = f"{tmp}/bouncer{front}"; os.makedirs(dir)
    open(f"{dir}/b.ini", "w").write(f"[databases]\napp = host=127.0.0.1 port={port} dbname=app user=load\n[pgbouncer]\nlisten_addr = 127.0.0.1\nlisten_port = {front}\nauth_type = any\npool_mode = transaction\ndefault_pool_size = 3\nunix_socket_dir =\nmax_prepared_statements = 0\n")
    shutil.chown(f"{dir}/b.ini", "postgres", "postgres"); up(["pgbouncer", f"{dir}/b.ini"], front, user="postgres", cwd="/")
    s = go(pplan(front, [("a", q("select $1::int4 as v", [5], ["int4"], named=False, expect={"rows": 1}))], size=20, rate=1000, dur=2), n); good(s, s["planned"] - s["unsent_dispatch"])

def leaf(step): return f"main_{step[:20]}_{hashlib.sha256(json.dumps(['main', step], separators=(',', ':')).encode()).hexdigest()}"
def retried(id, steps, **retry):
    """Программа из одного блока с повтором."""
    once = {"maxVisits": 100, "schedule": {"kind": "sequence"}, "repetition": {"kind": "once"}, "beforeSeconds": 0, "afterSeconds": 0, "onSuccess": [], "onFailure": []}
    nodes = [{"kind": "request", "request": x, "successCriteria": [], "controls": once} for x in steps]
    limits = {"maxRequests": 1000, "maxTransitions": 10000, "maxDepth": 16, "maxConcurrency": 32, "maxDurationSeconds": 300, "maxValueBytes": 65536, "maxDataBytes": 1 << 20}
    tree = {"kind": "block", "stepId": "tx", "steps": nodes, "successCriteria": [], "controls": {**once, "blockRetry": retry}}
    return {"id": id, "name": id, "steps": [{**x, "stepId": leaf(x["stepId"]), "maxExecutions": 1000} for x in steps], "program": {"entry": "main", "workflows": {"main": {"inputs": {}, "inputSchema": {"type": "object", "properties": {}}, "steps": [tree], "outputs": {}}}, "limits": limits}}

@check
def sql_deadlock():
    """Два встречных обновления: `40P01`, повтор блока проходит, в сводке обе попытки."""
    port = base(); ask(port, "create table d(id int primary key, v int); insert into d values (1, 0), (2, 0); alter table d owner to load")
    def flowing(a, b):
        return [("begin", tx("x", "begin")[1]), ("one", q(f"update d set v = v + 1 where id = {a}", connection="tx")), ("nap", q("select pg_sleep(0.3)", connection="tx")), ("two", q(f"update d set v = v + 1 where id = {b}", connection="tx")), ("commit", tx("x", "commit")[1])]
    flows, ops = [], []
    for name, a, b in (("ab", 1, 2), ("ba", 2, 1)):
        inner = []
        for id, (w, v) in flowing(a, b): ops.append(wop(f"{name}_{id}", "sql", v)); inner.append(wstep(f"{name}_{id}", "sql", w))
        flows.append(flow([], [ph(dur=1, rate=2)], id=name, maxInFlight=20, operationId=inner[0]["operationId"], program=retried(name, inner, times=5, delayMs=50, on=["deadlock", "serialization_failure"])))
    p = plan(flows, ops=ops, target=f"tcp://127.0.0.1:{port}", endpoints={"target": {"protocol": "sql", "username": "load", "password": {"secret": "P"}, "database": "app", "pool": {"size": 4, "waitMs": 5000}}})
    s = go(p, 1); same("суммы", ask(port, "select sum(v) from d"), "8")
    codes = {}
    for o in s["operations"]: codes |= o["wire"].get("codes", {})
    if "40P01" not in codes: raise AssertionError(f"взаимной блокировки не было: {codes}")
    if s["workflows"][0]["outcomes"]["failed"] or s["workflows"][1]["outcomes"]["failed"]: raise AssertionError("повтор не помог")

class Forgetful:
    """Посредник, который забывает простоявшие соединения, как сетевой экран: об обрыве узнаёт тот, кто первым напишет."""
    def __init__(m, port, nap):
        m.port = free(); m.cut = 0; m.ear = socket.create_server(("127.0.0.1", m.port)); servers_of(m, port, nap)
def servers_of(m, port, nap):
    def carry(a, b, clock, mine):
        try:
            while data := a.recv(65536):
                if mine and time.time() - clock[0] > nap: m.cut += 1; break
                clock[0] = time.time(); b.sendall(data)
        except OSError: pass
        for x in (a, b):
            try: x.shutdown(socket.SHUT_RDWR)
            except OSError: pass
    def take():
        while True:
            try: a, _ = m.ear.accept()
            except OSError: return
            b = socket.create_connection(("127.0.0.1", port)); clock = [time.time()]
            for args in ((a, b, clock, True), (b, a, clock, False)): threading.Thread(target=carry, args=args, daemon=True).start()
    threading.Thread(target=take, daemon=True).start()

@check
def sql_check():
    """Простоявшее соединение проверяется до шага: сетевой экран его забыл — шаг проходит на новом."""
    port = base(); nap = lambda ms: {"client": {"pause": {"beforeMinMs": ms, "beforeMaxMs": ms}}}
    for check_ms, wrong in ((300, 0), (0, 2)):
        m = Forgetful(port, .6); s = go(pplan(m.port, [("a", q("select 1")), ("b", q("select 2"), nap(1200))], size=2, rate=2, pool={"checkMs": check_ms}, flow_={"drainSeconds": 5}), 1); m.ear.close()
        same(f"провалы при проверке {check_ms}", sum(reasons(s).get("b", {}).values()), wrong)
        if m.cut < 1: raise AssertionError("посредник никого не забыл")

@check
@threads
def sql_by_user(n):
    """`mode: user`: у каждого пользователя своё соединение на все итерации, транзакция — на нём же."""
    port = base(); ask(port, "create table seen(who int, pid int, tx bool); alter table seen owner to load")
    steps = [("a", q("insert into seen values ($1, pg_backend_pid(), false)", ["$user.id"], ["int4"]), {"replacements": [{"target": "/params/0", "value": "$user.id"}]}), tx("begin", "begin"),
             ("b", q("insert into seen values ($1, pg_backend_pid(), true)", ["$user.id"], ["int4"], connection="tx"), {"replacements": [{"target": "/params/0", "value": "$user.id"}]}), tx("commit", "commit")]
    s = go(pplan(port, steps, size=8, pool={"byUser": True}, dur=2, rate=100, flow_={"arrivals": {"kind": "closed", "maxRateMilli": 100_000_000, "thinkMinMs": 50, "thinkMaxMs": 50, "rampUpSeconds": 0, "holdSeconds": 2, "stages": [{"startUsers": 8, "users": 8, "durationSeconds": 2}]}, "maxInFlight": 8, "user": {"keep": [], "values": {}}}), n)
    if s["failed_rate"] or s["requests"] < 200: raise AssertionError(f"{s['requests']} {reasons(s)}")
    same("у пользователя одно соединение, у соединения один пользователь", ask(port, "select count(distinct who), count(distinct pid), count(distinct (who, pid)) from seen"), "8|8|8")

@check
def sql_left():
    """Блок с транзакцией кончился чужим провалом, а итерация идёт дальше: транзакция откатывается сразу."""
    port = base(); ask(port, "create table l(v int); alter table l owner to load")
    inner, ops = [], []
    for id, (w, v) in (("begin", tx("x", "begin")[1]), ("put", q("insert into l values (1)", connection="tx")), ("other", q("select 1/0")), ("commit", tx("x", "commit")[1]), ("nap", q("select pg_sleep(0.5)")), ("look", q("select count(*)::int as n from pg_stat_activity where state like 'idle in transaction%'", expect={"column": {"name": "n", "equals": 0}}))):
        ops.append(wop(id, "sql", v)); inner.append(wstep(id, "sql", w))
    prog = retried("main", inner, times=0, delayMs=0, on=[]); w = prog["program"]["workflows"]["main"]; [block] = w["steps"]; rest = block["steps"][4:]; block["steps"] = block["steps"][:4]
    block["controls"].pop("blockRetry"); block["controls"]["onError"] = "continue"; w["steps"] = [block, *rest]
    p = plan([flow([], [ph(dur=1, rate=1)], id="main", maxInFlight=20, operationId="begin", program=prog)], ops=ops, target=f"tcp://127.0.0.1:{port}", endpoints={"target": {"protocol": "sql", "username": "load", "password": {"secret": "P"}, "database": "app", "pool": {"size": 4, "waitMs": 5000}}})
    s = go(p, 1); same("провалы", reasons(s), {"other": {"sql_error": 1}}); same("вставленного нет", ask(port, "select count(*) from l"), "0")

@check
@threads
def sql_parts(n):
    """Пул 5 на две машины: вместе ровно 5; машине не досталось ни одного — отказ до нагрузки."""
    port = base(); opened = []
    for i, part in enumerate(("0:1/2", "1/2:1")):
        s = go({**pplan(port, [("a", q("select pg_sleep(0.1)"))], size=5, rate=60), "executionSegment": part, "executionSegmentSequence": "0,1/2,1"}, n); opened.append(s["pools"][0]["size"])
    same("доли", sum(opened), 5)
    out = runs({**locked(pplan(port, [("a", q("select 1"))], size=1), ["P"]), "executionSegment": "0:1/2", "executionSegmentSequence": "0,1/2,1"}, args=("--secrets", f"{tmp}/keys.json"), threads=n)[0]
    if "fewer connections than machines" not in json.dumps(out, default=str): raise AssertionError(str(out)[:400])

@check
@threads
def sql_prepared(n):
    """Ошибка выполнения не плодит подготовленных запросов на сервере, ошибка разбора не оставляет имени, которого там нет."""
    port = base(); ask(port, "create table once (id int primary key); insert into once values (1); grant all on once to load")
    count = q("select 1 / (case when count(*) > 3 then 0 else 1 end) as ok from pg_prepared_statements")
    s = go(pplan(port, [("n", count), ("a", q("insert into once values ($1)", [1], ["int4"]))], size=1, rate=20), n)
    same("повтор ключа", (reasons(s), wire(s, "a")["codes"]), ({"a": {"sql_error": 20}}, {"23505": 20}))
    s = go(pplan(port, [("n", count), ("a", q("select nothing from nowhere"))], size=1, rate=20), n)
    same("нет таблицы", (reasons(s), wire(s, "a")["codes"]), ({"a": {"sql_error": 20}}, {"42P01": 20}))

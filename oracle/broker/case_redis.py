"""7.2: Redis и Valkey — команды, конвейер, пул, вход, ошибки."""
from wires import *

def store(name="redis", tls=False, password="", acl=""):
    """Настоящий сервер на свободном порту."""
    if not shutil.which(f"{name}-server"): raise AssertionError(f"нет {name}-server")
    port = free(); cmd = [f"{name}-server", "--save", "", "--appendonly", "no", "--bind", "127.0.0.1", "--logfile", ""]
    cmd += ["--port", "0", "--tls-port", str(port), "--tls-cert-file", f"{tmp}/server.pem", "--tls-key-file", f"{tmp}/server.key", "--tls-ca-cert-file", f"{tmp}/ca.pem", "--tls-auth-clients", "no"] if tls else ["--port", str(port)]
    if password: cmd += ["--requirepass", password]
    if acl: cmd += ["--user", *acl.split()]
    up(cmd, port, name); return port
def cli(port, *args, tls=False, password=""):
    r = subprocess.run(["redis-cli", "-p", str(port), "--no-auth-warning", *(["--tls", "--insecure"] if tls else []), *(["-a", password] if password else []), *args], capture_output=True, text=True, timeout=20)
    return r.stdout.strip()
def info(port, key, section="stats", **x): return next(int(float(l.split(":")[1])) for l in cli(port, "INFO", section, **x).splitlines() if l.startswith(key + ":"))
def rplan(port, steps, tls=False, endpoint=None, **x):
    """`steps` — (имя, команды, поля шага, постоянная часть)."""
    made = [(s[0], {**({"one": True} if len(s[1]) == 1 else {}), **(s[3] if len(s) > 3 else {})}, s[1], s[2] if len(s) > 2 else {}) for s in steps]
    return wplan("redis", f"{'tls' if tls else 'tcp'}://127.0.0.1:{port}", made, endpoint={"pool": {"size": 8, "waitMs": 5000}, "readMs": 3000, **(endpoint or {})}, **x)
def rule(left, op, right): return {"left": left, "op": op, "right": right}

@check
@threads
def redis_count(n):
    """10 000 INCR: ключ равен 10 000, соединений не больше пула, лишних команд нет."""
    for name in ("redis", "valkey"):
        port = store(name)
        s = run(rplan(port, [("a", [["INCRBY", "hits", 1]])], rate=2000, dur=5), threads=n)
        sent = s["planned"] - s["unsent_dispatch"]; good(s, sent); same("ключ", cli(port, "GET", "hits"), str(sent))
        if sent < 9900: raise AssertionError(f"отправлено {sent}")  # занятая машина теряет единицы, и это видно в сводке
        w = wire(s); same("счёт", (w["sent"], w["received"], w["bytes_in"]), (sent, sent, sum(len(f":{i}\r\n") for i in range(1, sent + 1))))
        if not w["opened"] <= 8: raise AssertionError(f"соединений {w['opened']}")
        same("соединения сервера", info(port, "total_connections_received"), w["opened"] + 3)  # ещё три — сами проверки

@check
@threads
def redis_replies(n):
    """Формы ответов: NUL и CRLF в значении, не UTF-8, null, вложенный список, ошибка в конвейере."""
    port = store(); cli(port, "EVAL", "redis.call('set', KEYS[1], '\\255\\0')", "1", "raw")
    for version in (2, 3):
        steps = [
            ("set", [["SET", "k", "a\u0000b\r\nc:ы", "EX", "10"], ["GET", "k"], ["GET", "none"], ["GET", "raw"], ["LPUSH", "l", 1, True]]),
            ("get", [["GET", "k"]], {"outputs": {"v": "$response.body"}}),
            ("map", [["HSET", "h", "f", "7"], ["HGETALL", "h"]], {"outputs": {"m": f"$response.body#/1/{'f' if version == 3 else 1}"}}),
            ("back", [["SET", "copy", "{$steps.get.outputs.v}"], ["SET", "map", "x"]], {"replacements": [{"target": "/0/2", "value": "$steps.get.outputs.v"}, {"target": "/1/2", "value": "m={$steps.map.outputs.m}"}, ]}),
        ]
        s = run(rplan(port, steps, endpoint={"version": version}), threads=n); good(s, 40)
        same("значение", cli(port, "--json", "GET", "copy"), json.dumps("a\0b\r\nc:ы", ensure_ascii=False).replace("\\u0000", "\\u0000"))
        same("RESP3 — объект, RESP2 — список", cli(port, "GET", "map"), 'm=7')
        same("команды", set(wire(s, "set")["commands"]), {"SET", "GET", "LPUSH"})

@check
@threads
def redis_wrong_type(n):
    """`-ERR` роняет шаг; соединение остаётся."""
    port = store(); cli(port, "SET", "s", "x")
    s = run(rplan(port, [("a", [["LPUSH", "s", 1], ["SET", "after", "1"]])], endpoint={"pool": {"size": 4, "waitMs": 5000}}), threads=n)
    same("причина", reasons(s), {"a": {"protocol_error": 10}}); same("код", wire(s)["codes"], {"WRONGTYPE": 10})
    same("вторая команда ушла", cli(port, "GET", "after"), "1")
    if wire(s)["opened"] > 4: raise AssertionError("соединение закрыто зря")

@check
@threads
def redis_auth(n):
    """Вход один на соединение и вне времени шага; неверный пароль — `auth_failed`, пароля нет нигде."""
    word, bad = "s3cr3t-Пароль", "wr0ng-pass"
    for name in ("redis", "valkey"):
        for tls in (False, True):
            port = store(name, tls, word, f"load on >{word} ~* +@all"); opts = {"tls": tls, "password": word}
            for version, user in ((2, ""), (3, ""), (2, "load"), (3, "load")):
                cli(port, "CONFIG", "RESETSTAT", **opts)
                end = {"username": user, "password": {"secret": "P"}, "database": "3", "version": version, "pool": {"size": 4, "waitMs": 5000}}
                s = clean(rplan(port, [("a", [["INCR", f"n{version}{user}"]])], tls=tls, endpoint=end, rate=50), word, threads=n, secrets={"P": word})
                good(s, 50); same("база 3", cli(port, "-n", "3", "GET", f"n{version}{user}", **opts), "50")
                calls = next(l for l in cli(port, "INFO", "commandstats", **opts).splitlines() if l.startswith("cmdstat_hello:" if version == 3 else "cmdstat_auth:"))
                logins = int(calls.split("calls=")[1].split(",")[0]) - (0 if version == 3 else 2)
                same("входов — по числу соединений", logins, wire(s)["opened"])
        s = clean(rplan(port, [("a", [["PING"]])], tls=True, endpoint={"password": {"secret": "P"}}), bad, threads=n, secrets={"P": bad})
        same("отказ", (reasons(s), wire(s)["codes"]), ({"a": {"auth_failed": 10}}, {"WRONGPASS": 10}))

class Slow:
    """Посредник: ответ на команду со словом `slow` держит 4 с."""
    def __init__(self, port): self.port, self.s = port, socket.create_server(("127.0.0.1", 0), backlog=256); self.at = self.s.getsockname()[1]; threading.Thread(target=self.go, daemon=True).start()
    def go(self):
        while True: threading.Thread(target=self.one, args=(self.s.accept()[0],), daemon=True).start()
    def one(self, c):
        u = socket.create_connection(("127.0.0.1", self.port))
        try:
            while True:
                b = c.recv(65536)
                if not b: return
                u.sendall(b); r = u.recv(65536)
                if b"slow" in b: time.sleep(4)
                c.sendall(r)
        except OSError: pass
        finally: c.close(); u.close()

@check
@threads
def redis_late(n):
    """Опоздавший ответ не достаётся следующей команде."""
    port = store(); cli(port, "MSET", "slow", "S", "fast", "F"); via = Slow(port)
    p = rplan(via.at, [("a", [["GET", "slow"]]), ("b", [["GET", "fast"]], {"successCriteria": [rule("$response.body", "==", "F")]})], endpoint={"pool": {"size": 1, "waitMs": 9000}})
    steps = p["workflows"][0]["program"]["steps"]; p["workflows"] = [flow([x], [ph(rate=1)], id=f"w{x['stepId']}", maxInFlight=10) for x in steps]
    s = run(p, threads=n)
    same("причины", reasons(s), {"a": {"timeout": 1}}); near("срок", oprow(s, "a")["latency_ms"]["med"], 3000, 60); same("второй шаг", (oprow(s, "b")["requests"], wire(s, "b")["received"], wire(s, "b")["opened"]), (1, 1, 1))

@check
@threads
def redis_pool_wait(n):
    """Пул 10 и ответ через 1 с: 50 ит/с не пройдут, ожидание названо."""
    port = store()
    s = run(rplan(port, [("a", [["BLPOP", "empty", "1"]])], endpoint={"pool": {"size": 10, "waitMs": 500}}, rate=50, dur=4), threads=n)
    if set(reasons(s)["a"]) != {"pool_wait"}: raise AssertionError(reasons(s))
    same("все на месте", wire(s)["received"] + reasons(s)["a"]["pool_wait"], 200); near("время шага без ожидания", s["latency_ms"]["max"], 1050, 80)

@check
@threads
def redis_named(n):
    """MULTI на своём соединении итерации; значение не того вида до сервера не доходит."""
    port = store(); c = {"connection": "tx"}
    s = run(rplan(port, [("a", [["MULTI"]], {}, c), ("b", [["INCR", "x"]], {}, c), ("c", [["EXEC"]], {"successCriteria": [rule("$response.body#/0", ">", 0)]}, c)]), threads=n)
    good(s, 30); same("ключ", cli(port, "GET", "x"), "10"); same("соединения", [wire(s, i)["opened"] for i in "abc"], [10, 0, 0])
    s = run(rplan(port, [("a", [["SET", "bad", {"a": 1}]])]), threads=n)
    same("объект аргументом", (reasons(s), cli(port, "EXISTS", "bad")), ({"a": {"value_rejected": 10}}, "0"))

"""Имена, адреса и соединения на живом движке: check.py LOADGEN [случай…]. Свой сервер DNS с журналом и цели на нескольких адресах петли."""
import itertools, os, shutil, socket, struct, sys, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "http"))
from stand import *

class Dns:
    """Сервер имён: `zone[имя]` — список адресов или функция(секунд от запуска) → список; `delay[имя]` — задержка ответа."""
    def __init__(self, ip, zone, delay=()):
        self.zone, self.delay, self.log, self.ip = zone, dict(delay), [], ip
        self.s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); self.s.bind((ip, 53)); self.s.settimeout(.1); self.start = time.monotonic(); self.on = True
        self.t = threading.Thread(target=self.loop, daemon=True); self.t.start()
    def loop(self):
        while self.on:
            try: q, who = self.s.recvfrom(512)
            except OSError: continue
            threading.Thread(target=self.reply, args=(q, who), daemon=True).start()
    def reply(self, q, who):
        at, labels = 12, []
        while q[at]: labels.append(q[at + 1:at + 1 + q[at]].decode()); at += q[at] + 1
        name, kind, t = ".".join(labels), struct.unpack(">H", q[at + 1:at + 3])[0], time.monotonic() - self.start
        if kind == 1: self.log.append((t, name))
        d = self.delay.get(name, 0); time.sleep(d(t) if callable(d) else d)
        got = self.zone.get(name); got = got(t) if callable(got) else got
        ips = [socket.inet_pton(socket.AF_INET6 if ":" in a else socket.AF_INET, a) for a in got or [] if (":" in a) == (kind == 28)]
        head = q[:2] + (b"\x81\x80" if got is not None else b"\x81\x83") + struct.pack(">HHHH", 1, len(ips), 0, 0)
        try: self.s.sendto(head + q[12:at + 5] + b"".join(b"\xc0\x0c" + struct.pack(">HHIH", kind, 1, 1, len(i)) + i for i in ips), who)
        except OSError: pass
    def __enter__(self): return self
    def __exit__(self, *_): self.on = False; self.t.join(); self.s.close()
def everywhere(*hosts, **x):
    """Один порт на нескольких адресах петли."""
    p = listen(host=hosts[0], **x)
    for h in hosts[1:]: listen(host=h, port=p, **x)
    return p
leaf("named", "DNS:a.example,DNS:b.example,DNS:shop.example,DNS:*.shop.example")
def names_plan(target, dns, rate=20, dur=2, **x): return simple(target=target, rate=rate, dur=dur, more={"dns": dns}, **x)
def each_new(p):
    for w in p["workflows"]: w["connections"] = "per-iteration"
    return p

EDGE = os.environ.get("EDGE_DIR")  # папка capacitylab-edge: с ней проверяется и путь LOAD/ -> план -> движок -> сводка
def cli(target, document="", step="", args=(), files=(), env=(), codes=(0,), prefix=(), secrets=()):
    """`run` локального CLI над папкой из одного шага; `document` и `step` — строки YAML настроек; ответ — (сводка, весь вывод)."""
    where = tempfile.mkdtemp(dir=tmp); out = f"{where}.json"; reqs.clear(); conns.clear()
    for name, text in dict(files).items(): os.makedirs(os.path.dirname(f"{where}/{name}"), exist_ok=True); open(f"{where}/{name}", "w").write(text)
    open(f"{where}/README.md", "w").write('---\ncapacitylab: "load-folder/1"\napplication: "shop.example.com"\narazzo: "s.arazzo.yaml"\nopenapi: {kind: "none"}\nsecrets: [%s]\n---\nx\n' % ", ".join(secrets))
    open(f"{where}/s.arazzo.yaml", "w").write("""arazzo: "1.1.0"
info: {title: shop, version: "1"}
sourceDescriptions:
  - {name: shop, url: ./a.yaml, type: openapi}
workflows:
  - workflowId: buy
    summary: buy
    steps:
      - {stepId: ok, operationPath: "{$sourceDescriptions.shop.url}#/paths/~1ok/get", successCriteria: [{condition: "$statusCode == 200"}]%s}
x-capacitylab-load:
  schema: capacitylab.workload-arazzo/1
  model: {kind: open, nominalRate: 2}
  mix: {buy: 1}
  objective: {kind: none}
  units: {buy: {one: order, many: orders}}
  secrets: [%s]
  correlation: {loadRunIdHeader: x-capacitylab-load-run-id, profile: capacitylab_target_telemetry, traceContext: w3c}
%s""" % (f", x-capacitylab-load: {step}" if step else "", ", ".join(secrets), document))
    got = subprocess.run([*prefix, "bun", f"{EDGE}/cli/enterprise-cli.ts", "run", where, "--target", target, "--rps", "20", "--duration", "5s", "--summary", out, *args], capture_output=True, text=True, env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, **dict(env)})
    text = got.stdout + got.stderr
    if got.returncode not in codes: raise AssertionError(f"CLI, код {got.returncode}: {text[:900]}")
    return (json.load(open(out)) if os.path.exists(out) else {}), text

@check
def ttl_lookups():
    """`ttl` — сколько раз спрашивают имя, если соединение у каждой итерации своё."""
    p = everywhere("127.0.0.2")
    for ttl, low, high in ((1000, 7, 10), ("inf", 1, 1), (0, 100, 161), (None, 1, 1)):
        with Dns("127.0.0.53", {"a.example": ["127.0.0.2"]}) as d:
            s = run(each_new(names_plan(f"http://a.example:{p}", {"ttlMs": ttl} if ttl is not None else {"warmup": {"connections": 0}}, dur=8)), prefix=resolver("127.0.0.53"))
            same("запросов", (s["requests"], s["failed_rate"]), (160, 0))
            if not low <= len(d.log) <= high: raise AssertionError(f"ttl {ttl}: вопросов {len(d.log)}, а нужно {low}…{high}")
            same("dns", (s["dns"][0]["host"], s["dns"][0]["lookups"], s["dns"][0]["failures"], s["dns"][0]["changes"]), ("a.example", len(d.log), 0, []))
@check
@threads
def change(n):
    """Адрес сменился посреди прогона: новые соединения идут на новый, смена записана."""
    p = everywhere("127.0.0.2", "127.0.0.3")
    with Dns("127.0.0.53", {}) as d:
        d.zone["a.example"] = lambda t: ["127.0.0.2"] if t < 4 else ["127.0.0.3"]
        s = run(each_new(names_plan(f"http://a.example:{p}", {"ttlMs": 1000}, dur=9)), threads=n, prefix=resolver("127.0.0.53"))
    [c] = s["dns"][0]["changes"]; near("смена", c["at_s"], 4, 2); same("адреса", (c["addresses"], s["failed_rate"], s["requests"]), (["127.0.0.3"], 0, 180))
    first = min(r.at for r in reqs); late = {r.conn.sock[0] for r in reqs if r.at - first > 6.5}; early = {r.conn.sock[0] for r in reqs if r.at - first < 2}
    same("куда пришли", (early, late), ({"127.0.0.2"}, {"127.0.0.3"}))
@check
def slow_server():
    """Сервер имён отвечает через 5 с: ошибок нет, пока ответ в пути, живёт прежний."""
    p = everywhere("127.0.0.2")
    with Dns("127.0.0.53", {"a.example": ["127.0.0.2"]}, {"a.example": lambda t: 5 if t > 1 else 0}):
        s = run(each_new(names_plan(f"http://a.example:{p}", {"ttlMs": 2000}, dur=8)), prefix=resolver("127.0.0.53"))
    same("ошибки", (s["requests"], s["failed_rate"]), (160, 0))
@check
def slow_neighbour():
    """Медленное имя не держит другое; в плане без `dns`."""
    p = everywhere("127.0.0.2")
    with Dns("127.0.0.53", {"slow.example": ["127.0.0.2"], "quick.example": ["127.0.0.2"]}, {"slow.example": 3}):
        q = simple(target=f"http://quick.example:{p}", rate=10, dur=2); q["targets"]["b"] = f"http://slow.example:{p}"; q["operations"].append({**op("slow", "/slow"), "deploymentId": "b"})
        q["workflows"].insert(0, {**flow([step(operation="slow")], [ph(dur=1, rate=1)], id="z"), "deploymentId": "b"})
        for w in q["workflows"]: w["maxInFlight"] = 50
        s = run(q, prefix=resolver("127.0.0.53")); same("ошибки", (s["requests"], s.get("failures")), (21, None))
    at = {h: min(r.at for r in reqs if r.path == h) for h in ("/ok", "/slow")}
    if at["/slow"] - at["/ok"] < 2: raise AssertionError(f"быстрое имя ждало медленное: {at}")
@check
@threads
def no_target(n):
    """Имени цели нет: ни одного запроса, `target_stop`."""
    with Dns("127.0.0.53", {}):
        s, code, out, err = runs(names_plan("http://gone.example:1", {"ttlMs": 1000}), threads=n, prefix=resolver("127.0.0.53"))[0]
    same("отказ", (code, s.get("target_stop"), s["requests"]), (1, {"reason": "no_response"}, 0))
    if "gone.example did not resolve: dns_not_found" not in out + err: raise AssertionError(out + err)
@check
@threads
def warmup(n):
    """Прогрев: соединения открыты до первого запроса поровну по адресам, у запросов новых нет."""
    for tls in (False, True):
        p = everywhere("127.0.0.2", "127.0.0.3", tls=context(cert="named") if tls else None)
        with Dns("127.0.0.53", {"a.example": ["127.0.0.2", "127.0.0.3"]}):
            s = run(names_plan(f"{'https' if tls else 'http'}://a.example:{p}", {"warmup": {"connections": 40}}, rate=50, dur=2), threads=n, prefix=resolver("127.0.0.53"))
        first = min(r.at for r in reqs); by = collections.Counter(c.sock[0] for c in conns)
        # Клиент TLS 1.3 готов раньше сервера: тот может разобрать первый запрос до последнего Finished. Что все сорок
        # рукопожатий кончились до старта, говорит движок (`auxiliary`, `new_conns`), сервер — с запасом 100 мс.
        same("соединения", (len(conns), [round(c.at - first, 3) for c in conns if c.at > first + .1], s["new_conns"], s["requests"], s["failed_rate"]), (40, [], 0, 100, 0))
        same("прогрев", [(a["purpose"], a["requests"], a.get("failed")) for a in s["auxiliary"]], [("warmup", 40, 0)])
        near("поровну", by["127.0.0.2"], 20, n)
        [a] = [a for a in s["auxiliary"] if a["purpose"] == "warmup"]; same("auxiliary", (a["operation"], a["requests"], a["failed"]), ("warmup:a.example", 40, 0))
@check
def warmup_refused():
    """Соединение не открылось: предупреждение, а не остановка."""
    s, code, out, err = runs(names_plan("http://127.0.0.9:9", {"warmup": {"connections": 3}}, rate=1, dur=1))[0]
    if "3 of 3 connections did not open" not in err: raise AssertionError(err)
    [a] = [a for a in s["auxiliary"] if a["purpose"] == "warmup"]; same("причины", a["reasons"], {"connect_refused": 3})
@check
def refused_plans():
    """Чужие значения."""
    for dns in ({"ttlMs": 500}, {"ttlMs": "x"}, {"warmup": {"connections": 1001}}, {"nope": 1}): refuses(names_plan(HTTP, dns), "plan")

def with_more(p, **more): return {**p, **more}
def hosts(match, *to): return [{"match": match, "to": [dict(zip(("name" if t[0].isalpha() else "address", "port"), (t.rsplit(":", 1)[0], int(t.rsplit(":", 1)[1])))) for t in to]}]
@check
@threads
def alias(n):
    """Подмена меняет только адрес: `Host`, SNI и проверка сертификата — по исходному имени."""
    p, q = everywhere("127.0.0.2", tls=context(cert="named")), everywhere("127.0.0.3", tls=context(cert="named"))
    s = run(with_more(simple(target="https://a.example", rate=50, dur=2), hosts=hosts("a.example", f"127.0.0.2:{p}", f"127.0.0.3:{q}"), workflows=each_new(simple(rate=50, dur=2))["workflows"], dns={"select": "roundRobin"}), threads=n)
    by = collections.Counter(r.conn.sock[:2] for r in reqs)
    same("итог", (s["requests"], s["failed_rate"], s["overrides"]), (100, 0, [{"host": "a.example", "address": f"127.0.0.2:{p}"}, {"host": "a.example", "address": f"127.0.0.3:{q}"}])); near("поровну", by[("127.0.0.2", p)], 50, n)
    same("имена", {(r.conn.sni, r.h("host") or r.h(":authority")) for r in reqs}, {("a.example", "a.example")})
@check
def alias_masks():
    """Маска — один уровень, точное имя сильнее; подмена на имя идёт через DNS один раз."""
    p = everywhere("127.0.0.2", "127.0.0.3", "127.0.0.4")
    rules = hosts("*.shop.example", f"127.0.0.2:{p}") + hosts(f"b.shop.example:{p}", f"127.0.0.3:{p}") + hosts("c.shop.example", f"real.example:{p}") + hosts("real.example", "127.0.0.9:1")
    with Dns("127.0.0.53", {"real.example": ["127.0.0.4"]}) as d:
        for name, to in (("a", "127.0.0.2"), ("b", "127.0.0.3"), ("c", "127.0.0.4")):
            run(simple(target=f"http://{name}.shop.example:{p}", more={"hosts": rules}), prefix=resolver("127.0.0.53"))
            same(name, {(r.conn.sock[0], r.h("host")) for r in reqs}, {(to, f"{name}.shop.example:{p}")})
        s = run(simple(target=f"http://x.y.shop.example:{p}", more={"hosts": rules}), prefix=resolver("127.0.0.53")); same("два уровня", (len(reqs), list(faults(s))), (0, [("dns_not_found", "dns")]))
    same("вопросы", {n for _, n in d.log}, {"real.example", "x.y.shop.example"})
@check
def server_name():
    """`serverName`: чужое имя в SNI и проверке; `false` — SNI нет, а сертификат проверен по имени адреса."""
    p, w = everywhere("127.0.0.1", tls=context(cert="named")), everywhere("127.0.0.1", tls=context())
    def go(target, name): return run(simple(target=target, more={"targetOptions": {"target": {"tls": {"serverName": name}}}, "hosts": hosts("a.example", "127.0.0.1:" + target.rsplit(":", 1)[1])}))
    s = go(f"https://127.0.0.1:{p}", "b.example"); same("имя", (s["failed_rate"], {(r.conn.sni, r.h(":authority")) for r in reqs}), (0, {("b.example", f"127.0.0.1:{p}")}))
    s = go(f"https://a.example:{p}", False); same("без имени", (s["failed_rate"], {(r.conn.sni, r.h(":authority")) for r in reqs}), (0, {(None, f"a.example:{p}")}))
    s = go(f"https://a.example:{w}", False); same("проверка осталась", list(faults(s)), [("certificate", "tls")])
@route("/jar")
async def jar(req, rep):
    host = req.h("host") or req.h(":authority")
    if req.q.get("go"): return await rep.send(302, [("location", f"{req.q['go']}")])
    await rep.send(200, [("set-cookie", f"who={host}; Path=/")])
@check
@threads
def step_host(n):
    """`host` меняет `Host` и `:authority`: соединение одно, cookie — по нему, переход на своё имя остаётся на том же адресе."""
    for tls in (False, True):
        p = everywhere("127.0.0.1", tls=context() if tls else None); scheme = "https" if tls else "http"; base = f"{scheme}://localhost:{p}"
        ops = [op("jar", "/jar"), op("ok"), op("back", f"/jar?go={scheme}://one.example/ok")]
        one, two = ({"host": f"{h}.example"} for h in ("one", "two")); follow = {**one, "redirects": {"max": 3}}
        w = flow([step("a", "jar", http=one), step("b", "jar", http=two), step("c", "ok", http=one), step("d", "ok", http=two), step("e", "ok"), step("f", "back", http=follow)], [ph(rate=5)])
        s = run(plan([w], ops=ops, target=base, allowHosts=["one.example", "two.example"]), threads=n)
        got = collections.Counter((r.path, r.h("host") or r.h(":authority"), r.h("cookie")) for r in reqs)
        own = f"localhost:{p}"; c1, c2 = "who=one.example", "who=two.example"
        same("запросы", (dict(got), s["failed_rate"]), ({("/jar", "one.example", None): 5, ("/jar", "two.example", None): 5, ("/ok", "one.example", c1): 10, ("/ok", "two.example", c2): 5, ("/ok", own, None): 5, ("/jar", "one.example", c1): 5}, 0))
        if s["new_conns"] > 5: raise AssertionError(f"соединений {s['new_conns']}")
    refuses(simple({"host": "alien.example"}), "neither a target nor in allowHosts")
def hole():
    """Адрес IPv6, который молчит: пакеты уходят в пустой интерфейс."""
    if subprocess.run(["ip", "link", "show", "hole0"], capture_output=True).returncode == 0: return
    for c in ("link add hole0 type dummy", "link set hole0 up", "-6 addr add fd00::1/64 dev hole0 nodad", "-6 neigh add fd00::9 lladdr 02:00:00:00:00:09 dev hole0"): subprocess.run(["ip", *c.split()], check=True)
@check
@threads
def family_race(n):
    """IPv6 молчит, IPv4 жив: первое соединение через 250 мс, дальше сразу IPv4; ошибок нет."""
    hole(); p = everywhere("127.0.0.1")
    with Dns("127.0.0.53", {"dual.example": ["fd00::9", "127.0.0.1"]}):
        s = run(each_new(names_plan(f"http://dual.example:{p}", {"family": "auto"}, rate=40, dur=8)), threads=n, prefix=resolver("127.0.0.53"))
    same("итог", (s["requests"], s["failed_rate"], s["families"]), (320, 0, {"v4": 320, "v6": 0}))
    t = s["timing_ms"]["connect"]; same("задержка", (t["p95"] < 60, 240 < t["p99"] < 400, len(conns)), (True, True, 320))
@check
def family_first():
    """Первая попытка: 250–300 мс при молчащей IPv6 и сразу при отказе."""
    hole(); p = everywhere("127.0.0.1")
    with Dns("127.0.0.53", {"dual.example": ["fd00::9", "127.0.0.1"], "shut.example": ["::1", "127.0.0.1"]}):
        for name, low, high in (("dual", 245, 320), ("shut", 0, 60)):
            s = run(names_plan(f"http://{name}.example:{p}", {"family": "prefer6"}, rate=1, dur=1), prefix=resolver("127.0.0.53"))
            ms = s["timing_ms"]["connect"]["p95"]; same(name, (s["failed_rate"], s["families"], low <= ms <= high), (0, {"v4": 1, "v6": 0}, True))
@check
def families():
    """Обе семьи живы: проигравших в счёте нет, правило выбирает семью; нет нужной — `dns_no_address`."""
    p = everywhere("127.0.0.1", "::1")
    with Dns("127.0.0.53", {"dual.example": ["::1", "127.0.0.1"], "old.example": ["127.0.0.1"]}):
        for rule, six in (("prefer4", 0), ("only4", 0), ("prefer6", 40), ("only6", 40)):
            s = run(each_new(names_plan(f"http://dual.example:{p}", {"family": rule})), prefix=resolver("127.0.0.53"))
            same(rule, (s["failed_rate"], s["families"], s["new_conns"], len(conns)), (0, {"v4": 40 - six, "v6": six}, 40, 40))
        s = run(names_plan(f"http://old.example:{p}", {"family": "only6"}), prefix=resolver("127.0.0.53")); same("нет AAAA", (len(reqs), list(faults(s))), (0, [("dns_no_address", "dns")]))
        s = run(simple(target=f"http://old.example:{p}", rate=20, dur=1), prefix=resolver("127.0.0.53")); same("без настройки", "families" in s, False)
def pem(name): return open(f"{tmp}/{name}").read()
def secured(p, tls, target="target", **secrets):
    p["targetOptions"] = {target: {"tls": tls}}
    p["requiredSecretEnv"] = [*p["requiredSecretEnv"], *secrets]
    json.dump(secrets, open(f"{tmp}/tls-secrets.json", "w")); return p, ("--secrets", f"{tmp}/tls-secrets.json")
root("own")
leaf("inner", "DNS:localhost,DNS:a.example,IP:127.0.0.1", ca="own")
def two_targets(one, two):
    """Шаг в каждую из двух целей."""
    p = simple(target=one, rate=5, dur=1); p["targets"]["b"] = two; p["operations"].append({**op("second", "/second"), "deploymentId": "b"})
    p["workflows"].append({**flow([step(operation="second")], [ph(rate=5)], id="z"), "deploymentId": "b"})
    for w in p["workflows"]: w["maxInFlight"] = 50
    return p
@check
@threads
def own_ca(n):
    """Свой корень действует на одну цель; `caOnly` — вместо общих корней."""
    a, b = listen(tls=context(cert="inner")), listen(tls=context(cert="inner")); common = listen(tls=context())
    s = run(simple(target=f"https://localhost:{a}"), threads=n); same("без корня", (list(faults(s)), len(reqs)), ([("certificate", "tls")], 0))
    p, _ = secured(two_targets(f"https://localhost:{a}", f"https://localhost:{b}"), {"ca": [pem("own.pem")]}); s = run(p, threads=n)
    same("с корнем", (faults(s), {r.conn.port for r in reqs}), ({("certificate", "tls"): 5}, {a}))
    p, _ = secured(two_targets(f"https://localhost:{a}", f"https://localhost:{common}"), {"ca": [pem("own.pem")], "caOnly": True}); s = run(p, threads=n); same("другая цель со своими корнями", (faults(s), len(reqs)), ({}, 10))
    p, _ = secured(simple(target=f"https://localhost:{common}"), {"ca": [pem("own.pem")], "caOnly": True}); s = run(p, threads=n); same("caOnly", list(faults(s)), [("certificate", "tls")])
    p, _ = secured(simple(target=f"https://localhost:{common}"), {"ca": [pem("own.pem")]}); s = run(p, threads=n); same("общие корни остались", faults(s), {})
    refuses(secured(simple(target=HTTPS), {"ca": ["это не сертификат"]})[0], "tls.ca: not a PEM certificate")

def rsa_leaf(name, ca):
    ssl_do("req", "-newkey", "rsa:2048", "-nodes", "-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj", f"/CN={name}"); open(f"{tmp}/{name}.ext", "w").write("keyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n")
    ssl_do("x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key", "-CAcreateserial", "-out", f"{name}.pem", "-days", "20", "-extfile", f"{name}.ext")
def nginx():
    """nginx с `ssl_verify_client on`: порт TLS 1.2 и порт TLS 1.3; в теле — имя из сертификата клиента."""
    ports = []
    for _ in range(2):
        s = socket.socket(); s.bind(("127.0.0.1", 0)); ports.append(s.getsockname()[1]); s.close()
    servers = "".join(f"server {{ listen 127.0.0.1:{p} ssl; ssl_certificate {tmp}/server.pem; ssl_certificate_key {tmp}/server.key; ssl_client_certificate {tmp}/own.pem; ssl_verify_depth 3; ssl_verify_client on; ssl_protocols {v}; location / {{ add_header X-Client $ssl_client_s_dn; return 200 '{{}}'; }} }}\n" for p, v in zip(ports, ("TLSv1.2", "TLSv1.3")))
    open(f"{tmp}/nginx.conf", "w").write(f"daemon off; master_process off; user root; pid {tmp}/nginx.pid; error_log {tmp}/nginx.err; events {{}}\nhttp {{ access_log {tmp}/nginx.log; log_format one '$status $ssl_client_s_dn $ssl_protocol'; access_log {tmp}/clients.log one;\n{servers} }}")
    return subprocess.Popen(["nginx", "-c", f"{tmp}/nginx.conf", "-p", tmp], stderr=subprocess.DEVNULL), ports
@check
def mtls():
    """Сертификат клиента: RSA и ECDSA, виды ключей, промежуточный, TLS 1.2 и 1.3; судит nginx."""
    ssl_do("req", "-newkey", "rsa:2048", "-nodes", "-keyout", "mid.key", "-out", "mid.csr", "-subj", "/CN=mid"); open(f"{tmp}/mid.ext", "w").write("basicConstraints=critical,CA:TRUE\nkeyUsage=keyCertSign\n")
    ssl_do("x509", "-req", "-in", "mid.csr", "-CA", "own.pem", "-CAkey", "own.key", "-CAcreateserial", "-out", "mid.pem", "-days", "20", "-extfile", "mid.ext")
    leaf("ec", "DNS:ec", ca="own"); rsa_leaf("rsa", "own"); rsa_leaf("deep", "mid")
    ssl_do("rsa", "-in", "rsa.key", "-traditional", "-out", "rsa1.key"); ssl_do("ec", "-in", "ec.key", "-out", "ec1.key")
    word = "word-" + os.urandom(6).hex()
    for out, *how in (("lock256", "-v2", "aes-256-cbc"), ("lock128", "-v2", "aes-128-cbc", "-v2prf", "hmacWithSHA1"), ("lock512", "-v2", "aes-192-cbc", "-v2prf", "hmacWithSHA512", "-iter", "10000")): ssl_do("pkcs8", "-topk8", "-in", "rsa.key", "-passout", f"pass:{word}", "-out", f"{out}.key", *how)
    server, ports = nginx(); time.sleep(.5)
    try:
        for cert, key, dn in (("ec", "ec", "ec"), ("ec", "ec1", "ec"), ("rsa", "rsa", "rsa"), ("rsa", "rsa1", "rsa"), ("deep", "deep", "deep"), ("rsa", "lock256", "rsa"), ("rsa", "lock128", "rsa"), ("rsa", "lock512", "rsa")):
            for port in ports:
                open(f"{tmp}/clients.log", "w").close()
                chain = pem(f"{cert}.pem") + (pem("mid.pem") if cert == "deep" else ""); client = {"cert": chain, "key": {"secret": "K"}}; keys = {"K": pem(f"{key}.key")}
                if key.startswith("lock"): client["password"] = {"secret": "P"}; keys["P"] = word
                p, args = secured(simple(target=f"https://localhost:{port}"), {"client": client}, **keys); s = run(p, args=args)
                same(f"{key} {port == ports[0]}", (s["failed_rate"], collections.Counter(open(f"{tmp}/clients.log").read().split("\n")[:-1])), (0, {f"200 CN={dn} TLSv1.{'2' if port == ports[0] else '3'}": 10}))
        for port in ports: s = run(simple(target=f"https://localhost:{port}")); same("без сертификата", s["statuses"], {"400": 10})
        s = runs(simple(target=f"https://localhost:{ports[1]}"), args=("--client-cert", f"{tmp}/ec.pem", "--client-key", f"{tmp}/ec.key"))[0][0]; same("флаги", s["failed_rate"], 0)
    finally: server.kill(); server.wait()
    good = {"cert": pem("rsa.pem"), "key": {"secret": "K"}, "password": {"secret": "P"}}; ssl_do("x509", "-req", "-in", "ec.csr", "-CA", "own.pem", "-CAkey", "own.key", "-CAcreateserial", "-out", "old.pem", "-extfile", "ec.ext", "-not_before", "20200101000000Z", "-not_after", "20210101000000Z")
    for what, client, keys, why in (("чужой ключ", good, {"K": pem("deep.key"), "P": word}, "the key does not belong to the certificate"), ("пароль", good, {"K": pem("lock256.key"), "P": "не тот"}, "the password does not open the key"),
        ("просрочен", {**good, "cert": pem("old.pem")}, {"K": pem("ec.key"), "P": word}, "the certificate has expired"), ("битый", good, {"K": "сор", "P": word}, "not a valid PEM certificate and key pair")):
        for n in (1, 4):
            p, args = secured(simple(), {"client": client}, **keys); _, code, out, err = runs(p, args=args, threads=n)[0]
            same(what, (code != 0, why in out + err, len(reqs), word in out + err or (keys["K"][40:80] or "\0") in out + err), (True, True, 0, False))
@check
@threads
def mtls_place(n):
    """Сертификат видит только своя цель: ни другая цель, ни чужой источник после перехода."""
    leaf("ec", "DNS:ec", ca="own"); asks = context(); asks.verify_mode = ssl.CERT_OPTIONAL; asks.load_verify_locations(f"{tmp}/own.pem"); a, b = listen(tls=asks), listen(tls=asks)
    client = {"client": {"cert": pem("ec.pem"), "key": {"secret": "K"}}}; keys = {"K": pem("ec.key")}
    def seen_by(): return {c.port: bool(c.cert) for c in conns}
    p, args = secured(two_targets(f"https://localhost:{a}", f"https://localhost:{b}"), client, **keys); s = run(p, args=args, threads=n); same("две цели", (faults(s), seen_by()), ({}, {a: True, b: False}))
    hop = lambda: simple({"redirects": {"max": 2}}, ops=[op(path="/away")], target=f"https://localhost:{a}", parameters=q(to=f"https://127.0.0.1:{b}/ok"), more={"allowHosts": [f"127.0.0.1:{b}"]})
    p, args = secured(hop(), client, **keys); s = run(p, args=args, threads=n); same("переход", (faults(s), seen_by()), ({}, {a: True, b: False}))
    s = run(hop(), args=("--client-cert", f"{tmp}/ec.pem", "--client-key", f"{tmp}/ec.key"), threads=n); same("переход с флагами", (faults(s), seen_by()), ({}, {a: True, b: False}))
@route("/away")
async def away(req, rep): await rep.send(302, [("location", req.q["to"])], b"")
@check
def mtls_refused():
    """Сертификата нет или он чужой, а сервер требует: `tls_client_certificate` при TLS 1.2 и 1.3."""
    leaf("ec", "DNS:ec", ca="own"); leaf("strange", "DNS:x")
    for v in ("tls1_2", "tls1_3"):
        # Сервер asyncio рвёт соединение, не дослав alert: судит openssl s_server.
        s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
        server = subprocess.Popen(["openssl", "s_server", "-accept", str(port), "-cert", f"{tmp}/server.pem", "-key", f"{tmp}/server.key", "-CAfile", f"{tmp}/own.pem", "-Verify", "3", "-verify_return_error", f"-{v}", "-www", "-quiet"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); time.sleep(.5)
        try:
            one = lambda: simple(target=f"https://localhost:{port}")
            s = run(one()); same(f"нет {v}", {c for c, _ in faults(s)}, {"tls_client_certificate"})
            p, args = secured(one(), {"client": {"cert": pem("strange.pem"), "key": {"secret": "K"}}}, K=pem("strange.key")); s = run(p, args=args); same(f"чужой {v}", {c for c, _ in faults(s)}, {"tls_client_certificate"})
            p, args = secured(one(), {"client": {"cert": pem("ec.pem"), "key": {"secret": "K"}}}, K=pem("ec.key")); s = run(p, args=args); same(f"свой {v}", (faults(s), s["statuses"]), ({}, {"200": 10}))
        finally: server.kill(); server.wait()
def links(s, id="ok"): return next(o for o in s["operations"] if o["operation"] == id)["connection"]
@route("/slow-door")
async def slow_door(req, rep):
    if req.conn.sock[0] == "127.0.0.3": await asyncio.sleep(.2)
    await rep.send(500 if "bad" in req.q and req.conn.sock[0] == "127.0.0.3" else 200)
def turns(*hosts):
    """Каждый поиск (вопросы A и AAAA) получает следующий адрес."""
    left = itertools.cycle([h for h in hosts for _ in "46"]); return lambda t: [next(left)]
@check
@threads
def by_address(n):
    """Счёт шага по адресам: запросы, провалы и p95 каждого — как видели серверы; пример несёт адрес."""
    p = everywhere("127.0.0.2", "127.0.0.3")
    with Dns("127.0.0.53", {"a.example": turns("127.0.0.2", "127.0.0.3")}):
        s = run(each_new(simple(target=f"http://a.example:{p}", ops=[op(path="/slow-door")], parameters=q(bad="1"), rate=20, dur=3, more={"dns": {"ttlMs": 0}})), threads=n, prefix=resolver("127.0.0.53"))
    came = collections.Counter(r.conn.sock[0] for r in reqs); rows = {a["address"]: a for a in links(s)["addresses"]}
    same("счёт", {k: (v["requests"], v["failed"]) for k, v in rows.items()}, {"127.0.0.2": (came["127.0.0.2"], 0), "127.0.0.3": (came["127.0.0.3"], came["127.0.0.3"])})
    same("p95", (rows["127.0.0.2"]["p95_ms"] < 100, 195 < rows["127.0.0.3"]["p95_ms"] < 300, "tls" in links(s), min(came.values()) > 5), (True, True, False, True))
    same("пример", ({e["remote"] for e in s["exemplars"] if e["kind"] == "error"}), {f"127.0.0.3:{p}"})
@check
@threads
def many_addresses(n):
    """20 адресов: 16 строк, последняя — `other`; сумма цела."""
    hosts = [f"127.0.1.{i}" for i in range(1, 21)]; p = everywhere(*hosts)
    with Dns("127.0.0.53", {"a.example": turns(*hosts)}):
        s = run(each_new(names_plan(f"http://a.example:{p}", {"ttlMs": 0}, rate=50, dur=2)), threads=n, prefix=resolver("127.0.0.53"))
    rows = links(s)["addresses"]; same("строки", (len(rows), rows[-1]["address"], sum(r["requests"] for r in rows), len({r.conn.sock[0] for r in reqs})), (16, "other", 100, 20))
@check
@threads
def tls_facts(n):
    """Версия и шифр: в сводке — как у сервера; условия и выходы шага их видят, по открытому тексту — отсутствие."""
    outs = {k: {"context": f"$response.{v}", "type": "value", "default": "-"} for k, v in (("v", "tls.version"), ("c", "tls.cipher"), ("a", "remoteAddress"))}
    for high, name in ((ssl.TLSVersion.TLSv1_2, "1.2"), (None, "1.3"), (0, None)):
        t = HTTP if high == 0 else f"https://localhost:{listen(tls=context(high=high))}"
        a = step("a", outputs=outs); b = step("b", "saw", parameters=[{"in": "query", "name": k, "value": f"$steps.a.outputs.{k}"} for k in outs])
        s = run(plan([flow([a, b], [ph()])], ops=[op(), op("saw", "/saw")], target=t), threads=n); same("провалы", s.get("failures"), None)
        cipher = conns[0].cipher[0] if name else "-"; got = {(r.q["v"], r.q["c"], r.q["a"]) for r in reqs if r.path == "/saw"}
        if name == "1.2": got = {(v, "C" if c.startswith("TLS_") else c, a) for v, c, a in got}; cipher = "C"
        same(f"выходы {name}", got, {(name or "-", cipher, "127.0.0.1")})
        rows = links(s).get("tls", {}); same(f"сводка {name}", (sum(rows.values()), {k.split(" ")[0] for k in rows}), (10, {name}) if name else (0, set()))
        s = run(simple(target=t, successCriteria=[{"left": "$response.tls.version", "op": "==", "right": "1.2"}]), threads=n); same(f"условие {name}", s["failed_rate"], 0 if name == "1.2" else 1)
@check
@threads
def bad_certificates(n):
    """У каждой беды сертификата свой код, имена и срок; чужие строки без управляющих символов."""
    def signed(name, ca, *more, subj=None, ext="subjectAltName=DNS:localhost\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\n"):
        open(f"{tmp}/{name}.ext", "w").write(ext); ssl_do("req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj", subj or f"/CN={name}")
        ssl_do("x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key", "-CAcreateserial", "-out", f"{name}.pem", "-extfile", f"{name}.ext", *(more or ("-days", "20")))
    authority = "basicConstraints=critical,CA:TRUE\nkeyUsage=keyCertSign\n"
    signed("late", "ca", "-not_before", "20200101000000Z", "-not_after", "20210203040506Z"); signed("early", "ca", "-not_before", "20400101000000Z", "-not_after", "20410203040506Z")
    leaf("other", "DNS:elsewhere"); root("stranger"); ssl_do("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", "alone.key", "-out", "alone.pem", "-subj", "/CN=alone", "-addext", "subjectAltName=DNS:localhost"); signed("middle", "ca", ext=authority); signed("under", "middle"); signed("foreign", "stranger", ext=authority); signed("strange", "foreign")
    open(f"{tmp}/chain.pem", "w").write(pem("strange.pem") + pem("foreign.pem")); shutil.copy(f"{tmp}/strange.key", f"{tmp}/chain.key")
    signed("nasty", "ca", ext=authority, subj="/CN=bad\n\x1b[31mname" + "/O=" + "x" * 60 + "".join(f"/OU={'y' * 60}{i}" for i in range(5))); signed("child", "nasty")
    want = {"late": ("expired", "CN=late", "CN=ca", "2021-02-03T04:05:06Z"), "early": ("not_yet_valid", "CN=early", "CN=ca", "2041-02-03T04:05:06Z"), "other": ("name_mismatch", "CN=other", "CN=ca", None),
        "alone": ("self_signed", "CN=alone", "CN=alone", None), "under": ("incomplete_chain", "CN=under", "CN=middle", None), "chain": ("unknown_issuer", None, "CN=stranger", None), "child": ("incomplete_chain", "CN=child", None, None)}
    for high in (ssl.TLSVersion.TLSv1_2, None):
        for name, (code, subject, issuer, until) in want.items():
            s = run(simple(target=f"https://localhost:{listen(tls=context(cert=name, high=high))}"), threads=n); [t] = s["failures"][0]["transport"]; c = t["certificate"]
            same(name, (t["code"], t["count"], c["code"], subject in (None, c["subject"]), issuer in (None, c["issuer"]), until in (None, c["not_after"]), len(t["sample"]) <= 200), ("certificate", 10, code, True, True, True, True))
            if any(ord(x) < 32 for v in c.values() for x in v) or max(len(v.encode()) for v in c.values()) > 256: raise AssertionError(c)
            if name == "child": same("чужое имя", "name" in c["issuer"], True)
@check
def names_cli():
    """LOAD/ → план → движок → сводка; нет имени цели — код 6."""
    if not EDGE: return
    p = everywhere("127.0.0.2")
    with Dns("127.0.0.53", {"a.example": ["127.0.0.2"]}) as d:
        s, _ = cli(f"http://a.example:{p}", "  dns: {ttl: 2s, warmup: {connections: 10}}\n", prefix=resolver("127.0.0.53"))
        same("сводка", (s["requests"], s["new_conns"], len(conns), s["dns"][0]["host"]), (100, 0, 10, "a.example"))
        s, text = cli(f"http://gone.example:{p}", "  dns: {ttl: 2s}\n", prefix=resolver("127.0.0.53"), codes=(6,))
        if "gone.example did not resolve" not in text: raise AssertionError(text[-600:])
@check
def tls_cli():
    """LOAD/ с файлами сертификатов → план → движок: свой корень и mTLS, ключ из секрета в выводе не виден."""
    if not EDGE: return
    leaf("ec", "DNS:ec", ca="own"); p = listen(tls=context(cert="inner", client_ca="own"))
    s, text = cli(f"https://localhost:{p}", "  tls: {ca: certs/own.pem, client: {cert: certs/ec.pem, key: {secret: CLIENT_KEY}}}\n", files={"certs/own.pem": pem("own.pem"), "certs/ec.pem": pem("ec.pem")}, secrets=("CLIENT_KEY",), env={"CLIENT_KEY": pem("ec.key")})
    same("сводка", (s["requests"], s["failed_rate"], bool(conns[0].cert), pem("ec.key")[60:100] in text + json.dumps(s)), (100, 0, True, False))

main(sys.argv[2:])

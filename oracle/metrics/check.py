"""Приёмка этапа 3 (сводка, метки, свои метрики, пороги) на живом движке: check.py LOADGEN [имя…]."""
import asyncio, json, os, re, socket, struct, subprocess, sys, tempfile, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from stand import *

@check
def detail_control():
    """3.3: `off` не в итогах, но виден счётчиком и причиной; `basic` без своих гистограмм."""
    two = lambda **off: plan([flow([ph("s", 0, 10, 100)], [step("fast", parameters=q(ms=100)), step("wait", parameters=q(ms=2000, **off), measure="off", successCriteria=[], checks=[])])], requires=["metrics.detail-control"])
    for name, s in threads(two):
        same(f"{name}: запросов", s["requests"], 1000); near(f"{name}: p95", s["latency_ms"]["p95"], 101, 5)
        same(f"{name}: вне итогов", s["unmeasured_steps"], [{"step": "wait", "workflow": "w", "requests": 1000, "failed": 0}])
        same(f"{name}: операции", [o["operation"] for o in s["operations"]], ["fast"])
        same(f"{name}: итерации", s["workflows"][0]["outcomes"]["completed"], 1000)
        if max(p["sent"] for p in s["timeline"]) > 101: raise AssertionError("off попал в ряд")
        same(f"{name}: ушло", len(hits), 2000)
    codes = ",".join(["503"] * 20 + ["200"] * 80)
    bad = lambda: plan([flow([ph("s", 0, 1, 100)], [step("fast"), step("wait", parameters=q(codes=codes, k="x"), measure="off")])])
    for name, s in threads(bad):
        same(f"{name}: доля ошибок", (s["failed_rate"], s.get("failures")), (0, None))
        same(f"{name}: ошибки off", s["unmeasured_steps"][0], {"step": "wait", "workflow": "w", "requests": 100, "failed": 20, "reasons": {"503": 20}})
        same(f"{name}: исход итераций обычный", s["workflows"][0]["outcomes"], {"completed": 80, "failed": 20, "refused": 0, "interrupted": 0})
    s = summary(plan([flow([ph("s", 0, 1, 50)], [step("a", measure="basic"), step("b", measure="full"), step("c")])]))
    rows = {o["operation"]: o for o in s["operations"]}
    same("уровни", [rows[k].get("measure") for k in "abc"], ["basic", "full", None])
    same("гистограммы", [("latency_hist" in rows[k], "timing_hist" in rows[k]) for k in "abc"], [(False, False), (True, True), (True, True)])
    if not rows["a"]["latency_ms"]["p95"] > 0: raise AssertionError("у basic нет перцентилей")
    refused(plan([flow([ph("s", 0, 1, 1)], [step(measure="off")])]), "every step has measure: off")
    refused(plan([flow([ph("s", 0, 1, 1)], [step(measure="none")])]), "measure")
    refused(plan([flow([ph("s", 0, 1, 1)], [step("a", "x", measure="basic"), step("b", "x", measure="full")])]), "different measure")

def slow():
    """Сервер на Go: (программа, порт HTTP/1.1, порт HTTP/2, порт HTTP/2 с рукопожатием 200 мс)."""
    here = os.path.dirname(os.path.abspath(__file__)); exe, cert, key = (f"{tmp}/{x}" for x in ("slow", "cert.pem", "key.pem"))
    subprocess.run(["go", "build", "-o", exe, f"{here}/slow.go"], check=True, env={**os.environ, "GO111MODULE": "off"})
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-keyout", key, "-out", cert], check=True, capture_output=True)
    p = subprocess.Popen([exe, "serve", cert, key], stdout=-1, stderr=subprocess.DEVNULL, text=True)
    return exe, p, *map(int, p.stdout.readline().split())

@check
def phases():
    """3.9: отправка отдельно от ожидания, ожидание соединения в blocked, сумма фаз — всё время."""
    exe, server, h1, h2, late = slow()
    size = 16_000_000; big = {"up": {"method": "POST", "headers": {"Content-Type": "application/json"}, "body": {"kind": "json", "value": "x" * (size - 2)}}}
    def to(url, steps, rate=1, secs=1, ops=None, **f): return plan([flow([ph("s", 0, secs, rate)], steps, **f)], ops, targets={"target": url}, insecureSkipTLSVerify=True)
    def whole(name, s):
        """Сумма фаз каждого примера — его время."""
        for e in s["exemplars"]: near(f"{name}: сумма фаз", sum(e["timing_ms"].values()), e["ms"], 1)
        if not s["exemplars"]: raise AssertionError(f"{name}: примеров нет")
    try:
        for name, url in (("h1", f"http://127.0.0.1:{h1}"), ("h2", f"https://localhost:{h2}")):
            go = json.loads(subprocess.run([exe, "client", f"{url}/up?rate=8000000", str(size)], capture_output=True, text=True, check=True).stdout)
            s = summary(to(url, [step("up", parameters=q(rate=8000000))], ops=big)); t = s["timing_ms"]; print("  ", name, t["send"], t["wait"], "Go", go)
            near(f"{name}: send + wait", t["send"]["med"] + t["wait"]["med"], 2000, 100)
            if t["send"]["med"] < 1400: raise AssertionError(f"{name}: send {t['send']}")
            near(f"{name}: send + wait у Go", t["send"]["med"] + t["wait"]["med"], go["send"] + go["wait"], 5)
            same(f"{name}: версия и p99", (s["timing_version"], sorted(t["send"])), (2, ["med", "p95", "p99"])); whole(name, s)
            s = summary(to(url, [step("up", parameters=q(rate=8000000, early=1))], ops=big))
            same(f"{name}: ранний ответ без wait", "wait" in s["timing_hist"], False)
        for n in (1, 4):
            s = summary(to(f"https://localhost:{late}", [step()], rate=8, secs=1, arrivals={"kind": "open"}, connections="h2-multiplex"), threads=n)
            if n == 1: near("blocked: второй ждёт чужого рукопожатия", s["timing_ms"]["blocked"]["p99"], 78, 12)
            whole(f"late {n}", s)
        for name, s in threads(lambda: plan([flow([ph("s", 0, 2, 100)], [step("a", parameters=q(ms=5)), step("b", parameters=q(ms=5))])])):
            t = {o["operation"]: o for o in s["operations"]}["b"]
            same(f"{name}: готовое соединение", (t["new_conns"], [k for k in ("blocked", "dns", "connect", "tls", "dial", "send") if k in t["timing_ms"]]), (0, []))
    finally: server.kill()

def nginx(conf, tls=False):
    """nginx с одним сервером: (процесс, порт, лог)."""
    d = tempfile.mkdtemp(); log = f"{d}/access.log"; p = free_port()
    os.chmod(d, 0o755)
    if tls: subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-keyout", f"{d}/key.pem", "-out", f"{d}/cert.pem"], check=True, capture_output=True)
    open(f"{d}/big", "w").write("y" * 50000); open(f"{d}/zip", "w").write("z" * 200000)
    open(f"{d}/c", "w").write(f"""user root; worker_processes 1; daemon off; pid {d}/pid; error_log {d}/err;
events {{ worker_connections 4096; }}
http {{ access_log {log} l; log_format l '$connection $ssl_session_reused $status'; client_body_temp_path {d}/b; proxy_temp_path {d}/p; fastcgi_temp_path {d}/f; uwsgi_temp_path {d}/u; scgi_temp_path {d}/s;
server {{ listen {p} {"ssl" if tls else ""}; root {d}; {f"ssl_certificate {d}/cert.pem; ssl_certificate_key {d}/key.pem;" if tls else ""} default_type application/json; {conf} }} }}""".replace(f"access_log {log} l; log_format l '$connection $ssl_session_reused $status';", f"log_format l '$connection $ssl_session_reused $status'; access_log {log} l;"))
    x = subprocess.Popen(["nginx", "-c", f"{d}/c", "-p", d], stderr=subprocess.DEVNULL); wait_port(p)
    return x, p, log
def free_port():
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
def wait_port(p):
    for _ in range(100):
        try: socket.create_connection(("127.0.0.1", p), .2).close(); return
        except OSError: time.sleep(.05)
    raise AssertionError(f"порт {p} не открылся")
def at(url, steps, rate, secs=1, ops=None, wf={}, **x): return plan([flow([ph("s", 0, secs, rate)], steps, **wf)], ops, targets={"target": url}, insecureSkipTLSVerify=True, **x)
def totals(s): return {k: s["traffic"][k] for k in ("body_in", "body_out")}

@check
def bytes_both():
    """3.10: тела точно, провод — как у интерфейса, сжатое и оборванное."""
    post = {"up": {"method": "POST", "headers": {"Content-Type": "application/json"}, "body": {"kind": "json", "value": "x" * 9998}}}
    for name, s in threads(lambda: plan([flow([ph("s", 0, 2, 500)], [step("up", parameters=q(size=50000))])], post)):
        t = s["traffic"]; op_ = s["operations"][0]["traffic"]; n = s["requests"]; same(f"{name}: запросов", (n + s["unsent_dispatch"], len(hits)), (1000, n)); near(f"{name}: ушли почти все", n, 1000, 10)
        same(f"{name}: тела", totals(s), {"body_in": n * 50_000, "body_out": n * 10_000}); same(f"{name}: bytes_in", s["bytes_in"], n * 50_000)
        same(f"{name}: ушло по счёту цели", (op_["wire_out"], t["wire_out"], t["overhead_out"]), (sum(h[5] for h in hits),) * 2 + (0,))
        same(f"{name}: ступень и шаг в ней", (s["stages"][0]["traffic"]["wire_out"], s["stages"][0]["steps"][0]["traffic"]), (op_["wire_out"], totals(s)))
        same(f"{name}: точки складываются в прогон", sum(p["more"].get("bytes_in", 0) for p in s["timeline"] if "more" in p), t["wire_in"])
    async def half(r, w):
        try:
            await r.readuntil(b"\r\n\r\n"); w.write(b"HTTP/1.1 200 OK\r\ncontent-length: 40000\r\n\r\n" + b"x" * 20000); await w.drain()
        except (asyncio.IncompleteReadError, ConnectionError): pass
        w.close()
    s = summary(at(f"http://127.0.0.1:{listen(half)}", [step()], 50)); same("обрыв на половине", (s["traffic"]["body_in"], s["failed_rate"]), (50 * 20000, 1))
    x, p, _ = nginx("gzip on; gzip_types application/json; gzip_min_length 1;")
    try:
        want = len(subprocess.run(["curl", "-s", "-H", "Accept-Encoding: gzip", f"http://127.0.0.1:{p}/zip"], capture_output=True).stdout)
        s = summary(at(f"http://127.0.0.1:{p}", [step("zip")], 20, ops={"zip": {"headers": {"Accept-Encoding": "gzip"}}}))
        same("gzip: сжатый размер", s["traffic"]["body_in"], 20 * want)
        if want > 2000: raise AssertionError(f"ответ не сжат: {want}")
    finally: x.terminate()

def interface():
    for l in open("/proc/net/dev"):
        if l.strip().startswith("lo:"): v = l.split(":")[1].split(); return int(v[0])

@check
def wire():
    """3.10: байты сокетов против TCP: своё сетевое пространство, HTTP/1.1, HTTPS и HTTP/2."""
    if os.environ.get("IN_NETNS") != "1":
        r = subprocess.run(["unshare", "-rn", "sh", "-c", f"ip link set lo up; exec python3 {sys.argv[0]} {B} wire"], env={**os.environ, "IN_NETNS": "1"}, capture_output=True, text=True)
        print(r.stdout, end="")
        if r.returncode: raise AssertionError(r.stdout[-600:] + r.stderr[-600:])
        return
    exe, server, h1, h2, late = slow(); post = {"echo": {"method": "POST", "headers": {"Content-Type": "application/json"}, "body": {"kind": "json", "value": "x" * 9998}}}
    x, tls, _ = nginx("client_max_body_size 1m; location /echo { return 200 '" + "y" * 3000 + "'; }", tls=True)
    try:
        for name, url, mode in (("http/1.1", f"http://127.0.0.1:{h1}", "http1"), ("https/1.1", f"https://localhost:{tls}", "http1"), ("h2", f"https://localhost:{h2}", "h2-multiplex")):
            n0, t0 = interface(), tcp(); s = summary(at(url, [step("echo", parameters=q(size=50000))], 500, 2, ops=post, wf={"connections": mode})); got = tcp()
            wire_ = s["traffic"]["wire_in"] + s["traffic"]["wire_out"]; real = interface() - n0 - 40 * (got - t0) - 12 * (got - t0)
            print("  ", name, s["traffic"], "интерфейс без TCP/IP", real)
            same(f"{name}: тела", totals(s)["body_out"], 10_000_000)
            if s["traffic"]["overhead_in"] > .02 * s["traffic"]["wire_in"]: raise AssertionError(f"{name}: мимо шагов {s['traffic']}")
            near(f"{name}: провод", wire_ / real, 1, .01)
    finally: server.kill(); x.terminate()
def tcp():
    """Сегментов отправлено."""
    a, b = [l.split() for l in open("/proc/net/snmp") if l.startswith("Tcp:")]
    return int(b[a.index("OutSegs")])

@check
def connections():
    """3.11: кто открыл, кто закрыл, кому отказали."""
    x, p, log = nginx("keepalive_requests 10;")
    try:
        one = {"arrivals": {"kind": "closed", "users": 1, "iterations": 1000}}
        s = summary(plan([flow([ph("s", 0, 4, 250)], [step("big")], maxInFlight=1)], targets={"target": f"http://127.0.0.1:{p}"}))
        c = s["connections"]; print("  ", {k: v for k, v in c.items() if v})
        n = s["requests"]; same("открыто", c["opened"], -(-n // 10)); near("закрыл сервер", c["closed_remote"], n // 10, 1); same("повторно", c["reused_requests"], n - c["opened"])
        same("ступень", s["stages"][0]["connections"]["opened"], c["opened"]); same("открытых разом", c["open_max"], 1)
        same("точки", max(q_.get("open_conns", 0) for q_ in s["timeline"]), 1)
    finally: x.terminate()
    dead = free_port()
    for n in (1, 4):
        s = summary(at(f"http://127.0.0.1:{dead}", [step()], 100), threads=n); c = s["connections"]
        same(f"закрытый порт {n}", (c["refused"], c["opened"], c["by_address"][0]["refused"], c["by_address"][0]["requests"]), (100, 0, 100, 0))
    x, p, log = nginx("", tls=True)
    try:
        s = summary(at(f"https://localhost:{p}", [step("big")], 50, wf={"connections": "per-iteration"})); c = s["connections"]; time.sleep(.2)
        lines = [l.split() for l in open(log)]
        same("рукопожатия по логу nginx", (c["tls_full"], c["tls_resumed"]), (len({l[0] for l in lines if l[1] == "."}), sum(l[1] == "r" for l in lines)))
        same("закрыли мы", (c["closed_local"], c["closed_remote"], c["reset"]), (50, 0, 0))
        if not c["tls_ms"]["p95"] > 0: raise AssertionError("нет времени TLS")
    finally: x.terminate()
    async def rst(r, w):
        try: await r.readuntil(b"\r\n\r\n")
        except (asyncio.IncompleteReadError, ConnectionError): pass
        w.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)); w.close()
    s = summary(at(f"http://127.0.0.1:{listen(rst)}", [step()], 50)); same("обрыв посреди запроса", (s["connections"]["reset"], s["connections"]["closed_remote"]), (50, 0))
    s = summary(plan([flow([ph("s", 0, 1, 50)], [step(parameters=q(close=1))])])); same("Connection: close цели", (s["connections"]["closed_remote"], s["connections"]["closed_local"]), (50, 0))
    s = summary(plan([flow([ph("s", 0, 1, 50)], [step()])], {"a": {"headers": {"Connection": "close"}}})); c = s["connections"]; same("наш Connection: close", (c["closed_local"], c["closed_remote"]), (50, 0))

@check
def breakdown():
    """3.12: коды, причины, фазы и байты по секундам."""
    begin = [0.]
    async def h(r, w):
        try:
            while True:
                await r.readuntil(b"\r\n\r\n"); now = time.monotonic(); begin[0] = begin[0] or now
                w.write(b"HTTP/1.1 503 X\r\ncontent-length: 2\r\n\r\n{}" if 3 <= now - begin[0] < 5 else b"HTTP/1.1 200 X\r\ncontent-length: 2\r\n\r\n{}")
        except (asyncio.IncompleteReadError, ConnectionError): pass
    p = listen(h)
    def make(): begin[0] = 0; return at(f"http://127.0.0.1:{p}", [step()], 50, 8)
    for name, s in threads(make):
        pts = [x for x in s["timeline"] if "more" in x and sum(x["more"]["status"])]
        bad = [x["t_s"] for x in pts if x["more"]["status"][3]]
        if not set(bad) <= {2, 3, 4, 5} or not {3, 4} <= set(bad): raise AssertionError(f"{name}: 5xx в точках {bad}")
        same(f"{name}: причина", [list(x["more"]["reasons"]) for x in pts if x["more"]["status"][3]], [["503"]] * len(bad))
        same(f"{name}: сумма", sum(sum(x["more"]["status"]) for x in pts), s["requests"])
        same(f"{name}: фазы", sorted(pts[1]["more"]["phases"])[-2:], ["receive", "wait"] if "connect" not in pts[1]["more"]["phases"] else ["receive", "wait"])
    s = summary(at(f"http://127.0.0.1:{free_port()}", [step()], 30)); same("без ответа", s["timeline"][0]["more"]["status"], [0, 0, 0, 0, s["timeline"][0]["sent"]])

def ws_frame(op, data): return bytes([0x80 | op, len(data)]) + data
def ws_server(how):
    """`how(номер)` — код закрытия, 0 — кадр без кода, None — обрыв."""
    import base64, hashlib
    n = [0]
    async def h(r, w):
        try:
            head = (await r.readuntil(b"\r\n\r\n")).decode(); key = re.search(r"(?i)sec-websocket-key: (\S+)", head)[1]
            w.write(("HTTP/1.1 101 S\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode() + "\r\n\r\n").encode())
            k = n[0]; n[0] += 1; code = how(k); w.write(ws_frame(1, b'{"hi":1}')); await w.drain(); await asyncio.sleep(.02)
            if code is not None: w.write(ws_frame(8, struct.pack(">H", code) if code else b"")); await w.drain(); await asyncio.sleep(.05)
        except (asyncio.IncompleteReadError, ConnectionError): pass
        w.close()
    return listen(h)

@check
def websocket():
    """3.13: коды закрытия; ping меряет автомат в тестах сессии."""
    for n in (1, 4):
        p = ws_server(lambda k: [1011, 1011, None][k % 3] if k < 15 else 0)
        s = summary(at(f"http://127.0.0.1:{p}", [step(websocket={"messages": [{"expect": {"pointer": "/never", "present": True}, "timeoutMs": 5000}]})], 20), threads=n)
        w = s["websocket"]; same(f"коды {n}", w["closed"], {"r1005": 5, "r1006": 5, "r1011": 10}); same("полезная нагрузка", s["traffic"]["body_in"], 20 * 8)
        same("ping пуст", [k for k in w if k.startswith("ping")], [])

@check
def server_timing():
    """3.14: имена, кривые `dur`, предел восьми имён на 1 и 4 потоках; без `serverTiming` полей нет."""
    head = 'db;dur=53.2, cache;desc="x, y";dur=0.1, miss, app;dur=abc'
    make = lambda h, **x: lambda: plan([flow([ph("s", 0, 1, 100)], [step(parameters=q(**{"h__Server-Timing": h}), **x)])], requires=["metrics.server-timing"])
    for name, s in threads(make(head, serverTiming=True)):
        rows = {r["name"]: r for r in s["server_timing"]}
        same(f"{name}: имена", {k: r["n"] for k, r in rows.items()}, {"cache": 100, "db": 100}); same(f"{name}: кривые", s["server_timing_invalid"], 100)
        near(f"{name}: db", rows["db"]["med_ms"], 53.2, .4); near(f"{name}: cache", rows["cache"]["med_ms"], .1, .002)
    many = ", ".join(f"m{i};dur={i}" for i in range(20))
    got = [[(r["name"], r["n"]) for r in s["server_timing"]] for _, s in threads(make(many, serverTiming=True))]
    same("восемь имён", len(got[0]), 8); same("одни и те же на 1 и 4 потоках", got[0], got[1])
    s = summary(make(head)()); same("без настройки", [k for k in s if k.startswith("server_timing")], [])

@check
def hops():
    """3.15: каждый ответ цепочки своей строкой, шаг — один запрос на цепочку."""
    chain = {"http": {"redirects": {"max": 5}}}
    make = lambda: plan([flow([ph("s", 0, 4, 250)], [step(parameters=q(codes="302", ms=100, to="/b?ms=50"), **chain)])])
    for name, s in threads(make):
        same(f"{name}: запросов", (s["requests"], len(hits)), (1000, 2000)); near(f"{name}: p50 шага", s["latency_ms"]["med"], 151, 8)
        rows = s["hops"]; same(f"{name}: строки", [(r["hop"], r["requests"], r["statuses"], "kind" in r) for r in rows], [(1, 1000, {"302": 1000}, False), (2, 1000, {"200": 1000}, False)])
        near(f"{name}: первый ответ", rows[0]["med_ms"], 100, 6); near(f"{name}: второй", rows[1]["med_ms"], 50, 6)
    loop = lambda: plan([flow([ph("s", 0, 1, 20)], [step(parameters=q(codes="302", to="/a?codes=302&k=z&to=/c%3Fcodes=302%26to=/d%3Fcodes=302%2526to=/e"), http={"redirects": {"max": 2}})])])
    s = summary(loop()); same("предел переходов", ([r["hop"] for r in s["hops"]], s["failures"][0]["reasons"]), ([1, 2, 3], {"redirect_limit": 20}))
    s = summary(plan([flow([ph("s", 0, 1, 20)], [step()])])); same("без переходов", "hops" in s, False)

def hidden(**values):
    """Файл секретов для прогона."""
    name = f"{tmp}/secrets.json"
    with open(os.open(name, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f: json.dump(values, f)
    return ("--secrets", name)

def tiers(rate=250, dur=4, labels={"tier": "$inputs.tier"}, params=None, values=None, **x):
    """1000 итераций, 80 % free и 20 % premium по порядку строк таблицы."""
    s = step(parameters=params or [{"in": "query", "name": "echo", "value": "$inputs.tier"}], labels=labels)
    names = sorted(labels); needs = ["metrics.cardinality", "metrics.labels"] + x.pop("needs", [])
    return plan([flow([ph("s", 0, dur, rate)], [s], inputs={"tier": {"kind": "row", "data": "tier", "order": "sequential"}})], requires=needs, data={"tier": ["free"] * 4 + ["premium"]},
        labels=[{"name": n, **({"values": values[n]} if values and n in values else {})} for n in names], **x)

@check
def labels():
    """3.6: счёт строк точно, перцентиль строки — как у отдельного прогона, `_none`, `_invalid`, `_secret`."""
    slow = [{"in": "query", "name": "ms", "value": "$inputs.ms"}]
    def make(): 
        p = tiers(params=slow); w = p["workflows"][0]; w["program"]["inputs"]["ms"] = {"kind": "row", "data": "ms", "order": "sequential"}; p["data"]["ms"] = ["10"] * 4 + ["60"]
        return p
    for name, s in threads(make):
        l = s["labels"][0]; same(f"{name}: набор", (l["of"], l["kind"], l["names"], "other" in l), ("a", "step", ["tier"], False))
        rows = {r["v"][0]: r for r in l["rows"]}; same(f"{name}: строки", {k: (r["requests"], r["failed"]) for k, r in rows.items()}, {k: (n, 0) for k, n in collections.Counter("premium" if h[3]["ms"] == "60" else "free" for h in hits).items()})
        near(f"{name}: free p50", rows["free"]["p50_ms"], 11, 3); near(f"{name}: premium p50", rows["premium"]["p50_ms"], 61, 4)
    # Объявленный список: незнакомое значение — в `_other`.
    l = summary(tiers(values={"tier": ["free"]}))["labels"][0]; sent = collections.Counter(h[3]["echo"] for h in hits); same("объявлено", ([(r["v"], r["pinned"], r["requests"]) for r in l["rows"]], l["other"]["requests"]), ([(["free"], True, sent["free"])], sent["premium"]))
    # Нет значения, список, секрет.
    p = plan([flow([ph("s", 0, 1, 50)], [step("a"), step("b", labels={"x": "$steps.c.outputs.late", "y": "$steps.a.outputs.list", "z": "$inputs.token"}), step("c", outputs={"late": "$statusCode"})], inputs={"token": {"kind": "secret", "name": "TOKEN"}})],
        requires=["metrics.labels"], labels=[{"name": n} for n in "xyz"], inputSecretEnvironment={"TOKEN": "CAPACITYLAB_SECRET_0"}, requiredSecretEnv=["CAPACITYLAB_SECRET_0"])
    p["workflows"][0]["program"]["steps"][0]["outputs"] = {"list": "$response.body"}
    r = run(p, args=hidden(CAPACITYLAB_SECRET_0="s3cr3t-value-42"))[0]; same("особые значения", [(x["v"], x["requests"]) for x in r[0]["labels"][0]["rows"]], [(["_none", "_invalid", "_secret"], 50)])
    same("секрета нет нигде", "s3cr3t" in json.dumps(r[0]) + r[2] + r[3], False)
    s = summary(plan([flow([ph("s", 0, 1, 20)], [step()])])); same("без меток", "labels" in s, False)

@check
def label_plan():
    """3.6: план с лишними метками, чужим именем и слишком длинным списком отвергнут."""
    def bad(why, labels, declared): refused(plan([flow([ph("s", 0, 1, 1)], [step(labels=labels)])], labels=declared), why)
    d = lambda *n: [{"name": x} for x in n]
    bad("at most 4", {c: "1" for c in "abcde"}, d(*"abcde")); bad("not in the labels", {"tier": "1"}, []); bad("bad", {"Tier": "1"}, d("Tier"))
    bad("at most 64", {"tier": "1"}, [{"name": "tier", "values": [str(i) for i in range(100)]}])

@check
def custom():
    """3.7: 1…1000 из ответа: сумма, перцентили, крайние; одинаково на 1 и 4 потоках и в двух частях."""
    metrics = [{"name": "total", "kind": "counter"}, {"name": "size", "kind": "histogram", "unit": "By"}, {"name": "level", "kind": "gauge"}, {"name": "big", "kind": "rate"}, {"name": "bad", "kind": "counter"}]
    def make():
        body = "$response.body#/echo"
        s = step(parameters=[{"in": "query", "name": "echo", "value": "$inputs.n"}], record=[{"metric": "total", "value": body}, {"metric": "size", "value": body}, {"metric": "level", "value": body},
            {"metric": "big", "value": "$response.body#/id", "op": "==", "right": 7}, {"metric": "bad", "value": "$response.body#/ok"}, {"metric": "total", "value": "$statusCode", "labels": {"tier": "$inputs.n"}, "on": "always"}][:5])
        return plan([flow([ph("s", 0, 2, 500)], [s], inputs={"n": {"kind": "row", "data": "n", "order": "sequential"}})], requires=["metrics.custom"], metrics=metrics, data={"n": [str(i) for i in range(1, 1001)]})
    seen_ = []
    for name, s in threads(make):
        c = {x["name"]: x["value"] for x in s["custom"]}; same(f"{name}: сумма", (c["total"]["count"], c["total"]["sum"]), (1000, 500500))
        near(f"{name}: p50", c["size"]["p50"], 500, 3); same(f"{name}: крайние", (c["level"]["min"], c["level"]["max"]), (1, 1000)); same(f"{name}: доля", (c["big"]["true"], c["big"]["count"]), (1000, 1000))
        same(f"{name}: не число", (c["bad"].get("invalid"), c["bad"]["count"], s["failed_rate"]), (1000, 0, 0)); same(f"{name}: ряд", sum(p["metric_n"][0] for p in s["timeline"]), 1000)
        near(f"{name}: сумма ряда", sum(p["metric_sum"][0] for p in s["timeline"]), 500500, 0); seen_.append([{k: v for k, v in x["value"].items() if not k.startswith("last")} for x in s["custom"]])
    same("потоки", seen_[0], seen_[1])

@check
def record_rules():
    """3.7: провалившийся шаг пишет только с `on: always`; каждый десятый ответ — не число; метка у записи."""
    s = step(parameters=q(codes="200,500", k="r"), record=[{"metric": "ok", "value": "$statusCode"}, {"metric": "all", "value": "$statusCode", "on": "always", "labels": {"code": "$statusCode"}}], successCriteria=[{"left": "$statusCode", "op": "==", "right": 200}])
    r = summary(plan([flow([ph("s", 0, 1, 100)], [s])], requires=["metrics.custom", "metrics.labels"], labels=[{"name": "code"}], metrics=[{"name": "ok", "kind": "counter"}, {"name": "all", "kind": "counter"}]))
    c = {x["name"]: x["value"] for x in r["custom"]}; same("успешные и все", (c["ok"]["count"], c["all"]["count"]), (50, 100))
    l = r["labels"][0]; same("метка записи", (l["of"], l["kind"], sorted((x["v"][0], x["requests"], x["value"]["sum"]) for x in l["rows"])), ("all", "metric", [("200", 50, 10000), ("500", 50, 25000)]))
    p = lambda **x: plan([flow([ph("s", 0, 1, 1)], [step(record=[{"metric": "z", "value": "$statusCode"}])])], **x)
    refused(p(metrics=[{"name": "y", "kind": "counter"}]), "not in the metrics"); refused(p(metrics=[{"name": "z", "kind": "trend"}]), "one of counter")

@check
def metadata():
    """3.8: пример самого медленного запроса несёт то, что видел сервер; секрет скрыт; девятое поле — ошибка."""
    s = step(parameters=q(ms="5") + [{"in": "query", "name": "echo", "value": "$inputs.n"}], metadata={"order": "$response.body#/echo", "secret": "$inputs.token"})
    p = plan([flow([ph("s", 0, 1, 100)], [s], inputs={"n": {"kind": "uuid"}, "token": {"kind": "secret", "name": "TOKEN"}})], requires=["metrics.metadata"], inputSecretEnvironment={"TOKEN": "CAPACITYLAB_SECRET_0"}, requiredSecretEnv=["CAPACITYLAB_SECRET_0"])
    r = run(p, args=hidden(CAPACITYLAB_SECRET_0="s3cr3t-value-42"))[0]; ex = r[0]["exemplars"]; sent = {h[3]["echo"] for h in hits}
    same("у каждого примера", (len(ex) > 0, all(e["metadata"]["order"] in sent and e["iteration"] > 0 for e in ex)), (True, True)); same("секрет", ("s3cr3t" in json.dumps(r[0]), ex[0]["metadata"]["secret"][:9]), (False, "[redacted"))
    refused(plan([flow([ph("s", 0, 1, 1)], [step(metadata={f"m{i}": "1" for i in range(9)})])]), "at most 8")

@check
def spoken_otlp():
    """3.6–3.8 в OTLP: метка у рядов и span, четыре вида метрик, метаданные только у span, секрет скрыт."""
    tel, flags, got, spans = otlp(); body = "$response.body#/echo"
    kinds = {"total": "counter", "size": "histogram", "level": "gauge", "big": "rate"}
    s = step(parameters=[{"in": "query", "name": "echo", "value": "$inputs.n"}], labels={"tier": "gold", "key": "$inputs.token"}, metadata={"order": body, "secret": "$inputs.token"},
        record=[{"metric": m, "value": body, "labels": {"tier": "gold"}} for m in ("total", "size", "level")] + [{"metric": "big", "value": "$response.body#/id", "op": "==", "right": 7}])
    p = plan([flow([ph("s", 0, 2, 50)], [s], inputs={"n": {"kind": "row", "data": "n", "order": "sequential"}, "token": {"kind": "secret", "name": "TOKEN"}})], data={"n": [str(i) for i in range(1, 101)]}, telemetry=tel,
        labels=[{"name": "tier"}, {"name": "key"}], metrics=[{"name": m, "kind": k, **({"unit": "By"} if m == "size" else {})} for m, k in kinds.items()], inputSecretEnvironment={"TOKEN": "CAPACITYLAB_SECRET_0"}, requiredSecretEnv=["CAPACITYLAB_SECRET_0"])
    r = run(p, args=(*flags, *hidden(CAPACITYLAB_SECRET_0="s3cr3t-value-42")))[0]; same("экспорт", (sum(r[0]["otlp"]["dropped"].values()), r[0]["otlp"].get("last_error")), (0, None))
    value = lambda name: sum(x[3].as_double or x[3].as_int for x in points(got, name))
    same("суммы", (value("custom.total"), value("custom.big"), value("custom.big.true")), (5050, 100, 100))
    size = points(got, "custom.size"); same("гистограмма", (size[0][0], size[0][1], sum(x[3].count for x in size), sum(x[3].sum for x in size)), ("exponential_histogram", "By", 100, 5050))
    same("gauge", (points(got, "custom.level")[0][0], points(got, "custom.level")[-1][3].as_double), ("gauge", 100)); same("метка записи", points(got, "custom.total")[0][2]["capacitylab.label.tier"], "gold")
    marked = [x[2] for r in got for a in r.resource_metrics for b in a.scope_metrics for m in b.metrics for x in points([r], m.name) if "capacitylab.label.key" in x[2]]
    same("метка запроса", (len(marked) > 0, {(m["capacitylab.label.tier"], m["capacitylab.label.key"]) for m in marked}), (True, {("gold", "_secret")}))
    own = [attrs(x) for x in spans if "capacitylab.meta.order" in attrs(x)]; same("метаданные span", (len(own), {a["capacitylab.meta.order"] for a in own}), (100, {h[3]["echo"] for h in hits}))
    same("секрета нет", any(b"s3cr3t" in x.SerializeToString() for x in [*got, *spans]), False)

main()

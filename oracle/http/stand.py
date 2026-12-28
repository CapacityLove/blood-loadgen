"""Стенд сверок HTTP-клиента: сервер HTTP/1.1 и HTTP/2 (с TLS и без), который помнит всё, что пришло, и запуск планов.

Нужен пакет h2 (pip install h2) и openssl. Сервер разбирает запросы сам: заголовки остаются в том виде и порядке, как на проводе."""
import asyncio, collections, hashlib, json, os, ssl, subprocess, sys, tempfile, threading, urllib.parse
try: import h2.config, h2.connection, h2.events, h2.exceptions, h2.settings
except ImportError: sys.exit("СБОЙ: нужен пакет Python h2 (pip install h2)")

B = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else "loadgen"
tmp = tempfile.mkdtemp(dir=os.environ.get("WORK") and (os.makedirs(os.environ["WORK"], exist_ok=True) or os.environ["WORK"]))
loop = asyncio.new_event_loop()
threading.Thread(target=loop.run_forever, daemon=True).start()
def on_loop(c): return asyncio.run_coroutine_threadsafe(c, loop).result(30)
now = loop.time

reqs = []   # запросы по порядку прихода
conns = []  # соединения
seen = collections.Counter()
routes = {}
def route(path):
    def put(f): routes[path] = f; return f
    return put

class Conn:
    def __init__(self, port, w):
        self.port, self.at, self.closed, self.proto, self.resets, self.n, self.data = port, now(), None, "h1", [], 0, 0
        s = w.get_extra_info("ssl_object")
        self.tls = s and s.version(); self.sni = getattr(s, "wanted", None); self.cert = s and s.getpeercert(); self.cipher = s and s.cipher()
        self.peer = w.get_extra_info("peername"); self.sock = w.get_extra_info("sockname"); conns.append(self)
class Req:
    def __init__(self, conn, method, target, headers, body=b""):
        self.conn, self.method, self.target, self.headers, self.body, self.at = conn, method, target, headers, body, now()
        u = urllib.parse.urlsplit(target); self.path, self.q, self.port = u.path, dict(urllib.parse.parse_qsl(u.query, True)), conn.port
        self.early = b""; self.data_at = 0; conn.n += 1
    def all(self, name): return [v for k, v in self.headers if k.lower() == name]
    def h(self, name): return next(iter(self.all(name)), None)

class H1:
    """Ответ HTTP/1.1; `raw` — произвольные байты."""
    def __init__(self, w): self.w, self.chunked, self.over = w, False, False
    async def raw(self, b): self.w.write(b); await self.w.drain()
    async def head(self, status, headers=(), length=None):
        self.chunked = length is None and status not in (204, 304) and status >= 200
        more = [("transfer-encoding", "chunked")] if self.chunked else [("content-length", str(length))] if length is not None else []
        await self.raw((f"HTTP/1.1 {status} X\r\n" + "".join(f"{k}: {v}\r\n" for k, v in [*headers, *more]) + "\r\n").encode())
    async def data(self, b): await self.raw(b"%x\r\n%s\r\n" % (len(b), b) if self.chunked else b)
    async def end(self):
        if self.chunked: await self.raw(b"0\r\n\r\n")
    async def send(self, status=200, headers=(), body=b"{}"):
        await self.head(status, headers, None if status in (204, 304) else len(body))
        if body and status not in (204, 304): await self.raw(body)
    def close(self): self.over = True; self.w.close()
class H2:
    def __init__(self, link, stream): self.link, self.stream = link, stream
    async def head(self, status, headers=(), length=None):
        self.link.c.send_headers(self.stream, [(":status", str(status)), *((k.lower(), v) for k, v in headers), *([("content-length", str(length))] if length is not None else [])]); await self.link.flush()
    async def data(self, b):
        while b:
            n = min(self.link.c.local_flow_control_window(self.stream), self.link.c.max_outbound_frame_size, len(b))
            if n <= 0: self.link.window.clear(); await self.link.window.wait(); continue
            self.link.c.send_data(self.stream, b[:n]); b = b[n:]; await self.link.flush()
    async def end(self): self.link.c.end_stream(self.stream); await self.link.flush()
    async def send(self, status=200, headers=(), body=b"{}"):
        await self.head(status, headers, None if status in (204, 304) else len(body))
        if status not in (204, 304): await self.data(body)
        await self.end()
    def reset(self, code=2): self.link.c.reset_stream(self.stream, code); self.link.w.write(self.link.c.data_to_send())
    def close(self): self.link.w.close()

async def plain(req, rep):
    """Ответ по параметрам: `ms` — задержка, `codes` — статусы по кругу, `size` — байт в теле."""
    if req.q.get("ms"): await asyncio.sleep(int(req.q["ms"]) / 1000)
    codes = req.q.get("codes", "200").split(","); seen[req.q.get("k")] += 1
    body = b"x" * int(req.q["size"]) if "size" in req.q else b'{"ok":true,"id":7}'
    await rep.send(int(codes[(seen[req.q.get("k")] - 1) % len(codes)]), [("content-type", "application/json")], body)

class Link:
    """Соединение HTTP/2: каждый запрос отвечает в своей задаче."""
    def __init__(self, conn, w, opts):
        self.conn, self.w, self.window = conn, w, asyncio.Event()
        self.c = h2.connection.H2Connection(h2.config.H2Configuration(client_side=False, header_encoding="utf-8", validate_inbound_headers=False, normalize_inbound_headers=False))
        self.c.local_settings = h2.settings.Settings(client=False, initial_values={h2.settings.SettingCodes.MAX_CONCURRENT_STREAMS: opts.get("streams", 100), h2.settings.SettingCodes.INITIAL_WINDOW_SIZE: 1 << 20})
    async def flush(self): self.w.write(self.c.data_to_send()); await self.w.drain()
    async def run(self, r, first=b""):
        self.conn.proto = "h2"; self.c.initiate_connection(); await self.flush()
        open_, tasks, data = {}, {}, first
        while data or (data := await r.read(65536)):
            for e in self.c.receive_data(data):
                if isinstance(e, h2.events.RequestReceived):
                    p = dict(e.headers); q = Req(self.conn, p[":method"], p.get(":path", ""), [(k, v) for k, v in e.headers]); q.stream = e.stream_id; open_[e.stream_id] = q
                    if hook := routes.get(("head2", q.path)): asyncio.ensure_future(hook(q, H2(self, e.stream_id)))
                    if not hasattr(self.conn, "windows"): self.conn.windows = (self.c.remote_settings.initial_window_size, self.c.outbound_flow_control_window)
                elif isinstance(e, h2.events.DataReceived): d = open_[e.stream_id]; d.data_at = d.data_at or now(); d.body += e.data; self.conn.data += len(e.data); self.c.acknowledge_received_data(e.flow_controlled_length, e.stream_id)
                elif isinstance(e, h2.events.StreamEnded): reqs.append(open_[e.stream_id]); tasks[e.stream_id] = asyncio.ensure_future(answer(open_[e.stream_id], H2(self, e.stream_id)))
                elif isinstance(e, h2.events.StreamReset): self.conn.resets.append((e.stream_id, int(e.error_code))); e.stream_id in tasks and tasks[e.stream_id].cancel()
                elif isinstance(e, (h2.events.WindowUpdated, h2.events.RemoteSettingsChanged)): self.window.set()
            await self.flush(); data = b""
async def answer(req, rep):
    try: await (routes.get(req.path) or next((f for p, f in routes.items() if str(p).endswith("/*") and req.path.startswith(p[:-1])), plain))(req, rep)
    except (ConnectionError, OSError, h2.exceptions.ProtocolError): pass

async def body_of(r, w, head):
    get = lambda name: next((v for k, v in head if k.lower() == name), None)
    if get("transfer-encoding") == "chunked":
        out = b""
        while n := int((await r.readline()).split(b";")[0], 16): out += await r.readexactly(n); await r.readline()
        await r.readline(); return out
    return await r.readexactly(int(get("content-length") or 0))
def serving(port_of, opts):
    async def serve(r, w):
        conn = Conn(port_of(), w)
        try:
            if opts.get("mute"): await r.read(); return
            s = w.get_extra_info("ssl_object")
            if s and s.selected_alpn_protocol() == "h2": return await Link(conn, w, opts).run(r)
            while True:
                text = (await r.readuntil(b"\r\n\r\n")).decode("latin-1"); lines = text.split("\r\n")
                if lines[0] == "PRI * HTTP/2.0" and opts.get("old"): return w.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n") if opts["old"] == "text" else None
                if lines[0] == "PRI * HTTP/2.0": return await Link(conn, w, opts).run(r, text.encode())
                method, target, _ = lines[0].split(" ", 2); headers = [tuple(x.split(": ", 1)) if ": " in x else (x.rstrip(":"), "") for x in lines[1:-2]]
                req, rep = Req(conn, method, target, headers), H1(w); req.raw = text; req.reader = r
                hook = routes.get(("head", req.path))
                if hook and await hook(req, rep): return
                req.body = await body_of(r, w, headers); reqs.append(req)
                await answer(req, rep)
                if rep.over: return
        except (asyncio.IncompleteReadError, ConnectionError, OSError, h2.exceptions.ProtocolError): pass
        finally: conn.closed = now(); w.close()
    return serve
def listen(tls=None, host="127.0.0.1", port=0, **opts):
    """Новый порт: `tls` — ssl.SSLContext; mute — принять и молчать; streams — предел потоков HTTP/2."""
    box = []
    server = on_loop(asyncio.start_server(serving(lambda: box[0], opts), host, port, backlog=4096, ssl=tls)); box.append(server.sockets[0].getsockname()[1])
    return box[0]

# Сертификаты: ca — корень, server — localhost и *.test, client — для mTLS, alien — чужой корень.
def ssl_do(*a): subprocess.run(["openssl", *a], check=True, capture_output=True, cwd=tmp)
def leaf(name, san, ca="ca", days="20"):
    open(f"{tmp}/{name}.ext", "w").write(f"subjectAltName={san}\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\n")
    ssl_do("req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj", f"/CN={name}")
    ssl_do("x509", "-req", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key", "-CAcreateserial", "-out", f"{name}.pem", "-days", days, "-extfile", f"{name}.ext")
def root(name): ssl_do("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", f"{name}.key", "-out", f"{name}.pem", "-subj", f"/CN={name}", "-days", "30")
root("ca"); leaf("server", "DNS:localhost,DNS:*.test,IP:127.0.0.1"); leaf("client", "DNS:client")
def context(alpn=("h2", "http/1.1"), cert="server", low=None, high=None, ciphers=None, client_ca=None):
    c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); c.load_cert_chain(f"{tmp}/{cert}.pem", f"{tmp}/{cert}.key")
    if alpn: c.set_alpn_protocols(list(alpn))
    if low: c.minimum_version = low
    if high: c.maximum_version = high
    if ciphers: c.set_ciphers(ciphers)
    if client_ca: c.verify_mode = ssl.CERT_REQUIRED; c.load_verify_locations(f"{tmp}/{client_ca}.pem")
    def name(s, wanted, _): s.wanted = wanted
    c.sni_callback = name
    return c

port, tls_port = listen(), listen(tls=context())
HTTP, HTTPS = f"http://127.0.0.1:{port}", f"https://localhost:{tls_port}"

def step(id="a", operation="ok", **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def together(steps, id="w"):
    """Программа с потоком управления: все шаги итерации стартуют разом."""
    leaf = lambda s: f"{id}_{s[:20]}_{hashlib.sha256(json.dumps([id, s], separators=(',', ':')).encode()).hexdigest()}"
    controls = {"maxVisits": 100, "schedule": {"kind": "dependencies", "steps": []}, "repetition": {"kind": "once"}, "beforeSeconds": 0, "afterSeconds": 0, "onSuccess": [], "onFailure": []}
    nodes = [{"kind": "request", "request": s, "successCriteria": [], "controls": controls} for s in steps]
    limits = {"maxRequests": 1000, "maxTransitions": 10000, "maxDepth": 16, "maxConcurrency": 32, "maxDurationSeconds": 300, "maxValueBytes": 65536, "maxDataBytes": 1 << 20}
    return {"id": id, "name": id, "steps": [{**s, "stepId": leaf(s["stepId"]), "maxExecutions": 1000} for s in steps],
        "program": {"entry": id, "workflows": {id: {"inputs": {}, "inputSchema": {"type": "object", "properties": {}}, "steps": nodes, "outputs": {}}}, "limits": limits}}
def q(**kw): return [{"in": "query", "name": k, "value": v} for k, v in kw.items()]
def ph(id="s", after=0, dur=1, rate=10, **x): return {"id": id, "startsAfterSeconds": after, "durationSeconds": dur, "startRateMilli": int(rate * 1000), "rateMilli": int(rate * 1000), **x}
def op(id="ok", path="/ok", method="GET", **x): return {"id": id, "method": method, "path": path, "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": [], **x}
def flow(steps, phases=None, id="w", inputs=None, **x):
    program = {"id": id, "name": id, "steps": steps, **({"inputs": inputs} if inputs else {})}
    return {"id": id, "deploymentId": "target", "operationId": steps[0]["operationId"] if steps else "", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 5, "phases": phases or [ph()], "program": program, **x}
def plan(flows, ops=None, target=HTTP, **x):
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": target}, "operations": ops or [op()], "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": flows, **x}
def simple(http=None, ops=None, target=HTTP, rate=10, dur=1, more=None, **kw):
    """План из одного шага с настройками `http`."""
    ops = ops or [op()]
    return plan([flow([step(operation=ops[0]["id"], **({"http": http} if http else {}), **kw)], [ph(dur=dur, rate=rate)])], ops=ops, target=target, **(more or {}))
async def one(i, p, threads, prefix, args, stop):
    a, s = f"{tmp}/{i}.json", f"{tmp}/{i}.out.json"
    json.dump(p, open(a, "w"))
    proc = await asyncio.create_subprocess_exec(*prefix, B, "run", "--plan", a, "--summary", s, "--run-id", "same", "--ca-cert", f"{tmp}/ca.pem", *args, stdout=-1, stderr=-1, env={**os.environ, "LOADGEN_THREADS": str(threads)})
    if stop: asyncio.get_running_loop().call_later(stop, proc.terminate)
    out, err = await proc.communicate()
    got = json.load(open(s)) if os.path.exists(s) else {}
    if os.path.exists(s): os.remove(s)
    return got, proc.returncode, out.decode(), err.decode()
def runs(*plans, threads=1, prefix=(), args=(), stop=0):
    """Прогоны разом: [(сводка, код, stdout, stderr)]. `reqs` и `conns` — только этих прогонов."""
    reqs.clear(); conns.clear(); seen.clear()
    async def all(): return await asyncio.gather(*(one(i, p, threads, prefix, args, stop) for i, p in enumerate(plans)))
    return asyncio.run(all())
def run(p, **x):
    s, code, out, err = runs(p, **x)[0]
    if not s.get("requests") and "refused" not in x: assert s and s.get("duration_s", 1), f"прогона не было: {code} {out[-1500:]} {err[-1500:]}"
    return s
def refuses(p, why):
    s, code, out, err = runs(p)[0]
    if code == 0 or why not in out + err: raise AssertionError(f"план принят или отказ другой: {code} {out} {err}")
def threads(f):
    """Случай на одном и на четырёх потоках."""
    def both():
        for n in (1, 4): f(n)
    both.__name__, both.__doc__ = f.__name__, f.__doc__
    return both
def names(**hosts):
    """Обёртка с своим /etc/hosts: имя (точки — подчёркиваниями) → адреса."""
    p = f"{tmp}/hosts{len(os.listdir(tmp))}"
    open(p, "w").write("127.0.0.1 localhost\n" + "".join(f"{a} {n.replace('_', '.')}\n" for n, l in hosts.items() for a in l.split()))
    return ("unshare", "-m", "sh", "-c", 'mount --bind "$0" /etc/hosts && exec "$@"', p)
def resolver(ip):
    p = f"{tmp}/resolv{len(os.listdir(tmp))}"; open(p, "w").write(f"nameserver {ip}\noptions timeout:30 attempts:1\n")
    return ("unshare", "-m", "sh", "-c", 'mount --bind "$0" /etc/resolv.conf && exec "$@"', p)
def faults(s): return {(t["code"], t["phase"]): t["count"] for f in s.get("failures", []) for t in f.get("transport", [])}
def reasons(s): return {f["operation"]: f["reasons"] for f in s.get("failures", [])}
checks = {}
def check(f): checks[f.__name__] = f; return f
def same(name, got, want):
    if got != want: raise AssertionError(f"{name}: {got!r}, а нужно {want!r}")
def near(name, got, want, slack):
    if not abs(got - want) <= slack: raise AssertionError(f"{name}: {got!r}, а нужно {want!r} ± {slack}")
def main(only):
    bad = 0
    for name, f in checks.items():
        if only and name not in only: continue
        try: f(); print("same", name, flush=True)
        except (AssertionError, KeyError, IndexError, TypeError) as e: bad += 1; print("DIFF", name, type(e).__name__, str(e)[:900], flush=True)
    sys.exit(bad > 0)

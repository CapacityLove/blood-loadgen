"""Приёмка 2.70: cors.py LOADGEN [случай…]. Одни и те же запросы шлют Chromium (fetch со страницы) и движок; сервер пишет их оба раза,
и последовательность с заголовками сравнивается. Второй адрес — другой порт: для браузера это уже чужой источник."""
import asyncio, collections, json, os, shutil, subprocess, sys, tempfile, threading, time, urllib.parse
B = os.path.abspath(sys.argv[1]); only = sys.argv[2:]; tmp = tempfile.mkdtemp()
Hit = collections.namedtuple("Hit", "who method path q head at"); hits = []; ports = {}; finished = threading.Event(); results = {}
PAGE = """<!doctype html><title>p</title><script>(async () => { const c = %s; let out;
try { const r = await fetch(c.url, c.init); await r.text(); out = "ok " + r.status } catch (e) { out = "refused" }
await fetch("/done?out=" + encodeURIComponent(out)) })()</script>"""
page = {"case": None, "policy": ""}
def serve(who):
    async def one(r, w):
        try:
            while True:
                lines = (await r.readuntil(b"\r\n\r\n")).decode().split("\r\n"); method, target, _ = lines[0].split(" ")
                h = {k.lower(): v.strip() for k, _, v in (x.partition(":") for x in lines[1:] if x)}
                if h.get("content-length"): await r.readexactly(int(h["content-length"]))
                url = urllib.parse.urlsplit(target); q = dict(urllib.parse.parse_qsl(url.query, keep_blank_values=True)); more = []; code, body, kind = 200, b"{}", "application/json"
                if url.path == "/favicon.ico": code = 404
                elif url.path == "/done": results["out"] = q["out"]; finished.set()
                else: hits.append(Hit(who, method, target, q, h, time.monotonic()))
                if url.path == "/page":
                    body = (PAGE % json.dumps(page["case"])).encode(); kind = "text/html; charset=utf-8"; more.append("Set-Cookie: sid=1; Path=/")
                    if page["policy"]: more.append("Referrer-Policy: " + page["policy"])
                if url.path.startswith("/api") or url.path == "/hop":
                    name = {"ao": "Allow-Origin", "ah": "Allow-Headers", "am": "Allow-Methods", "ac": "Allow-Credentials", "ma": "Max-Age"}
                    side = "p" if method == "OPTIONS" else "m"
                    for k, v in name.items():
                        x = q.get(side + k, q.get(k))
                        if x: more.append(f"Access-Control-{v}: " + (h.get("origin", "null") if x == "me" else x))
                    if method == "OPTIONS": code, body = int(q.get("pst", 204)), b""
                    elif url.path == "/hop": code = 307; more.append("Location: " + q["to"])
                    if q.get("rp") and method != "OPTIONS": more.append("Referrer-Policy: " + q["rp"])
                size = [] if code == 204 else [f"Content-Length: {len(body)}"]
                w.write(("\r\n".join([f"HTTP/1.1 {code} X", f"Content-Type: {kind}", "Cache-Control: no-store", *size, *more]) + "\r\n\r\n").encode() + body)
        except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
        finally: w.close()
    return one
loop = asyncio.new_event_loop()
for who in ("shop", "api", "far"):
    s = loop.run_until_complete(asyncio.start_server(serve(who), "127.0.0.1", 0)); ports[who] = s.sockets[0].getsockname()[1]
threading.Thread(target=loop.run_forever, daemon=True).start()
def at(who): return f"http://127.0.0.1:{ports[who]}"
def api(path="/api", who="api", **q): return at(who) + path + "?" + urllib.parse.urlencode(q)
JSON = {"Content-Type": "application/json"}
# имя: (адрес, метод, заголовки, тело, credentials, политика страницы, причина у движка)
CASES = {
    "simple_get": (api(ao="*"), "GET", {}, None, "same-origin", "", ""),
    "simple_post": (api(ao="me"), "POST", {"Content-Type": "text/plain"}, "hi", "same-origin", "", ""),
    "json": (api(ao="me", ah="content-type"), "POST", JSON, '{"a":1}', "same-origin", "", ""),
    "authorization": (api(ao="me", ah="Authorization, X-Own"), "GET", {"X-Own": "1", "Authorization": "Bearer t"}, None, "same-origin", "", ""),
    "put": (api(ao="*", am="PUT, PATCH", ah="*"), "PUT", JSON, "{}", "omit", "", ""),
    "cookie": (api(ao="me", ac="true", ah="content-type"), "POST", JSON, "{}", "include", "", ""),
    "cookie_simple": (api(ao="me", ac="true"), "GET", {}, None, "include", "", ""),
    "own": (api(who="shop"), "POST", JSON, "{}", "same-origin", "", ""),
    "own_omit": (api(who="shop"), "PUT", {"X-Own": "1"}, None, "omit", "", ""),
    "no_referrer": (api(ao="me", ah="content-type"), "POST", JSON, "{}", "same-origin", "no-referrer", ""),
    "unsafe_url": (api(ao="me"), "GET", {}, None, "same-origin", "unsafe-url", ""),
    "hop": (api("/hop", ao="me", ah="x-own", rp="no-referrer", to=api("/api", "far", ao="*", ah="x-own")), "GET", {"X-Own": "1"}, None, "same-origin", "", ""),
    "hop_home": (api("/hop", ao="me", to=api("/api", "shop", ao="*")), "GET", {}, None, "same-origin", "", ""),
    "bad_status": (api(ao="me", ah="content-type", pst="403"), "POST", JSON, "{}", "same-origin", "", "cors_preflight_status"),
    "bad_origin": (api(ao="https://other.example.com", ah="content-type"), "POST", JSON, "{}", "same-origin", "", "cors_origin"),
    "bad_answer": (api(pao="me", ah="content-type"), "POST", JSON, "{}", "same-origin", "", "cors_origin"),
    "bad_simple": (api(), "GET", {}, None, "same-origin", "", "cors_origin"),
    "bad_method": (api(ao="me", am="POST"), "DELETE", {}, None, "same-origin", "", "cors_method"),
    "bad_header": (api(ao="me", ah="content-type"), "POST", {**JSON, "X-Own": "1"}, "{}", "same-origin", "", "cors_header:x-own"),
    "bad_credentials": (api(ao="me", ah="content-type"), "POST", JSON, "{}", "include", "", "cors_credentials"),
    "bad_star": (api(ao="*", ah="content-type"), "POST", JSON, "{}", "include", "", "cors_credentials"),
}
def seen():
    """Запросы без адреса страницы: кто, метод, путь и заголовки, о которых речь."""
    pick = ("origin", "referer", "access-control-request-method", "access-control-request-headers", "cookie", "authorization", "x-own", "content-type")
    return [(h.who, h.method, h.path, {k: h.head[k] for k in pick if k in h.head}) for h in hits if not h.path.startswith("/page")]
def chromium(case, policy):
    hits.clear(); finished.clear(); page.update(case=case, policy=policy)
    p = subprocess.Popen([shutil.which("chromium"), "--headless=new", "--no-sandbox", "--disable-gpu", "--no-first-run", f"--user-data-dir={tempfile.mkdtemp()}", at("shop") + "/page?tab=1"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        if not finished.wait(40): raise AssertionError("Chromium не дошёл до конца")
    finally: p.kill(); p.wait()
    return seen(), results["out"]
def step(id): return {"stepId": id, "operationId": id, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}}
def plan(url, method, headers, body, browser, users=0, seconds=1, **flow):
    """Страница магазина, потом запрос; `users` — закрытая модель, итерация раз в 100 мс."""
    who = next(w for w, p in ports.items() if f":{p}/" in url)
    def op(id, target, method, path, **x): return {"id": id, "deploymentId": target, "method": method, "path": path, "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": [], **x}
    main = op("call", who, method, url[len(at(who)):], headers=headers, **({"body": {"kind": "json", "value": json.loads(body)}} if body and body != "hi" else {"body": {"kind": "text", "value": body}} if body else {}))
    arrivals = {"kind": "closed", "maxRateMilli": 100000000, "thinkMinMs": 100, "thinkMaxMs": 100, "rampUpSeconds": 0, "holdSeconds": seconds} if users else {"kind": "once"}
    rate = (users or 1) * 1000
    w = {"id": "w", "deploymentId": "shop", "operationId": "page", "role": "load", "arrivals": arrivals, "maxInFlight": users or 1, "drainSeconds": 5, "phases": [{"id": "s", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": rate, "rateMilli": rate}],
        "program": {"id": "w", "name": "w", "steps": [{**step("page"), "http": {"redirects": {"max": 5}}}, {**step("call"), "http": {"redirects": {"max": 5}}}]}, **({"browser": browser} if browser else {}), **flow}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {k: at(k) for k in ports}, "operations": [op("page", "shop", "GET", "/page?tab=1"), main], "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": [w]}
def engine(p, threads=1):
    hits.clear(); a, s = tmp + "/p.json", tmp + "/s.json"; json.dump(p, open(a, "w"))
    if os.path.exists(s): os.remove(s)
    r = subprocess.run([B, "run", "--plan", a, "--summary", s, "--run-id", "same"], capture_output=True, text=True, timeout=120, env={**os.environ, "LOADGEN_THREADS": str(threads)})
    if not os.path.exists(s): raise AssertionError(r.stdout[-400:] + r.stderr[-600:])
    return json.load(open(s))
def reasons(s): return sorted({r for f in s.get("failures", []) if f.get("operation", f.get("step")) == "call" for r in (f.get("reasons") or {})})
def same(name, got, want):
    if got != want: raise AssertionError(f"{name}:\n  движок   {got}\n  образец  {want}")
bad = 0
def report(name, f):
    global bad
    if only and name not in only: return
    try: f(); print("ok  ", name, flush=True)
    except Exception as e: bad += 1; print("FAIL", name, type(e).__name__, str(e)[:1500], flush=True)
def compare(url, method, headers, body, credentials, policy, why):
    want, out = chromium({"url": url, "init": {"method": method, "headers": headers, "credentials": credentials, **({"body": body} if body else {})}}, policy)
    s = engine(plan(url, method, headers, body, {"headers": True, "cors": {"origin": at("shop"), "credentials": credentials}}))
    same("запросы", seen(), want); same("исход", "refused" if why else "ok 200", out)
    same("причина", [why] if why else [], reasons(s))
    asked = sum(m == "OPTIONS" for _, m, _, _ in want); p = s.get("preflights", {"sent": 0, "refused": 0})
    same("сводка", (p["sent"], sum(a["requests"] for a in s.get("auxiliary", []) if a["purpose"] == "preflight"), p["refused"]), (asked, asked, int(bool(why) and asked > 0 and want[-1][1] == "OPTIONS")))
for name, c in CASES.items(): report(name, lambda: compare(*c))
def kept(keep):
    def f():
        for n in (1, 4):
            url = api(ao="me", ah="content-type", ma="600"); browser = {"headers": True, "cors": {"origin": at("shop"), "credentials": "same-origin"}}
            s = engine(plan(url, "POST", JSON, "{}", browser, users=4, seconds=1, **({"user": {"keep": ["cookies"], "values": {}}} if keep else {})), n)
            done = s["workflows"][0]["outcomes"]["completed"]; asked = sum(h.method == "OPTIONS" for h in hits)
            same(f"OPTIONS, потоков {n}", asked, 4 if keep else done); same("из памяти", s["preflights"]["cached"], done - 4 if keep else 0)
            if done < 30: raise AssertionError(done)
            same("запросов", s["operations"][1]["requests"], done)
    return f
report("max_age_keep", kept(True)); report("max_age_new", kept(False))
def off():
    """Выключено — ни одного нового заголовка; явный заголовок шага сильнее, пустой убирает."""
    url = api(ao="me", ah="content-type"); engine(plan(url, "POST", JSON, "{}", None))
    h = next(h for h in hits if h.who == "api"); same("заголовки", [k for k in h.head if k in ("origin", "referer")] + [x.method for x in hits], ["GET", "POST"])
    browser = {"headers": True, "cors": {"origin": at("shop")}}
    engine(plan(url, "POST", {**JSON, "Origin": "https://mine.example.com", "Referer": ""}, "{}", browser)); h = hits[-1]; same("свои", (h.head.get("origin"), h.head.get("referer")), ("https://mine.example.com", None))
    engine(plan(api(who="shop"), "POST", JSON, "{}", {"headers": True})); h = hits[-1]; same("без cors", (h.head.get("origin"), h.head.get("referer")), (at("shop"), at("shop") + "/page?tab=1"))
report("off", off)
def load():
    """Та же настройка из папки LOAD/ и строка отчёта."""
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")); import loadfolder as lf
    d = lf.folder([lf.step("call", "/api", "put", parameters=[{"name": "pao", "in": "query", "value": "*"}, {"name": "pam", "in": "query", "value": "PUT"}, {"name": "mao", "in": "query", "value": "*"}])], block={"browser": {"headers": "on", "cors": {"origin": "https://shop.example.com"}}})
    for n in (1, 4):
        hits.clear(); s, text = lf.run(d, at("api"), n, "--iterations", "3")
        same(f"запросы, потоков {n}", [(h.method, h.head.get("origin"), h.head.get("referer")) for h in hits], [(m, "https://shop.example.com", "https://shop.example.com/") for _ in range(3) for m in ("OPTIONS", "PUT")])
        same("сводка", s["preflights"], {"sent": 3, "cached": 0, "refused": 0})
        if "CORS preflight: 3 sent" not in text: raise AssertionError(text[-1500:])
report("load", load)
sys.exit(1 if bad else 0)

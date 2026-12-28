"""Настройки HTTP-клиента на живом движке: check.py LOADGEN [случай…]. Цель — свой сервер (stand.py): сверяется то, что пришло по проводу."""
import base64, email, email.policy, email.utils, gzip, hashlib, random, resource, socket, subprocess, time, zlib
from stand import *

# robustness.timeouts
@route("/half")
async def half(req, rep):
    """Половина тела и тишина; `every` — по байту каждые столько мс."""
    await rep.head(200, [("content-type", "text/plain")], 20)
    if "every" not in req.q: await rep.data(b"x" * 10); await asyncio.sleep(60)
    for _ in range(20): await rep.data(b"x"); await asyncio.sleep(int(req.q["every"]) / 1000)
    if isinstance(rep, H2): await rep.end()
@route("/hint")
async def hint(req, rep):
    """1xx сразу, ответ — через `ms`."""
    await rep.raw(b"HTTP/1.1 103 Early Hints\r\nlink: </a>\r\n\r\n"); await plain(req, rep)
@route("/once")
async def once(req, rep):
    """Первый запрос остаётся без ответа."""
    seen["once"] += 1
    if seen["once"] == 1: await asyncio.sleep(60)
    await asyncio.sleep(.1); await rep.send()

def limits(**x): return {"timeouts": x}
@check
@threads
def phases(n):
    """Каждый этап кончается своим сроком и своим кодом."""
    mute = listen(mute=True); dropped = listen()
    silent = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); silent.bind(("127.0.0.53", 53))
    subprocess.run(["iptables", "-A", "INPUT", "-p", "tcp", "--dport", str(dropped), "--syn", "-j", "DROP"], check=True)
    for name, p, want, ms, x in (
        ("TLS молчит", simple(limits(tls=300), target=f"https://localhost:{mute}"), ("tls_timeout", "tls"), 300, {}),
        ("HTTP молчит", simple(limits(firstByte=400), target=f"http://127.0.0.1:{mute}"), ("first_byte_timeout", "wait"), 400, {}),
        ("SYN теряется", simple(limits(connect=500), target=f"http://127.0.0.1:{dropped}"), ("connect_timeout", "connect"), 500, {}),
        ("резолвер молчит", simple(limits(dns=600), target="http://some.example"), ("dns_timeout", "dns"), 600, {"prefix": resolver("127.0.0.53")}),
        ("тело замолчало", simple(limits(idle=300), ops=[op(path="/half")]), ("idle_timeout", "receive"), 300, {}),
        ("тело замолчало, HTTP/2", simple(limits(idle=300), ops=[op(path="/half")], target=HTTPS), ("idle_timeout", "receive"), 300, {}),
        ("1xx не первый байт", simple(limits(firstByte=400), ops=[op(path="/hint")], parameters=q(ms="2000")), ("first_byte_timeout", "wait"), 400, {}),
        ("общий срок главнее", simple(limits(firstByte=5000), timeoutMilliseconds=350, target=f"http://127.0.0.1:{mute}"), ("timeout", "wait"), 350, {})):
        s = run(p, threads=n, **x)
        same(f"{name}: сбои", faults(s), {want: 10}); same(f"{name}: причина", reasons(s), {"ok": {"timeout": 10}})
        near(f"{name}: срок", s["latency_ms"]["med"], ms, 50)

@check
@threads
def in_time(n):
    """Сроки этапов не трогают того, кто успевает: капель тела, медленный ответ в пределах срока, повтор после тишины."""
    same("капель", faults(run(simple(limits(idle=200), ops=[op(path="/half")], parameters=q(every="100")), threads=n)), {})
    same("ответ", faults(run(simple(limits(firstByte=500, idle=100), parameters=q(ms="300")), threads=n)), {})
    retry = {"retry": {"maxAttempts": 2, "on": ["timeout"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}
    s = run(simple(limits(firstByte=300), ops=[op(path="/once")], client=retry, rate=1), threads=n)
    same("повтор", (s["client_retry"]["recovered"], len(reqs)), (1, 2))

@check
def one_stream():
    """Из десяти потоков одного соединения молчит один: провален он один, соединение то же."""
    s = run(plan([flow([step(http=limits(firstByte=400))], [ph(dur=2, rate=5)], connections="h2-multiplex")], ops=[op(path="/once")], target=HTTPS))
    same("сбои", faults(s), {("first_byte_timeout", "wait"): 1}); same("соединения", (len(conns), [c for _, c in conns[0].resets]), (1, [8])); same("запросов", s["requests"], 10)

@check
def long():
    """Срок больше минуты действует, а окно SLO закрывается с последним ответом, а не по сроку."""
    slo = {"windowSeconds": 1, "conditions": [{"label": "p95", "bounds": [{"metric": "latency", "percentile": 95, "maxMs": 50}]}]}
    late, slow = runs(simple(parameters=q(ms="65000"), timeoutMilliseconds=120000, rate=1), simple(parameters=q(ms="200"), timeoutMilliseconds=600000, dur=20, more={"stopConditions": slo}))
    same("ответ через 65 с", (late[0]["requests"], faults(late[0])), (1, {}))
    if "slo_stop" not in slow[0] or slow[0]["requests"] > 40: raise AssertionError(f"окно ждало срока: {slow[0].get('slo_stop')} {slow[0]['requests']}")

# http.redirects, http.redirect-safety
@route("/go")
async def go(req, rep):
    """Переходы по списку `to` («статус адрес», через |); `/go` без остатка — 200. `set` — Set-Cookie у перехода."""
    await asyncio.sleep(int(req.q.get("ms", 0)) / 1000)
    chain = [x for x in req.q.get("to", "").split("|") if x]
    if not chain: return await rep.send()
    status, to = chain[0].split(" ", 1)
    if to == "next": to = "/go?" + urllib.parse.urlencode({**req.q, "to": "|".join(chain[1:])})
    elif to.startswith("next@"): to = to[5:] + "/go?" + urllib.parse.urlencode({**req.q, "to": "|".join(chain[1:])})
    await rep.send(int(status), [("location", to)] + ([("set-cookie", req.q["set"])] if "set" in req.q else []), b"x" * int(req.q.get("size", 10)))
def follow(max=5, **x): return {"redirects": {"max": max, **x}}
def going(*to, ops=None, rate=10, allow=None, target=HTTP, more=None, rule=None, setup=None, **kw):
    return simple(rule or follow(), ops=ops or [op(path="/go")], rate=rate, target=target, parameters=q(to="|".join(to), **(setup or {})) + kw.pop("params", []), more={**({"allowHosts": allow} if allow else {}), **(more or {})}, **kw)
def hops(s): return sum(a["requests"] for a in s.get("auxiliary", []) if a["purpose"] == "hop")
def told(s): return {t["code"]: (t["count"], t.get("sample", "")) for f in s.get("failures", []) for t in f.get("transport", [])}
def cookies(r): return r.h("cookie")

@check
@threads
def redirect_chain(n):
    """Цепочка — один запрос операции; промежуточные ответы видны отдельно и соединения не рвут."""
    s = run(going("302 next", "302 next"), threads=n)
    same("операция", (s["requests"], s["failed_rate"], hops(s), len(reqs), s["operations"][0]["redirects"]), (10, 0, 20, 30, {"responses": 20, "hops": 20}))
    same("байты", (s["operations"][0]["bytes_in"], s["auxiliary"][0]["bytes_in"], s["auxiliary"][0]["operation"]), (20, 200, "ok"))
    same("статусы", s["statuses"], {"200": 10})
    same("соединения", (s["new_conns"], "connect" in s["timing_ms"]), (len(conns), True))
    s = run(going("302 next", setup={"size": "200000"}), threads=n); same("длинное тело", (s["failed_rate"], len(reqs)), (0, 20))
    s = run(going("302 next", target=HTTPS), threads=n); same("HTTP/2", (s["failed_rate"], hops(s), {r.conn.proto for r in reqs}), (0, 10, {"h2"}))
    s = run(simple(ops=[op(path="/go", expectedStatuses=[302])], parameters=q(to="302 next")), threads=n)
    same("без настройки", (len(reqs), "auxiliary" in s, "redirects" in s["operations"][0]), (10, False, False))

# extract.final-url
@check
@threads
def final_url(n):
    """`$response.url` — адрес последнего ответа с фрагментом, `$url` — первого запроса, `$response.redirects` — число переходов."""
    def two(to, rule=follow(), criteria=(), **page):
        a = step("a", "go", parameters=q(to=to), http=rule, successCriteria=list(criteria), outputs={"last": "$response.url", "first": "$url", "hops": "$response.redirects", "state": {"context": "$response.url", "type": "value", "transform": [{"url": {"param": "state"}}], "default": "-"}})
        b = step("b", "ok", parameters=q(**{k: "$steps.a.outputs." + k for k in ("last", "first", "hops", "state")}))
        s = run(plan([flow([a, b], [ph(dur=1, rate=5)])], ops=[op("go", path="/go"), op(path="/ok")]), threads=n)
        return s, [r for r in reqs if r.path == "/ok"]
    s, _ = two("302 /go?error=1", criteria=[{"left": "$response.url", "op": "==", "right": f"{HTTP}/go"}]); same("не туда", (s["failed_rate"], reasons(s)), (1, {"go": {"check": 5}}))
    s, _ = two("302 /go?error=1", criteria=[{"left": "$response.url", "op": "==", "right": f"{HTTP}/go?error=1"}]); same("туда", (s["failed_rate"], reasons(s)), (0, {}))
    for wrong, why in (({"condition": "$statusCode == 200"}, "condition"), ({"kind": "expression", "tokens": []}, "kind"), ({"left": "$statusCode", "op": "=", "right": 200}, "op"), ({"left": "$statusCode", "op": "=="}, "right")): refuses(simple(successCriteria=[wrong]), why)
    s, seen = two("302 next|302 /go?state=in%20x#frag")
    same("переходы", (s["requests"], s["failed_rate"], len(seen)), (10, 0, 5))
    for r in seen:
        same("адреса", (r.q["last"], r.q["hops"], r.q["state"]), (HTTP + "/go?state=in%20x#frag", "2", "in x"))
        same("первый", r.q["first"].startswith(HTTP + "/go?to=302"), True)
    same("фрагмент не ушёл", [r for r in reqs if "#" in r.target], [])
    for rule in (follow(), {}):
        s, seen = two("", rule); same("без переходов", (s["failed_rate"], [(r.q["last"] == r.q["first"], r.q["hops"]) for r in seen]), (0, [(True, "0")] * 5))

@check
def redirect_method():
    """Какой метод и тело уходят дальше."""
    body = {"kind": "json", "value": {"a": 1}}
    def sent(status, method="POST", **rule):
        run(going(f"{status} next", ops=[op(path="/go", method=method, headers={"Content-Type": "application/json"}, **({"body": body} if method != "HEAD" else {}))], rate=1, rule=follow(**rule)))
        r = reqs[1]; return r.method, r.body, r.h("content-type"), r.h("content-length")
    for status in (301, 302, 303): same(status, sent(status), ("GET", b"", None, None))
    for status in (307, 308): same(status, sent(status)[:2], ("POST", b'{"a":1}'))
    same("302 оставляет", sent(302, keepMethodOn302=True)[:3], ("POST", b'{"a":1}', "application/json"))
    same("PUT 302", sent(302, "PUT")[:2], ("PUT", b'{"a":1}')); same("PUT 303", sent(303, "PUT")[:2], ("GET", b""))

@check
def redirect_safety():
    """Чужому источнику не достаются ни токены, ни cookie; снятое не возвращается."""
    two = listen(host="127.0.0.2")
    b = f"http://127.0.0.2:{two}"; mine = f"127.0.0.2:{two}"
    secret = {"requiredSecretEnv": ["CAPACITYLAB_SECRET_1"], "secrets": [{"operationId": "ok", "name": "plain", "env": "CAPACITYLAB_SECRET_1", "placement": {"kind": "header", "name": "X-Plain"}}]}
    ops = [op(path="/go", headers={"Authorization": "Bearer T", "X-Api-Key": "K", "X-Safe": "yes"})]
    extra = {"params": [{"in": "cookie", "name": "manual", "value": "1"}], "setup": {"set": "own=2"}, "ops": ops, "rate": 1}
    keys = f"{tmp}/keys.json"; json.dump({"CAPACITYLAB_SECRET_1": "sekret"}, open(keys, "w")); keys = {"args": ("--secrets", keys)}
    s = run(going(f"302 next@{b}", f"302 next@{HTTP}", "302 next", allow=[mine], more=secret, **extra), **keys)
    seen_ = [(r.port == two, r.h("authorization"), r.h("x-api-key"), r.h("x-plain"), r.h("x-safe"), sorted((cookies(r) or "").split("; "))) for r in reqs]
    same("цепочка", seen_, [(False, "Bearer T", "K", "sekret", "yes", ["manual=1"]), (True, None, None, None, "yes", [""]), (False, None, None, None, "yes", ["own=2"]), (False, None, None, None, "yes", ["own=2"])])
    s = run(going("302 next", more=secret, **extra), **keys); same("тот же источник", (reqs[1].h("authorization"), sorted(cookies(reqs[1]).split("; "))), ("Bearer T", ["manual=1", "own=2"]))
    asked = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); asked.bind(("127.0.0.54", 53)); asked.settimeout(.1)
    s = run(going("302 http://b.example/"), prefix=resolver("127.0.0.54"))
    same("не разрешён", (reasons(s), told(s), len(reqs), s["operations"][0]["redirects"]), ({"ok": {"redirect_forbidden": 10}}, {"redirect_forbidden": (10, "b.example")}, 10, {"responses": 10, "hops": 0}))
    try: asked.recv(512); raise AssertionError("спрошен DNS запрещённого хоста")
    except TimeoutError: pass
    s = run(going("302 http://a:b@127.0.0.1/")); same("вход в адресе", reasons(s), {"ok": {"redirect_forbidden": 10}})
    s = run(going("302 http:///x")); same("неразборчивый", reasons(s), {"ok": {"redirect_invalid": 10}})
    down = {"target": HTTPS, "allow": [f"127.0.0.1:{port}"]}
    s = run(going(f"302 next@{HTTP}", **down)); same("https → http", reasons(s), {"ok": {"redirect_forbidden": 10}})
    s = run(going(f"302 next@{HTTP}", rule=follow(allowDowngrade=True), **down)); same("https → http можно", s["failed_rate"], 0)
    refuses(going(allow=["http://x"]), "allowHosts"); refuses(going(rule=follow(21)), "redirects.max")

@check
@threads
def redirect_limits(n):
    s = run(going("302 next", "302 next", "302 next", rule=follow(2), rate=1), threads=n); same("предел", (reasons(s), len(reqs)), ({"ok": {"redirect_limit": 1}}, 3))
    @route("/loop")
    async def loop(req, rep): await rep.send(302, [("location", "/loop")])
    @route("/wall")
    async def wall(req, rep): await rep.send(*((200,) if req.h("cookie") else (302, [("location", "/wall"), ("set-cookie", "ok=1")])))
    s = run(simple(follow(), ops=[op(path="/loop")], rate=1), threads=n); same("цикл", (reasons(s), len(reqs)), ({"ok": {"redirect_limit": 1}}, 1))
    s = run(simple(follow(), ops=[op(path="/wall")], rate=1), threads=n); same("согласие", (s["failed_rate"], len(reqs)), (0, 2))
    s = run(going("302 next", "302 next", "302 next", setup={"ms": "200"}, timeoutMilliseconds=500), threads=n)
    same("срок", (reasons(s), faults(s)), ({"ok": {"timeout": 10}}, {("timeout", "wait"): 10})); near("срок", s["latency_ms"]["max"], 500, 50)
    retry = {"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}
    s = run(going("302 /ok?codes=500,200", rate=1, client=retry), threads=n); same("повтор с начала", ([r.path for r in reqs], s["client_retry"]["recovered"]), (["/go", "/ok"] * 2, 1))

# http.accept-encoding, http.decompress-gzip, http.decompress-br-zstd
def packers():
    import brotli, zstandard
    raw = zlib.compressobj(6, zlib.DEFLATED, -15)
    return {"gzip": gzip.compress, "x-gzip": gzip.compress, "deflate": zlib.compress, "raw": lambda b: (lambda c: c.compress(b) + c.flush())(zlib.compressobj(6, zlib.DEFLATED, -15)),
        "br": brotli.compress, "zstd": lambda b: zstandard.ZstdCompressor(write_content_size=False).compress(b), "members": lambda b: gzip.compress(b[:777]) + gzip.compress(b[777:]), "junk": lambda b: gzip.compress(b) + b"junk"}
PACK = {}
def packed(how, body):
    """Тело после кодировок `how` в порядке наложения; ответ — один на все запросы."""
    key = (how, len(body))
    if key not in PACK:
        for name in how.split("+"): body = packers()[name](body)
        PACK[key] = body
    return PACK[key]
NAMES = {"raw": "deflate", "members": "gzip", "junk": "gzip"}
def document(size): return (b'{"id":7,"pad":"' + b"".join(b"%d " % (i * i) for i in range(size)))[:size - 2] + b'"}'
@route("/pack")
async def pack(req, rep):
    """JSON размера `size` в кодировках `how`; `cut` — без последних байт, `by` — по столько байт за раз, `name` — своё имя кодировки."""
    how = req.q.get("how", ""); body = document(int(req.q.get("size", 100000)))
    if "zeros" in req.q: body = b"\0" * int(req.q["zeros"])
    if how: body = packed(how, body)
    if "cut" in req.q: body = body[:-int(req.q["cut"])]
    name = req.q.get("name", ", ".join(NAMES.get(x, x) for x in how.split("+")))
    head = [("content-type", "application/json")] + ([("content-encoding", name)] if name else [])
    if "by" not in req.q: return await rep.send(200, head, body)
    await rep.head(200, head)
    for k in range(0, len(body), int(req.q["by"])): await rep.data(body[k:k + int(req.q["by"])])
    await rep.end()
def unpacking(read=True, limit=None, rule=None, target=HTTP, more=None, rate=10, headers=None, dur=1, **query):
    o = op(path="/pack", headers=headers or {})
    if limit: o["maxResponseBytes"] = limit
    kw = {"successCriteria": [{"left": "$response.body#/id", "op": "==", "right": 7}]} if read else {}
    return simple({"compression": rule if rule is not None else {"accept": ["gzip", "deflate", "br", "zstd"]}}, ops=[o], target=target, rate=rate, dur=dur, parameters=q(**query), more=more, **kw)
def first(s): return s["operations"][0]
def asked_for(): return {r.h("accept-encoding") for r in reqs}

@check
@threads
def packed_bodies(n):
    """Каждая кодировка читается, объёмы сходятся с источником."""
    for how, name in [("gzip", "gzip"), ("x-gzip", "gzip"), ("deflate", "deflate"), ("raw", "deflate"), ("br", "br"), ("zstd", "zstd"), ("members", "gzip"), ("br+gzip", "br, gzip"), ("gzip+zstd+br", "gzip, zstd, br")]:
        for target in (HTTP, HTTPS):
            s = run(unpacking(how=how, target=target), threads=n); o = first(s)
            same(how, (s["failed_rate"], o.get("bytes_decoded"), o.get("encodings"), o["bytes_in"]), (0, 1000000, {name: 10}, 10 * len(PACK[(how, 100000)])))
    same("заголовок", asked_for(), {"gzip, deflate, br, zstd"})
    s = run(unpacking(), threads=n); same("без кодировки", (s["failed_rate"], first(s)["bytes_in"], "encodings" in first(s), "bytes_decoded" in first(s)), (0, 1000000, False, False))

@check
def packed_pieces():
    """По одному байту за раз — тот же результат."""
    for how in ("gzip", "deflate", "br", "zstd"):
        for target in (HTTP, HTTPS):
            s = run(unpacking(how=how, size=2000, by=1, target=target, rate=2)); same(how, (s["failed_rate"], first(s)["bytes_decoded"]), (0, 4000))

@check
def packed_broken():
    """Что не распаковалось — `bad_encoding` с причиной; кто тело не читает, того это не касается."""
    def fails(why, **kw):
        s = run(unpacking(**kw)); same(why, (reasons(s), list(told(s))), ({"ok": {"bad_encoding": 10}}, ["bad_encoding"]))
        if why not in told(s)["bad_encoding"][1]: raise AssertionError(told(s))
    fails("unknown content encoding \"lzw\"", how="gzip", name="lzw"); fails("more than 3", how="gzip", name="gzip, gzip, gzip, gzip")
    for how in ("gzip", "deflate", "br", "zstd"): fails(f"{how}: truncated", how=how, cut=50)
    fails("gzip: ", how="junk"); fails("gzip: ", how="br", name="gzip")
    for kw in ({"how": "gzip", "cut": 50}, {"how": "gzip", "name": "lzw"}):
        s = run(unpacking(read=False, **kw)); same("не читает", (s["failed_rate"], first(s)["encodings"], "bytes_decoded" in first(s)), (0, {kw.get("name", "gzip"): 10}, False))
    soft = {"accept": ["gzip"], "lenient": True}
    s = run(unpacking(how="junk", rule=soft)); same("хвост прощён", (s["failed_rate"], first(s)["decode_partial"], first(s)["bytes_decoded"]), (0, 10, 1000000))
    s = run(unpacking(how="gzip", cut=50, rule=soft)); same("обрыв прощён", (reasons(s), first(s)["decode_partial"]), ({"ok": {"check": 10}}, 10))
    if not 0 < first(s)["bytes_decoded"] < 1000000: raise AssertionError(first(s))

@check
def packed_bomb():
    """Предел тела — на распакованное, память не растёт."""
    got = {}
    for how in ("gzip", "deflate", "br", "zstd"):
        s = run(unpacking(how=how, zeros=10 << 20, limit=1 << 20, rate=50, dur=2)); got[how] = s["generator"]["rss_max_mb"]
        same(how, (reasons(s), first(s)["requests"]), ({"ok": {"check": 100}}, 100))
    plain_ = run(unpacking(size=1000, rate=50, dur=2))["generator"]["rss_max_mb"]
    print("память, МиБ:", got, "без сжатия", plain_)
    if max(got.values()) - plain_ > 100: raise AssertionError(got)

@check
def packed_off():
    """Без настройки и с пустым списком заголовка нет; свой заголовок остаётся."""
    s = run(unpacking(how="gzip", rule={"accept": []}, read=False)); same("off", (asked_for(), "encodings" in first(s)), ({None}, False))
    run(simple(ops=[op(path="/pack")])); same("без настройки", asked_for(), {None})
    s = run(unpacking(how="br", headers={"Accept-Encoding": "br"})); same("свой", (asked_for(), s["failed_rate"], first(s)["bytes_decoded"]), ({"br"}, 0, 1000000))
    refuses(unpacking(rule={"accept": ["lzma"]}), "compression.accept")

# http.methods, http.body-any-method
@route("/shut")
async def shut(req, rep):
    """Рвёт keep-alive ровно тогда, когда по нему пришёл второй запрос."""
    if req.conn.n > 1: return rep.close()
    await rep.send()
@route("/long")
async def long_head(req, rep):
    """HEAD: длина в ответе есть, тела нет."""
    await rep.head(200, [], 1000)
    if isinstance(rep, H2): await rep.end()
JSON = {"headers": {"Content-Type": "application/json"}, "body": {"kind": "json", "value": {"query": {"match_all": {}}}}}
TEXT = b'{"query":{"match_all":{}}}'

@check
@threads
def any_method(n):
    """Метод и тело доходят как есть; длина и тип — только когда тело есть."""
    for name, target in (("HTTP/1.1", HTTP), ("HTTP/2", HTTPS)):
        for m in ("GET", "DELETE", "OPTIONS", "QUERY", "PROPFIND", "X-MY-9"):
            s = run(simple(ops=[op(method=m, **JSON)], target=target), threads=n)
            same(f"{m} {name}", (s["failed_rate"], {(r.method, r.body, r.h("content-type"), r.h("content-length")) for r in reqs}), (0, {(m, TEXT, "application/json", str(len(TEXT)))}))
        for m in ("PURGE", "OPTIONS", "TRACE", "DELETE", "GET"):
            s = run(simple(ops=[op(method=m)], target=target), threads=n)
            same(f"{m} без тела {name}", (s["failed_rate"], s["operations"][0]["method"], {(r.method, r.body, r.h("content-length")) for r in reqs}), (0, m, {(m, b"", None)}))
        s = run(simple(ops=[op(method="HEAD", path="/long")], target=target), threads=n)
        same(f"HEAD {name}", (s["requests"], s["failed_rate"], s["latency_ms"]["max"] < 1000), (10, 0, True))
    for m in ("CONNECT", "get", "A B", "", "X" * 33): refuses(simple(ops=[op(method=m)]), "is not a method")

@check
def method_resend():
    """Соединение закрылось под запросом: безопасный метод уходит ещё раз и с телом, остальные — нет."""
    for m, again in (("GET", True), ("QUERY", True), ("OPTIONS", True), ("DELETE", False), ("PURGE", False), ("POST", False)):
        s = run(plan([flow([step("a"), step("b", operation="b")], [ph(dur=1, rate=10)])], ops=[op(), op("b", "/shut", m, **JSON)]))
        sent = [r.body for r in reqs if r.path == "/shut"]
        same(m, (reasons(s), len(sent), set(sent)), ({} if again else {"b": {"no_response": 10}}, 20 if again else 10, {TEXT}))

# http.query-params
@check
def query_params():
    """Вход → строка адреса."""
    def one(value, path="/ok", more=None, name="tag", **style):
        s = run(simple(ops=[op(path=path)], rate=1, parameters=[{"in": "query", "name": name, "value": value, **style}], more=more))
        return reqs[0].target if reqs else s["workflows"][0]["failed_at"]
    for name, got, want in (
        ("список", one(["new", "a b"]), "/ok?tag=new&tag=a%20b"),
        ("одной парой", one(["a,b", "x"], explode=False), "/ok?tag=a%2Cb,x"),
        ("одно с запятой", one(["a,b"], explode=False), "/ok?tag=a%2Cb"),
        ("пробел", one(["a", "b"], style="spaceDelimited"), "/ok?tag=a%20b"),
        ("черта", one(["a", "b"], style="pipeDelimited"), "/ok?tag=a%7Cb"),
        ("пусто", one([]), "/ok"), ("пустая строка", one(""), "/ok?tag="), ("пустые в списке", one(["", 1, True]), "/ok?tag=&tag=1&tag=true"),
        ("null", one(None, optional=True), "/ok"), ("null рядом", one(None, "/ok?a=1&tag=2", optional=True), "/ok?a=1"),
        ("как есть", one("a/b:c?d=1&e+f#%2f%zz й", allowReserved=True), "/ok?tag=a/b:c?d%3D1%26e%2Bf%23%2f%25zz%20%D0%B9"),
        ("кодировано", one("a/b:c"), "/ok?tag=a%2Fb%3Ac"),
        ("две пары", one(["x", "y"], "/ok?a=1&tag=2&b=3&tag=4"), "/ok?a=1&tag=x&tag=y&b=3"),
        ("null без optional", one(None), [{"step": "a", "count": 1}]), ("список в списке", one([["a"]]), [{"step": "a", "count": 1}]),
        ("101 значение", one(["a"] * 101), [{"step": "a", "count": 1}]), ("длинный адрес", one(["a" * 200] * 100), [{"step": "a", "count": 1}])): same(name, got, want)
    refuses(simple(parameters=[{"in": "header", "name": "a", "value": "b", "optional": True}]), "query parameters")
    refuses(simple(parameters=[{"in": "query", "name": "a", "value": "b", "style": "deepObject"}]), "deepObject")

# http.dynamic-url
@route("/dir/list")
async def listed(req, rep):
    """Адрес следующей страницы — в теле; `moved` — сам список за переходом."""
    if "moved" in req.q: return await rep.send(302, [("location", "/dir/deep/list?" + urllib.parse.urlencode({"next": req.q["next"]}))])
    await rep.send(200, [("content-type", "application/json"), ("set-cookie", "own=2; Path=/")], json.dumps({"next": req.q.get("next")}).encode())
routes["/dir/deep/list"] = listed
def second(next, http=None, rate=1, more=None, first=None, ops=None, second=None, **setup):
    """Список, затем шаг `b` по адресу из него."""
    a = step("a", "list", parameters=q(next=next, **setup), outputs={"next": "$response.body#/next"}, **(first or {}))
    b = step("b", "ok", http={"url": "$steps.a.outputs.next", **(http or {})}, **(second or {}))
    return plan([flow([a, b], [ph(rate=rate)])], ops=[op("list", "/dir/list"), *(ops or [op(path="/items")])], **(more or {}))
@check
@threads
def dynamic_url(n):
    """Вход → что пришло цели; операция в отчёте одна."""
    two = listen(host="127.0.0.2"); mine = {"allowHosts": [f"127.0.0.2:{two}"]}
    for name, next, want, setup in (
        ("путь", "/items?page=2", "/items?page=2", {}), ("только запрос", "?page=2", "/dir/list?page=2", {}), ("рядом", "items", "/dir/items", {}), ("выше", "../x", "/x", {}),
        ("после перехода", "?page=2", "/dir/deep/list?page=2", {"moved": "1"}), ("полный", f"{HTTP}/x?a=1", "/x?a=1", {}),
        ("проценты", "/a%2Fb/%2f/%7Eu//c/../d?s=a%2Bb+c%3d&e=", "/a%2Fb/%2f/%7Eu//c/../d?s=a%2Bb+c%3d&e=", {}), ("фрагмент", "/x#y", "/x", {}), ("скобки", "/{id}?q={z}", "/%7Bid%7D?q=%7Bz%7D", {})):
        s = run(second(next, first={"http": follow()}, **setup), threads=n); same(name, (reqs[-1].target, s["failed_rate"]), (want, 0))
    s = run(second(f"//127.0.0.2:{two}/x?b=1", more=mine), threads=n); same("другой хост", (reqs[-1].port, reqs[-1].target, reqs[-1].h("host"), s["failed_rate"]), (two, "/x?b=1", f"127.0.0.2:{two}", 0))
    s = run(second("/items/7", rate=1000), threads=n); same("одна операция", sorted((o["operation"], o["requests"]) for o in s["operations"]), [("list", 1000), ("ok", 1000)])

@check
def dynamic_url_safety():
    """Негодный адрес — провал шага без запроса; чужому источнику секретов нет."""
    two = listen(host="127.0.0.2"); mine = {"allowHosts": [f"127.0.0.2:{two}"]}
    retry = {"retry": {"maxAttempts": 3, "on": ["network", "5xx"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}
    for name, next, want in (("чужой", f"http://127.0.0.2:{two}/a?token=1", ("forbidden_target", "127.0.0.2")), ("вход", "http://u:p@127.0.0.1/", ("url_invalid", "")), ("схема", "ftp://127.0.0.1/", ("url_invalid", "")), ("длинный", "a" * 4000, ("url_invalid", "")), ("перевод строки", "/a\r\nx: y", ("url_invalid", ""))):
        s = run(second(next, rate=10, second={"client": retry}, http={"url": "/" + "{$steps.a.outputs.next}" * 3} if name == "длинный" else None))
        same(name, (reasons(s), told(s), {r.path for r in reqs}, [c for c in conns if c.port == two]), ({"ok": {want[0]: 10}}, {want[0]: (10, want[1])}, {"/dir/list"}, []))
    ops = [op(path="/items", headers={"Authorization": "Bearer T", "X-Safe": "yes"})]; kw = {"ops": ops, "second": {"parameters": [{"in": "cookie", "name": "manual", "value": "1"}]}}
    def got(): return reqs[-1].h("authorization"), reqs[-1].h("x-safe"), sorted((cookies(reqs[-1]) or "").split("; "))
    run(second("/ok", **kw)); same("свой", got(), ("Bearer T", "yes", ["manual=1", "own=2"]))
    run(second(f"http://127.0.0.2:{two}/ok", more=mine, **kw)); same("разрешённый", got(), (None, "yes", [""]))
    run(second("/ok?codes=500,200", second={"client": retry})); same("повтор туда же", [r.target for r in reqs][1:], ["/ok?codes=500,200"] * 2)
    refuses(second("/x", second={"parameters": q(a="1")}), "http.url")

# http.body-binary, http.multipart-part-options
def files(**all):
    """Файлы плана: байты или (байты, поля)."""
    return {"files": {k: {"format": "binary", "filename": f"{k}.bin", "contentType": "image/png", "content": base64.b64encode(v).decode(), "size": len(v), "sha256": hashlib.sha256(v).hexdigest()} for k, v in all.items()}}
def upload(value, rate=1, target=HTTP, more=None, headers=None, **kw):
    return simple(ops=[op(method="POST", headers=headers or {"Content-Type": "image/png"}, body={"kind": "binary", "value": value})], rate=rate, target=target, more=more, **kw)
def digests(): return {hashlib.sha256(r.body).hexdigest() for r in reqs}
@check
@threads
def binary_body(n):
    """Байты файла доходят как есть, и повтор шлёт их же."""
    for size in (0, 1, 1 << 20, 20 << 20):
        data = random.Random(size).randbytes(size); want = {hashlib.sha256(data).hexdigest()}
        for target in (HTTP, HTTPS):
            s = run(upload({"file": "f"}, rate=2, target=target, more=files(f=data)), threads=n)
            same(f"{size} {target[:5]}", (digests(), len(reqs), s["failed_rate"], reqs[0].h("content-type"), reqs[0].h("content-length")), (want, 2, 0, "image/png", None if size == 0 and target == HTTPS else str(size)))
    retry = {"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}
    run(upload({"file": "f"}, more=files(f=b"\0\xff\r\n"), client=retry, parameters=q(codes="500,200")), threads=n); same("повтор", [r.body for r in reqs], [b"\0\xff\r\n"] * 2)
    run(upload({"file": "f"}, more=files(f=b"one", g=b"two"), replacements=[{"target": "/file", "value": "g"}]), threads=n); same("другой файл", reqs[0].body, b"two")
    run(upload({"base64": ""}, replacements=[{"target": "/base64", "value": "$fn.base64($fn.base64_decode('AP8NCg=='))"}]), threads=n); same("из выражения", reqs[0].body, b"\0\xff\r\n")

@check
def binary_wrong():
    s = run(upload({"file": "f"}, more=files(f=b"one"), replacements=[{"target": "/file", "value": "nope"}])); same("нет файла", (len(reqs), s["workflows"][0]["failed_at"]), (0, [{"step": "a", "count": 1}]))
    broken = files(f=b"one"); broken["files"]["f"]["sha256"] = "0" * 64
    refuses(upload({"file": "f"}, more=broken), "sha256")

# Пик памяти одного прогона. RUSAGE_CHILDREN самого стенда не годится: он хранит наибольший из всех прошлых случаев,
# а в него входит и память стенда, которую новый процесс видит до exec.
MEASURED = (sys.executable, "-c", "import resource, subprocess, sys; c = subprocess.call(sys.argv[2:]); open(sys.argv[1], 'w').write(str(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)); sys.exit(c)", f"{tmp}/time")
def peak_mib(): return int(open(MEASURED[-1]).read()) / 1024

@check
def binary_memory():
    """200 загрузок разом по 5 МиБ: у каждой свои только буферы отправки."""
    data = random.Random(1).randbytes(5 << 20)
    @route(("head", "/slow"))
    async def slow(req, rep): await asyncio.sleep(1)
    def peak(size):
        p = simple(ops=[op(path="/slow", method="POST", headers={"Content-Type": "image/png"}, body={"kind": "binary", "value": {"file": "f"}})], rate=200, more=files(f=data[:size]))
        s = run(p, prefix=MEASURED); same("запросов", (len(reqs), s["failed_rate"]), (200, 0)); return peak_mib()
    # План с файлом в base64 читается целиком, и копия файла одна: 5 + 7 МиБ да буферы.
    small, big = peak(1), peak(5 << 20)
    print("  память, МиБ:", round(small), round(big), flush=True)
    if big - small > 200 * 0.25 + 25: raise AssertionError(f"{small} → {big}")

def form_parts():
    """Части последнего запроса глазами разборщика почты: (заголовки, тело)."""
    r = reqs[-1]; m = email.message_from_bytes(b"content-type: " + r.h("content-type").encode() + b"\r\n\r\n" + r.body, policy=email.policy.HTTP)
    return [(p, p.get_payload(decode=True)) for p in m.iter_parts()]
@check
@threads
def part_options(n):
    value = [{"name": "meta", "value": '{"a":1}'}, {"name": "doc", "file": "f"}, {"name": "last", "value": "x"}]
    def form(parts, sort="multipart/form-data", **kw):
        return run(simple({"parts": parts} if parts else None, ops=[op(method="POST", headers={"Content-Type": sort}, body={"kind": "multipart", "value": value})], rate=1, more=files(f=b"\0PDF"), **kw), threads=n)
    s = form({"0": {"contentType": "application/json"}, "1": {"filename": "отчёт (1).pdf", "contentType": "application/pdf", "contentId": "doc-1", "headers": {"X-Part": "$fn.utf8('1-2')"}}})
    meta, doc, last = form_parts()
    same("поле", (meta[0].get_content_type(), meta[0].get_param("name", header="content-disposition"), meta[1]), ("application/json", "meta", b'{"a":1}'))
    same("файл", (doc[0].get_filename(), doc[0].get_content_type(), doc[0]["content-id"], doc[0]["x-part"], doc[1]), ("отчёт (1).pdf", "application/pdf", "<doc-1>", "1-2", b"\0PDF"))
    if 'filename="отчёт (1).pdf"; filename*=UTF-8\'\'%D0%BE' not in reqs[-1].body.decode(): raise AssertionError(reqs[-1].body)
    same("без настроек", ([k for k, _ in last[0].items()], last[1]), (["Content-Disposition"], b"x"))
    form(None); same("файл без настроек", form_parts()[1][0].items(), [("Content-Disposition", 'form-data; name="doc"; filename="f.bin"'), ("Content-Type", "image/png")])
    form({"1": {"disposition": "attachment"}}, "multipart/related"); same("related", (reqs[-1].h("content-type").split(";")[0], form_parts()[1][0].get_content_disposition()), ("multipart/related", "attachment"))
    s = form({"0": {"headers": {"X": "a{$fn.utf8($fn.hex_decode('0d0a'))}B: c"}}}); same("перевод строки", (len(reqs), s["workflows"][0]["failed_at"]), (0, [{"step": "a", "count": 1}]))

# http.body-template
@route("/data")
async def data(req, rep):
    """Ответ — JSON из запроса `v`."""
    await rep.send(200, [("content-type", "application/json")], req.q["v"].encode())
def built(value, v=None, target="/x", body=None, kind="json", type="application/json", rate=1, dur=1, http=None, **kw):
    """Шаг берёт список из ответа, шаг `b` шлёт тело с узлом на месте `target`."""
    a = step("a", "data", parameters=q(v=json.dumps(v)), outputs={"v": "$response.body#/v"})
    b = step("b", "ok", replacements=[{"target": target, "value": value}], **({"http": http} if http else {}))
    body = {"kind": kind, "value": {"x": None, "y": 1} if body is None else body}
    return plan([flow([a, b] if v is not None else [b], [ph(rate=rate, dur=dur)])], ops=[op("data", "/data"), op(method="POST", headers={"Content-Type": type}, body=body)], **kw)
def bodies(): return [r.body.decode() for r in reqs if r.method == "POST"]
V = "$steps.a.outputs.v"
def cond(test, value): return {"$if": test, "value": value}
def loop(value, join=None, **spec): return {"$repeat": spec, "value": value, **({} if join is None else {"join": join})}
@check
@threads
def body_nodes(n):
    """Узел → что пришло цели."""
    goods = {"v": [{"sku": "a", "n": 1}, {"sku": "b", "n": 2}]}
    for name, value, v, want in (
        ("список", loop({"sku": "$item#/sku", "line": "$loop.index", "t": "{$item#/sku}-{$loop.index}"}, of=V), goods, [{"sku": "a", "line": 0, "t": "a-0"}, {"sku": "b", "line": 1, "t": "b-1"}]),
        ("по кругу", loop("$item#/n", count=5, **{"from": V}), goods, [1, 2, 1, 2, 1]), ("без списка", loop("$loop.index", count=3), None, [0, 1, 2]), ("ни разу", loop(1, count=0), None, []),
        ("пустой список", loop(1, of=V), {"v": []}, []), ("склейка", loop("<{$item}>", join=",", of=V), {"v": ["a", "b"]}, "<a>,<b>"),
        ("вложенный", loop({"o": "$item#/k", "in": loop("$item", of="$item#/l")}, of=V), {"v": [{"k": 1, "l": [7, 8]}, {"k": 2, "l": []}]}, [{"o": 1, "in": [7, 8]}, {"o": 2, "in": []}]),
        ("вызов", loop("$fn.upper($item)", of=V), {"v": ["a"]}, ["A"]), ("условие в повторе", loop({"a": 1, "b": cond("$item", 2)}, of=V), {"v": [0, 1]}, [{"a": 1}, {"a": 1, "b": 2}]),
        ("элемент", [1, cond(V, 2), 3], {"v": False}, [1, 3]), ("данные MongoDB", {"$set": {"a": loop(1, count=1)}, "$if": 1}, None, {"$set": {"a": [1]}, "$if": 1}),
        *((f"ложно {x!r}", {"c": cond(V, 1), "d": 2}, {"v": x}, {"d": 2}) for x in (None, False, 0, "", [])), *((f"верно {x!r}", {"c": cond(V, 1), "d": 2}, {"v": x}, {"c": 1, "d": 2}) for x in (True, 1, "0", [0], {}))):
        s = run(built(value, v), threads=n); same(name, ([json.loads(x) for x in bodies()], s["failed_rate"]), ([{"x": want, "y": 1}], 0))
    run(built(loop(1, count=2), target="", body=[]), threads=n); same("верхний уровень", bodies(), ["[1,1]"])
    run(built(["<l>", loop("<i>{$item}</i>", of=V), cond("", "no"), "</l>"], {"v": ["a", "b"]}, target="", body="", kind="text", type="application/xml"), threads=n); same("текст", bodies(), ["<l><i>a</i><i>b</i></l>"])

@check
def body_nodes_limits():
    """Лишнее не собирается и не уходит, повтор шлёт то же тело."""
    def why(s): return [(x["place"], x["kind"], x["count"]) for x in s.get("expression_failures", [])]
    for name, value, v, want in (("64 КиБ", loop("x" * 100, count=1000), None, "body_too_large"), ("не список", loop(1, of=V), {"v": 5}, "body_template"), ("от пустого", loop("$item", count=2, **{"from": V}), {"v": []}, "body_template"), ("длинный список", loop(1, of=V), {"v": [0] * 1001}, "body_template"), ("нет поля", loop("$item#/no", of=V), {"v": [{}]}, "absent")):
        s = run(built(value, v)); same(name, (why(s), bodies()), ([("body", want, 1)], []))
    for name, value in (("1001", loop(1, count=1001)), ("наоборот", loop(1, count={"min": 2, "max": 1})), ("глубина", loop(loop(loop(loop(1, count=1), count=1), count=1), count=1)), ("оба", loop(1, count=1, of=V)), ("лишнее", loop(1, count=1, x=1))):
        refuses(built(value), "$repeat")
    p = built(loop(1, count={"min": 1, "max": 1000})); p["workflows"][0]["program"]["steps"][0].update(client={"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}, parameters=q(codes="500,200"))
    run(p); same("повтор", (len(bodies()), len(set(bodies()))), (2, 1))

@check
def body_repeat_spread():
    """Число повторов равномерно, и одно зерно даёт те же тела."""
    p = built(loop("$loop.index", count={"min": 1, "max": 20}), rate=1000, dur=10)
    s = run(p, threads=4); first = sorted(bodies()); lengths = [len(json.loads(x)["x"]) for x in first]
    same("все", (len(first), s["failed_rate"]), (10000, 0))
    odd = {k: lengths.count(k) for k in range(1, 21) if not 400 <= lengths.count(k) <= 600}; same("доли", odd, {})
    run(p, threads=1); same("все и во второй раз", len(bodies()), 10000); same("то же зерно", sorted(bodies()) == first, True)

# http.body-compression
def unpacked(r):
    how = r.h("content-encoding")
    if how == "zstd":
        import zstandard; return zstandard.ZstdDecompressor().decompressobj().decompress(r.body)
    return gzip.decompress(r.body) if how == "gzip" else zlib.decompress(r.body)
@check
@threads
def packed_request(n):
    """Цель распаковывает то же, что шаг написал; длина — сжатая."""
    text = "привет " * 5000; file = random.Random(1).randbytes(1 << 19) + b"0" * (1 << 19); form = [{"name": "a", "value": "1"}]
    for how in ("gzip", "deflate", "zstd"):
        for target in (HTTP, HTTPS):
            pack = {"requestCompression": how}; what = f"{how} {target[:5]}"
            def sent(name, want, s, same_bytes=True):
                same(f"{what} {name}", ({hashlib.sha256(unpacked(r)).hexdigest() for r in reqs}, {r.h("content-encoding") for r in reqs}, {r.h("content-length") == str(len(r.body)) for r in reqs}, len({r.body for r in reqs}), s["failed_rate"]), ({hashlib.sha256(want).hexdigest()}, {how}, {True}, 1, 0))
            sent("JSON", json.dumps({"t": text}, ensure_ascii=False, separators=(",", ":")).encode(), run(simple(pack, ops=[op(method="POST", headers={"Content-Type": "application/json"}, body={"kind": "json", "value": {"t": text}})], target=target), threads=n))
            sent("текст", text.encode(), run(simple(pack, ops=[op(method="POST", headers={"Content-Type": "text/plain"}, body={"kind": "text", "value": text})], target=target), threads=n))
            sent("файл", file, run(upload({"file": "f"}, rate=3, target=target, more=files(f=file), http=pack), threads=n))
            sent("выражение", b'{"x":7}', run(built(7, body={"x": None}, target="/x", rate=5, http=pack), threads=n) if target == HTTP else run(simple(pack, ops=[op(method="POST", body={"kind": "json", "value": {"x": None}})], target=target, replacements=[{"target": "/x", "value": 7}]), threads=n))
            sent("форма", b"a=1", run(simple(pack, ops=[op(method="POST", headers={"Content-Type": "application/x-www-form-urlencoded"}, body={"kind": "urlencoded", "value": form})], target=target), threads=n))
    s = run(simple({"requestCompression": "gzip"}, ops=[op(method="POST", headers={"Content-Type": "application/json"}, body={"kind": "json", "value": {"t": "x"}})], outputs={"b": "$request.body#/t"}, parameters=q(codes="500,200"), rate=1, client={"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}), threads=n)
    same("повтор", (len(reqs), len({r.body for r in reqs}), s["failed_rate"]), (2, 1, .5))
    refuses(simple({"requestCompression": "br"}), "requestCompression")

@check
def packed_request_cost():
    """Неизменное тело 1 МиБ сжимается один раз: 1000 запросов стоят не дороже несжатых."""
    big = {"kind": "json", "value": {"t": "привет, мир! " * 45000}}; spent = []
    for http in (None, {"requestCompression": "gzip"}) * 2:
        was = resource.getrusage(resource.RUSAGE_CHILDREN); run(simple(http, ops=[op(method="POST", headers={"Content-Type": "application/json"}, body=big)], rate=500, dur=2)); now = resource.getrusage(resource.RUSAGE_CHILDREN)
        spent.append(now.ru_utime + now.ru_stime - was.ru_utime - was.ru_stime)
    print("  процессор, с: несжатое", spent[0::2], "сжатое", spent[1::2])
    if min(spent[1::2]) > min(spent[0::2]) * 1.05 + .1: raise AssertionError(spent)

# http.cookie-jar-control
@route("/login")
async def login(req, rep):
    """`set` — строки Set-Cookie через |."""
    await rep.send(200, [("set-cookie", x) for x in req.q.get("set", "").split("|") if x])
def jars(*steps, rate=1, initial=None, more=None, inputs=None, target=HTTP, **kw):
    """Шаги (адрес, правила cookie, параметры); что каждый послал — в `sent`."""
    list_ = [step(f"s{i}", "login" if path.startswith("set=") else "ok", parameters=(q(set=path[4:]) if path.startswith("set=") else []) + (rest[0] if rest else []), **({"http": {"cookies": rules}} if rules else {})) for i, (path, rules, *rest) in enumerate(steps)]
    p = plan([flow(list_, [ph(rate=rate)], inputs=inputs, **({"cookies": {"initial": initial}} if initial else {}))], ops=[op(), op("login", "/login")], target=target, **(more or {}))
    s = run(p, **kw); same("провалов нет", (s["failed_rate"], s.get("expression_failures")), (0, None)); return s
def sent(): return [sorted(x for x in (cookies(r) or "").split("; ") if x) for r in reqs]
def manual(**kw): return [{"in": "cookie", "name": k, "value": v} for k, v in kw.items()]
@check
@threads
def cookie_jars(n):
    """Правила шага → cookie на проводе."""
    for name, steps, want in (
        ("две банки", [("set=a=1", {"jar": "admin"}), ("", None), ("", {"jar": "admin"}), ("set=b=2", None), ("", {"jar": "admin"}), ("", {"jar": "default"})], [[], [], ["a=1"], [], ["a=1"], ["b=2"]]),
        ("удаление", [("set=a=1|b=2", None), ("", {"delete": ["a", "no"]}), ("", None)], [[], ["b=2"], ["b=2"]]),
        ("установка", [("set=a=1", None), ("", {"set": [{"name": "a", "value": "9"}, {"name": "c", "value": "3"}]}), ("", None)], [[], ["a=9", "c=3"], ["a=9", "c=3"]]),
        ("порядок", [("set=a=1|b=2", None), ("", {"clear": "all", "delete": ["c"], "set": [{"name": "c", "value": "3"}]})], [[], ["c=3"]]),
        ("закрыли браузер", [("set=a=1|b=2; Max-Age=60", None), ("", {"clear": "session"})], [[], ["b=2"]]),
        ("выключены", [("set=a=1", None), ("set=b=2", "off", manual(m="1")), ("", None)], [[], ["m=1"], ["a=1"]]),
        ("параметр главнее", [("", {"set": [{"name": "m", "value": "1"}]}, manual(m="2"))], [["m=2"]])):
        jars(*steps, threads=n); same(name, sent(), want)
    s = run(plan([flow([step(http={"cookies": {"jar": "admin"}, **follow()}, parameters=q(to="302 next", set="r=1")), step("b", "ok2"), step("c", "ok2", http={"cookies": {"jar": "admin"}})], [ph(rate=1)])], ops=[op(path="/go"), op("ok2", "/ok")]), threads=n)
    same("переход", (sent(), s["failed_rate"]), ([[], ["r=1"], [], ["r=1"]], 0))
    s = jars(("", {"set": [{"name": "who", "value": "$inputs.n"}]}), ("", None), rate=100, inputs={"n": {"kind": "iteration"}}, threads=n)
    both = sorted(x[0] for x in sent()); same("итерации не видят друг друга", (len(set(both)), len(both), {len(x) for x in sent()}), (100, 200, {1}))
    if "who=" in json.dumps(s): raise AssertionError("значение cookie в сводке")
    refuses(simple({"cookies": {"jar": "a", "wat": 1}}), "http.cookies"); refuses(plan([flow([step(f"s{i}", http={"cookies": {"jar": f"j{i}"}}) for i in range(4)])]), "at most 4 jars")

@check
def cookie_initial():
    """Начальные cookie есть у первого же запроса каждой итерации, и секрет среди них."""
    names_ = {"prefix": names(shop_test="127.0.0.1")}; at = HTTP.replace("127.0.0.1", "shop.test")
    mine = [{"name": "region", "value": "eu", "domain": "shop.test"}, {"name": "n", "value": "$inputs.n"}, {"name": "sid", "value": {"secret": "CAPACITYLAB_SECRET_0"}}]
    keys = f"{tmp}/cookie.keys"
    with os.fdopen(os.open(keys, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600), "w") as f: json.dump({"CAPACITYLAB_SECRET_0": "S3cret"}, f)
    jars(("", {"delete": ["n"]}), ("", None), rate=2, initial=mine, inputs={"n": {"kind": "random", "min": 7, "max": 7}}, more={"requiredSecretEnv": ["CAPACITYLAB_SECRET_0"]}, target=at, args=("--secrets", keys), **names_)
    same("итерации", sent(), [["region=eu", "sid=S3cret"]] * 4)
    run(simple({"host": "shop.test", "cookies": {"set": [{"name": "v", "value": "1"}]}}, more={"allowHosts": ["shop.test"]})); same("свой Host", sent()[:1], [["v=1"]])
    jars(("", None), initial=[{"name": "x", "value": "1", "domain": "other.test"}], target=at, **names_); same("другой домен", sent(), [[]])

# http.response-charset
PAGES = {}
@route("/page")
async def page(req, rep):
    body, kind = PAGES[req.q["n"]]
    await rep.send(200, [("content-type", kind)] if kind else [], body)
@check
@threads
def response_charset(n):
    """Тело ответа → значение выхода, каким оно пришло в следующий запрос."""
    def read(name, body, kind, want, more="", **kw):
        PAGES["x"] = (body, kind)
        s = run(plan([flow([step("a", "page", parameters=q(n="x"), outputs={"v": "$response.body#/v" if more == "json" else "$response.bodyText"}, **kw), step("b", parameters=q(v="$steps.a.outputs.v"))], [ph(rate=1)])], ops=[op("page", "/page"), op()]), threads=n)
        same(name, ([r.q.get("v") for r in reqs if r.path.startswith("/ok")], s["failed_rate"], [w["code"] for w in s.get("warnings", [])]), ([want], 0, []))
    hi = "Привет"; to = lambda x: {"http": {"charset": x}}; html = "text/html; charset="
    for name, body, kind in (("1251", hi.encode("cp1251"), html + "windows-1251"), ("cp1251 в кавычках", hi.encode("cp1251"), 'text/html; a=b; Charset="CP1251"'), ("UTF-16LE с BOM", b"\xff\xfe" + hi.encode("utf-16le"), "text/html"), ("BOM сильнее заголовка", b"\xff\xfe" + hi.encode("utf-16le"), html + "windows-1251"), ("UTF-16 без BOM", hi.encode("utf-16be"), html + "utf-16"), ("UTF-8", hi.encode(), "text/html"), ("UTF-8 с BOM", b"\xef\xbb\xbf" + hi.encode(), html + "utf8")): read(name, body, kind, hi)
    read("ключ шага", hi.encode("cp1251"), "text/html", hi, **to("windows-1251")); read("ключ сильнее заголовка", hi.encode("cp1251"), html + "utf-8", hi, **to("windows-1251"))
    read("latin1", "é€".encode("cp1252"), html + "ISO-8859-1", "é€"); read("нет знака", b"a\x98", html + "windows-1251", "a\ufffd"); read("пара", "a😀".encode("utf-16le"), html + "utf-16le", "a😀"); read("оборванная пара", b"\x00a\xd8\x3d\x00", html + "utf-16be", "a\ufffd\ufffd")
    j = json.dumps({"v": hi}, ensure_ascii=False); read("JSON — всегда UTF-8", j.encode(), "application/json; charset=windows-1251", hi, "json"); read("JSON по ключу", j.encode("cp1251"), "application/json", hi, "json", **to("windows-1251"))
    PAGES["x"] = (b"abc", html + "foo"); raw = hi.encode("cp1251"); PAGES["y"] = (raw, html + "windows-1251")
    s = run(plan([flow([step("a", "page", parameters=q(n="x"), outputs={"v": "$response.bodyText"})], [ph(rate=1000)])], ops=[op("page", "/page")]), threads=n)
    same("незнакомая", (s["warnings"], s["failed_rate"]), ([{"code": "charset_unknown", "workflow": "w", "step": "a", "count": 1000}], 0))
    s = run(plan([flow([step("a", "page", parameters=q(n="y"))], [ph(rate=1)])], ops=[op("page", "/page", responseChecks=[{"kind": "body_sha256_equals", "expected": "sha256:" + hashlib.sha256(raw).hexdigest()}, {"kind": "text_contains", "expected": hi}], maxResponseBytes=6)]), threads=n)
    same("хеш и предел — от присланных байтов", (s["failed_rate"], reasons(s)), (0, {})); refuses(simple({"charset": "koi8-r"}), "charset")

# http.version-select, http.h2c
AGAIN = {"retry": {"maxAttempts": 3, "on": ["network", "5xx"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}
def spoken(version=None, target=HTTPS, steps=None, ops=None, rate=20, threads=1, more=None, **kw):
    """Прогон с `httpVersion`: версии у цели, `http_versions` сводки и причины провалов."""
    o = {"targetOptions": {"target": {"httpVersion": version}}} if version else {}
    s = run(plan([flow(steps or [step(**kw)], [ph(rate=rate)])], ops=ops, target=target, **o, **(more or {})), threads=threads)
    return {r.conn.proto for r in reqs}, s["operations"][0].get("http_versions"), {k: v for k, v in faults(s).items()}
@check
@threads
def http_version(n):
    """Версия цели: что выбрано на проводе и что в сводке."""
    for name, version, target, want in (("auto", None, HTTPS, "2"), ("1.1", "1.1", HTTPS, "1.1"), ("2", "2", HTTPS, "2"), ("auto без TLS", None, HTTP, "1.1"), ("1.1 без TLS", "1.1", HTTP, "1.1"), ("h2c", "2", HTTP, "2")):
        same(name, spoken(version, target, threads=n), ({"h2" if want == "2" else "h1"}, {want: 20}, {}))
    old = f"https://localhost:{listen(tls=context(alpn=('http/1.1',)))}"; mute = f"https://localhost:{listen(tls=context(alpn=()))}"
    for name, target in (("сервер выбрал 1.1", old), ("без ALPN", mute)):
        got = spoken("2", target, threads=n, client=AGAIN); same(name, (len(reqs), got[1], [k[0] for k in got[2]], sum(got[2].values())), (0, None, ["http_version"], 20)); same("автоматически", spoken(None, target)[1], {"1.1": 20})
    refuses(simple(more={"targetOptions": {"target": {"httpVersion": "3"}}}), "httpVersion"); refuses(plan([flow([step()])], targetOptions={"target": {"httpVersion": "2"}, "b": {"httpVersion": "1.1"}}, targets={"target": HTTP, "b": HTTP}), "different httpVersion")

@check
def h2c():
    """HTTP/2 без TLS: старый сервер — `http_version`, переход несёт версию дальше, чужая настройка сильнее."""
    for kind in ("text", "cut"):
        got = spoken("2", f"http://127.0.0.1:{listen(old=kind)}", http={"timeouts": {"firstByte": 1000}}); same(kind, (len(reqs), [k[0] for k in got[2]], sum(got[2].values())), (0, ["http_version"], 20))
    a, b = f"http://127.0.0.1:{listen()}", f"http://127.0.0.1:{listen()}"; go = [step(http=follow(), parameters=q(to=f"302 {b}/ok"))]
    same("переход на цель без настройки", spoken("2", a, go, [op(path="/go")], more={"allowHosts": [b[7:]]})[0], {"h2"})
    p = plan([flow([step(http=follow(), parameters=q(to=f"302 {b}/ok"))], [ph(rate=5)])], ops=[op(path="/go")], targets={"target": a, "b": b}, targetOptions={"target": {"httpVersion": "2"}, "b": {"httpVersion": "1.1"}})
    s = run(p); same("своя настройка цели", ([(r.path[:3], r.conn.proto) for r in reqs][:2], s["operations"][0]["http_versions"]), ([("/go", "h2"), ("/ok", "h1")], {"1.1": 5}))
    body = b"x" * 300000; s = run(simple(ops=[op(path="/ok", method="POST", body={"kind": "text", "value": body.decode()})], more={"targetOptions": {"target": {"httpVersion": "2"}}})); same("большое тело", (len(reqs), {len(r.body) for r in reqs}, s["failed_rate"]), (10, {300000}, 0))

# http.pool-limits
PROBES = []
@route("/pooled")
async def pooled_page(req, rep):
    if req.q.get("probe"): PROBES.append(subprocess.run(["ss", "-tnoH", f"sport = :{req.conn.peer[1]}"], capture_output=True, text=True).stdout)
    if req.q.get("ms"): await asyncio.sleep(int(req.q["ms"]) / 1000)
    await rep.send(200, [("keep-alive", req.q["alive"])] if "alive" in req.q else [])
def pause(ms): return {"client": {"pause": {"beforeMinMs": ms, "beforeMaxMs": ms}}}
def pooled(pool, own=None, target=HTTP, rate=10, dur=1, params=None, threads=1, ops=None, steps=None, args=(), more=None, **wf):
    """Прогон с пулом: `pool` — общий, `own` — у цели."""
    o = {**({"pool": pool} if pool else {}), **({"targetOptions": {"target": {"pool": own}}} if own else {}), **(more or {})}
    return run(plan([flow(steps or [step(parameters=q(**(params or {})))], [ph(rate=rate, dur=dur)], **wf)], ops=ops or [op(path="/pooled")], target=target, **o), threads=threads, args=args)
def crowd():
    """Больше всего соединений разом, по журналу сервера."""
    ends = sorted([(c.at, 1) for c in conns] + [(c.closed or now(), -1) for c in conns]); top = n = 0
    for _, d in ends: n += d; top = max(top, n)
    return top
def blocked(s): return s["operations"][0]["timing_ms"].get("blocked", {}).get("med", 0)
@check
@threads
def pool_max(n):
    """`maxPerTarget`: у цели не больше соединений, чем разрешили; остальные ждут, и ожидание видно."""
    s = pooled({"maxPerTarget": 10}, rate=500, dur=3, params={"ms": "100"}, threads=n, maxInFlight=2000, drainSeconds=20)
    same("соединений", (crowd(), len(conns)), (10, 10)); same("провалы", faults(s), {}); same("запросов", len(reqs), s["requests"])
    # Хвост после нагрузки дольше у потока, которому досталось меньше соединений: темп меряется, пока ждут все.
    start = min(r.at for r in reqs); near("запросов в секунду", sum(start + 1 <= r.at < start + 4 for r in reqs) / 3, 100, 12)
    if blocked(s) < 1000: raise AssertionError(f"ожидания не видно: {s['operations'][0]['timing_ms']}")
    s = pooled({"maxPerTarget": 10}, rate=500, dur=2, params={"ms": "100"}, threads=n, steps=[step(parameters=q(ms="100"), timeoutMilliseconds=500)], drainSeconds=5)
    same("срок шага", ([k[0] for k in faults(s)], s["connections"]["open_max"] <= 10), (["timeout"], True))
    pooled({"maxPerTarget": 40}, own={"maxPerTarget": 4}, rate=100, params={"ms": "100"}, threads=n); same("предел цели сильнее", crowd(), 4)
    pooled({"maxPerTarget": 4}, rate=30, steps=[step(), step("b", **pause(200))], threads=n); same("простаивающее уходит ждущему", (crowd() <= 4, len(conns) <= 4), (True, True))
    s = pooled({"maxPerTarget": 4}, rate=30, params={"ms": "20"}, threads=n, connections="per-iteration"); same("per-iteration", (crowd() <= 4, len(conns), faults(s)), (True, 30, {}))
    s = pooled({"maxPerTarget": 2}, rate=100, params={"ms": "100"}, threads=n, target=HTTPS); same("HTTP/2: соединений два, потоков сколько нужно", (crowd(), faults(s), {r.conn.proto for r in reqs}), (2, {}, {"h2"}))
    if s["latency_ms"]["med"] > 200: raise AssertionError(f"HTTP/2 ждал соединения: {s['latency_ms']}")

@check
@threads
def pool_age(n):
    """`maxAge`, `idleTimeout`, `Keep-Alive` сервера: соединение уходит до срока, запросы не страдают."""
    s = pooled({"maxAgeMs": 10000}, rate=20, dur=25, params={"ms": "20"}, threads=n)
    life = [c.closed - c.at for c in conns if c.closed and c.closed < max(r.at for r in reqs) - 1]; same("провалы", faults(s), {})
    if not life or min(life) < 9.9 or max(life) > 11.3: raise AssertionError(f"соединения жили {life}")
    if s["connections"].get("closed_age", 0) < len(life): raise AssertionError(f"сводка: {s['connections']}")
    two = [step(), step("b", **pause(3000))]
    s = pooled({"idleTimeoutMs": 1000}, rate=2, steps=two, threads=n, drainSeconds=10); same("простой", (len(conns), s["connections"]["closed_idle"] >= 2, faults(s)), (4, True, {}))
    s = pooled({"idleTimeoutMs": 90000}, rate=2, steps=[step(parameters=q(alive="timeout=2")), two[1]], threads=n, drainSeconds=10); same("Keep-Alive: timeout", (len(conns), faults(s)), (4, {}))
    s = pooled({"idleTimeoutMs": 90000}, rate=1, dur=3, params={"alive": "max=0"}, threads=n); same("Keep-Alive: max=0", (len(conns), faults(s)), (3, {}))
    s = pooled(None, rate=2, steps=two, threads=n, drainSeconds=10); same("без ключа", (len(conns), "closed_idle" in s["connections"]), (2, False))

@check
def pool_parts():
    """Две машины вместе держат не больше предела; невыполнимый предел — отказ."""
    part = lambda a: plan([flow([step(parameters=q(ms="100"))], [ph(rate=200, dur=2)], drainSeconds=20)], ops=[op(path="/pooled")], pool={"maxPerTarget": 7}, executionSegment=a, executionSegmentSequence="0,1/2,1")
    a, b = runs(part("0:1/2"), part("1/2:1"), args=("--allow-parallel",), threads=2); same("соединений", (crowd(), faults(a[0]), faults(b[0])), (7, {}, {}))
    refuses({**part("0:1/2"), "pool": {"maxPerTarget": 1}}, "maxPerTarget")
    for bad in ({"idleTimeoutMs": 10}, {"maxAgeMs": 9}, {"maxPerTarget": 50001}, {"keepAliveMs": 1}): refuses(simple(more={"pool": bad}), next(iter(bad)))

@check
def pool_alive():
    """keepAlive: сокет просит ядро проверять соединение; пробы видит чужой инструмент — ss."""
    s = pooled({"keepAliveMs": 20000}, rate=1, params={"probe": "1"}); same("таймер", (faults(s), PROBES[-1:] != [] and "timer:(keepalive," in PROBES[-1]), ({}, True))
    PROBES.clear(); pooled({"idleTimeoutMs": 5000}, rate=1, params={"probe": "1"}); same("без ключа", "keepalive" in "".join(PROBES), False)

@check
@threads
def per_host(n):
    """`maxPerHost`: у одной итерации не больше соединений HTTP/1.1 с хостом, остальные запросы ждут; HTTP/2 предела не знает."""
    page = lambda many=12, **k: {"rate": 1, "threads": n, "drainSeconds": 10, "program": together([step(f"s{i}", parameters=q(ms="200")) for i in range(many)]), **k}
    s = pooled(None, **page(sockets={"maxPerHost": 6})); same("предел 6", (crowd(), len(conns), len(reqs), faults(s)), (6, 6, 12, {}))
    spread = lambda: max(r.at for r in reqs) - min(r.at for r in reqs)
    if not 0.19 < spread() < 0.35: raise AssertionError(f"не две волны по 200 мс: {spread()}")
    s = pooled(None, **page(sockets={"maxPerHost": 1})); same("предел 1", (crowd(), len(conns), len(reqs), faults(s)), (1, 1, 12, {}))
    if blocked(s) < 800: raise AssertionError(f"ожидания не видно: {s['operations'][0]['timing_ms']}")
    pooled(None, **page()); same("без ключа", len(conns), 12)
    s = pooled(None, **page(rate=4, sockets={"maxPerHost": 3})); same("предел у каждой итерации свой", (crowd() > 3, len(reqs), faults(s)), (True, 48, {}))
    s = pooled({"maxPerTarget": 4}, **page(rate=3, sockets={"maxPerHost": 3})); same("оба предела", (crowd() <= 4, len(reqs), faults(s)), (True, 36, {}))
    s = pooled(None, target=HTTPS, **page(sockets={"maxPerHost": 1})); same("HTTP/2", (len(conns), len(reqs), faults(s)), (1, 12, {}))
    if spread() > 0.15: raise AssertionError(f"HTTP/2 шёл по очереди: {spread()}")
    s = pooled(None, **page(sockets={"maxPerHost": 1}, connections="per-request")); same("per-request", (crowd(), len(conns), faults(s)), (1, 12, {}))
    for bad in (0, 257): refuses(simple(more={"workflows": [{**simple()["workflows"][0], "sockets": {"maxPerHost": bad}}]}), "maxPerHost")

# http.embedded-resources
HTML = {}
@route("/html")
async def html_page(req, rep): await rep.send(200, [("content-type", req.q.get("type", "text/html"))] + ([("set-cookie", "seen=1; Path=/")] if "cookie" in req.q else []), HTML["html"].encode())
@route("/r/*")
async def page_part(req, rep):
    if req.q.get("ms"): await asyncio.sleep(int(req.q["ms"]) / 1000)
    n = int(req.q.get("size", 100)); await rep.send(int(req.q.get("code", 200)), [], b"x" * n)
def page_run(html, resources=None, n=1, sockets={"maxPerHost": 6}, more=None, rate=4, args=(), headers={}, query={}, **x):
    """Прогон страницы: цель `target` отдаёт её, `cdn` — вторая цель."""
    HTML["html"] = html
    return run(plan([flow([step("home", operation="home", parameters=q(**query), http={"resources": resources or {}, **x.pop("http", {})}, **x)], [ph(rate=rate)], drainSeconds=20, **({"sockets": sockets} if sockets else {}))], ops=[op("home", path="/html", headers=headers)], targets={"target": HTTP, "cdn": CDN}, **(more or {})), threads=n, args=args)
def side(s, purpose="resource"): return {r["operation"]: (r["requests"], r["failed"], r.get("reasons", {})) for r in s.get("auxiliary", []) if r["purpose"] == purpose}
CDN = f"http://localhost:{listen()}"

@check
@threads
def page_resources(n):
    """30 ресурсов на двух хостах: каждый раз по одному, не больше 6 соединений на хост, чужой хост не тронут."""
    alien = listen(mute=True)
    html = "<!doctype html><title>x</title><link rel=stylesheet href=/r/main.css?ms=100>" + "".join(f"<img src='{CDN if i % 2 else ''}/r/{i}.png?ms=100'>" for i in range(29)) + f"<img src=/r/0.png?ms=100><script src='http://127.0.0.1:{alien}/ga.js'></script><script src=//ads.example/x.js></script><a href=/r/link>a</a>"
    s = page_run(html, n=n, headers={"user-agent": "shop/1", "accept-language": "fi", "x-key": "k"}, query={"cookie": 1}, rate=2); got = [r for r in reqs if r.path != "/html"]
    same("запросов", (s["requests"], len(got), len({(r.port, r.path) for r in got}), faults(s)), (2, 60, 30, {}))
    same("сводка", (side(s), s["resources"]), ({"home": (60, 0, {})}, {"loaded": 60, "skipped": {"foreign": 4, "filtered": 0, "over_limit": 0}}))
    busy = {}
    for r in got: busy.setdefault(r.port, set()).add(id(r.conn))
    if max(map(len, busy.values())) > 12 or len(busy) != 2: raise AssertionError(f"соединений на хост: {busy}")
    g = s["groups"][0]; same("страница", (g["path"], g["runs"], g.get("failed", 0)), ("page home", 2, 0))
    if not 280 < g["duration_ms"]["med"] < 700 or s["latency_ms"]["med"] > 90: raise AssertionError(f"время страницы {g['duration_ms']}, шага {s['latency_ms']}")
    r = got[0]; same("заголовки", [{k.lower(): v for k, v in r.headers}.get(k) for k in ("user-agent", "accept-language", "x-key", "referer")], ["shop/1", "fi", None, HTTP + "/"])
    same("cookie — своему хосту", {(r.port == int(HTTP.rsplit(":", 1)[1]), {k.lower(): v for k, v in r.headers}.get("cookie")) for r in got}, {(True, "seen=1"), (False, None)})

@check
@threads
def page_rules(n):
    """Фильтры, имена строк, ошибки ресурсов, пределы."""
    html = "".join(f"<img src='{p}'>" for p in ("/r/app.3f2a9c1b.png", "/r/app.77aa00bb.png", "/r/bad.css?code=500", "/r/skip.js", "/r/x/deep.png"))
    s = page_run(html, {"include": ["/r/*"], "exclude": ["*.js"], "names": "path"}, n=n)
    same("имена", (side(s), s["resources"], s["failed_rate"]), ({"home /r/app.*.png": (8, 0, {}), "home /r/bad.css": (4, 4, {"500": 4}), "home /r/x/deep.png": (4, 0, {})}, {"loaded": 12, "skipped": {"foreign": 0, "filtered": 4, "over_limit": 0}}, 0))
    same("итерации целы", s["workflows"][0]["outcomes"]["completed"], 4)
    s = page_run(html, {"failStep": True}, n=n); same("failStep", (s["workflows"][0]["outcomes"]["failed"], s["workflows"][0]["failed_at"], s["groups"][0]["failed"], s["failed_rate"]), (4, [{"step": "home", "count": 4}], 4, 0))
    s = page_run("".join(f"<img src=/r/{i}>" for i in range(230)), n=n, rate=1); same("предел 200", (side(s)["home"][0], s["resources"]["skipped"]["over_limit"]), (200, 30))
    s = page_run("".join(f"<img src='/r/{i}?size=20000000'>" for i in range(6)), n=n, rate=1, sockets={"maxPerHost": 1}); same("предел 50 МиБ", (side(s)["home"][0], s["resources"]["skipped"]["over_limit"]), (3, 3))
    s = page_run(html, n=n, query={"type": "application/json"}); same("не HTML", (len(reqs), "resources" in s, s["failed_rate"]), (4, False, 0))
    s = page_run("<img src=/r/slow?ms=3000>", n=n, rate=1, timeoutMilliseconds=500); same("срок", (side(s)["home"][:2], s["failed_rate"]), ((1, 1), 0))
    s = page_run(html, n=n, more={"targetOptions": {"target": {"httpVersion": "2"}}}); same("HTTP/2", ({r.conn.proto for r in reqs}, len(reqs)), ({"h2"}, 24))
    log = f"{tmp}/htmls{n}.jsonl"; HTML["html"] = "<img src=http://ads.example/a.png><img src=/r/1>"; run(plan([{**flow([step("home", operation="home", http={"resources": {}})], []), "arrivals": {"kind": "once"}, "maxInFlight": 1}], ops=[op("home", path="/html")], debug={"mode": "headers"}, requires=["debug.single-user", "http.embedded-resources"]), args=("--debug-journal", log)); same("журнал", [{k: v for k, v in json.loads(x).items() if k not in ("seq", "t_ms", "iter")} for x in open(log) if '"type":"resources"' in x], [{"type": "resources", "step": "home", "requests": 1, "failed": 0, "bytes": 100, "filtered": 0, "over_limit": 0, "foreign": ["http://ads.example/a.png"]}])
    bare = simple(ops=[op("home", path="/html")]); refuses({**bare, "workflows": [{**bare["workflows"][0], "program": {"id": "w", "name": "w", "steps": [step("home", operation="home", http={"resources": {"names": "x"}})]}}]}, "names")

@check
def page_browser():
    """Тот же набор, что у Chromium на той же странице, кроме того, что запросили его скрипты."""
    html = f"""<!doctype html><html><head><title>x</title><base href="/r/v1/"><link rel=stylesheet href=main.css><link rel="preload" href="/r/font.woff2" as=font crossorigin><link rel=canonical href=/r/canon>
<script src=app.js type=module></script><script src=old.js nomodule></script><script type="application/ld+json" src=/r/data.json></script><script src='{CDN}/r/lib.js?v=1&amp;w=2'></script></head>
<body><img src=a.png><img src=a.png#z><img src="\\r\\back.png"><img src="sp ace.png"><img srcset="one.png 1x, two.png 2x" src=plain.png><img src="//localhost:{CDN.rsplit(":", 1)[1]}/r/c.png">
<picture><source srcset=pic.webp type=image/webp><source srcset=pic2.png><img src=pic.png></picture><template><img src=tpl.png></template><noscript><img src=nojs.png></noscript><object data=doc.svg type=image/svg+xml></object><a href=/r/link>l</a><!-- <img src=no.png> --></body></html>"""
    HTML["html"] = html; mine = lambda: sorted({(r.port, r.target) for r in reqs if r.path.startswith("/r/")})
    reqs.clear(); subprocess.run(["chromium", "--headless=new", "--no-sandbox", "--disable-gpu", f"--user-data-dir={tmp}/chrome", "--virtual-time-budget=4000", "--dump-dom", HTTP + "/html"], capture_output=True, timeout=60); chrome = mine()
    if not chrome: raise AssertionError("Chromium ничего не запросил")
    s = page_run(html, rate=1); same("набор", mine(), chrome); same("сводка", s["resources"]["skipped"]["foreign"], 0)

# http.conditional-requests, http.browser-cache
@route("/cc")
async def cached_page(req, rep):
    """Заголовки кеша из адреса; `n` в теле — номер ответа 200."""
    g = {k.lower(): v for k, v in req.headers}; tag = f'"{req.q.get("tag", "v1")}"'
    head = [(h, req.q[k]) for k, h in (("cc", "cache-control"), ("vary", "vary"), ("age", "age"), ("exp", "expires"), ("lm", "last-modified"), ("to", "location")) if k in req.q]
    if "etag" in req.q: head.append(("etag", tag))
    if "date" in req.q: head.append(("date", email.utils.formatdate(time.time(), usegmt=True)))
    same_one = g.get("if-none-match") == tag if "etag" in req.q else "lm" in req.q and g.get("if-modified-since") == req.q["lm"]
    seen["cc"] += not same_one
    await rep.send(304 if same_one else int(req.q.get("code", 200)), head + [("content-type", "application/json")], b"" if same_one else json.dumps({"n": seen["cc"], "pad": "x" * int(req.q.get("size", 0))}).encode())
@route("/cc-page")
async def cached_html(req, rep): await rep.send(200, [("content-type", "text/html"), ("cache-control", "max-age=60")], b"<img src='/cc?cc=max-age%3D60'>")
def visitors(steps, mode="browser", users=1, each=10, pause_ms=100, keep=("cache",), more=None, ops=None, n=1, http=None, prefix=(), **x):
    """`users` человек по `each` итераций; кеш живёт с человеком."""
    w = {**flow(steps, [ph(dur=30, rate=1)]), "arrivals": {"kind": "closed", "maxRateMilli": 1000000, "thinkMinMs": pause_ms, "thinkMaxMs": pause_ms, "rampUpSeconds": 0, "holdSeconds": 30, "maxDurationSeconds": 40, "iterations": {"perUser": each}}, "maxInFlight": users,
        **({"cache": mode} if mode else {}), **({"user": {"keep": list(keep)}} if keep is not None else {}), **x}
    return run(plan([w], ops=ops or [op("page", path="/cc"), op("post", path="/cc", method="POST"), op()], **(more or {})), threads=n, prefix=prefix)
def page(id="page", http=None, headers=None, **query): return step(id, operation="page", parameters=q(**query) + [{"in": "header", "name": k, "value": v} for k, v in (headers or {}).items()], outputs={"n": "$response.body#/n"}, successCriteria=[{"left": "$statusCode", "op": "==", "right": 200}, {"left": "$response.body#/n", "op": ">=", "right": 1}], **({"http": http} if http else {}))
def used(s): return tuple(s.get("browser_cache", {}).get(k, 0) for k in ("hits", "revalidated", "stored", "evicted"))
def params(path="/ok"): return [r.q.get("n") for r in reqs if r.path == path]

@check
@threads
def cache_fresh(n):
    """Свежее не запрашивается, а выходы и критерии есть в каждой итерации; попадание не запрос."""
    after = step("b", parameters=q(n="$steps.page.outputs.n"))
    s = visitors([page(cc="max-age=60"), after], n=n)
    same("max-age", (seen["cc"], used(s), s["requests"], s["failed_rate"], params(), s["workflows"][0]["outcomes"]["completed"]), (1, (9, 0, 1, 0), 11, 0, ["1"] * 10, 10))
    same("в сводке шага — один запрос", {o["operation"]: o["requests"] for o in s["operations"] if o["requests"]}, {"page": 1, "ok": 10})
    s = visitors([page(cc="max-age=60")], keep=None, n=n); same("без памяти кеш живёт одну итерацию", (seen["cc"], used(s)), (10, (0, 0, 10, 0)))
    s = visitors([page(cc="max-age=60"), page("again", cc="max-age=60")], keep=None, n=n); same("внутри итерации", (seen["cc"], used(s)), (10, (10, 0, 10, 0)))
    s = visitors([page(cc="max-age=60")], mode=None, keep=["cookies"], n=n); same("выключен", (seen["cc"], "browser_cache" in s), (10, False))
    s = visitors([page(cc="max-age=60")], users=5, each=4, n=n); same("у каждого свой", (seen["cc"], used(s)), (5, (15, 0, 5, 0)))

@check
@threads
def cache_conditional(n):
    """`304` — успех с сохранённым телом; за ним всё как после 200."""
    after = step("b", parameters=q(n="$steps.page.outputs.n"))
    for mode in ("conditional", "browser"):
        s = visitors([page(cc="no-cache", etag="1"), after], mode=mode, n=n); hit = [r for r in reqs if r.path == "/cc"]
        same(mode, (len(hit), seen["cc"], used(s), s["failed_rate"], params()), (10, 1, (0, 9, 1, 0), 0, ["1"] * 10))
        same("статусы", s["statuses"], {"200": 11, "304": 9})
    lm = email.utils.formatdate(time.time() - 1000 * 86400, usegmt=True)
    s = visitors([page(lm=lm)], mode="conditional", n=n); same("Last-Modified", (len(reqs), seen["cc"], used(s)), (10, 1, (0, 9, 1, 0)))
    s = visitors([page(lm=lm)], n=n); same("десятая часть возраста", (len(reqs), used(s)), (1, (9, 0, 1, 0)))
    s = visitors([page(cc="max-age=60", etag="1")], mode="conditional", n=n); same("свежее в conditional спрашивают", (len(reqs), used(s)), (10, (0, 9, 1, 0)))
    s = visitors([page(cc="max-age=1", etag="1")], each=6, pause_ms=500, n=n); same("срок вышел", (seen["cc"], len(reqs) in (2, 3), used(s)[0] + used(s)[1]), (1, True, 5))

@check
def cache_rules():
    """Что не хранится, чем сбрасывается, и пределы."""
    for name, q_, want in (("no-store", dict(cc="no-store", etag="1"), 10), ("без сроков и меток", {}, 10), ("Vary: *", dict(cc="max-age=60", vary="*"), 10), ("Age", dict(cc="max-age=60", age="60"), 10), ("Expires в прошлом", dict(exp="0"), 10), ("больше предела", dict(cc="max-age=60", size=1100000), 10), ("Expires", dict(exp=email.utils.formatdate(time.time() + 600, usegmt=True)), 1), ("max-age сильнее", dict(cc="max-age=60", exp="0"), 1)):
        s = visitors([page(**q_)], pause_ms=20); same(name, (len(reqs), s["failed_rate"]), (want, 0))
    two = [page(l, headers={"accept-language": l}, cc="max-age=60", vary="Accept-Language") for l in ("fi", "en")]
    s = visitors(two); same("два языка", (len(reqs), used(s)), (2, (18, 0, 2, 0)))
    write = lambda code: step("post", operation="post", parameters=q(cc="max-age=60", code=code), successCriteria=[{"left": "$statusCode", "op": ">=", "right": 200}])
    a = page(cc="max-age=60", code=200); s = visitors([a, write(200)]); same("POST сбрасывает", (len(reqs), used(s)), (20, (0, 0, 10, 0)))
    s = visitors([page(cc="max-age=60"), page("skip", {"cache": "bypass"}, cc="max-age=60")]); same("bypass", (len(reqs), used(s)), (11, (9, 0, 1, 0)))
    s = visitors([page("drop", {"cache": "clear"}, cc="max-age=60"), page(cc="max-age=60")]); same("clear", (len(reqs), used(s)), (10, (10, 0, 10, 0)))
    s = visitors([page(headers={"if-none-match": '"z"'}, cc="max-age=60", etag="1")]); same("своё условие шага", (len(reqs), used(s)), (10, (0, 0, 0, 0)))
    s = visitors([page(headers={"cache-control": "no-cache"}, cc="max-age=60")]); same("шаг просит свежее", len(reqs), 10)
    s = visitors([page(cc="max-age=60", code=404, i="$user.iteration")]); same("провал из сети", s["failed_rate"], 1)
    wide = [page(f"p{i}", cc="max-age=600", i=i) for i in range(60)] ; big = [page(f"p{i}", cc="max-age=600", i=i, size=1000000) for i in range(10)]
    s = visitors(big, each=2); same("8 МиБ", (len(reqs), used(s)[3] > 0, s["failed_rate"]), (20, True, 0))
    s = visitors(wide, each=4, pause_ms=1); same("60 адресов", (len(reqs), used(s)), (60, (180, 0, 60, 0)))
    crowded = [step("p", operation="page", parameters=q(cc="max-age=600", i="$user.iteration"))]; s = visitors(crowded, each=230, pause_ms=1); same("200 записей", used(s), (0, 0, 230, 30))
    bare = simple(http={"cache": "clear"}); refuses(bare, "needs `cache` of the workflow")
    refuses(plan([{**flow([step()]), "cache": "always"}]), "cache")

@check
@threads
def cache_redirect(n):
    """301 помнится, цель перехода — тоже; 302 спрашивают каждый раз."""
    go = lambda code, **x: page(http=follow(), code=code, to="/cc?cc=max-age%3D60&z=1", **x)
    s = visitors([go(301)], n=n); same("301", (len(reqs), used(s), s["requests"], s["failed_rate"]), (2, (18, 0, 2, 0), 1, 0))
    s = visitors([go(302)], n=n); same("302", (len(reqs), used(s), s["requests"], s["failed_rate"]), (11, (9, 0, 1, 0), 10, 0))
    s = visitors([go(301, cc="no-store")], n=n); same("301 no-store", (len(reqs), used(s)), (11, (9, 0, 1, 0)))
    s = visitors([page(code=301, to="/ok")], n=n); same("301 без переходов", (len(reqs), s["requests"]), (1, 1))

@check
@threads
def cache_page(n):
    """Файлы страницы: свежие не запрашиваются, остальные — с условием."""
    HTML["html"] = "<img src=/cc?cc=max-age%3D60><script src='/cc?cc=no-cache&etag=1'></script><img src=/r/plain>"
    s = visitors([step("home", operation="home", http={"resources": {}})], ops=[op("home", path="/html")], n=n, sockets={"maxPerHost": 6})
    same("запросы", (collections.Counter(r.path + ("" if r.path != "/cc" else r.q["cc"]) for r in reqs), used(s)), ({"/html": 10, "/ccmax-age=60": 1, "/ccno-cache": 10, "/r/plain": 10}, (9, 9, 2, 0)))
    same("сводка", (side(s)["home"][:2], s["resources"]["loaded"]), ((21, 0), 21))
    home = step("home", operation="home", http={"resources": {}}, outputs={"u": "$response.url"}); after = step("b", parameters=q(n="$steps.home.outputs.u"))
    s = visitors([home, after], ops=[op("home", path="/cc-page"), op()], n=n)
    same("всё из кеша", (collections.Counter(r.path for r in reqs), used(s), s["failed_rate"], set(params())), ({"/cc-page": 1, "/cc": 1, "/ok": 10}, (18, 0, 2, 0), 0, {HTTP + "/cc-page"}))

@check
def cache_memory():
    """1000 пользователей по 5 ответов в 100 КБ: память — сохранённое и немного сверх."""
    s = visitors([page(f"p{i}", cc="max-age=600", i=i, size=100000) for i in range(5)], users=1000, each=2, pause_ms=500, drainSeconds=20, prefix=MEASURED)
    mib = peak_mib(); print("  память кеша, МиБ:", round(mib)); same("попадания", (used(s), s["failed_rate"]), ((5000, 0, 5000, 0), 0))
    if mib > 1000: raise AssertionError(f"память {mib} МиБ при 477 МиБ сохранённых")

main(sys.argv[2:])

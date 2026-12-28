"""Вход, подписи и имена на живом движке: check.py LOADGEN [имя…]. Go этого не умеет: цель и ожидания — здесь.
Ожидания считает стандартная библиотека Python (и `cryptography`, где нужны ключи), а не движок."""
import asyncio, base64, collections, json, os, sys, tempfile, threading, urllib.parse, hashlib, secrets as rnd
B = os.path.abspath(sys.argv[1]); only = sys.argv[2:]; tmp = tempfile.mkdtemp()
hits = []  # запрос: словарь time, method, path, query, headers, body, peer
answer = {}  # путь -> функция(запрос) -> (код, заголовки, тело)

async def serve(r, w):
    try:
        while True:
            head = (await r.readuntil(b"\r\n\r\n")).decode("latin-1").split("\r\n")
            headers = [tuple(x.split(": ", 1)) for x in head[1:] if x]
            low = {k.lower(): v for k, v in headers}
            body = await r.readexactly(int(low.get("content-length", 0)))
            method, target, _ = head[0].split(" ")
            url = urllib.parse.urlsplit(target)
            hit = dict(time=asyncio.get_running_loop().time(), method=method, target=target, path=url.path, query=dict(urllib.parse.parse_qsl(url.query)), headers=low, raw=headers, body=body, peer=w.get_extra_info("peername"))
            hits.append(hit)
            if low.get("upgrade", "").lower() == "websocket":
                accept = base64.b64encode(hashlib.sha1((low["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
                w.write(f"HTTP/1.1 101 X\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: {accept}\r\n\r\n".encode() + b"\x81\x02hi\x88\x02\x03\xe8")
                await w.drain(); await asyncio.sleep(0.2); return
            code, more, out = answer.get(url.path, lambda h: (200, {}, b'{"ok":true}'))(hit)
            if asyncio.iscoroutine(out): out = await out
            w.write(f"HTTP/1.1 {code} X\r\ncontent-length: {len(out)}\r\n{''.join(f'{k}: {v}' + chr(13) + chr(10) for k, v in ({'content-type': 'application/json'} | more).items())}\r\n".encode() + out)
    except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
    finally: w.close()
loop = asyncio.new_event_loop()
server = loop.run_until_complete(asyncio.start_server(serve, "127.0.0.1", 0, backlog=4096)); port = server.sockets[0].getsockname()[1]
threading.Thread(target=loop.run_forever, daemon=True).start()

SECRET = "CAPACITYLAB_SECRET_"
def slot(n): return {"secret": f"{SECRET}{n}"}
def step(id="a", operation="ok", **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def op(id, path=None, **x): return {"id": id, "method": "GET", "path": path or f"/{id}", "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": [], **x}
def flow(steps, inputs=None, rate=50, seconds=2, id="w", **x):
    program = {"id": id, "name": id, "steps": steps, **({"inputs": inputs} if inputs else {})}
    phase = {"id": "s", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": rate * 1000, "rateMilli": rate * 1000}
    return {"id": id, "deploymentId": "target", "operationId": "ok", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 5, "phases": [phase], "program": program, **x}
def plan(flows, ops=(), keys=0, **x):
    env = [f"{SECRET}{i}" for i in range(keys)]
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": f"http://127.0.0.1:{port}"}, "operations": [op("ok"), *ops], "requiredSecretEnv": env, "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": flows, **x}
def run(p, values=(), threads=1, args=(), strict=True, codes=()):
    """Прогон; ответ — (сводка, код, весь вывод вместе с текстом сводки). `hits` — запросы только этого прогона."""
    hits.clear()
    async def go():
        a, s = f"{tmp}/plan.json", f"{tmp}/out.json"; k = f"{tmp}/keys.json"
        json.dump(p, open(a, "w"))
        with os.fdopen(os.open(k, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600), "w") as f: json.dump({f"{SECRET}{i}": v for i, v in enumerate(values)}, f)
        proc = await asyncio.create_subprocess_exec(B, "run", "--plan", a, "--summary", s, "--run-id", "same", "--secrets", k, *args, stdout=-1, stderr=-1,
            env={**os.environ, "LOADGEN_THREADS": str(threads)})
        out, err = await proc.communicate()
        text = open(s).read() if os.path.exists(s) else ""
        if text: os.remove(s)
        if strict and proc.returncode not in (0, *codes): raise AssertionError(f"код {proc.returncode}: {(out + err).decode()[:600]}")
        return (json.loads(text) if text else {}), proc.returncode, out.decode() + err.decode() + text
    return asyncio.run(go())
EDGE = os.environ.get("EDGE_DIR")  # папка capacitylab-edge: с ней проверяется и путь LOAD/ -> план -> движок -> сводка
def cli(folder, env, *args, command="run", codes=(0,), edit=()):
    """`run` локального CLI над oracle/auth/load/<folder>, где `edit` — замены (было, стало); ответ — (сводка, весь вывод)."""
    import shutil
    hits.clear()
    where = f"{tmp}/load-{rnd.token_hex(4)}"
    shutil.copytree(os.path.join(os.path.dirname(os.path.abspath(__file__)), "load", folder), where)
    for was, now in edit:
        found = 0
        for name in os.listdir(where):
            text = open(f"{where}/{name}").read(); found += text.count(was)
            open(f"{where}/{name}", "w").write(text.replace(was, now))
        if not found: raise AssertionError(f"в LOAD/ нет {was!r}")
    async def go():
        s = f"{tmp}/cli.json"
        more = ["--summary", s] if command == "run" else []
        proc = await asyncio.create_subprocess_exec("bun", f"{EDGE}/cli/enterprise-cli.ts", command, where, "--target", f"http://127.0.0.1:{port}", *args, *more, stdout=-1, stderr=-1, env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, **env})
        out, err = await proc.communicate()
        text = open(s).read() if os.path.exists(s) else ""
        if text: os.remove(s)
        if proc.returncode not in codes: raise AssertionError(f"CLI, код {proc.returncode}: {(out + err).decode()[:900]}")
        return (json.loads(text) if text else {}), out.decode() + err.decode() + text
    return asyncio.run(go())
checks = {}
def check(f): checks[f.__name__] = f; return f
def same(name, got, want):
    if got != want: raise AssertionError(f"{name}: {got!r}, а нужно {want!r}")
def hidden(name, text, *values):
    """Ни одного значения и ни одного его base64 в выводе; само значение в ошибку не пишется."""
    for i, v in enumerate(values):
        for form in {v, base64.b64encode(v.encode()).decode(), urllib.parse.quote(v)}:
            if form in text: raise AssertionError(f"{name}: секрет {i} виден в выводе")
def count(s): return s["requests"], s["statuses"]

@check
def basic():
    """Пароль с умлаутом, шаг без входа, рукопожатие WebSocket; пароля нет в выводе."""
    auth = {"auth": {"type": "basic", "username": "loadbot", "password": slot(0)}}
    word = "pässword"; want = "Basic " + base64.b64encode(f"loadbot:{word}".encode()).decode()
    same("вектор ТЗ", want, "Basic bG9hZGJvdDpww6Rzc3dvcmQ=")
    p = plan([flow([step("a", http=auth), step("b", "open"), step("c", "bad", http=auth)])], [op("open"), op("bad")], 1)
    answer["/bad"] = lambda h: (500, {}, json.dumps({"echo": h["headers"]["authorization"]}).encode())
    for n in (1, 4):
        s, code, text = run(p, [word], n)
        same(f"потоков {n}: счёт", count(s), (300, {"200": 200, "500": 100}))
        same("с входом", {h["headers"].get("authorization") for h in hits if h["path"] != "/open"}, {want})
        same("без входа", {h["headers"].get("authorization") for h in hits if h["path"] == "/open"}, {None})
        hidden("сводка и stdout", text, word, f"loadbot:{word}")
    ws = plan([flow([step("a", "ws", http=auth, websocket={"messages": [{"holdMs": 100}]})])], [op("ws", websocket=True, expectedStatuses=[101])], 1)
    s, code, text = run(ws, [word])
    if not hits: raise AssertionError(f"websocket: нет запросов: {text[:300]}")
    same("рукопожатие", {h["headers"].get("authorization") for h in hits}, {want})

    if EDGE:
        s, text = cli("basic", {"API_PASSWORD": word}, "--rps", "20", "--duration", "5s")
        same("LOAD/: вход", collections.Counter((h["path"], h["headers"].get("authorization")) for h in hits), {("/cart", want): 100, ("/health", None): 100})
        hidden("LOAD/: вывод и сводка", text, word, f"loadbot:{word}")

@check
def basic_name():
    """Двоеточие в имени из таблицы — провал шага без запроса."""
    p = plan([flow([step(http={"auth": {"type": "basic", "username": "$inputs.r#/n", "password": slot(0)}})], {"r": {"kind": "row", "data": "t", "order": "sequential"}})], keys=1, data={"t": [{"n": "a:b"}]})
    for n in (1, 4):
        s, code, text = run(p, ["pass-word-1"], n)
        same("запросов", len(hits), 0)
        same("итераций провалено", s["workflows"][0]["outcomes"]["failed"], 100)
        if "auth_invalid" not in text: raise AssertionError("в сводке нет auth_invalid")

def b64d(x): return base64.urlsafe_b64decode(x + "=" * (-len(x) % 4))
def pem(key):
    from cryptography.hazmat.primitives import serialization as ser
    return key.private_bytes(ser.Encoding.PEM, ser.PrivateFormat.PKCS8, ser.NoEncryption()).decode()
def jwt_keys():
    """alg -> (секрет, проверка(вход, подпись)); ключи новые на каждый прогон, проверяет `cryptography`."""
    from cryptography.hazmat.primitives import hashes as H, serialization as ser
    from cryptography.hazmat.primitives.asymmetric import rsa, ec, ed25519, padding as P, utils as U
    import hmac
    R = rsa.generate_private_key(65537, 2048); E = ec.generate_private_key(ec.SECP256R1()); D = ed25519.Ed25519PrivateKey.generate()
    old = lambda k: k.private_bytes(ser.Encoding.PEM, ser.PrivateFormat.TraditionalOpenSSL, ser.NoEncryption()).decode()
    def es(m, s):
        same("ES256: байт подписи", len(s), 64)
        E.public_key().verify(U.encode_dss_signature(int.from_bytes(s[:32], "big"), int.from_bytes(s[32:], "big")), m, ec.ECDSA(H.SHA256()))
    def hs(n):
        k = rnd.token_hex(n // 8); return k, lambda m, s: same(f"HS{n}", s, hmac.new(k.encode(), m, f"sha{n}").digest())
    pss = lambda m, s: R.public_key().verify(s, m, P.PSS(P.MGF1(H.SHA256()), 32), H.SHA256())
    return {"HS256": hs(256), "HS384": hs(384), "HS512": hs(512), "RS256": (old(R), lambda m, s: R.public_key().verify(s, m, P.PKCS1v15(), H.SHA256())),
        "PS256": (pem(R), pss), "ES256": (old(E), es), "EdDSA": (pem(D), lambda m, s: D.public_key().verify(s, m))}, (R, E, D)

@check
def jwt():
    """Семь алгоритмов, 1000 токенов ES256, повторное использование, отказы ключей, ключа и токена нет в выводе."""
    import time
    keys, (R, E, D) = jwt_keys()
    def claims_of(h, name="authorization", prefix="Bearer "):
        t = h["headers"][name]; same("приставка", t[:len(prefix)], prefix); t = t[len(prefix):]
        head, body, sig = t.split("."); return t, json.loads(b64d(head)), json.loads(b64d(body)), f"{head}.{body}".encode(), b64d(sig)
    for alg, (key, verify) in keys.items():
        auth = {"auth": {"type": "jwt", "alg": alg, "key": slot(0), "kid": "k1", "claims": {"iss": "load", "sub": "$inputs.u"}, "ttlMs": 60000}}
        p = plan([flow([step(http=auth), step("b", http=auth)], {"u": {"kind": "uuid"}}, rate=100 if alg == "ES256" else 20, seconds=10 if alg == "ES256" else 2)], keys=1)
        for n in (1, 4):
            s, code, text = run(p, [key], n); its = 1000 if alg == "ES256" else 40
            same(f"{alg}, потоков {n}: счёт", count(s), (2 * its, {"200": 2 * its}))
            seen = collections.Counter()
            for h in hits:
                t, head, c, m, sig = claims_of(h); verify(m, sig); seen[t] += 1
                same("заголовок", head, {"alg": alg, "typ": "JWT", "kid": "k1"}); same("срок", c["exp"] - c["iat"], 60); same("поля", sorted(c), ["exp", "iat", "iss", "jti", "sub"])
                if abs(c["iat"] - time.time()) > 30 or not isinstance(c["iat"], int): raise AssertionError(f"iat {c['iat']}")
            same(f"{alg}: токенов, по два запроса", (len(seen), set(seen.values())), (its, {2}))
            hidden("вывод", text, key, *list(seen)[:20])
            for line in key.split("\n")[1:-2]:
                if line and line in text: raise AssertionError("строка ключа видна")
    # JWK, base64 и hex дают ту же подпись, что PEM и текст.
    enc = lambda n, size=None: base64.urlsafe_b64encode(n.to_bytes(size or (n.bit_length() + 7) // 8, "big")).decode().rstrip("=")
    r = R.private_numbers(); jwk = {"kty": "RSA", "n": enc(r.public_numbers.n), "e": enc(r.public_numbers.e), "d": enc(r.d), "p": enc(r.p), "q": enc(r.q), "dp": enc(r.dmp1), "dq": enc(r.dmq1), "qi": enc(r.iqmp)}
    ejwk = {"kty": "EC", "crv": "P-256", "d": enc(E.private_numbers().private_value, 32)}; raw = rnd.token_bytes(32)
    import hmac
    mac = lambda m, s: same("HS256 байтами", s, hmac.new(raw, m, "sha256").digest())
    for alg, key, more, verify in [("RS256", json.dumps(jwk), {}, keys["RS256"][1]), ("ES256", json.dumps(ejwk), {}, keys["ES256"][1]), ("HS256", base64.b64encode(raw).decode(), {"keyEncoding": "base64"}, mac), ("HS256", raw.hex(), {"keyEncoding": "hex"}, mac)]:
        run(plan([flow([step(http={"auth": {"type": "jwt", "alg": alg, "key": slot(0), **more}})], rate=5)], keys=1), [key])
        for h in hits: _, _, _, m, sig = claims_of(h); verify(m, sig)
    # Токен живёт дольше итерации: цель сама смотрит срок.
    late = []
    def judge(h):
        _, _, c, _, _ = claims_of(h, "x-gate", ""); late.append(c["exp"] - time.time()); return (200 if c["exp"] > time.time() else 401), {}, b"{}"
    answer["/ok"] = judge
    auth = {"auth": {"type": "jwt", "alg": "ES256", "key": slot(0), "claims": {"sub": "$inputs.r#/u"}, "ttlMs": 10000, "reuse": "expiry", "header": "X-Gate", "prefix": ""}}
    p = plan([flow([step(http=auth)], {"r": {"kind": "row", "data": "t", "order": "sequential"}}, rate=20, seconds=60)], keys=1, data={"t": [{"u": f"u{i}"} for i in range(4)]})
    s, code, text = run(p, [keys["ES256"][0]])
    same("60 с с ttl 10s", count(s), (1200, {"200": 1200}))
    mine = collections.defaultdict(set)
    for h in hits: t, _, c, _, _ = claims_of(h, "x-gate", ""); mine[c["sub"]].add(t)
    if len(mine) != 4 or not all(6 <= len(v) <= 8 for v in mine.values()): raise AssertionError(f"токенов на пользователя: {[len(v) for v in mine.values()]}")
    if min(late) < 0.9: raise AssertionError(f"токен отдан за {min(late):.2f} с до конца")
    hidden("вывод", text, *[t for v in mine.values() for t in v])
    # Свой заголовок с токеном на чужой хост не идёт ни переходом, ни прямым адресом.
    answer.clear(); answer["/ok"] = lambda h: (302, {"location": f"http://localhost:{port}/away"}, b"")
    auth = {"auth": {"type": "jwt", "alg": "ES256", "key": slot(0), "claims": {"sub": "a"}, "ttlMs": 60000, "header": "X-Gate", "prefix": ""}, "redirects": {"max": 2}}
    for n in (1, 4):
        s, code, text = run(plan([flow([step(http=auth)], rate=10)], keys=1, allowHosts=[f"localhost:{port}"]), [keys["ES256"][0]], n)
        same(f"потоков {n}: токен", collections.Counter((h["path"], "x-gate" in h["headers"]) for h in hits), {("/ok", True): 20, ("/away", False): 20})
    answer.clear()
    # Негодный ключ отклоняет план до нагрузки.
    for alg, key, word in [("HS256", rnd.token_hex(8), "at least 32 bytes"), ("ES256", keys["RS256"][0], "P-256"), ("RS256", keys["RS256"][0].replace("A", "!"), "not a readable"), ("none", rnd.token_hex(32), "not supported")]:
        s, code, text = run(plan([flow([step(http={"auth": {"type": "jwt", "alg": alg, "key": slot(0)}})])], keys=1), [key], strict=False)
        if code == 0 or hits or word not in text: raise AssertionError(f"{alg}: код {code}, запросов {len(hits)}, нет «{word}»: {text[:300]}")
        hidden("отказ", text, key, *[x for x in key.split("\n") if len(x) > 30])
    if EDGE:
        s, text = cli("jwt", {"SIGNING_KEY": keys["ES256"][0]}, "--rps", "20", "--duration", "5s")
        answer.clear(); same("LOAD/: запросов", len(hits), 100)
        for h in hits: _, _, c, m, sig = claims_of(h); keys["ES256"][1](m, sig); same("LOAD/: срок и поля", (c["exp"] - c["iat"], c["aud"]), (120, "api"))
        hidden("LOAD/: вывод", text, keys["ES256"][0])

@check
def hashes():
    """HMAC секретным ключом в адресе и заголовке; в примерах провала и в журнале его нет."""
    import hmac
    key = rnd.token_hex(16)
    sign = "$fn.%s($fn.hmac('sha256', $inputs.k, $inputs.id))"
    p = plan([flow([step(parameters=[{"name": "s", "in": "query", "value": sign % "hex"}, {"name": "X-Sum", "in": "header", "value": sign % "base64"}, {"name": "id", "in": "query", "value": "$inputs.id"}], checks=[{"name": "body", "kind": "json_pointer_equals", "pointer": "/no", "expected": "x"}])], {"k": {"kind": "secret", "name": "K"}, "id": {"kind": "uuid"}}, rate=20)], keys=1, inputSecretEnvironment={"K": SECRET + "0"})
    answer["/ok"] = lambda h: (200, {}, json.dumps({"no": h["query"]["s"], "sum": h["headers"]["x-sum"]}).encode())
    for n in (1, 4):
        s, code, text = run(p, [key], n, codes=(3, 4))
        same("запросов", len(hits), 40)
        for h in hits:
            d = hmac.new(key.encode(), h["query"]["id"].encode(), "sha256").digest(); same("HMAC", (h["query"]["s"], h["headers"]["x-sum"]), (d.hex(), base64.b64encode(d).decode()))
            for form in (d.hex(), base64.b64encode(d).decode()[:40]):
                if form in text: raise AssertionError("HMAC виден в выводе: " + text[max(0, text.index(form) - 200):text.index(form)])
        hidden("вывод", text, key)

class Digest:
    """Сервер Digest на hashlib: выдаёт nonce, сверяет ответ, помнит nc каждого nonce."""
    def __init__(self, user, word, alg="MD5", qop='qop="auth", ', life=0): self.user, self.word, self.alg, self.qop, self.life, self.seen, self.wrong = user, word, alg, qop, life, {}, 0
    def call(self, stale=False):
        n = rnd.token_hex(12); self.seen[n] = []
        return 401, {"WWW-Authenticate": f'Digest realm="r, \\"1\\"", {self.qop}algorithm={self.alg}, nonce="{n}", opaque="o"' + (", stale=true" if stale else "")}, b"{}"
    def __call__(self, h):
        import re
        a = h["headers"].get("authorization")
        if a is None: return self.call()
        f = {k: re.sub(r"\\(.)", r"\1", q) if q else t for k, q, t in re.findall(r'(\w+)=(?:"((?:[^"\\]|\\.)*)"|([^\s,"]+))', a)}
        H = lambda x: (hashlib.sha256 if self.alg.startswith("SHA") else hashlib.md5)(x.encode()).hexdigest()
        key = H(f"{self.user}:{f['realm']}:{self.word}")
        if self.alg.endswith("sess"): key = H(f"{key}:{f['nonce']}:{f['cnonce']}")
        tail = H(f"{h['method']}:{h['target']}")
        want = H(f"{key}:{f['nonce']}:{f['nc']}:{f['cnonce']}:{f['qop']}:{tail}" if self.qop else f"{key}:{f['nonce']}:{tail}")
        same("uri", f["uri"], h["target"])
        if f["response"] != want or f["username"] != self.user: self.wrong += 1; return self.call()
        used = self.seen[f["nonce"]]
        if self.life and len(used) >= self.life: return self.call(True)
        used.append(int(f.get("nc", "0"), 16)); return 200, {}, b'{"ok":true}'

def aux(s): return {(a["purpose"], a["operation"]): (a["requests"], a["failed"]) for a in s.get("auxiliary", [])}

@check
def digest():
    """5 шагов — 6 запросов; nc без повторов и у параллельных; stale, неверный пароль, пустой вызов, тело 100 КиБ."""
    word = "Circle of Life"
    auth = {"auth": {"type": "digest", "username": "Mufasa", "password": slot(0)}}
    names = ["d1", "d2", "d3", "d4", "d5"]
    ops = [op(x, f"/{x}") for x in names]
    row = plan([flow([step(x, x, http=auth, parameters=[{"name": "q", "in": "query", "value": "a b"}]) for x in names])], ops, 1)
    for alg, qop in [("MD5", 'qop="auth", '), ("MD5-sess", 'qop="auth,auth-int", '), ("SHA-256", 'qop="auth", '), ("SHA-256-sess", 'qop="auth", '), ("MD5", "")]:
        for n in (1, 4):
            d = Digest("Mufasa", word, alg, qop)
            for x in names: answer[f"/{x}"] = d
            s, code, text = run(row, [word], n)
            same(f"{alg} {n}: запросов", (len(hits), d.wrong), (600, 0)); same("счёт", count(s), (500, {"200": 500})); same("вход", aux(s), {("auth", "d1"): (100, 0)})
            if qop: same("nc", {tuple(v) for v in d.seen.values()}, {(1, 2, 3, 4, 5)})
            hidden("вывод", text, word)
    d = Digest("Mufasa", word, "SHA-256", life=2)
    for x in names: answer[f"/{x}"] = d
    s, code, text = run(row, [word], 1)
    same("stale", (count(s), d.wrong, aux(s)), ((500, {"200": 500}), 0, {("auth", "d1"): (100, 0), ("auth", "d3"): (100, 0), ("auth", "d5"): (100, 0)}))
    for said, reason, sent in [(Digest("Mufasa", "other"), "digest_rejected", 200), (lambda h: (401, {"WWW-Authenticate": "Digest"}, b"{}"), "digest_challenge", 100)]:
        answer["/d1"] = said
        s, code, text = run(plan([flow([step("d1", "d1", http=auth)])], ops, 1), [word], 4)
        same(reason, (len(hits), s["failures"][0]["transport"][0]["code"]), (sent, reason))
    d = answer["/up"] = Digest("Mufasa", word)
    big = {"x": "y" * 100_000}
    s, code, text = run(plan([flow([step("up", "up", http=auth)], rate=10)], [op("up", method="POST", body={"kind": "json", "value": big})], 1), [word], 1)
    same("тело", ([len(h["body"]) for h in hits][:4], count(s)), ([0, len(json.dumps(big, separators=(",", ":"))), 0, len(json.dumps(big, separators=(",", ":")))], (20, {"200": 20})))
    if EDGE:
        answer["/cart"] = d = Digest("loadbot", word)
        s, text = cli("basic", {"API_PASSWORD": word}, "--rps", "20", "--duration", "5s", edit=[("type: basic", "type: digest")])
        same("LOAD/", ([tuple(v) for v in d.seen.values()], d.wrong, sum(a["requests"] for a in s["auxiliary"])), ([(1,)] * 100, 0, 100)); hidden("LOAD/: вывод", text, word)
        del answer["/cart"]
    from shutil import which
    if which("apache2"): apache(auth, word)
    else: print("      apache2 нет: MD5 сверен только с hashlib")

def apache(auth, word):
    """mod_auth_digest: чужая реализация MD5."""
    import subprocess, time, socket
    root = f"{tmp}/www"; os.makedirs(root); open(f"{root}/a", "w").write("{}")
    with socket.socket() as x: x.bind(("127.0.0.1", 0)); p2 = x.getsockname()[1]
    open(f"{tmp}/pw", "w").write("Mufasa:zone:" + hashlib.md5(f"Mufasa:zone:{word}".encode()).hexdigest() + "\n")
    mods = "".join(f"LoadModule {m}_module /usr/lib/apache2/modules/mod_{m}.so\n" for m in ["mpm_event", "authn_core", "authn_file", "authz_core", "authz_user", "auth_digest"])
    open(f"{tmp}/httpd.conf", "w").write(f'{mods}ServerName x\nListen 127.0.0.1:{p2}\nPidFile {tmp}/pid\nErrorLog {tmp}/err\nDocumentRoot {root}\nLogFormat "%>s" s\n<Directory {root}>\nAuthType Digest\nAuthName zone\nAuthUserFile {tmp}/pw\nRequire valid-user\n</Directory>\n')
    a = subprocess.Popen(["apache2", "-X", "-f", f"{tmp}/httpd.conf"])
    try:
        time.sleep(1)
        p = plan([flow([step(x, "a", http=auth) for x in "abcde"])], [op("a")], 1); p["targets"] = {"target": f"http://127.0.0.1:{p2}"}
        s, code, text = run(p, [word], 4)
        same("Apache", (count(s), aux(s)), ((500, {"200": 500}), {("auth", "a"): (100, 0)}))
    finally: a.terminate(); a.wait()

class Login:
    """Сервер токенов и цель, которая их сверяет."""
    def __init__(self, life=None, more=None): self.life, self.more, self.live, self.asked, self.no, self.down, self.n = life, more or {}, {}, [], 0, False, 0
    def token(self, h):
        now = h["time"]; f = dict(urllib.parse.parse_qsl(h["body"].decode())); self.asked.append((now, f, h["headers"].get("authorization")))
        if self.down: return 503, {}, b"<html>busy</html>"
        self.n += 1; t = f"at-{self.n}-{rnd.token_hex(8)}"; self.live[t] = now + (self.life or 1e9)
        return 200, {}, json.dumps({"access_token": t, "token_type": "Bearer", **({"expires_in": self.life} if self.life else {}), **self.more}).encode()
    def target(self, h):
        t = h["headers"].get("authorization", "").removeprefix("Bearer ")
        if self.live.get(t, 0) > h["time"]: return 200, {}, b'{"ok":true}'
        self.no += 1; return 401, {}, b"{}"
    def __enter__(self): answer["/token"], answer["/ok"] = self.token, self.target; return self
    def __exit__(self, *_): del answer["/token"], answer["/ok"]
def oauth(**x): return {"auth": {"type": "oauth2", "tokenUrl": f"http://127.0.0.1:{port}/token", "grant": "client_credentials", "clientId": "a:b", "clientSecret": slot(0), **x}}

@check
def oauth2():
    """Обновление до срока, отзыв, сбой входа, отказ до старта, вход пользователя, jwt-клиент."""
    key = "cl ient-s&cret-" + rnd.token_hex(6)
    one = lambda http=None, **x: plan([flow([step(http=http or oauth())], **x)], keys=2)
    name = ("auth", "oauth2:127.0.0.1")
    basic = "Basic " + base64.b64encode(f"a%3Ab:{urllib.parse.quote_plus(key)}".encode()).decode()
    for n in (1, 4):
        with Login(6) as l:
            s, code, text = run(one(oauth(scope="read write"), rate=100, seconds=20), [key, ""], n)
            same(f"{n}: 401", l.no, 0); same("счёт", count(s), (2000, {"200": 2000})); same("аutх в сводке", aux(s)[name], (len(l.asked), 0))
            if not 4 * n <= len(l.asked) <= 8 * n: raise AssertionError(f"токенов {len(l.asked)} на {n} потоков")
            same("запрос токена", {(json.dumps(f), a) for _, f, a in l.asked}, {(json.dumps({"grant_type": "client_credentials", "scope": "read write"}), basic)})
            hidden("вывод", text, key, *l.live)
    # Отзыв посреди прогона: у каждого потока одна пачка 401, шаги целы.
    for n in (1, 4):
        with Login() as l:
            threading.Timer(2.0, l.live.clear).start()
            s, code, text = run(one(rate=200, seconds=4), [key, ""], n)
            same("после отзыва", count(s), (800, {"200": 800})); same("токенов", len(l.asked), 2 * n)
            same("401 — отдельно", aux(s)[("auth", "ok")][0], l.no)
            if not n <= l.no <= 20 * n: raise AssertionError(f"401: {l.no}")
    # Сервер входа лежит меньше, чем живёт старый токен.
    with Login(10) as l:
        threading.Timer(4.0, lambda: setattr(l, "down", True)).start(); threading.Timer(8.0, lambda: setattr(l, "down", False)).start()
        s, code, text = run(one(rate=50, seconds=14), [key, ""], 1)
        same("сбой входа", (count(s), l.no), ((700, {"200": 700}), 0))
        if aux(s)[name][1] < 1: raise AssertionError("сбоя входа в сводке нет")
    # Отказ до старта.
    for reply, why in [((401, {}, json.dumps({"error": "invalid_client", "error_description": key}).encode()), "401 invalid_client"), ((200, {}, b"<html>"), "200 without a token")]:
        answer["/token"] = lambda h: reply
        s, code, text = run(one(), [key, ""], 4, strict=False)
        same("до старта", ([h["path"] for h in hits], code != 0, why in text), (["/token"], True, True)); hidden("вывод", text, key)
    # Токен пользователя: вход раз в итерацию; кривой ответ — auth_token у шага.
    user = lambda: plan([flow([step("a", http=oauth(grant="password", username="$inputs.u", password=slot(1), clientAuth="body")), step("b", http=oauth(grant="password", username="$inputs.u", password=slot(1), clientAuth="body"))], {"u": {"kind": "uuid"}}, rate=20)], keys=2)
    for n in (1, 4):
        with Login(60, {"refresh_token": "rt-" + rnd.token_hex(8)}) as l:
            s, code, text = run(user(), [key, "pass word+1"], n)
            same("password", (count(s), len(l.asked), l.no, len({f["username"] for _, f, _ in l.asked})), ((80, {"200": 80}), 40, 0, 40))
            same("форма", {(f["grant_type"], f["password"], f["client_id"], f["client_secret"], a) for _, f, a in l.asked}, {("password", "pass word+1", "a:b", key, None)}); hidden("вывод", text, key, "pass word+1", *l.live)
        with Login() as l:
            l.down = True
            s, code, text = run(user(), [key, "pass word+1"], n)
            same("без токена", ({h["path"] for h in hits}, len(l.asked)), ({"/token"}, 40))
            same("провал", [(f["kind"], f["fn"], f["count"]) for f in s["expression_failures"]], [("auth_token", "oauth2: 503", 40)])
    keys, _ = jwt_keys()
    with Login() as l:
        alg = "ES256"; k, verify = keys[alg]
        s, code, text = run(one(oauth(clientAuth="jwt", assertion={"alg": alg, "key": slot(1), "kid": "k1"})), [key, k], 1)
        f = l.asked[0][1]; h, c, sig = f["client_assertion"].split("."); verify(f"{h}.{c}".encode(), b64d(sig)); c = json.loads(b64d(c))
        same("утверждение", (c["iss"], c["sub"], c["aud"], f["client_assertion_type"], count(s)[0]), ("a:b", "a:b", f"http://127.0.0.1:{port}/token", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer", 100))
        if len(c["jti"]) < 16 or c["exp"] <= c["iat"]: raise AssertionError("jti, exp")
    if EDGE:
        with Login(60) as l:
            answer["/cart"] = l.target
            s, text = cli("oauth", {"API_PASSWORD": key}, "--rps", "20", "--duration", "5s", edit=[("TOKEN_URL", f"http://127.0.0.1:{port}/token")])
            same("LOAD/", (l.no, count(s), aux(s)[name][0]), (0, (200, {"200": 200}), len(l.asked))); hidden("LOAD/: вывод", text, key, *l.live)
            answer["/token"] = lambda h: (400, {}, b'{"error":"invalid_client"}')
            _, text = cli("oauth", {"API_PASSWORD": key}, "--rps", "20", "--duration", "5s", edit=[("TOKEN_URL", f"http://127.0.0.1:{port}/token")], codes=(5,))
            del answer["/cart"]

MESSAGE = "{$request.method}\n{$request.path}\n{$request.query}\n{$sign.unix}\n{$sign.nonce}\n{$request.header.host}\n{$request.header.content-type}\n{$request.body_sha256}\n{$request.body}"
def sign(message=MESSAGE, **x):
    return {"sign": {"algorithm": "hmac-sha256", "key": slot(0), "message": message, "encoding": "hex", "into": [{"header": "X-Time", "value": "$sign.unix"}, {"header": "X-Nonce", "value": "$sign.nonce"}, {"header": "X-Signature", "value": "v1={$sign.signature}"}], **x}}
NODE = """
const c = require("node:crypto"), [key, hits] = JSON.parse(require("node:fs").readFileSync(0, "utf8")); let good = 0
for (const h of hits) {
  const body = Buffer.from(h.body, "base64"), [path, query = ""] = h.target.split("?")
  const mac = c.createHmac("sha256", key).update([h.method, path, query, h.headers["x-time"], h.headers["x-nonce"], h.headers.host, h.headers["content-type"], c.createHash("sha256").update(body).digest("hex"), ""].join("\\n")).update(body).digest("hex")
  if (h.headers["x-signature"].length === mac.length + 3 && c.timingSafeEqual(Buffer.from(h.headers["x-signature"]), Buffer.from("v1=" + mac))) good++
}
console.log(good)"""
def node_accepts(key):
    """Сколько принятых запросов подписаны верно: считает Node `crypto` по байтам с провода."""
    import subprocess
    rows = [{"method": h["method"], "target": h["target"], "headers": h["headers"], "body": base64.b64encode(h["body"]).decode()} for h in hits]
    r = subprocess.run(["node", "-e", NODE], input=json.dumps([key, rows]), capture_output=True, text=True)
    if r.returncode: raise AssertionError(r.stderr[:500])
    return int(r.stdout)

@check
def signing():
    """10 000 запросов шести видов принимает проверка на Node; ключа и подписи нет в выводе."""
    import gzip, time
    key = "partner-" + rnd.token_hex(16); data = rnd.token_bytes(3000)
    j = {"headers": {"Content-Type": "application/json"}, "body": {"kind": "json", "value": {"имя": "чай", "n": 1}}}
    empty = {"Content-Type": "text/plain"}
    ops = [op("json", method="POST", **j), op("packed", method="PUT", **j), op("form", method="POST", body={"kind": "urlencoded", "value": [{"name": "a b", "value": "ю&="}]}, headers={"Content-Type": "application/x-www-form-urlencoded"}),
        op("file", method="POST", headers={"Content-Type": "image/png"}, body={"kind": "binary", "value": {"file": "f"}}), op("city", "/%D0%B3/{name}", headers=empty), op("empty", method="POST", headers=empty)]
    steps = [step("a", "json", http=sign()), step("b", "packed", http=sign() | {"requestCompression": "gzip"}), step("c", "form", http=sign()), step("d", "file", http=sign()),
        step("e", "city", http=sign(), parameters=[{"name": "name", "in": "path", "value": "Нижний Новгород"}, {"name": "q", "in": "query", "value": "ё и/&"}]), step("f", "empty", http=sign())]
    files = {"f": {"format": "binary", "filename": "f.bin", "contentType": "image/png", "content": base64.b64encode(data).decode(), "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}}
    for n in (1, 4):
        s, code, text = run(plan([flow(steps, rate=334, seconds=5)], ops, 1, files=files), [key], n)
        same(f"потоков {n}: счёт", count(s), (10020, {"200": 10020}))
        same("принято Node", node_accepts(key), 10020)
        same("имён", len({h["headers"]["x-nonce"] for h in hits}), 10020)
        if any(abs(int(h["headers"]["x-time"]) - time.time()) > 60 for h in hits): raise AssertionError("время подписи")
        same("сжатое", {gzip.decompress(h["body"]) for h in hits if h["path"] == "/packed"}, {'{"имя":"чай","n":1}'.encode()})
        same("файл", {h["body"] == data for h in hits if h["path"] == "/file"}, {True})
        hidden("вывод", text, key, *[h["headers"]["x-signature"][3:] for h in hits[:50]])
    # Пример упавшего шага и журнал: заголовок виден, подпись скрыта.
    answer["/json"] = lambda h: (500, {}, b"{}")
    for flag, once in (("--failures", {}), ("--debug-journal", {"arrivals": {"kind": "once"}, "maxInFlight": 1})):
        extra = {"debug": {"mode": "full"}, "requires": ["debug.single-user"]} if once else {}
        s, code, text = run(plan([flow([step("a", "json", http=sign(), capture={"perStep": 5, "maxBytes": 4096})], rate=5, seconds=1, **once)], ops[:1], 1, **extra), [key], args=(flag, f"{tmp}/traced{flag}"))
        text += open(f"{tmp}/traced{flag}").read()
        if "x-signature" not in text.lower(): raise AssertionError("в примере нет заголовка подписи")
        hidden("пример", text, key, *[h["headers"]["x-signature"][3:] for h in hits])
    del answer["/json"]
    if EDGE:
        import hmac
        s, text = cli("sign", {"PARTNER_KEY": key}, "--rps", "20", "--duration", "5s"); same("LOAD/: счёт", count(s), (100, {"200": 100}))
        for h in hits:
            m = f"POST\n/cart\n{h['headers']['x-timestamp']}\n{hashlib.sha256(h['body']).hexdigest()}"
            same("LOAD/: подпись", h["headers"]["x-signature"], "v1=" + hmac.new(key.encode(), m.encode(), "sha256").hexdigest())
        hidden("LOAD/: вывод", text, key)
        into = 'into: [{header: X-Timestamp, value: $sign.unix}, {header: X-Signature, value: "v1={$sign.signature}"}]'
        for now, why in [("into: [{body: /n}, {header: D, value: $request.body_sha256}]", "nothing else may carry the body"), ("into: [{body: /n}]\n          requestCompression: gzip", "cannot sign the compressed bytes")]:
            _, text = cli("sign", {"PARTNER_KEY": key}, command="check", codes=range(1, 9), edit=[(into, now)]); same("цикл", why in text, True)

@check
def signing_retry():
    """Повтор после 503: другое время и верная подпись; `reuse` — те же байты; переход подписан заново, чужой хост — без подписи."""
    key = rnd.token_hex(20); again = {"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delayMs": 1100, "maxDelayMs": 1200, "jitter": "none", "respectRetryAfter": False}}
    seen = collections.Counter()
    def flaky(h):
        k = h["headers"].get("x-key"); seen[k] += 1
        return (503 if seen[k] == 1 else 200, {"set-cookie": "a=1"}, b"{}")
    form = {"headers": {"Content-Type": "multipart/form-data"}, "method": "POST", "body": {"kind": "multipart", "value": [{"name": "a", "value": "b"}]}}
    for n in (1, 4):
        for mode in ("resign", "reuse"):
            seen.clear(); answer["/flaky"] = flaky
            p = plan([flow([step(operation="flaky", http=sign(onRetry=mode), client=again, parameters=[{"name": "X-Key", "in": "header", "value": "$inputs.k"}])], {"k": {"kind": "uuid"}}, rate=20)], [op("flaky", **form)], 1)
            s, code, text = run(p, [key], n)
            same(f"{mode}: принято", (len(hits), node_accepts(key)), (80, 80))
            pairs = collections.defaultdict(list)
            for h in hits: pairs[h["headers"]["x-key"]].append(h)
            strip = lambda h: ([x for x in h["raw"] if x[0].lower() not in ("traceparent", "baggage")], h["body"])
            for a, b in pairs.values():
                if mode == "reuse": same("те же байты", strip(b), strip(a))
                else: same("другое время и имя", (int(b["headers"]["x-time"]) > int(a["headers"]["x-time"]), a["headers"]["x-nonce"] != b["headers"]["x-nonce"]), (True, True))
        answer["/go"] = lambda h: (307, {"location": "/end"}, b""); answer["/away"] = lambda h: (307, {"location": f"http://localhost:{port}/end"}, b"")
        moved = lambda path: plan([flow([step(operation="go", http=sign() | {"redirects": {"max": 3}})], rate=20)], [op("go", path, method="POST", headers={"Content-Type": "a/b"})], 1, allowHosts=[f"localhost:{port}"])
        run(moved("/go"), [key], n); same("переход", (len(hits), node_accepts(key), len({h["headers"]["x-nonce"] for h in hits})), (80, 80, 80))
        run(moved("/away"), [key], n); same("чужой хост", {(h["path"], "x-signature" in h["headers"]) for h in hits}, {("/away", True), ("/end", False)})

@check
def signing_places():
    """Подпись в поле тела и в адресе, base64 и hex ключи, SHA-512 и SHA-1; отказ старта и `sign_failed`."""
    import hmac
    key = rnd.token_bytes(32); doc = {"kind": "json", "value": {"a": "ю", "signature": ""}}
    post = op("p", method="POST", headers={"Content-Type": "application/json"}, body=doc)
    one = lambda http, **x: plan([flow([step(operation="p", http=http, **x)], rate=20)], [post], 1)
    raw = '{"a":"ю","signature":""}'.encode()
    for alg, enc, out in [("sha512", "base64", lambda b: base64.b64encode(b).decode()), ("sha1", "base64url", lambda b: base64.urlsafe_b64encode(b).decode().rstrip("=")), ("sha256", "hex", bytes.hex)]:
        for coding, text in (("base64", base64.b64encode(key).decode()), ("hex", key.hex())):
            http = sign("{$request.url}|{$request.body}", algorithm=f"hmac-{alg}", encoding=enc, keyEncoding=coding, bodyBytes="uncompressed", into=[{"body": "/signature"}, {"query": "sig", "value": "$sign.signature"}, {"query": "at", "value": "$sign.datetime"}]) | {"requestCompression": "gzip"}
            s, code, said = run(one(http), [text], 4); same("счёт", count(s), (40, {"200": 40}))
            import gzip
            for h in hits:
                want = out(hmac.new(key, f"http://127.0.0.1:{port}/p|".encode() + raw, alg).digest())
                got = json.loads(gzip.decompress(h["body"])); same("тело", got, {"a": "ю", "signature": want}); same("адрес", (h["query"]["sig"], len(h["query"]["at"])), (want, 20))
    for http, why, word in [(sign(keyEncoding="base64"), "not base64", "не base64 !!" + key.hex()), (sign("x", into=[{"body": "/signature"}, {"header": "D", "value": "$request.body_sha256"}]), "nothing else may carry", "k"),
        (sign("x", into=[{"body": "/signature"}]) | {"requestCompression": "gzip"}, "cannot sign the compressed", "k"), (sign("$sign.signature"), "its own signature", "k")]:
        s, code, said = run(one(http), [word], strict=False); same("до старта", (len(hits), code != 0, why in said), (0, True, True))
        if len(word) > 1: hidden("отказ", said, word)
    s, code, said = run(one(sign("{$request.header.x-none}")), ["k"], strict=False); same("нет заголовка", (len(hits), "sign_failed" in said, "x-none" in said), (0, True, True))

# Подпись AWS сверяют чужие программы: подписыватель AWS SDK v3 (@smithy/signature-v4) и aws4 — для ссылок.
SDK = os.environ.get("AWS_SIGNERS", "/w/import-tools")
NODE_AWS = """
const c = require("node:crypto"), [root, service, region, secret, token, hits] = JSON.parse(require("node:fs").readFileSync(0, "utf8"))
const { SignatureV4 } = require(root + "/artillery/node_modules/@smithy/signature-v4"), aws4 = require(root + "/newman/node_modules/aws4")
class Sha256 { constructor(key) { this.h = key === undefined ? c.createHash("sha256") : c.createHmac("sha256", key) } update(x) { this.h.update(x) } async digest() { return new Uint8Array(this.h.digest()) } }
const credentials = { accessKeyId: "AKIDEXAMPLE", secretAccessKey: secret, ...(token ? { sessionToken: token } : {}) }
const signer = new SignatureV4({ service, region, credentials, sha256: Sha256, uriEscapePath: service !== "s3", applyChecksum: false })
const bad = []
;(async () => { for (const h of hits) {
  const [path, line = ""] = h.target.split("?"), body = Buffer.from(h.body, "base64"), query = {}
  if (line.includes("X-Amz-Signature=")) {
    const plain = line.split("&").filter((x) => !/^X-Amz-(?!Expires)/.test(x)), at = /X-Amz-Date=(\\w+)/.exec(line)[1]
    const want = aws4.sign({ host: h.headers.host, method: h.method, path: path + "?" + ["X-Amz-Date=" + at, ...plain].join("&"), service, region, signQuery: true, headers: { host: h.headers.host }, ...(service === "s3" ? {} : { body }) }, credentials)
    const sig = (x) => /X-Amz-Signature=(\\w+)/.exec(x)[1]
    if (sig(want.path) !== sig(line)) bad.push([h.method, h.target, want.path])
    continue
  }
  for (const pair of line.split("&").filter(Boolean)) { const [k, v = ""] = pair.split("=").map(decodeURIComponent); query[k] = k in query ? [query[k], v].flat() : v }
  const got = h.headers.authorization, names = /SignedHeaders=([^,]+)/.exec(got)[1].split(";"), at = h.headers["x-amz-date"]
  const must = Object.keys(h.headers).filter((x) => x === "host" || x === "content-type" || x.startsWith("x-amz-")).sort()
  const headers = Object.fromEntries(must.map((x) => [x, h.headers[x]]))
  const date = new Date(at.replace(/(....)(..)(..)T(..)(..)(..)Z/, "$1-$2-$3T$4:$5:$6Z"))
  const want = (await signer.sign({ method: h.method, protocol: "http:", hostname: "x", path, query, headers, body }, { signingDate: date })).headers.authorization
  if (want !== got || names.join() !== must.join()) bad.push([h.method, h.target, got, want])
} console.log(JSON.stringify(bad)) })()"""
def aws_refuses(service, secret, token=""):
    """Запросы, чья подпись не сошлась с чужой."""
    import subprocess
    rows = [{"method": h["method"], "target": h["target"], "headers": h["headers"], "body": base64.b64encode(h["body"]).decode()} for h in hits]
    r = subprocess.run(["node", "-e", NODE_AWS], input=json.dumps([SDK, service, "eu-central-1", secret, token, rows]), capture_output=True, text=True)
    if r.returncode: raise AssertionError(r.stderr[:700])
    return json.loads(r.stdout)
def aws(service="execute-api", **x): return {"auth": {"type": "aws-sigv4", "service": service, "region": "eu-central-1", "accessKeyId": "AKIDEXAMPLE", "secretAccessKey": slot(0), **x}}

@check
def aws_sigv4():
    """200 случайных запросов и ключи S3 с пробелом, `+`, кириллицей и `//`: подпись та же, что у AWS SDK; ссылки — что у aws4."""
    import random, time
    r = random.Random(7); secret = rnd.token_hex(20); token = "tok+" + rnd.token_hex(20)
    signs = "abc XYZ019-_.~!*'()&=+/:@,;$?#%юя漢"; word = lambda n, drop="": "".join(r.choice([c for c in signs if c not in drop]) for _ in range(n)).strip() or "x"
    rows = [{"p": word(8, "/?#\\\r\n").replace("..", "x") or "x", "a": word(9), "b": word(5), "h": "  a   " + r.choice("xyz") + "  b ", "t": word(30)} for _ in range(200)]
    q = lambda *names: [{"name": n, "in": "query", "value": f"$inputs.r#/{f}"} for n, f in names]
    steps = [step("a", "put", http=aws(sessionToken=slot(1)), parameters=[{"name": "p", "in": "path", "value": "$inputs.r#/p"}, {"name": "x-amz-meta-note", "in": "header", "value": "$inputs.r#/h"}, *q(("b", "b"), ("a", "a"), ("A-", "b"), ("ю", "a"))], replacements=[{"target": "/t", "value": "$inputs.r#/t"}])]
    ops = [op("put", "/v1/{p}/%D1%8E/./x", method="PUT", headers={"Content-Type": "application/json"}, body={"kind": "json", "value": {"t": ""}})]
    p = lambda: plan([flow(steps, {"r": {"kind": "row", "data": "t", "order": "sequential"}}, rate=100)], ops, 2, data={"t": rows})
    for n in (1, 4):
        s, code, text = run(p(), [secret, token], n)
        same("счёт", count(s), (200, {"200": 200})); same("строк", len({h["target"] for h in hits}), 200)
        same("SDK не согласен", aws_refuses("execute-api", secret, token)[:2], [])
        same("чужой ключ сверка отвергает", len(aws_refuses("execute-api", secret + "x", token)), 200)
        same("вне подписи", {any(x in h["headers"]["authorization"] for x in ("traceparent", "baggage", "load-run-id")) for h in hits}, {False})
        hidden("вывод", text, secret, token)
    keys = ["/b/a%20b", "/b/a+b", "/b/a%2Bb", "/b/%D1%8E/x", "/b//c//d", "/b/x/../y", "/b/a(1)*", "/b/"]
    store = lambda **x: plan([flow([z for i in range(len(keys)) for z in (step(f"p{i}", f"p{i}", http=aws("s3", **x)), step(f"g{i}", f"g{i}", http=aws("s3", **x), parameters=[{"name": "list-type", "in": "query", "value": "2"}, {"name": "prefix", "in": "query", "value": "a+b/ю "}]))], rate=5)],
        [o for i, k in enumerate(keys) for o in (op(f"p{i}", k, method="PUT", headers={"Content-Type": "text/plain"}, body={"kind": "text", "value": "данные"}), op(f"g{i}", k))], 1)
    for n in (1, 4):
        s, code, text = run(store(), [secret], n); same("S3: счёт", count(s), (160, {"200": 160})); same("S3: SDK не согласен", aws_refuses("s3", secret)[:2], [])
        same("пути S3", {urllib.parse.unquote(h["path"]) for h in hits}, {urllib.parse.unquote(k) for k in keys})
        same("хеш тела", {h["headers"]["x-amz-content-sha256"] == hashlib.sha256(h["body"]).hexdigest() for h in hits}, {True})
    # Ссылки: в чужой сверке заголовок только host, поэтому и запросы без Content-Type.
    for service in ("s3", "execute-api"):
        p = plan([flow([step("a", http=aws(service, presignSeconds=900), parameters=[{"name": "q", "in": "query", "value": "a b+ю"}])], rate=20)], keys=1)
        s, code, text = run(p, [secret], 4); same("ссылка", (count(s), aws_refuses(service, secret)[:2]), ((40, {"200": 40}), []))
        same("без заголовка", {("authorization" in h["headers"], h["query"]["X-Amz-Expires"]) for h in hits}, {(False, "900")})

@check
def aws_retry():
    """Повтор и переход подписаны заново, чужой хост — без подписи; 403 с далёким `Date` — подсказка про часы; LOAD/."""
    import email.utils, time
    secret = rnd.token_hex(20); seen = collections.Counter()
    again = {"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delayMs": 1100, "maxDelayMs": 1200, "jitter": "none", "respectRetryAfter": False}}
    def flaky(h):
        k = h["headers"]["x-key"]; seen[k] += 1; return (503 if seen[k] == 1 else 200, {}, b"{}")
    answer["/flaky"] = flaky; answer["/go"] = lambda h: (307, {"location": "/end?b=1&a=2"}, b""); answer["/away"] = lambda h: (307, {"location": f"http://localhost:{port}/end"}, b"")
    for n in (1, 4):
        run(plan([flow([step(operation="flaky", http=aws(), client=again, parameters=[{"name": "X-Key", "in": "header", "value": "$inputs.k"}])], {"k": {"kind": "uuid"}}, rate=20)], [op("flaky")], 1), [secret], n)
        same("повтор", (len(hits), aws_refuses("execute-api", secret)), (80, [])); times = collections.defaultdict(set)
        for h in hits: times[h["headers"]["x-key"]].add(h["headers"]["x-amz-date"])
        same("времён у запроса", {len(x) for x in times.values()}, {2})
        moved = lambda path: plan([flow([step(operation="go", http=aws() | {"redirects": {"max": 3}})], rate=20)], [op("go", path)], 1, allowHosts=[f"localhost:{port}"])
        run(moved("/go"), [secret], n); same("переход", (len(hits), aws_refuses("execute-api", secret)), (80, []))
        run(moved("/away"), [secret], n); same("чужой хост", {(h["path"], "authorization" in h["headers"], "x-amz-date" in h["headers"]) for h in hits}, {("/away", True, True), ("/end", False, False)})
    answer["/ok"] = lambda h: (403, {"date": email.utils.formatdate(time.time() - 1200, usegmt=True)}, b"<Code>RequestTimeTooSkewed</Code>")
    s, code, text = run(plan([flow([step(http=aws())], rate=20)], keys=1), [secret], 4, strict=False)
    skew, = [w for w in s["warnings"] if w["code"] == "clock_skew"]
    if not 1195 <= skew["count"] <= 1205: raise AssertionError(skew)
    s, code, text = run(plan([flow([step(http=aws(payload="unsigned"))], rate=5)], keys=1), [secret], strict=False); same("без TLS", (len(hits), "sign_failed" in text), (0, True))
    if EDGE:
        s, text = cli("aws", {"AWS_SECRET": secret, "AWS_TOKEN": "tok" + secret[::-1]}, "--rps", "20", "--duration", "5s")
        same("LOAD/", (count(s), aws_refuses("execute-api", secret, "tok" + secret[::-1])), ((100, {"200": 100}), [])); hidden("LOAD/: вывод", text, secret, "tok" + secret[::-1])

bad = 0
for name, f in checks.items():
    if only and name not in only: continue
    answer.clear()
    try: f(); print("ok   ", name, flush=True)
    except Exception as e: bad = 1; print("ПЛОХО", name, f"{type(e).__name__}: {e}", flush=True)
sys.exit(bad)

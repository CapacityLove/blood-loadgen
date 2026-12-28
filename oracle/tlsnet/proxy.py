"""Прокси плана на живом движке: proxy.py LOADGEN [случай…]. Настоящие squid и microsocks; отказы, которых от них не добиться, — свой сервер."""
import base64, os, re, struct, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../http"))
from stand import *
from nginx import free, up

LOGIN, WORD = "load", "s3cret-word"
leaf("far", "DNS:a.test,DNS:localhost"); tls_port = listen(tls=context(cert="far")); HTTPS = f"https://localhost:{tls_port}"
class Squid:
    """squid; `rows` — (код, метод, адрес, пользователь) журнала; tls — порт, где с ним говорят по TLS."""
    def __init__(self, login=False):
        self.dir = tempfile.mkdtemp(dir=tmp); os.chmod(tmp, 0o755); os.chmod(self.dir, 0o777); self.port, self.tls = free(), free()
        open(f"{self.dir}/hosts", "w").write("127.0.0.1 localhost a.test b.test\n")
        subprocess.run(["htpasswd", "-bc", f"{self.dir}/users", LOGIN, WORD], check=True, capture_output=True)
        open(f"{self.dir}/pair.pem", "w").write(open(f"{tmp}/server.pem").read() + open(f"{tmp}/server.key").read())
        auth = f"auth_param basic program /usr/lib/squid/basic_ncsa_auth {self.dir}/users\nacl known proxy_auth REQUIRED\nhttp_access allow known\nhttp_access deny all" if login else "http_access allow all"
        open(f"{self.dir}/conf", "w").write(f"""http_port 127.0.0.1:{self.port}
https_port 127.0.0.1:{self.tls} tls-cert={self.dir}/pair.pem
hosts_file {self.dir}/hosts
pid_filename {self.dir}/pid
cache_log {self.dir}/cache.log
coredump_dir {self.dir}
logformat t %>Hs %rm %ru %un
access_log stdio:{self.dir}/log logformat=t
shutdown_lifetime 0 seconds
cache deny all
strip_query_terms off
{auth}
""")
        self.p = subprocess.Popen(["squid", "-N", "-f", f"{self.dir}/conf"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); up(self.port); self.url = f"http://127.0.0.1:{self.port}"
    def rows(self):
        """Строка CONNECT пишется, когда туннель закрыт."""
        time.sleep(.5); p = f"{self.dir}/log"; out = [x for x in (tuple(x.split()) for x in open(p)) if x[1] != "-"] if os.path.exists(p) else []; os.path.exists(p) and os.truncate(p, 0); return out
    def stop(self): self.p.terminate(); self.p.wait()
class using:
    def __init__(self, *made): self.made = made
    def __enter__(self): return self.made[0] if len(self.made) == 1 else self.made
    def __exit__(self, *_): [m.stop() for m in self.made]
class Socks:
    def __init__(self, login=False):
        self.port = free(); self.p = subprocess.Popen(["microsocks", "-i", "127.0.0.1", "-p", str(self.port), *(["-u", LOGIN, "-P", WORD] if login else [])], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); up(self.port)
    def stop(self): self.p.terminate(); self.p.wait()
def answering(text):
    """Прокси, который на любой запрос отвечает одним и тем же."""
    async def serve(r, w):
        try: await r.readuntil(b"\r\n\r\n"); w.write(text.encode()); await w.drain()
        except (asyncio.IncompleteReadError, ConnectionError): pass
        finally: w.close()
    return on_loop(asyncio.start_server(serve, "127.0.0.1", 0)).sockets[0].getsockname()[1]

SECRET = "CAPACITYLAB_SECRET_1"
AUTH = {"username": LOGIN, "password": {"secret": SECRET}}
def by(*urls, target=HTTP, rate=20, dur=1, auth=None, more=None, connections=None, steps=None, ops=None, inputs=None, **x):
    one = {"id": "p", **({"urls": list(urls)} if urls else {}), **({"auth": auth} if auth else {}), **x}
    return plan([flow(steps or [step()], [ph(dur=dur, rate=rate)], inputs=inputs, **({"connections": connections} if connections else {}))], ops=ops, target=target, proxies=[one], proxy="p", **{**({"requiredSecretEnv": [SECRET]} if auth else {}), **(more or {})})
def with_word(word=WORD):
    p = f"{tmp}/word{abs(hash(word))}"; json.dump({SECRET: word}, open(p, "w")); os.chmod(p, 0o600); return ("--secrets", p)
A_HTTP, A_HTTPS = f"http://a.test:{port}", f"https://a.test:{tls_port}"
def lost(s): return {(g["code"], g["count"]) for g in s.get("generator_errors", [])}
def clean():
    """До цели не дошло ни одного заголовка прокси."""
    same("Proxy-* у цели", [k for r in reqs for k, _ in r.headers if k.lower().startswith("proxy-")], [])

# tls-net.http-proxy
@check
@threads
def through(n):
    """Имя a.test этой машине неизвестно: дойти можно только через прокси."""
    with using(Squid()) as squid:
        same("без прокси", faults(run(simple(target=A_HTTP), threads=n)), {("dns_not_found", "dns"): 10})
        for name, target, x, proto, want in (("http", A_HTTP, {}, "h1", ("200", "GET", f"{A_HTTP}/ok", "-")), ("https", A_HTTPS, {"targetOptions": {"target": {"httpVersion": "1.1"}}}, "h1", ("200", "CONNECT", f"a.test:{tls_port}", "-")), ("h2", A_HTTPS, {}, "h2", ("200", "CONNECT", f"a.test:{tls_port}", "-"))):
            s = run(by(squid.url, target=target, more=x), threads=n); rows = squid.rows()
            same(f"{name}: дошло", (len(reqs), {r.conn.proto for r in reqs}, {r.h("host") or r.h(":authority") for r in reqs}, s["failed_rate"], s["statuses"], faults(s)), (20, {proto}, {target.split("//")[1]}, 0, {"200": 20}, {}))
            same(f"{name}: журнал squid", {(a, *b) for a, *b in rows}, {want}); clean()
            same(f"{name}: сводка", (s["proxies"], [w["code"] for w in s["warnings"]]), ([{"proxy": squid.url[7:], "requests": 20, "failed": 0}], ["through_proxy"]))
        s = run(by(f"https://localhost:{squid.tls}", target=A_HTTP), threads=n); same("TLS до прокси", (len(reqs), s["failed_rate"], {x[1] for x in squid.rows()}), (20, 0, {"GET"}))
        s = run(by(f"https://localhost:{squid.tls}", target=A_HTTPS), threads=n); same("TLS в TLS", (len(reqs), {c for c, _ in lost(s)}), (0, {"proxy_refused"}))
@check
@threads
def bypass(n):
    with using(Squid()) as squid:
        for name, rules, target, near_ in (("сеть", ["127.0.0.0/8"], HTTP, True), ("имя с адресом из сети", ["127.0.0.0/8"], A_HTTP, False), ("домен", ["*.test"], A_HTTP, True), ("чужой порт", [f"127.0.0.1:{port + 1}"], HTTP, False)):
            s = run(by(squid.url, target=target, bypass=rules), threads=n, prefix=names(a_test="127.0.0.1")); same(name, (len(reqs), len(squid.rows()), "proxies" in s), (20, 0 if near_ else 20, not near_))
        s = run(by(squid.url, more={"targetOptions": {"target": {"proxy": "none"}}}), threads=n); same("источник без прокси", (len(reqs), len(squid.rows())), (20, 0))
@check
@threads
def refused(n):
    """Отказ прокси — не ответ цели: ни статусов, ни остановки по цели."""
    down = free()
    for name, at, code, sample in (("502", answering("HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n"), "proxy_refused", "502"), ("NTLM", answering("HTTP/1.1 407 Auth\r\nProxy-Authenticate: NTLM\r\nContent-Length: 0\r\n\r\n"), "proxy_auth", "NTLM"), ("не HTTP", answering("SSH-2.0-OpenSSH\r\n\r\n"), "proxy_refused", "not HTTP"), ("выключен", down, "proxy_unreachable", "")):
        s = run(by(f"http://127.0.0.1:{at}", target=A_HTTPS), threads=n); [e] = s["generator_errors"]
        same(name, (e["code"], e["count"], sample in e.get("sample", ""), s.get("statuses", {}), "target_stop" in s, s["proxies"][0]["failed"]), (code, 20, True, {}, False, 20))
    s = run(by(f"http://127.0.0.1:{answering('HTTP/1.1 407 Auth' + chr(13) + chr(10) + 'Proxy-Authenticate: Basic' + chr(13) + chr(10) + 'Content-Length: 0' + chr(13) + chr(10) * 1 + chr(13) + chr(10))}", target=A_HTTP), threads=n); same("407 на обычный запрос", ({c for c, _ in lost(s)}, s.get("statuses", {})), ({"proxy_auth"}, {}))
    s = run(by(f"http://127.0.0.1:{answering('HTTP/1.1 502 Bad' + chr(13) + chr(10) + 'Content-Length: 0' + chr(13) + chr(10) + chr(13) + chr(10))}", target=A_HTTP), threads=n); same("502 на обычный запрос — на счёт цели", (s["statuses"], lost(s)), ({"502": 20}, set()))
@check
@threads
def gone(n):
    """Прокси молчит столько же, сколько терпят молчащую цель: прогон останавливает себя сам."""
    s = run(by(f"http://127.0.0.1:{free()}", target=A_HTTPS, rate=50, dur=40), threads=n); g = s.get("generator_stop") or {}
    same("остановка", (g.get("reason"), g.get("cause"), "target_stop" in s, s["duration_s"] < 25), ("proxy", "proxy_unreachable", False, True))

# tls-net.proxy-auth
@check
@threads
def login(n):
    with using(Squid(login=True)) as squid:
        for target in (A_HTTP, A_HTTPS):
            [(s, code, out, err)] = runs(by(squid.url, target=target, auth=AUTH, headers={"X-Team": "perf"}), threads=n, args=with_word()); rows = squid.rows()
            same("вошёл", (len(reqs), s["failed_rate"], {x[3] for x in rows if x[0] == "200"}), (20, 0, {LOGIN})); clean()
            for secret in (WORD, base64.b64encode(f"{LOGIN}:{WORD}".encode()).decode()): same("пароль в выводе", secret in out + err + json.dumps(s), False)
            for name, x, args in (("неверный", {"auth": AUTH}, with_word("wrong-word")), ("без пароля", {}, ())):
                s = run(by(squid.url, target=target, **x), threads=n, args=args); same(name, (len(reqs), lost(s), s.get("statuses", {})), (0, {("proxy_auth", 20)}, {}))
@check
@threads
def travels(n):
    """По переходу на другой хост вход прокси не уходит, а сам переход идёт через тот же прокси."""
    @route("/away")
    async def away(req, rep): await rep.send(302, [("location", f"http://b.test:{port}/ok")], b"")
    with using(Squid(login=True)) as squid:
        s = run(by(squid.url, target=A_HTTP, auth=AUTH, steps=[step(http={"redirects": {"max": 5}})], ops=[op(path="/away")], more={"allowHosts": [f"b.test:{port}"]}), threads=n, args=with_word()); same("переход", (len(reqs), s["failed_rate"], {x[2] for x in squid.rows() if x[0] in ("200", "302")}), (40, 0, {f"{A_HTTP}/away", f"http://b.test:{port}/ok"})); clean()

# tls-net.socks-proxy
@check
@threads
def socks(n):
    for with_login in (False, True):
        with using(Socks(login=with_login)) as proxy:
            x, args = ({"auth": AUTH}, with_word()) if with_login else ({}, ())
            for kind in ("socks5", "socks5h"):
                for target, proto in ((A_HTTP, "h1"), (A_HTTPS, "h2")):
                    here = names(a_test="127.0.0.1") if kind == "socks5" else ()
                    if kind == "socks5h": target = target.replace("a.test", "localhost")
                    s = run(by(f"{kind}://127.0.0.1:{proxy.port}", target=target, **x), threads=n, args=args, prefix=here); same(f"{kind} {target} вход {with_login}", (len(reqs), {r.conn.proto for r in reqs}, s["failed_rate"], s["proxies"][0]["requests"], lost(s)), (20, {proto}, 0, 20, set()))
            s = run(by(f"socks5h://127.0.0.1:{proxy.port}", target=f"http://127.0.0.1:{free()}", **x), threads=n, args=args); same("цель за прокси закрыта", ([g["code"] for g in s["generator_errors"]], "SOCKS5 answer" in s["generator_errors"][0]["sample"]), (["proxy_refused"], True))
            if with_login:
                s = run(by(f"socks5://127.0.0.1:{proxy.port}", auth=AUTH), threads=n, args=with_word("wrong-word")); same("неверный пароль", (len(reqs), lost(s)), (0, {("proxy_auth", 20)}))
                s = run(by(f"socks5://127.0.0.1:{proxy.port}"), threads=n); same("без пароля", (len(reqs), lost(s)), (0, {("proxy_auth", 20)}))
@check
def who_asks():
    """socks5 спрашивает имя цели сам, socks5h — прокси: видно по тому, что пришло прокси."""
    got = []
    async def serve(r, w):
        try:
            k = (await r.readexactly(2))[1]; await r.readexactly(k); w.write(b"\x05\x00"); head = await r.readexactly(4)
            got.append(({1: "адрес", 3: "имя", 4: "адрес6"}[head[3]], (await r.readexactly((await r.readexactly(1))[0])).decode() if head[3] == 3 else ".".join(map(str, await r.readexactly(4))), struct.unpack(">H", await r.readexactly(2))[0])); w.write(b"\x05\x02\x00\x01" + bytes(6)); await w.drain()
        except (asyncio.IncompleteReadError, ConnectionError): pass
        finally: w.close()
    at = on_loop(asyncio.start_server(serve, "127.0.0.1", 0)).sockets[0].getsockname()[1]
    for kind, want in (("socks5", ("адрес", "127.0.0.9", port)), ("socks5h", ("имя", "a.test", port))):
        got.clear(); s = run(by(f"{kind}://127.0.0.1:{at}", target=A_HTTP), prefix=names(a_test="127.0.0.9")); same(kind, ({*got}, "SOCKS5 answer 2" in s["generator_errors"][0]["sample"]), ({want}, True))

# tls-net.proxy-rotation
@check
@threads
def rotation(n):
    """Прокси — на итерацию: два запроса итерации идут одним, итерации делятся поровну."""
    with using(Squid(), Squid()) as (one, two):
        s = run(by(one.url, two.url, target=A_HTTP, rate=100, steps=[step("a"), step("b", operation="next")], ops=[op(path="/ok"), op("next", "/next")]), threads=n); a, b = one.rows(), two.rows()
        same("поровну", (len(a), len(b), s["failed_rate"]), (100, 100, 0)); same("сводка", sorted((x["proxy"], x["requests"]) for x in s["proxies"]), sorted((q.url[7:], 100) for q in (one, two)))
        for rows in (a, b): same("пути", collections.Counter(x[2].rsplit("/", 1)[1] for x in rows), {"ok": 50, "next": 50})
        s = run(by(one.url, f"http://127.0.0.1:{free()}", target=A_HTTP), threads=n); same("упавший не пропущен", (len(reqs), lost(s)), (10, {("proxy_unreachable", 10)}))
@check
@threads
def columns(n):
    """Прокси и вход из строки данных: под чужим именем соединение не уходит."""
    with using(Squid(login=True)) as squid:
        users = [f"u{i}" for i in range(4)]
        for u in users: subprocess.run(["htpasswd", "-b", f"{squid.dir}/users", u, f"word-{u}"], check=True, capture_output=True)
        p = by(target=A_HTTP, rate=40, url={"table": "people", "column": "proxy"}, auth={"username": {"table": "people", "column": "user"}, "password": {"table": "people", "column": "word"}}, inputs={"row": {"kind": "row", "data": "people", "order": "sequential"}}, steps=[step("a", parameters=[{"in": "query", "name": "who", "value": "$inputs.row#/user"}])])
        p["data"] = {"people": [{"proxy": squid.url, "user": u, "word": f"word-{u}"} for u in users]}; p["requiredSecretEnv"] = []
        s = run(p, threads=n); rows = squid.rows(); same("дошло", (len(reqs), s["failed_rate"]), (40, 0)); same("каждый под своим", {(x[3], x[2].split("who=")[1]) for x in rows if x[0] == "200"}, {(u, u) for u in users})

@check
@threads
def environment(n):
    """Без блока — переменные окружения; блок и `--no-proxy` сильнее."""
    with using(Squid(login=True), Squid()) as (one, two):
        env = {"HTTP_PROXY": f"http://{LOGIN}:{WORD}@127.0.0.1:{one.port}", "HTTPS_PROXY": two.url}
        try:
            os.environ.update(env)
            [(s, _, out, err)] = runs(simple(target=A_HTTP), threads=n); same("HTTP_PROXY", (len(reqs), {x[3] for x in one.rows() if x[0] == "200"}, WORD in out + err, f"127.0.0.1:{one.port}" in out + err), (10, {LOGIN}, False, True))
            run(simple(target=A_HTTPS), threads=n); same("HTTPS_PROXY", (len(reqs), {x[1] for x in two.rows()}, one.rows()), (10, {"CONNECT"}, []))
            s = run(simple(target=A_HTTP), threads=n, args=("--no-proxy",)); same("--no-proxy", (len(reqs), faults(s)), (0, {("dns_not_found", "dns"): 10}))
            run(by(two.url, target=A_HTTP), threads=n); same("блок сильнее", (len(two.rows()), one.rows()), (20, []))
            os.environ["NO_PROXY"] = ".test"; s = run(simple(target=A_HTTP), threads=n); same("NO_PROXY", faults(s), {("dns_not_found", "dns"): 10}); del os.environ["NO_PROXY"]
            run(simple(), threads=n); same("свой компьютер напрямую", (len(reqs), one.rows() + two.rows()), (10, []))
        finally: [os.environ.pop(k, None) for k in (*env, "NO_PROXY")]
@check
def plans():
    for x, why in (({"urls": ["http://u:p@h:1"]}, "the login goes to auth"), ({"urls": ["ftp://h"]}, "write http://host:port"), ({"urls": []}, "1 to 256 addresses"), ({"urls": ["socks5://h:1"], "headers": {"X-A": "b"}}, "SOCKS has no headers"), ({"urls": ["http://h:1"], "headers": {"Proxy-Authorization": "x"}}, "cannot be sent"), ({"urls": ["http://h:1"], "auth": {"username": "u", "password": "p"}}, "the password is a secret"), ({"urls": ["http://h:1"], "url": {"table": "t", "column": "c"}}, "1 to 256 addresses")):
        refuses(plan([flow([step()])], proxies=[{"id": "p", **x}], proxy="p"), why)
    refuses(plan([flow([step()])], proxy="q"), "no proxy")
main(sys.argv[2:])

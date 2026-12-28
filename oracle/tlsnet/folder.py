"""Прокси путём LOAD/ → движок → сводка: EDGE=/w/edge python3 oracle/tlsnet/folder.py ./loadgen. Настоящий squid с паролем, запросы, поток SSE и WebSocket."""
import asyncio, http, os, sys, threading
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import websockets
import loadfolder as lf
from loadfolder import folder, step, run, check, cli
only, sys.argv = sys.argv, [sys.argv[0], sys.argv[1], "nothing"]
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxy.py")).read().replace("main(sys.argv[2:])", ""); ns = {"__file__": os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxy.py"), "__name__": "proxy"}; exec(compile(src, "proxy.py", "exec"), ns)
Squid, Socks, using, listen_, LOGIN, WORD = ns["Squid"], ns["Socks"], ns["using"], ns["listen"], ns["LOGIN"], ns["WORD"]
same = lf.same
got = []
async def talk(c):
    async for m in c: await c.send("re:" + m)
def plain(c, r):
    got.append((r.path, [k for k, _ in r.headers.raw_items() if k.lower().startswith("proxy-") or k == "X-Team"]))
    if r.path == "/ws": return None
    a = c.respond(http.HTTPStatus.OK, 'data: {"n":1}\n\ndata: [DONE]\n\n' if r.path == "/events" else "ok")
    if r.path == "/events": del a.headers["Content-Type"]; a.headers["Content-Type"] = "text/event-stream"
    return a
async def serve(): s = await websockets.serve(talk, "127.0.0.1", 0, process_request=plain); return s.sockets[0].getsockname()[1]
port = ns["on_loop"](serve()); FAR = f"http://a.test:{port}"
def shop(proxy, **x):
    steps = [step("home"), step("events", **{"x-capacitylab-stream": "sse"}), step("ws", **{"x-capacitylab-websocket": {"messages": [{"send": "hi"}, {"expect": {"contains": "re:hi"}}]}})]
    steps[2]["successCriteria"] = [{"condition": "$statusCode == 101"}]
    return folder(steps, block={"proxy": proxy, **({"secrets": ["PROXY_PASSWORD"]} if "auth" in proxy else {}), **x}, secrets=("PROXY_PASSWORD",) if "auth" in proxy else ())
AUTH = {"username": LOGIN, "password": {"secret": "PROXY_PASSWORD"}}
for t in (1, 4):
    with using(Squid(login=True), Socks(login=True)) as (squid, socks):
        for name, urls in (("squid", {"url": squid.url, "headers": {"X-Team": "perf"}}), ("socks5h", {"url": f"socks5h://127.0.0.1:{socks.port}"})):
            got.clear(); target = FAR if name == "squid" else f"http://localhost:{port}"
            s, out = run(shop({**urls, "auth": AUTH}), target, t, "--rps", "10", "--duration", "2s", env={"PROXY_PASSWORD": WORD})
            same(f"{name}, потоков {t} {s.get('failures')}", (s["requests"], s["failed_rate"], s["websocket"]["sessions"], len(got), {tuple(h) for p, h in got if p == "/ws" or name != "squid"}, "Proxy-Authorization" in str(got)), (60, 0, 20, 60, {()}, False))
            same(f"{name}: сводка", ([(x["requests"], x["failed"]) for x in s["proxies"]], [w["code"] for w in s["warnings"]]), ([(60, 0)], ["through_proxy"]))
            same(f"{name}: пароль не виден", WORD in out, False); same(f"{name}: отчёт", "Proxies" in out and "60 requests, all got through" in out, True)
        same("squid видел", {(x[1], x[3]) for x in squid.rows() if x[0] in ("200", "101")}, {("GET", LOGIN), ("CONNECT", LOGIN)})
        # Окружение: без пароля в журнале, `--no-proxy` сильнее.
        env = {"HTTP_PROXY": f"http://{LOGIN}:{WORD}@127.0.0.1:{squid.port}"}; one = folder([step("home")])
        s, out = run(one, FAR, t, "--rps", "10", "--duration", "2s", env=env); same(f"окружение, потоков {t}", (s["requests"], s["failed_rate"], WORD in out, f"127.0.0.1:{squid.port}" in out), (20, 0, False, True))
        s, out = run(one, FAR, t, "--rps", "10", "--duration", "2s", "--no-proxy", env=env); same(f"--no-proxy, потоков {t}", (s["failed_rate"], "proxies" in s), (1, False))
for name, x, why in (("пароль в адресе", {"url": "http://u:p@h:1"}, "the login goes to `auth`"), ("оба", {"url": "http://h:1", "urls": ["http://h:2"]}, "either `url` or `urls`"), ("заголовки SOCKS", {"url": "socks5://h:1", "headers": {"X-A": "b"}}, "SOCKS has no headers"), ("TLS до прокси", {"url": "https://h:1"}, "TLS inside TLS"), ("облако", {"url": "http://h:1"}, "proxy_not_allowed")):
    code, text = check(folder([step("home")], block={"proxy": x})); same(name, (why in text, code != 0 or name == "облако") if why in text else text[-600:], (True, True))
lf.done()

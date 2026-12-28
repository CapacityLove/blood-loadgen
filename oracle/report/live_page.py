"""`run --live` закрытого CLI целиком (3.66): live_page.py LOADGEN. Сам себя запускает в сетевом пространстве без выхода
наружу; страницу открывает Chromium. EDGE — рабочая копия сервиса."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
if os.environ.get("ALONE") != "1":
    os.execvpe("unshare", ["unshare", "-n", "sh", "-c", 'ip link set lo up && exec "$@"', "sh", sys.executable, *sys.argv], {**os.environ, "ALONE": "1"})
from loadfolder import *
import asyncio, re, signal, socket, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import websockets

class Shop(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_GET(self): self.send_response(200); self.send_header("content-length", "2"); self.end_headers(); self.wfile.write(b"ok")
    def log_message(self, *a): pass
class Server(ThreadingHTTPServer): request_queue_size = 512
shop = Server(("127.0.0.1", 0), Shop); threading.Thread(target=shop.serve_forever, daemon=True).start()
target = f"http://127.0.0.1:{shop.server_port}"
d = folder([step("buy")])

def start(*flags, threads=1):
    out = tempfile.mkdtemp() + "/s.json"
    p = subprocess.Popen(["bun", f"{EDGE}/cli/enterprise-cli.ts", "run", d, "--target", target, "--rps", "50", "--duration", "8s", "--summary", out, *flags], env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, "LOADGEN_THREADS": str(threads)}, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, stdin=subprocess.DEVNULL)
    log = []
    threading.Thread(target=lambda: [log.append(x) for x in p.stderr], daemon=True).start()
    return p, out, log
def url(log):
    for _ in range(300):
        if m := re.search(r"Live: (http://\S+)", "".join(log)): return m[1]
        time.sleep(.1)
    raise SystemExit("нет адреса страницы: " + "".join(log))
async def tab(port, address, look):
    """Открывает страницу в Chromium и отдаёт то, что вернуло `look(спросить)`; запросы наружу собирает сам."""
    with urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/json/new?about:blank", method="PUT")) as r: ws = json.load(r)["webSocketDebuggerUrl"]
    asked, faults, waiting, n = [], [], {}, 0
    async with websockets.connect(ws, max_size=None) as c:
        async def read():
            async for raw in c:
                m = json.loads(raw)
                if "id" in m: waiting.pop(m["id"]).set_result(m)
                elif m["method"] == "Network.requestWillBeSent": asked.append(m["params"]["request"]["url"])
                elif m["method"] == "Runtime.exceptionThrown": faults.append(m["params"]["exceptionDetails"]["exception"]["description"][:300])
                elif m["method"] == "Log.entryAdded" and m["params"]["entry"]["level"] == "error" and "favicon" not in m["params"]["entry"].get("url", ""): faults.append(m["params"]["entry"]["text"][:300])
        reader = asyncio.create_task(read())
        async def call(method, **params):
            nonlocal n; n += 1; waiting[n] = asyncio.get_running_loop().create_future(); await c.send(json.dumps({"id": n, "method": method, "params": params})); return (await asyncio.wait_for(waiting[n], 20)).get("result")
        for x in ("Network", "Runtime", "Log", "Page"): await call(x + ".enable")
        await call("Page.navigate", url=address)
        async def ask(js): return (await call("Runtime.evaluate", expression=js, returnByValue=True))["result"].get("value")
        got = await look(ask); reader.cancel(); return got, asked, faults

browser = subprocess.Popen(["chromium", "--headless=new", "--no-sandbox", "--disable-gpu", "--no-first-run", f"--user-data-dir={tempfile.mkdtemp()}", "--remote-debugging-port=9333"], stdout=-3, stderr=-3, start_new_session=True)
try:
    for _ in range(100):
        try: urllib.request.urlopen("http://127.0.0.1:9333/json/version").read(); break
        except OSError: time.sleep(.2)
    for threads in (1, 4):
        p, out, log = start("--live", "--profile-self", tempfile.mkdtemp() + "/p", threads=threads); at = url(log)
        port = int(at.rsplit(":", 1)[1].strip("/"))
        heard = [x.split()[3] for x in subprocess.run(["ss", "-Hltn"], capture_output=True, text=True).stdout.splitlines()]
        same(f"слушает только 127.0.0.1, потоков {threads}", [x for x in heard if x.endswith(f":{port}")], [f"127.0.0.1:{port}"])
        async def look(ask):
            await asyncio.sleep(5)
            shown = await ask("({state: document.getElementById('state').textContent, sent: document.getElementById('total').textContent, steps: document.querySelectorAll('#steps tr').length, line: document.querySelector('#rate .sent')?.getAttribute('points').split(' ').length})")
            for _ in range(100):
                if (title := await ask("document.title")) and "Run local_" not in title: break
                if await ask("document.getElementById('state') === null"): break
                await asyncio.sleep(.2)
            return shown, await ask("document.body.innerText.length > 500 && document.getElementById('state') === null")
        (shown, report), asked, faults = asyncio.run(tab(9333, at, look))
        same(f"страница идёт, потоков {threads}", (shown["state"], int(re.sub(r"\D", "", shown["sent"])) > 50, shown["steps"], shown["line"] >= 2), ("Running", True, 1, True))
        same("вместо неё — отчёт", report, True)
        same("ничего чужого и без ошибок", ([x for x in asked if not x.startswith((at, "data:"))], faults), ([], []))
        text, _ = p.communicate(timeout=60); ended = time.time()
        same("код и сводка", (p.returncode, json.load(open(out))["failed_rate"]), (0, 0))
    # Десять вкладок, одна стоит: движок стартует не позже прежнего.
    # Худшая ступень и худшая секунда: поля нет — движок не измерил, и сверка падает.
    def late(out):
        got = json.load(open(out)); return max(x["dispatch_delay_p99_ms"] for x in [*got["stages"], *got["timeline"]] if x.get("sent", x.get("requests", 1)))
    p, out, _ = start(); p.communicate(timeout=60); alone = late(out)
    p, out, log = start("--live"); at = url(log); port = int(at.rsplit(":", 1)[1].strip("/")); tabs = []
    for i in range(10):
        s = socket.create_connection(("127.0.0.1", port)); s.sendall(f"GET /events HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode()); tabs.append(s)
        if i: threading.Thread(target=lambda s=s: [None for _ in iter(lambda: s.recv(65536), b"")], daemon=True).start()
    p.communicate(timeout=60); crowd = late(out)
    print(f"      опоздание старта p99: без страницы {alone} мс, с десятью вкладками {crowd} мс", flush=True); same("десять вкладок не тормозят", crowd <= alone + 2, True)
    p, out, log = start("--live", "--live-keep"); at = url(log)
    for _ in range(300):
        if "until Ctrl+C" in "".join(log): break
        time.sleep(.1)
    same("--live-keep отдаёт отчёт", len(urllib.request.urlopen(at).read()) > 20_000, True)
    p.send_signal(signal.SIGINT); p.communicate(timeout=20); print("      код после Ctrl+C:", p.returncode)
finally: os.killpg(browser.pid, 9)
done()

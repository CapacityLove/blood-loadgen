"""Сжатие сокета против настоящих серверов: deflate.py LOADGEN [случай…]. Пакет ws (Node), gorilla/websocket, nginx перед ws; бомба и битый поток — свой сервер."""
import asyncio, base64, hashlib, os, re, shutil, socket as sk, struct, subprocess, sys, time, zlib
import check as c, sockets as s
from check import check, load, run, same, true
c.checks.clear()
NODE = os.environ.get("NODE_WS", "/w/b-data/.oracle/ws"); started = []
SIZES = [1, 7, 125, 126, 1000, 4096, 65_535, 65_536, 300_000, 1 << 20]
USAGE = (sys.executable, "-c", "import resource,subprocess,sys; r = subprocess.run(sys.argv[1:]); u = resource.getrusage(resource.RUSAGE_CHILDREN); print('USED', u.ru_utime + u.ru_stime, u.ru_maxrss // 1024, file=sys.stderr); sys.exit(r.returncode)")
def used(err): cpu, rss = re.search(r"USED (\S+) (\d+)", err).groups(); return float(cpu), int(rss)
def spawn(cmd, **k):
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, **k); started.append(p); return int(p.stdout.readline())
JS = """import { WebSocketServer } from 'ws'
const s = new WebSocketServer({ port: 0, host: '127.0.0.1', maxPayload: 1 << 22, perMessageDeflate: { threshold: 0 } })
s.on('listening', () => console.log(s.address().port))
s.on('connection', (w) => w.on('message', (data, binary) => { const half = data.length >> 1; w.send(data.subarray(0, half), { binary, compress: true, fin: false }); w.send(data.subarray(half), { binary, compress: true, fin: true }) }))"""
def node():
    open(f"{NODE}/echo.mjs", "w").write(JS); return spawn(["node", f"{NODE}/echo.mjs"])
def gorilla():
    d = f"{os.path.dirname(os.path.abspath(__file__))}/gorilla"; out = f"{NODE}/gorilla"
    if not os.path.exists(out): subprocess.run(["go", "build", "-o", out, "."], cwd=d, check=True)
    return spawn([out])
def nginx(back):
    with sk.socket() as x: x.bind(("127.0.0.1", 0)); port = x.getsockname()[1]
    open(f"{NODE}/nginx.conf", "w").write(f"""daemon off; pid {NODE}/nginx.pid; error_log {NODE}/nginx.log; events {{}} http {{ access_log off; server {{ listen 127.0.0.1:{port}; location / {{
      proxy_pass http://127.0.0.1:{back}; proxy_http_version 1.1; proxy_set_header Upgrade $http_upgrade; proxy_set_header Connection upgrade; }} }} }}""")
    started.append(subprocess.Popen(["nginx", "-c", f"{NODE}/nginx.conf"])); time.sleep(1); return port

def echo(port, compression=True, rate="10", seconds="10s"):
    """100 сессий по 10 размеров: 1000 сообщений, половина размеров — текст, половина — байты."""
    body = lambda n: (b"{\"a\":\"\xd0\xb6\",\"n\":0123456789}" * (n // 20 + 1))[:n].decode(errors="ignore").ljust(n, "x")
    files = {f"data/f{n}.bin": body(n).encode()[:n] for n in SIZES}; front = {"data": {f"f{n}": {"path": f"data/f{n}.bin", "filename": f"f{n}.bin", "contentType": "application/octet-stream"} for n in SIZES}}
    items = [{"send": body(n), "reply": {"exactly": body(n)}} if n <= 1000 else {"sendBytes": {"file": f"f{n}"}, "reply": {"bytes": {"length": len(files[f"data/f{n}.bin"]), "prefix": files[f"data/f{n}.bin"][:32].hex()}}} for n in SIZES]
    return load(f"http://127.0.0.1:{port}", [s.socket("/echo", items, **({"compression": "deflate", "compressMin": 0} if compression else {}))], files=files, front=front, flags=("--rps", rate, "--duration", seconds))
def through(port):
    for n in (1, 4):
        r, code, err = run(echo(port), n); w = r["websocket"]; z = w["compression"]
        same(f"потоков {n}", (r.get("failures"), w["messages"], z["negotiated"], z["refused"], z["sent_raw"] == z["received_raw"]), (None, 1000, 100, 0, True)); true("сжато", z["sent_wire"] < z["sent_raw"] / 5 and z["received_wire"] < z["received_raw"] / 5, z)

@check
def real_node(): through(node())
@check
def real_gorilla(): through(gorilla())
@check
def real_nginx(): through(nginx(node()))

async def raw(frames):
    """Сервер, который после рукопожатия шлёт эти байты."""
    async def one(r, w):
        try:
            head = (await r.readuntil(b"\r\n\r\n")).decode(); key = re.search(r"Sec-WebSocket-Key: (.*)\r\n", head)[1]
            w.write(f"HTTP/1.1 101 x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover\r\nSec-WebSocket-Accept: {base64.b64encode(hashlib.sha1((key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest()).decode()}\r\n\r\n".encode() + frames); await w.drain(); await r.read(200)
        except ConnectionError: pass
        w.close()
    return (await asyncio.start_server(one, "127.0.0.1", 0)).sockets[0].getsockname()[1]
def packed(blocks):
    z = zlib.compressobj(9, zlib.DEFLATED, -15); out = b"".join(z.compress(b) for b in blocks) + z.flush(zlib.Z_SYNC_FLUSH); return out[:-4]

@check
def bomb():
    """1 ГиБ нулей в мегабайте: закрытие 1009, память не растёт на распакованное."""
    data = packed(b"\0" * (1 << 20) for _ in range(1024)); frames = []
    for i in range(0, len(data), 1 << 19):
        part = data[i:i + (1 << 19)]; last = i + (1 << 19) >= len(data); frames.append(bytes([(0x80 if last else 0) | (0x42 if i == 0 else 0), 127]) + struct.pack(">Q", len(part)) + part)
    print("   бомба", len(data)); port = c.call(raw(b"".join(frames)))
    p = load(f"http://127.0.0.1:{port}", [s.socket("/x", [{"expect": {"bytes": {"length": 1}}, "timeout": "5s"}], compression="deflate")], flags=("--rps", "10", "--duration", "2s"))
    r, code, err = run(p, wrap=USAGE); rss = used(err)[1]
    same("бомба", (s.reasons(r), r["websocket"]["closed"]), ([{"closed_early": 20}], {"s1009": 20})); true("память", rss < 300, f"{rss} МиБ"); print("   память", rss, "МиБ")
@check
def torn():
    port = c.call(raw(b"\xc1\x03\xff\xff\xff")); p = load(f"http://127.0.0.1:{port}", [s.socket("/x", [{"hold": "2s"}], compression="deflate")], flags=("--rps", "10", "--duration", "2s"))
    r, code, err = run(p); same("битый", (s.reasons(r), r["websocket"]["closed"]), ([{"bad_compression": 20}], {"s1007": 20}))
@check
def cost():
    """CPU на 1000 сообщений/с по 1000 байт: со сжатием и без него."""
    port = node(); say = "".join(f'{{"id":{i},"user":"u{i * 7919 % 1000}","text":"hello {i * 104729 % 100000}"}},' for i in range(40))[:1000]
    for on in (False, True):
        p = load(f"http://127.0.0.1:{port}", [s.socket("/echo", [{"repeat": {"count": 1000, "every": "10ms", "messages": [{"send": say, "reply": {"exactly": say}, "timeout": "2s"}]}}], **({"compression": "deflate"} if on else {}))], flags=("--rps", "10", "--duration", "1s"))
        r, code, err = run(p, wrap=USAGE); cpu = used(err)[0]
        same("сообщений", (r.get("failures"), r["websocket"]["messages"]), (None, 10_000)); print(f"   сжатие {on}: {cpu * 1000 / 10:.0f} мс CPU на 1000 сообщений, ответ p95 {r['websocket']['reply_ms']['p95']} мс", r["websocket"].get("compression"))

def main():
    bad = 0
    try:
        for name, f in c.checks.items():
            if c.only and name not in c.only: continue
            try: f(); print("same", name, flush=True)
            except Exception as e: bad += 1; print("DIFF", name, f"{type(e).__name__} (строка {e.__traceback__.tb_next.tb_lineno if e.__traceback__.tb_next else 0}): {e}"[:2500], flush=True)
    finally:
        for p in started: p.terminate()
    sys.exit(1 if bad else 0)
if __name__ == "__main__": main()

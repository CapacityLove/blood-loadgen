"""Брокеры и базы — только в локальном запуске: облачный вход отказывает до первого соединения."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from wires import *
from case_tcp import LINES, Tcp, ask, lines

@check
def wire_local_only():
    srv = Tcp(lines); told = []
    job = {"run_id": "run_x", "plan": wplan("socket", srv.url, [("a", LINES, ask())]), "secrets": {}, "coordinator": False, "part": 0}
    class H(BaseHTTPRequestHandler):
        def log_message(h, *a): pass
        def out(h, code, v):
            b = json.dumps(v).encode(); h.send_response(code); h.send_header("Content-Length", str(len(b))); h.end_headers(); h.wfile.write(b)
        def do_GET(h): h.out(200, job)
        def do_PUT(h): told.append(h.rfile.read(int(h.headers["Content-Length"])).decode()); h.out(200, {})
    web = ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=web.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{web.server_port}"
    r = subprocess.run([B, "run"], env={**os.environ, "JOB_URL": base + "/job", "RESULT_URL": base + "/result", "RUN_TOKEN": "tok", "MAX_SECONDS": "20"}, capture_output=True, text=True, timeout=40)
    web.shutdown(); text = "".join(told) + r.stderr
    if "wire_local_only: endpoints (target)" not in text: raise AssertionError(text[:300])
    same("соединений", srv.conns, 0)

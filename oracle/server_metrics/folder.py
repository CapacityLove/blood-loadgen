"""Приёмка 7.17: папка LOAD/ → движок → Prometheus из Debian рядом с целью, на 4 потоках — VictoriaMetrics. folder.py LOADGEN."""
import atexit, collections, http.server, json, os, shutil, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import cli, done, folder, run, same, step
if not shutil.which("prometheus") or not shutil.which("victoria-metrics"): sys.exit("нужны пакеты prometheus и victoria-metrics")
def free():
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
hits = collections.Counter()
class Shop(http.server.BaseHTTPRequestHandler):
    """Цель и её же метрики: cpu — запросов за прошлую секунду ×10, wide — тысяча рядов."""
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def do_GET(self):
        now = int(time.time()); code = 200
        if self.path == "/metrics": body = f"cpu {hits[now - 1] * 10}\n" + "".join(f'wide{{n="{i}"}} {i}\n' for i in range(1000))
        else: hits[now] += 1; body = "ok"
        self.send_response(code); self.send_header("content-type", "text/plain; version=0.0.4"); self.send_header("content-length", str(len(body))); self.end_headers(); self.wfile.write(body.encode())
TOKEN = "prom-s3cr3t"
class Gate(http.server.BaseHTTPRequestHandler):
    """Вход перед Prometheus: пускает по токену, часы его ушли на `ahead` секунд."""
    ahead, seen = 0, []
    def log_message(self, *a): pass
    def date_time_string(self, timestamp=None): return super().date_time_string((timestamp or time.time()) + self.ahead)
    def do_POST(self):
        import urllib.request, urllib.error
        body = self.rfile.read(int(self.headers["content-length"])); Gate.seen.append(self.path)
        if self.headers["authorization"] != "Bearer " + TOKEN: code, out = 401, b"no " + TOKEN.encode()
        else:
            try:
                with urllib.request.urlopen(urllib.request.Request(prom + self.path, body, {"content-type": self.headers["content-type"]})) as r: code, out = r.status, r.read()
            except urllib.error.HTTPError as e: code, out = e.code, e.read()
        self.send_response(code); self.send_header("content-length", str(len(out))); self.end_headers(); self.wfile.write(out)
def serve(handler):
    s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler); threading.Thread(target=s.serve_forever, daemon=True).start(); return f"http://127.0.0.1:{s.server_address[1]}"
target, gate, d = serve(Shop), serve(Gate), tempfile.mkdtemp()
open(d + "/p.yml", "w").write(f"global: {{scrape_interval: 1s}}\nscrape_configs: [{{job_name: shop, static_configs: [{{targets: ['{target[7:]}']}}]}}]\n")
def begin(name):
    port = free()
    p = subprocess.Popen(["prometheus", "--config.file", d + "/p.yml", "--storage.tsdb.path", d + "/db", "--web.listen-address", f"127.0.0.1:{port}"] if name == "prometheus" else
        ["victoria-metrics", "-promscrape.config", d + "/p.yml", "-storageDataPath", d + "/vm", "-httpListenAddr", f"127.0.0.1:{port}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); atexit.register(p.kill)
    return f"http://127.0.0.1:{port}"
sources = {1: begin("prometheus"), 4: begin("victoria-metrics")}; prom = sources[1]; time.sleep(8)
def papka(queries, **x): return folder([step("home")], block={"serverMetrics": {"url": gate, "token": {"secret": "PROM_TOKEN"}, "queries": queries, **x}, "runs": {"steps": {"stages": [f"={r}:{T}s" for r in RATES]}}})
T, RATES = 30, [2, 6, 10]
env = {"PROM_TOKEN": TOKEN}
for threads in (1, 4):
    Gate.ahead = 0; prom = sources[threads]
    s, out = run(papka({"cpu": {"query": "cpu", "unit": "percent"}, "wide": "wide", "none": "nothing_here", "broken": "sum("}), target, threads, "--profile", "steps", env=env)
    m = s["run"]["server_metrics"]; cpu = next(x for x in m["series"] if x["name"] == "cpu")
    start = __import__("datetime").datetime.fromisoformat(s["started_at"]).timestamp(); first = __import__("datetime").datetime.fromisoformat(m["from"]).timestamp()
    at = {round(first + i * m["step_s"] - start): v for i, v in enumerate(cpu["points"]) if v is not None}
    near = lambda t, want: any(abs(v - want * 10) <= 10 for k, v in at.items() if t <= k <= t + 2 * m["step_s"])
    same(f"{threads}: ступени CPU на своих местах с точностью до шага", [near(i * T + 1, r) for i, r in enumerate(RATES)], [True] * 3)
    same(f"{threads}: до ступени CPU ещё прежний", [all(v <= RATES[i] * 10 + 10 for k, v in at.items() if k < (i + 1) * T) for i in (0, 1)], [True] * 2)
    same(f"{threads}: 1000 рядов → 5 и ещё 995", ([x["labels"]["n"] for x in m["series"] if x["name"] == "wide"], m["more"]), (["999", "998", "997", "996", "995"], {"wide": 995}))
    same(f"{threads}: чего нет и почему", sorted((x["name"], x["reason"]) for x in m["missing"]), [("broken", "bad_query"), ("none", "empty")])
    same(f"{threads}: в выводе раздел, токена нет", ("Server metrics" in out, "and 995 more" in out, TOKEN in out + json.dumps(s)), (True, True, False))
T, RATES = 2, [2]
s, out = run(papka({"cpu": "cpu"}), target, 1, "--profile", "steps", env={"PROM_TOKEN": "revoked"})
same("отозванный токен: причина названа, провалов нет", (s["run"]["server_metrics"]["missing"], s["failed_rate"], TOKEN in out), ([{"name": "cpu", "reason": "unauthorized"}], 0, False))
Gate.ahead, prom = 5, sources[1]
s, out = run(papka({"cpu": "cpu"}), target, 1, "--profile", "steps", env=env)
same("часы +5 с: сдвиг показан", (4000 <= s["run"]["server_metrics"].get("clock_skew_ms", 0) <= 6000, "clock" in out), (True, True))
Gate.ahead = 0
c = cli("check", papka({"cpu": "cpu", "none": "nothing_here"}), "--engine", "blood", "--server-metrics", public=True, env=env); text = c.stdout + c.stderr
same("check --server-metrics: что есть, что пусто, облако не пустит", (c.returncode, "cpu" in text, "none" in text and "empty" in text, "server_metrics_local" in text), (0, True, True, True)) or print(text[-1500:])
c = cli("check", papka({"cpu": "sum("}), "--engine", "blood", "--server-metrics", public=True, env=env)
same("check --server-metrics: сломанный запрос — отказ", (c.returncode != 0, "gave no answer to cpu" in c.stdout + c.stderr), (True, True))
c = cli("check", papka({"Cpu": "x"}), "--engine", "blood", public=True)
same("check: имя запроса", (c.returncode != 0, "lower-case" in c.stdout + c.stderr), (True, True))
done()

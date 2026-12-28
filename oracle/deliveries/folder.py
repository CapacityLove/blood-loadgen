#!/usr/bin/env python3
"""7.6 от папки LOAD/ до сводки: folder.py LOADGEN. Mosquitto настоящий, посредник — paho; шаг отправки — HTTP и mqtt."""
import http.server, json, os, sys, tempfile, threading, time
sys.path[:0] = [os.path.join(os.path.dirname(os.path.abspath(__file__)), x) for x in ("..", "../broker")]
from loadfolder import *
import subprocess, socket
import paho.mqtt.client as paho

home = tempfile.mkdtemp(); port = 18830 + os.getpid() % 1000
open(home + "/conf", "w").write(f"user root\nallow_anonymous true\nlistener {port} 127.0.0.1\n")
broker = subprocess.Popen(["mosquitto", "-c", home + "/conf"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
for _ in range(100):
    try: socket.create_connection(("127.0.0.1", port), 1).close(); break
    except OSError: time.sleep(.05)
c = paho.Client(paho.CallbackAPIVersion.VERSION2); seen = [0]; lock = threading.Lock()
def pass_on(_c, _u, m):
    with lock: seen[0] += 1; k = seen[0]
    if k % 5: threading.Timer(.05, lambda: c.publish("done/eu", m.payload)).start()
c.on_message = pass_on; c.connect("127.0.0.1", port); c.loop_start(); c.subscribe("new")
class Web(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_POST(self): c.publish("new", self.rfile.read(int(self.headers["content-length"]))); self.send_response(200); self.send_header("content-length", "0"); self.end_headers()
    def log_message(self, *_): pass
web = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Web); threading.Thread(target=web.serve_forever, daemon=True).start()
def make(load, key="$inputs.orderId", when=()):
    s = [step("send", method="post", load={"delivers": {"order": key}, **load}, requestBody={"contentType": "application/json", "payload": {"orderId": "$inputs.orderId"}})]
    return folder(s, inputs={"orderId": {"kind": "uuid"}}, block={"endpoints": {"broker": {"url": f"mqtt://127.0.0.1:{port}"}}, "deliveries": {"order": {"key": {"pointer": "/orderId"}, "receive": {"mqtt": {"target": "broker", "topic": "done/#"}}, "timeout": "1s"}},
        "runs": {"steps": {"stages": ["=20:4s"]}}, **({"stop": {"when": list(when)}} if when else {})})
try:
    for threads in (1, 4):
        seen[0] = 0
        s, text = run(make({}, when=[{"name": "arrival", "metric": "delivery:order", "stat": "share", "at_most": "50%"}]), f"http://127.0.0.1:{web.server_port}", threads, "--profile", "steps")
        d = s["deliveries"][0]; same(f"{threads}: каждая пятая потеряна", (d["sent"], d["lost"], d["delivered"], d["foreign"]), (80, 16, 64, 0))
        same(f"{threads}: время", 50 <= d["latency_ms"]["med"] < 80, True); same(f"{threads}: строка вывода", "order  80 sent · 64 delivered · 16 lost" in text, True)
        seen[0] = 0; s, text = run(make({"await": "order"}), f"http://127.0.0.1:{web.server_port}", threads, "--profile", "steps")
        same(f"{threads}: await — потеря проваливает итерацию", ("delivery_lost" in json.dumps(s) + text, s["deliveries"][0]["lost"]), (True, 16))
    code, text = check(make({}, when=[{"name": "arrival", "metric": "delivery:ordre", "stat": "p95", "at_most": "1s"}])); same("check: опечатка в имени", (code != 0, "delivery:" in text or "ordre" in text), (True, True))
finally: broker.terminate(); c.loop_stop(); web.shutdown()
done()

"""Приёмка 2.58 и 2.59 из папки LOAD/: stores.py LOADGEN на 1 и 4 потоках. Сервер — здесь: номера заказов и токены."""
import http.server, itertools, json, os, sys, threading, time, urllib.parse
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import check, done, folder, run, same, step
ids, seen, lock = itertools.count(1), [], threading.Lock()

class Shop(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_GET(s):
        s.rfile.read(int(s.headers.get("content-length", 0)))
        url = urllib.parse.urlsplit(s.path); q = dict(urllib.parse.parse_qsl(url.query))
        with lock:
            body = {"id": next(ids)} if url.path == "/make" else {"ids": [f"s{i}" for i in range(20)]} if url.path == "/seed" else {}
            seen.append((url.path, q))
        out = json.dumps(body).encode()
        s.send_response(200); s.send_header("content-type", "application/json"); s.send_header("content-length", str(len(out))); s.end_headers(); s.wfile.write(out)
    do_POST = do_GET
    def log_message(s, *a): pass
class Server(http.server.ThreadingHTTPServer): daemon_threads = True; request_queue_size = 1024
server = Server(("127.0.0.1", 0), Shop); threading.Thread(target=server.serve_forever, daemon=True).start()
target = f"http://127.0.0.1:{server.server_port}"

def flow(id, steps, inputs=()): return {"workflowId": id, **({"inputs": {"type": "object", "properties": {i: {} for i in inputs}}} if inputs else {}), "steps": steps}
def shop(put, take, stores, **block):
    make = flow("make", [step("make", method="post", outputs={"id": "$response.body#/id"}, load={"put": put} if put else None)])
    use = flow("use", [step("use", parameters=[{"name": "id", "in": "query", "value": "$inputs.order"}])], ["order"])
    setup = [flow("before", [step("seed", outputs={"ids": "$response.body#/ids"})])] if "setup" in block else []
    flows = [make, use, *setup]
    mix = {"make": 1, "use": 1}
    return folder([], workflows=flows, block={"stores": stores, "inputs": {"use": {"order": take}}, "mix": mix, "model": {"kind": "open", "nominalRate": 40}, "units": {w["workflowId"]: {"one": "pass", "many": "passes"} for w in flows}, **block})
PUT, TAKE = {"store": "orders", "value": "$steps.make.outputs.id"}, {"kind": "take", "store": "orders", "wait": "5s"}
def used(): return [q["id"] for path, q in seen if path == "/use"]

for n in (1, 4):
    seen.clear(); s, out = run(shop(PUT, TAKE, {"orders": {"kind": "queue"}}), target, n, "--iterations", "60")
    row = s["stores"][0]; same(f"очередь, потоков {n}", (len(used()), len(set(used())), row["put"], row["taken"] + row["left"]), (30, 30, 30, 30))
    same("строка отчёта", "orders  30 put · 30 taken" in out, True)
    seen.clear(); s, out = run(shop(PUT, TAKE, {"orders": {"kind": "queue", "seed": {"from": "$steps.seed.outputs.ids"}}}, setup="before"), target, n, "--iterations", "20")
    same(f"посев из setup, потоков {n}", (used(), s["stores"][0]["seeded"]), ([f"s{i}" for i in range(10)], 20))
code, out = check(shop(PUT, TAKE, {"orders": {"kind": "queue"}})); same("check", code, 0)
code, out = check(shop(None, TAKE, {"orders": {"kind": "queue"}})); same("никто не кладёт", (code != 0, "Nothing puts into store `orders`" in out), (True, True))
# 2.59: фон кладёт токен, остальные ждут его и читают; счёт прохожих прибавляет каждый.
def tokens(**more):
    renew = flow("renew", [step("renew", "/make", "post", outputs={"id": "$response.body#/id"}, load={"put": {"store": "tokens", "key": "admin", "value": "$steps.renew.outputs.id"}})])
    use = flow("use", [step("visit", load={"put": {"store": "tokens", "key": "visits", "add": 1, "as": "n"}}), step("use", parameters=[{"name": "id", "in": "query", "value": "$steps.visit.outputs.n"}, {"name": "token", "in": "query", "value": "$inputs.token"}])], ["token"])
    return folder([], workflows=[renew, use], block={"stores": {"tokens": {"kind": "map", "ttl": "1h"}}, "inputs": {"use": {"token": {"kind": "get", "store": "tokens", "key": "admin", "wait": "5s"}}}, "mix": {"use": 1}, "background": {"renew": {"rate": 5}}, "units": {w: {"one": "pass", "many": "passes"} for w in ("renew", "use")}, "model": {"kind": "open", "nominalRate": 40}, **more})
for n in (1, 4):
    seen.clear(); s, out = run(tokens(), target, n, "--iterations", "80")
    row = s["stores"][0]; same(f"карта, потоков {n}", (sorted(map(int, used())), all(q["token"].isdigit() for p, q in seen if p == "/use"), row["hits"], row["misses"]), (list(range(1, 81)), True, 80, 0))
# 2.60: файл рядом со сводкой; следующий прогон читает его таблицей без правки.
import tempfile
def saved(**block): return folder([step("make", method="post", outputs={"id": "$response.body#/id"}, load={"save": {"file": "orders", "fields": {"id": "$steps.make.outputs.id", "run": "$run.id"}}})], block={"captures": {"orders": {"format": "csv"}}, "model": {"kind": "open", "nominalRate": 40}, **block})
for n in (1, 4):
    d = tempfile.mkdtemp(); s, out = run(saved(), target, n, "--iterations", "50", "--captures", d + "/new")
    text = open(d + "/new/orders.csv").read(); same(f"файл, потоков {n}", (len(text.splitlines()), s["captures"][0]["rows"], "orders.csv  50 rows" in out), (51, 50, True))
    again = folder([step("use", parameters=[{"name": "id", "in": "query", "value": "$inputs.row#/id"}])], data={"orders": "data/orders.csv"}, files={"data/orders.csv": text}, inputs={"row": {"kind": "row", "data": "orders", "order": "sequential"}}, block={"model": {"kind": "open", "nominalRate": 40}})
    seen.clear(); run(again, target, n, "--iterations", "50"); same("прочитан", sorted(used()), sorted(x.split(",")[0] for x in text.splitlines()[1:]))
done()

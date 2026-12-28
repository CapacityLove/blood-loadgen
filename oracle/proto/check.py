"""Приёмка протоколов против чужих реализаций: check.py LOADGEN [случай…]. Цели: net/http на Go, пакет websockets."""
import asyncio, base64, json, os, re, shutil, socket, subprocess, sys, tempfile, threading, time
def stop(why): print(f"proto: {why}"); sys.exit(2)
try:
    import logging, aiohttp, websockets, google.protobuf
    from aiohttp import web
except ImportError as e: stop(f"нет пакета Python {e.name}: pip install aiohttp websockets protobuf googleapis-common-protos")
logging.getLogger("websockets").setLevel(logging.CRITICAL)
B = os.path.abspath(sys.argv[1]); only = sys.argv[2:]; tmp = os.environ.get("WORK") or tempfile.mkdtemp(); os.makedirs(tmp, exist_ok=True)
here = os.path.dirname(os.path.abspath(__file__)); CA = f"{tmp}/proto-ca.pem"

def build():
    """Модули Go берутся из сети один раз: `check.py prepare` скачивает их до того, как all.sh уведёт сверку в сеть без выхода."""
    r = subprocess.run(["go", "build", "-o", f"{tmp}/proto-server", "."], cwd=f"{here}/server", capture_output=True, text=True)
    if r.returncode == 0: return
    if "network is unreachable" in r.stderr or "dial tcp" in r.stderr or "GOPROXY" in r.stderr: stop("стенд на Go не собран: модулей нет, а сети тоже нет. С сетью: (cd oracle/proto/server && go mod download)")
    stop(f"стенд на Go не собран: {r.stderr.strip()[-600:]}")

def go_server():
    build()
    p = subprocess.Popen([f"{tmp}/proto-server", CA, f"{tmp}/testing.binpb"], stdout=subprocess.PIPE)
    return p, json.loads(p.stdout.readline())

loop = asyncio.new_event_loop(); threading.Thread(target=loop.run_forever, daemon=True).start()
def call(co): return asyncio.run_coroutine_threadsafe(co, loop).result()

def step(id="a", operation="ok", **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def ph(id, after, dur, rate): return {"id": id, "startsAfterSeconds": after, "durationSeconds": dur, "startRateMilli": int(rate * 1000), "rateMilli": int(rate * 1000)}
def flow(phases, steps, id="w", **x):
    return {"id": id, "deploymentId": "target", "operationId": "ok", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 5, "phases": phases, "program": {"id": id, "name": id, "steps": steps}, **x}
def plan(target, flows, ops=None, **x):
    op = lambda o: {"id": "ok", "method": "GET", "path": "/", "headers": {}, "expectedStatuses": [101], "responseChecks": [], "businessRefusals": [], **o}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": target}, "operations": [op(o) for o in ops or [{}]], "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": flows, **x}
def run(p, threads=1, wrap=(), secrets={}, refused=False):
    """Сводка, код, stderr; `refused` — план должны отвергнуть, и сводки нет."""
    a, s = f"{tmp}/plan.json", f"{tmp}/summary.json"
    json.dump(p, open(a, "w")); json.dump(secrets, open(os.open(f"{tmp}/secrets.json", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w"))
    if os.path.exists(s): os.remove(s)
    r = subprocess.run([*wrap, B, "run", "--plan", a, "--summary", s, "--run-id", "same", "--ca-cert", CA, "--secrets", f"{tmp}/secrets.json"], capture_output=True, text=True, env={"LOADGEN_LOCK": "off", **os.environ, "LOADGEN_THREADS": str(threads)}, timeout=120)
    if refused: return None, r.returncode, r.stderr
    if not os.path.exists(s): raise AssertionError(f"сводки нет, код {r.returncode}: {r.stderr[-1500:]}")
    got = json.load(open(s)); true("прогон начался", got.get("duration_s", 1) or not r.returncode, r.stderr[-1500:])
    return got, r.returncode, r.stderr
EDGE = os.environ.get("EDGE_DIR")
def load(target, steps, files={}, workload={}, inputs={}, flags=("--rps", "5", "--duration", "2s"), front={}):
    """План из настоящего LOAD/ компилятором capacitylab-edge (EDGE_DIR); без него случаи с LOAD/ пропускаются."""
    d = f"{tmp}/LOAD"; shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    head = {"capacitylab": "load-folder/1", "application": "client.example.com", "arazzo": "scenario.arazzo.yaml", "openapi": {"kind": "none"}, "secrets": [], **front}
    block = {"schema": "capacitylab.workload-arazzo/1", "model": {"kind": "open", "nominalRate": 5}, "mix": {"w": 1}, "objective": {"kind": "none"}, "units": {"w": {"one": "pass", "many": "passes"}},
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, **workload}
    files = {"README.md": "---\n" + "".join(f"{k}: {json.dumps(v)}\n" for k, v in head.items()) + "---\nt\n", "scenario.arazzo.yaml": json.dumps({"arazzo": "1.1.0", "info": {"title": "t", "version": "1"},
        "sourceDescriptions": [{"name": "target", "url": "https://client.example.com", "type": "openapi"}], "workflows": [{"workflowId": "w", "summary": "w", "steps": steps, **({"inputs": {"type": "object", "properties": inputs}} if inputs else {})}], "x-capacitylab-load": block}), **files}
    for name, text in files.items():
        os.makedirs(os.path.dirname(f"{d}/{name}"), exist_ok=True)
        open(f"{d}/{name}", "wb").write(text if isinstance(text, bytes) else text.encode())
    r = subprocess.run(["bun", f"{EDGE}/cli/cli.ts", "compile", d, "--engine", "blood", "--target", target, *flags], capture_output=True, text=True)
    if r.returncode: raise AssertionError(f"LOAD/ не собран: {r.stdout[-1500:]} {r.stderr[-1500:]}")
    got = json.loads(r.stdout); return got.get("plan", got.get("result", got))
SRC = "{$sourceDescriptions.target.url}"
def authored(path, method="get", id="a", status=200, **x):
    return {"stepId": id, "operationPath": f"{SRC}#/paths/{path.replace('/', '~1')}/{method}", "successCriteria": [{"condition": f"$statusCode == {status}"}], **x}
checks = {}
def check(f): checks[f.__name__] = f; return f
def same(name, got, want):
    if got != want: raise AssertionError(f"{name}: {got!r}, а нужно {want!r}")
def true(name, ok, got=""):
    if not ok: raise AssertionError(f"{name}: {got!r}")

def probe(times, *urls): return subprocess.run([B, "probe", "open", CA, str(times), *urls], capture_output=True, text=True, timeout=30).stdout
def h2(path): return f"https://localhost:{ports['h2']}{path}"

@check
def open_body():
    """Сто записей в открытое тело при окне потока 1024: целиком, по порядку, один конец, без content-length."""
    out = probe(100, h2("/records"))
    true("сервер", "records=100 ordered=true eof=1 length=-1" in out, out)
    counts = dict(re.findall(r'"?(\w+)"?: (\d+)', out.split("writes")[1])); true("записи ждали окна", int(counts.get("queued", 0)) > 0, out)
    true("конец без ошибки", "end Option.None" in out and out.count(" end ") == 1, out)

@check
def early_trailers():
    """Ответ и трейлеры раньше конца тела: трейлеры дошли, писать больше некуда."""
    out = probe(100, h2("/early"))
    true("трейлеры", "trailers=[(x-status, 7)] after=NetWrite.Gone" in out, out)
    true("не завис", "ended=1" in out, out)

@check
def broken_stream():
    """RST_STREAM посреди записи кончает один вызов, сосед на том же соединении доходит; GOAWAY с обрывом — один конец."""
    out = probe(100, h2("/reset"), h2("/records"))
    true("сосед", "records=100 ordered=true eof=1" in out and "ended=2 dials=1" in out, out)
    true("сброс", re.search(r"0 end Option.Some.*H2Reset", out), out)
    out = probe(100, h2("/abort"))
    true("обрыв соединения", out.count(" end Option.Some") == 1 and "ended=1" in out, out)
    out = probe(100, f"https://localhost:{ports['away']}/goaway")
    true("goaway: начатый поток доходит", "records=100 ordered=true eof=1" in out and "ended=1 dials=1" in out, out)

@check
def http1_open_body():
    out = probe(3, f"https://localhost:{ports['h1']}/records")
    true("отказ", "HttpVersion" in out and "ended=1" in out, out)

ws_seen = {"bytes": 0, "messages": 0}
async def ws_handler(c):
    """`/deaf` не читает никогда, прочее считает сообщения."""
    if c.request.path == "/deaf":
        c.transport.pause_reading()
        await asyncio.sleep(8)
        c.transport.abort()
        return
    if c.request.path == "/shop":
        async for m in c:
            shop.append(m); await c.send(shop_reply)
        return
    async for m in c:
        ws_seen["messages"] += 1; ws_seen["bytes"] += len(m)
async def ws_serve():
    # Маленький приёмный буфер: иначе ядро само проглотит мегабайты непрочитанного.
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096); s.bind(("127.0.0.1", 0)); s.listen(4096)
    return await websockets.serve(ws_handler, sock=s, max_size=None, max_queue=None, compression=None)

def ws_plan(path, items, rate=5, dur=2, **spec):
    """`items` — пары «сообщение, правило»: число правила — hold, мс."""
    ws = {"messages": [{"holdMs": r} if isinstance(r, int) else {"timeoutMs": 5000, **r} for _, r in items], **spec}
    return plan(f"http://127.0.0.1:{ports['ws']}", [flow([ph("s", 0, dur, rate)], [step(websocket=ws)])],
        [{"path": path, "body": {"kind": "json", "value": [m for m, _ in items]}}])
def threads(p, **k):
    for n in (1, 4): yield f"потоков {n}", *run(p, n, **k)

@check
def send_backlog():
    """Цель не читает: очередь доходит до предела и сессия кончается; читает — все байты дошли."""
    ten = "y" * 10_000
    deaf = ws_plan("/deaf", [(ten, {})] * 500 + [(None, 1000)], sendQueueBytes=65536)
    for name, s, code, err in threads(deaf):
        w = s["websocket"]
        same(f"{name}: концы", (w["endings"], s["failures"][0]["reasons"]), ({"send_backlog": 10}, {"send_backlog": 10}))
        q = w["send_queue"]; true(f"{name}: очередь", 40_000 < q["max_bytes"] <= 65536 and 0 < q["avg_bytes"] < q["max_bytes"] and q["delayed"] > 0, q)
    big = ws_plan("/deaf", [("z" * 8_000_000, {}), ("late", {}), (None, 1000)], sendQueueBytes=1048576, rate=1)
    for name, s, code, err in threads(big):
        same(f"{name}: большое сообщение принято, второе — нет", s["websocket"]["endings"], {"send_backlog": 2}); true(name, s["websocket"]["send_queue"]["max_bytes"] > 1048576)
    fine = ws_plan("/read", [("z" * 2_000_000, {}), (None, 1000)], sendQueueBytes=1048576)
    for name, s, code, err in threads(fine):
        same(f"{name}: дошло", (ws_seen["messages"], ws_seen["bytes"], s["websocket"]["endings"]), (10, 20_000_000, {"done": 10})); ws_seen.update(bytes=0, messages=0)
    plain = run(ws_plan("/read", [("z", {}), (None, 100)]))[0]
    true("без поля сводка прежняя", "send_queue" not in plain["websocket"]); ws_seen.update(bytes=0, messages=0)
    for bad in (65535, 16777217, 1.5, "1"):
        s, code, err = run(ws_plan("/read", [("z", {})], sendQueueBytes=bad), refused=True); true(f"отказ {bad}", code != 0 and "sendQueueBytes" in err, err)

@check
def backlog_memory():
    """До двухсот сессий по 5 МБ, чья цель не читает: предел 64 КиБ держит память, 16 МиБ пускает в неё всё."""
    peak = []
    for limit, end in ((65536, "send_backlog"), (16777216, "done")):
        p = ws_plan("/deaf", [("y" * 10_000, {})] * 500 + [(None, 2000)], rate=100, sendQueueBytes=limit)
        a = f"{tmp}/plan.json"; json.dump(p, open(a, "w"))
        r = subprocess.run(["python3", "-c", "import resource,subprocess,sys; subprocess.run(sys.argv[1:],capture_output=True); print(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)", B, "run", "--plan", a, "--summary", f"{tmp}/summary.json", "--run-id", "same"], capture_output=True, text=True, timeout=120)
        w = json.load(open(f"{tmp}/summary.json"))["websocket"]; peak.append((int(r.stdout) // 1024, w["send_queue"]["max_bytes"])); same(str(limit), w["endings"], {end: w["sessions"]}); true("сессий", w["sessions"] >= 100, w)
    print("   пик МиБ и наибольшая очередь:", peak); true("память", peak[0][1] <= 65536 and peak[0][0] + 100 < peak[1][0], peak)

@check
def load_backlog():
    p = load(f"http://127.0.0.1:{ports['ws']}", [authored("/read", status=101, **{"x-capacitylab-websocket": {"sendQueue": "64KiB", "messages": [{"send": "z" * 5000}, {"hold": "100ms"}]}})])
    same("requires", p["requires"], ["websocket.send-backpressure"])
    s, code, err = run(p); same("концы", s["websocket"]["endings"], {"done": s["requests"]}); true("очередь", "send_queue" in s["websocket"]); ws_seen.update(bytes=0, messages=0)

shop, shop_reply = [], b""
SHOP = """syntax = "proto3"; package shop.v1;
import "google/type/money.proto"; import "google/protobuf/timestamp.proto"; import "google/protobuf/struct.proto"; import "google/protobuf/duration.proto";
message Item { string sku = 1; int32 quantity = 2; google.type.Money price = 3; }
message Add { repeated Item items = 1; map<string, int64> marks = 2; google.protobuf.Timestamp at = 3; google.protobuf.Struct more = 4; }
message Reply { string cart_id = 1; map<string, google.type.Money> totals = 2; google.protobuf.Duration took = 3; }"""
@check
def load_proto_schema():
    """Набор googleapis с импортами: сообщение читает и пишет protobuf для Python."""
    global shop_reply
    import glob, google.type
    from google.protobuf import descriptor_pb2, descriptor_pool, json_format, message_factory
    common = os.path.dirname(list(google.type.__path__)[0]) + "/.."
    files = {f"data/proto/{os.path.relpath(f, common)}": open(f).read() for f in glob.glob(f"{common}/google/**/*.proto", recursive=True) if "/protobuf/" not in f}
    true("файлов", len(files) >= 60, len(files))
    files["data/proto/shop/v1/cart.proto"] = SHOP
    files["data/proto/shop/v1/all.proto"] = 'syntax = "proto3"; package shop.v1; import "shop/v1/cart.proto";' + "".join(f'import "{f[11:]}";' for f in sorted(files) if "google/" in f)
    os.makedirs(f"{tmp}/pb/shop/v1", exist_ok=True); open(f"{tmp}/pb/shop/v1/cart.proto", "w").write(SHOP)
    subprocess.run([sys.executable, "-m", "grpc_tools.protoc", f"-I{tmp}/pb", f"-I{common}", "--include_imports", f"--descriptor_set_out={tmp}/pb/set.binpb", "shop/v1/cart.proto"], check=True)
    pool = descriptor_pool.DescriptorPool()
    for f in descriptor_pb2.FileDescriptorSet.FromString(open(f"{tmp}/pb/set.binpb", "rb").read()).file: pool.Add(f)
    kind = lambda n: message_factory.GetMessageClass(pool.FindMessageTypeByName(f"shop.v1.{n}"))
    # Незнакомое поле 9 — группа с группой внутри.
    shop_reply = json_format.ParseDict({"cart_id": "c1", "totals": {"eur": {"currency_code": "EUR", "units": "7"}}, "took": "1.5s"}, kind("Reply")()).SerializeToString() + bytes([0x4b, 0x08, 0x01, 0x53, 0x54, 0x4c])
    send = {"items": [{"sku": "a", "quantity": 2, "price": {"currency_code": "EUR", "units": "-9007199254740993", "nanos": -1}}, {}], "marks": {"b": "1", "a": "2"}, "at": "2026-01-02T03:04:05.678Z", "more": {"x": [1, None, "y"]}}
    def session(value): return authored("/shop", status=101, **{"x-capacitylab-websocket": {"codec": {"protobuf": {"schema": "shop", "send": "shop.v1.Add", "receive": "shop.v1.Reply"}},
        "messages": [{"send": value, "reply": {"pointer": "/totals/eur/units", "equals": "7"}, "timeout": "3s"}]}})
    url = f"http://127.0.0.1:{ports['ws']}"
    for root, extra in (("data/proto/shop/v1/all.proto", files), ("data/set.binpb", {"data/set.binpb": open(f"{tmp}/pb/set.binpb", "rb").read()})):
        head = {"README.md": f"---\ncapacitylab: load-folder/1\napplication: client.example.com\narazzo: scenario.arazzo.yaml\nopenapi: {{kind: none}}\nsecrets: []\ndata: {{shop: {root}}}\n---\nt\n"}
        p = load(url, [session(send), {**session(send), "stepId": "b"}], {**extra, **head})
        same("requires", p["requires"], ["rpc.proto-schemas", "websocket.protobuf"])
        same("сообщения плана", sorted(p["protobuf"]["shop"]["messages"]), ["google.type.Money", "shop.v1.Add", "shop.v1.Add.MarksEntry", "shop.v1.Item", "shop.v1.Reply", "shop.v1.Reply.TotalsEntry"])
        for name, s, code, err in threads(p):
            same(f"{name}: концы", s["websocket"]["endings"], {"done": s["requests"]}); same(f"{name}: кадров", len(shop), s["requests"])
            for m in shop: same(f"{name}: сообщение", json_format.MessageToDict(kind("Add").FromString(m), preserving_proto_field_name=True), send)
            shop.clear()
    bad = {"items": [{}, {}, {}, {"quantity": "$inputs.many"}]}
    p = load(url, [session(bad)], {**extra, **head}, {"inputs": {"w": {"many": {"kind": "random", "min": 3_000_000_000, "max": 3_000_000_001}}}}, {"many": {"type": "integer"}})
    for name, s, code, err in threads(p):
        same(f"{name}: концы", s["websocket"]["endings"], {"encode_failed": s["requests"]}); same(f"{name}: до сервера", shop, [])
        true(f"{name}: путь", "items/3/quantity takes int32, 300000000" in err, err)

def with_testing(secrets=()):
    """README и набор описаний grpc.testing сервера на Go."""
    head = f"---\ncapacitylab: load-folder/1\napplication: client.example.com\narazzo: scenario.arazzo.yaml\nopenapi: {{kind: none}}\nsecrets: {json.dumps(list(secrets))}\ndata: {{testing: data/testing.binpb}}\n---\nt\n"
    return {"README.md": head, "data/testing.binpb": open(f"{tmp}/testing.binpb", "rb").read()}
@check
def load_twirp():
    """Twirp на Go: поля сходятся; ошибка JSON — провал статуса; оборванное и чужое тело — decode_error."""
    def call(case, status=200, more=[], size=7, **x):
        return authored(f"/twirp/{case}", "post", status=status, requestBody={"contentType": "application/protobuf", "payload": {"response_size": size, "payload": {"body": "AQI="}}},
            **{"x-capacitylab-load": {"protobuf": {"schema": "testing", "request": "grpc.testing.SimpleRequest", "response": "grpc.testing.SimpleResponse"}}, **x}) | {"successCriteria": [{"condition": f"$statusCode == {status}"}, *({"condition": c} for c in more)]}
    def ran(step, flags=("--rps", "5", "--duration", "2s"), **k): return threads(load(f"https://localhost:{ports['h2']}", [step], with_testing(), flags=flags, **k))
    fields = ["$response.body#/username == 'u7'", "$response.body#/payload/body == 'AQI='", "$response.body#/oauth_scope == ''"]
    for case in ("ok", "charset"):
        for name, s, code, err in ran(call(case, more=fields), ("--rps", "500", "--duration", "2s") if case == "ok" else ("--rps", "5", "--duration", "2s")):
            true(f"{case} {name}: вызовов", s["requests"] >= (1000 if case == "ok" else 10), s["requests"]); same(f"{case} {name}: провалы", s.get("failures") or [], [])
    for case, more, reason in (("error", fields[:1], "404"), ("torn", fields[:1], "decode_error"), ("json", fields[:1], "decode_error"), ("empty", ["$response.body#/username == ''"], None), ("empty", fields[:1], "check")):
        for name, s, code, err in ran(call(case, more=more)):
            same(f"{case} {name}", [f["reasons"] for f in s.get("failures") or []], [{reason: s["requests"]}] if reason else [])
    p = load(f"https://localhost:{ports['h2']}", [call("ok", size="$inputs.many")], with_testing(), {"inputs": {"w": {"many": {"kind": "random", "min": 3_000_000_000, "max": 3_000_000_001}}}}, {"many": {"type": "integer"}})
    for name, s, code, err in threads(p):
        same(f"{name}: не ушло", s["requests"], 0); same(f"{name}: провал", s["expression_failures"], [{"step": "a", "place": "body", "fn": "protobuf", "kind": "encode_failed", "count": 10}]); true(f"{name}: путь", "field response_size takes int32" in err, err)

def peek(path="/stats"):
    import urllib.request
    return json.load(urllib.request.urlopen(f"http://127.0.0.1:{ports['h1c']}{path}"))
def rpc(case="", more=[], size=7, method="UnaryCall", x=None, **grpc):
    """Шаг UnaryCall; `case` уходит метаданным, по нему отвечает сервер."""
    return {**authored(f"/grpc.testing.TestService/{method}", "post", requestBody={"contentType": "application/grpc", "payload": {"response_size": size, "payload": {"body": "AQI="}}}, **(x or {})),
        "parameters": [{"name": "x-case", "in": "header", "value": case}] if case else [], "successCriteria": [{"condition": c} for c in more], "x-capacitylab-load": {"grpc": {"schema": "testing", **grpc}}}
def rpc_run(port, step, flags=("--rps", "5", "--duration", "2s"), host="http://127.0.0.1", body=None, times=0, **k):
    """`body` — тело больше предела LOAD/, `times` — единственное сообщение столько раз: и то и другое прямо в план."""
    peek(); p = load(f"{host}:{ports[port]}", [step], with_testing(), flags=flags, **k)
    if body: p["operations"][0]["body"]["value"] = body
    if times: p["operations"][0]["body"]["value"] *= times; p["workflows"][0]["program"]["steps"][0]["grpc"]["messages"] *= times
    return threads(p)
def stat(s): return {k: v for k, v in s["operations"][0]["grpc"].items() if k != "bytes"}
def reasons(s): return [f["reasons"] for f in s.get("failures") or []]
FIELDS = ["$response.body#/username == 'u7'", "$response.body#/payload/body == 'AQI='", "$response.body#/oauth_scope == ''"]

@check
def load_grpc_unary():
    """grpc-go: десять тысяч вызовов сошлись; на проводе те же заголовки и кадр, что у клиента grpc-go."""
    for name, s, code, err in rpc_run("grpc", rpc(more=FIELDS), ("--rps", "2000", "--duration", "5s")):
        same(f"{name}: провалы", s.get("failures") or [], []); same(f"{name}: коды", stat(s), {"codes": {"OK": 10000}}); same(f"{name}: до сервера", peek()["calls"], 10000)
    want = peek("/reference")
    for name, s, code, err in rpc_run("raw", rpc(more=FIELDS, deadline="2s")):
        got = peek(); same(f"{name}: кадр", got["frame"], want["frame"]); h = got["headers"]
        for key in ("Content-Type", "Te"): same(f"{name}: {key}", h[key], want["headers"][key])
        true(f"{name}: срок", re.fullmatch(r"1\d{3}m|2000m", h["Grpc-Timeout"][0]), h); true(f"{name}: имя", "User-Agent" in h, h); true(f"{name}: без длины", "Content-Length" not in h and "Content-Length" not in want["headers"], h)

@check
def load_grpc_status():
    """Код берётся из трейлеров, из одних заголовков или по статусу HTTP."""
    for case, codes, reason in (("only", {"NOT_FOUND": 10}, "grpc_not_found"), ("torn-text", {"NOT_FOUND": 10}, "grpc_not_found"), ("silent", {"UNKNOWN": 10}, "grpc_no_status"), ("html", {"UNAVAILABLE": 10}, "grpc_no_status"),
            ("status-500", {"FAILED_PRECONDITION": 10}, "grpc_failed_precondition"), ("bytes", {"OK": 10}, None), ("two", {"INTERNAL": 10}, "grpc_internal"), ("none", {"INTERNAL": 10}, "grpc_internal"), ("cut", {"INTERNAL": 10}, "grpc_internal")):
        for name, s, code, err in rpc_run("raw", rpc(case, FIELDS)):
            same(f"{case} {name}", (s["operations"][0]["grpc"]["codes"], reasons(s)), (codes, [{reason: 10}] if reason else []))
            same(f"{case} {name}: заход", peek()["calls"], 10)
    for name, s, code, err in rpc_run("raw", rpc("only", ["$response.grpc.message == 'Нет'", "$response.grpc.status == 'NOT_FOUND'"], ok=["NOT_FOUND"])): same(f"текст {name}", reasons(s), [])
    for name, s, code, err in rpc_run("raw", rpc("torn-text", ["$response.grpc.message == '%ZZ\ufffd'"], ok=["NOT_FOUND"])): same(f"испорченный текст {name}", reasons(s), [])
    detail = ["$response.grpc.message == 'Нет'", "$response.grpc.details#/0/reason == 'SOLD_OUT'", "$response.grpc.details#/1/body == 'AQI='"]
    for name, s, code, err in rpc_run("grpc", rpc("details", detail, ok=["FAILED_PRECONDITION"])):
        same(f"подробности {name}", (reasons(s), stat(s)), ([], {"codes": {"FAILED_PRECONDITION": 10}, "reasons": {"SOLD_OUT": 10}}))
    for name, s, code, err in rpc_run("grpc", rpc("details", FIELDS, refusals=[{"id": "sold_out", "codes": ["FAILED_PRECONDITION"]}])):
        same(f"отказ {name}", (reasons(s), s["operations"][0]["grpc"]["codes"]), ([], {"FAILED_PRECONDITION": 10}))
    for port, host in (("h1", "https://localhost"), ("h1c", "http://127.0.0.1")):
        for name, s, code, err in rpc_run(port, rpc(), host=host):
            f = s["failures"][0]; same(f"{port} {name}", ([(t["code"], t["count"]) for t in f["transport"]], "grpc" in s["operations"][0]), ([("http_version", 10)], False))
            if port == "h1c": same(f"{port} {name}: заходов", peek()["conns"] - 1, 10)

@check
def load_grpc_deadline():
    for name, s, code, err in rpc_run("grpc", rpc("slow", deadline="200ms")):
        same(name, (reasons(s), stat(s)), ([{"grpc_deadline_client": 10}], {"codes": {"DEADLINE_EXCEEDED": 10}, "deadline_client": 10}))
        got = peek(); true(f"{name}: сервер видел срок", len(got["left"]) == 10 and all(100 <= x <= 200 for x in got["left"]) and got["cancelled"] == 10, got); true(f"{name}: время", 200 <= s["latency_ms"]["med"] <= 215, s["latency_ms"])
    for name, s, code, err in rpc_run("grpc", rpc("deadline")):
        same(f"сервер {name}", (reasons(s), stat(s)), ([{"grpc_deadline_server": 10}], {"codes": {"DEADLINE_EXCEEDED": 10}, "deadline_server": 10}))
    for name, s, code, err in rpc_run("late", rpc(deadline="500ms"), ("--rps", "1", "--duration", "1s"), "https://localhost"):
        left = peek()["headers"]["Grpc-Timeout"][0]; true(f"{name}: остаток после соединения", re.fullmatch(r"\d+m", left) and int(left[:-1]) <= 200, left)

@check
def load_grpc_metadata():
    """Эхо метаданных grpc-go: повтор ключа, двоичное, :authority, секрет; трейлер и заголовок одного имени не смешаны."""
    head = lambda name, value: {"name": name, "in": "header", "value": value}
    more = ["$response.trailer.x-shard == 'a'", "$response.trailer.x-shard#/1 == 'b'", "$response.header.x-shard == 'head'", "$response.trailer.x-key-bin == 'AAEC'", "$response.body#/username == 'cart.internal|a,b|3|Bearer s3cr3t-value'"]
    secrets = {"CAPACITYLAB_SECRET_0": "s3cr3t-value"}
    s1 = rpc("echo", more, authority="cart.internal", compression="gzip"); s1["parameters"] += [head("x-key-bin", {"hex": "000102"}), head("X-Many", ["a", "b"]), head("authorization", "Bearer {$inputs.token}")]
    p = load(f"http://127.0.0.1:{ports['grpc']}", [s1], with_testing(["TOKEN"]), {"secrets": ["TOKEN"], "inputs": {"w": {"token": {"kind": "secret", "name": "TOKEN"}}}}, {"token": {"type": "string"}})
    for name, s, code, err in threads(p, secrets=secrets):
        same(name, reasons(s) and (reasons(s), s["failures"][0]), []); true(f"{name}: секрета нет", "s3cr3t-value" not in json.dumps(s) + err)
    s1["successCriteria"] = [{"condition": "$response.trailer.x-none == ''"}]
    p = load(f"http://127.0.0.1:{ports['grpc']}", [s1], with_testing(["TOKEN"]), {"secrets": ["TOKEN"], "inputs": {"w": {"token": {"kind": "secret", "name": "TOKEN"}}}}, {"token": {"type": "string"}})
    for name, s, code, err in threads(p, secrets=secrets): same(f"нет трейлера {name}", reasons(s), [{"check": 10}])

@check
def load_grpc_limits():
    for name, s, code, err in rpc_run("raw", rpc("huge", FIELDS)):
        same(name, (reasons(s), s["operations"][0]["grpc"]["codes"]), ([{"grpc_message_too_large": 10}], {"RESOURCE_EXHAUSTED": 10})); same(f"{name}: прочитано", s["bytes_in"] < 10 * 131072, True); print("   сервер успел записать на вызов:", peek()["written"] // 10)
    for name, s, code, err in rpc_run("raw", rpc("bomb", FIELDS)): same(f"бомба {name}", reasons(s), [{"grpc_message_too_large": 10}])
    for name, s, code, err in rpc_run("raw", rpc("bomb")): same(f"не распаковывается непрочитанное {name}", reasons(s), [])
    long = rpc(maxSend="1KiB"); long["requestBody"]["payload"]["payload"]["body"] = "AAAA" * 400
    for name, s, code, err in rpc_run("raw", long): same(f"велико наше {name}", (s["requests"], s["expression_failures"][0]["kind"], peek()["calls"]), (0, "encode_failed", 0))
    zipped = rpc(more=["$response.body#/username == 'u7'"], compression="gzip", maxSend="8MiB"); zipped["requestBody"]["payload"]["payload"]["body"] = "AAAA" * 5000
    for name, s, code, err in rpc_run("grpc", zipped):
        b = s["operations"][0]["grpc"]["bytes"]; same(f"сжатие {name}", reasons(s), []); true(f"байты {name}", b["sent"] < 5000 and b["received"] < 5000 and b["received_unpacked"] > 150000, b)

def tail(n): return base64.b64encode(n.to_bytes(4, "big")).decode()
def stream(method, case, payload=None, x=None, more=[], **grpc):
    """Потоковый шаг; с `messages` тела у шага нет."""
    s = rpc(case, more, method=method, x=x, **grpc); s.pop("requestBody")
    if "messages" not in grpc: s["requestBody"] = {"contentType": "application/grpc", "payload": payload or {}}
    return s
def flow_of(s):
    true("вызовы учтены", "operations" in s, {k: v for k, v in s.items() if k in ("requests", "failed", "workflows", "expression_failures", "encode_failures", "unmeasured_steps", "failures", "dropped")})
    return s["operations"][0]["grpc"]["stream"]

@check
def load_grpc_server_stream():
    """Тысяча сообщений через 10 мс; статус посреди; hold, until, expect, захват; поток быстрее чтения; остановка."""
    out = "StreamingOutputCall"
    for name, s, code, err in rpc_run("grpc", stream(out, "ticks"), ("--rps", "2", "--duration", "2s")):
        g = flow_of(s); same(f"{name}: сошлось", (reasons(s), g["received"], g["sent"], g["endings"], stat(s)["codes"]), ([], 4000, 4, {"done": 4}, {"OK": 4})); true(f"{name}: пауза", 9 <= g["gap_ms"]["med"] <= 12, g["gap_ms"])
        true(f"{name}: первое раньше целого", g["first_message_ms"]["med"] < 100 and g["stream_ms"]["med"] > 9000, g)
    for name, s, code, err in rpc_run("grpc", stream(out, "internal")):
        g = flow_of(s); same(f"internal {name}", (reasons(s), g["received"], g["endings"]), ([{"grpc_internal": 10}], 5000, {"status": 10}))
    for name, s, code, err in rpc_run("grpc", stream(out, "endless", hold="1s")):
        g = flow_of(s); same(f"hold {name}", (reasons(s), g["endings"]), ([], {"held": 10})); true(f"hold {name}: время", 1000 <= g["stream_ms"]["med"] <= 1050 and 900 <= g["received"] <= 1020, g)
        time.sleep(0.3); same(f"hold {name}: отмена у сервера", peek()["cancelled"], 10)
    till = {"pointer": "/payload/body", "equals": tail(7)}
    keep = stream(out, "endless", until=till, capture=[{"when": till, "set": {"body": "/payload/body"}}], tally={"seventh": till}, x={"outputs": {"last": "$session.body"}})
    for name, s, code, err in rpc_run("grpc", keep):
        g = flow_of(s); same(f"until {name}", (reasons(s), g["endings"], g["received"], g["tally"], s.get("output_misses")), ([], {"held": 10}, 80, {"seventh": 10}, None))
    for more, reason, ends in (({"expect": [till]}, "check", {"check": 10}), ({"error": [{"pointer": "/payload/body", "equals": tail(1)}]}, "stream_error", {"error": 10}), ({"assert": [{"pointer": "/count", "equals": 3}]}, None, {"done": 10}), ({"hold": "5s"}, "closed_early", {"closed_early": 10})):
        for name, s, code, err in rpc_run("grpc", stream(out, "short", **more)):
            same(f"{list(more)} {name}", (reasons(s), flow_of(s)["endings"]), ([{reason: 10}] if reason else [], ends))
    for name, s, code, err in rpc_run("grpc", stream(out, "endless", deadline="500ms")):
        same(f"срок {name}", (reasons(s), flow_of(s)["endings"]), ([{"grpc_deadline_client": 10}], {"timeout": 10}))
    for name, s, code, err in rpc_run("cut", stream(out, "flood", hold="1s"), ("--rps", "2", "--duration", "2s")):
        g = flow_of(s); same(f"быстрый {name}", (reasons(s), g["endings"]), ([], {"held": 4})); true(f"быстрый {name}: память", s["generator"]["rss_max_mb"] < 200, s["generator"]); print("   МБ за секунду:", g["received"] * 65536 >> 20)
    p = load(f"http://127.0.0.1:{ports['grpc']}", [stream(out, "endless", hold="60s")], with_testing())
    for name, s, code, err in threads(p, wrap=("timeout", "-s", "TERM", "3")):
        g = flow_of(s); same(f"остановка {name}", (reasons(s), g["endings"]), ([], {"aborted": 10})); true(f"остановка {name}: полученное осталось", g["received"] > 1000, g)

@check
def load_grpc_limits_of_time():
    """Пределы first_message и grpc_message из LOAD/ до вердикта CLI: число замеров — потоки и сообщения."""
    when = [{"name": "often", "metric": "grpc_message", "stat": "p95", "at_most": "60ms"}, {"name": "dense", "metric": "grpc_message", "stat": "avg", "at_most": "2ms"},
        {"name": "soon", "metric": "first_message", "stat": "max", "at_most": "2s"}, {"name": "late", "metric": "first_message", "stat": "avg", "at_least": "10s"}]
    ask = stream("StreamingOutputCall", "endless", hold="1s"); rate = ("--rps", "10", "--duration", "4s"); host = f"http://127.0.0.1:{ports['grpc']}"
    p = load(host, [ask], with_testing(), {"stop": {"when": when}}, flags=rate); true("requires", "slo.any-metric" in p["requires"], p["requires"])
    for n in (1, 4):
        r = subprocess.run(["bun", f"{EDGE}/cli/enterprise-cli.ts", "run", f"{tmp}/LOAD", "--target", host, *rate, "--summary", f"{tmp}/s.json", "--verdict", f"{tmp}/v.json"],
            env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, "LOADGEN_THREADS": str(n)}, capture_output=True, text=True, stdin=subprocess.DEVNULL)
        true(f"потоков {n}: CLI", os.path.exists(f"{tmp}/v.json"), r.stdout[-1500:] + r.stderr[-1500:])
        s = json.load(open(f"{tmp}/s.json")); same(f"потоков {n}: исходы", {c["name"]: c["outcome"] for c in json.load(open(f"{tmp}/v.json"))["conditions"]}, {"often": "pass", "dense": "fail", "soon": "pass", "late": "fail", "errors (default)": "pass"})
        g = flow_of(s); count = {x["condition"]: x["limits"][0]["n"] for x in s["stages"][0]["scopes"]}; same(f"потоков {n}: замеров", count, {"often": g["received"] - 40, "dense": g["received"] - 40, "soon": 40, "late": 40}) # у первого в потоке нет прежнего
        os.remove(f"{tmp}/v.json")

@check
def load_grpc_reply_scopes():
    """Предел reply у сценария, группы и метки считает ответы потоков gRPC."""
    limit = {"metric": "reply", "stat": "p95", "at_most": "1s"}
    when = [{"name": "flow", **limit, "workflows": ["w"]}, {"name": "group", **limit, "group": "chat"}, {"name": "label", **limit, "labels": {"tier": "gold"}}]
    say = [{"send": {"payload": {"body": tail(n)}}, "reply": {"pointer": "/payload/body", "equals": tail(n)}, "timeout": "5s"} for n in range(10)]
    ask = stream("FullDuplexCall", "", messages=say); ask["x-capacitylab-load"]["labels"] = {"tier": "gold"}
    steps = [{"stepId": "g", "x-capacitylab-load": {"group": "chat", "steps": [ask]}}]
    p = load(f"http://127.0.0.1:{ports['grpc']}", steps, with_testing(), {"stop": {"when": when}, "labelValues": {"tier": ["gold", "free"]}}, flags=("--rps", "10", "--duration", "2s"))
    for name, s, code, err in threads(p):
        same(name, (reasons(s), {x["condition"]: x["limits"][0]["n"] for x in s["stages"][0]["scopes"]}), ([], {"flow": 200, "group": 200, "label": 200}))

@check
def load_grpc_bidi_stream():
    """Клиентский и двусторонний потоки: счёт сошёлся с сервером, ходы, очередь, статус раньше конца, обрыв."""
    say = lambda n, **k: {"send": {"payload": {"body": tail(n)}}, **k}
    each = [say(n, reply={"pointer": "/payload/body", "equals": tail(n)}, name="echo", timeout="5s") for n in range(63)]
    for name, s, code, err in rpc_run("grpc", stream("FullDuplexCall", "", messages=each), ("--rps", "50", "--duration", "2s")):
        g = flow_of(s); m = g["moves"]["echo"]; same(f"эхо {name}", (reasons(s), g["sent"], g["received"], g["endings"], m["sent"], m["replies"]), ([], 6300, 6300, {"done": 100}, 6300, 6300)); same(f"эхо {name}: сервер", peek()["messages"], 6300)
    for name, s, code, err in rpc_run("grpc", stream("StreamingInputCall", "", messages=[say(n) for n in range(64)], more=["$response.body#/aggregated_payload_size == 64"]), ("--rps", "80", "--duration", "2s")):
        same(f"клиентский {name}", (reasons(s), flow_of(s)["sent"], peek()["messages"]), ([], 10240, 10240))
    many = lambda n, *m: [{"repeat": {"count": n, "messages": list(m)}}]
    one = many(1000, {**say(1), "reply": {"pointer": "/payload/body", "equals": tail(1)}, "name": "echo", "timeout": "500ms"})
    for name, s, code, err in rpc_run("grpc", stream("FullDuplexCall", "", messages=one, deadline="60m"), ("--rps", "50", "--duration", "2s")):
        g = flow_of(s); m = g["moves"]["echo"]; same(f"эхо 100 × 1000 {name}", (reasons(s), g["sent"], g["received"], m["replies"], peek()["messages"]), ([], 100_000, 100_000, 100_000, 100_000))
    for name, s, code, err in rpc_run("grpc", stream("StreamingInputCall", "", messages=many(10_000, say(1)), more=["$response.body#/aggregated_payload_size == 10000"]), ("--rps", "1", "--duration", "2s")):
        same(f"клиентский 10 000 {name}", (reasons(s), flow_of(s)["sent"], peek()["messages"]), ([], 20_000, 20_000))
    big = [{"payload": {"body": base64.b64encode(bytes(65536)).decode()}}] * 16
    for name, s, code, err in rpc_run("cut", stream("FullDuplexCall", "slow", messages=[say(1)] * 16, sendQueue="2MiB"), ("--rps", "1", "--duration", "2s"), body=big):
        g = flow_of(s); same(f"окно {name}", (reasons(s), g["sent"], peek()["written"]), ([], 32, 32 * 65536)); true(f"окно {name}: ждали", g["send_queue"]["delayed"] > 0, g)
    for name, s, code, err in rpc_run("cut", stream("FullDuplexCall", "deaf", messages=[say(1)] * 16, sendQueue="256KiB"), ("--rps", "1", "--duration", "2s"), body=big):
        same(f"предел {name}", (reasons(s), flow_of(s)["endings"]), ([{"send_backlog": 2}], {"send_backlog": 2}))
    slow = [m for n in range(10) for m in (say(n), {"hold": "50ms"})]
    for name, s, code, err in rpc_run("grpc", stream("FullDuplexCall", "exhausted", messages=slow)):
        g = flow_of(s); same(f"квота {name}", (reasons(s), g["endings"]), ([{"grpc_resource_exhausted": 10}], {"status": 10})); true(f"квота {name}: отправлено", 50 <= g["sent"] <= 60, g)
    for turn in range(10): # по потоку на прогон: сумма спрятала бы один длинный
        for name, s, code, err in rpc_run("grpc", stream("FullDuplexCall", "exhausted", messages=slow), ("--rps", "1", "--duration", "1s")):
            g = flow_of(s); same(f"квота {turn} {name}", (g["endings"], g["sent"] in (5, 6), peek()["messages"]), ({"status": 1}, True, 5))
    for name, s, code, err in rpc_run("grpc", stream("FullDuplexCall", "early", messages=slow)): same(f"раньше {name}", (reasons(s), flow_of(s)["endings"]), ([{"closed_early": 10}], {"closed_early": 10}))
    for name, s, code, err in rpc_run("grpc", stream("FullDuplexCall", "silent", messages=[say(1)], deadline="500ms")): same(f"молчит {name}", (reasons(s), flow_of(s)["endings"]), ([{"grpc_deadline_client": 10}], {"timeout": 10}))
    for name, s, code, err in rpc_run("grpc", stream("FullDuplexCall", "", messages=[say(1), {"expect": {"pointer": "/payload/body", "equals": tail(1)}}, {"cancel": True}])): same(f"отмена {name}", (reasons(s), flow_of(s)["endings"]), ([], {"held": 10}))
    for name, s, code, err in rpc_run("cut", stream("FullDuplexCall", "cut", messages=each[:3]), ("--rps", "1", "--duration", "2s")):
        g = flow_of(s); m = g["moves"]["echo"]; same(f"обрыв {name}", (g["endings"], m["sent"], m["replies"], m["unanswered"]), ({"broken": 2}, 4, 2, 2)); true(f"обрыв {name}: провал", sum(sum(r.values()) for r in reasons(s)) == 2, reasons(s))

ports = {}
# Сессии между шагами: сокет и HTTP одной итерации сервер узнаёт по trace id.
feeds, closes, answered, orders = {}, [], {}, [0]
def trace_of(q): return q.headers["traceparent"].split("-")[1]
async def feed_ws(q):
    """Ответ на subscribe; `/ws/two` — вторая сессия той же итерации; `/ws/mute` своё закрытие не подтверждает."""
    w = web.WebSocketResponse(autoclose=not q.path.endswith("mute")); await w.prepare(q)
    key = (trace_of(q), q.path); feeds[key] = w
    async for m in w:
        if m.type == aiohttp.WSMsgType.TEXT and "subscribe" in m.data: await w.send_json({"type": "subscribed", "path": q.path})
        if m.type == aiohttp.WSMsgType.TEXT and "say" in m.data: await w.send_json({"type": "said"})
    closes.append((w.close_code, time.monotonic() - answered.pop(key[0], 0))); feeds.pop(key, None); return w
async def feed_post(q):
    """`/orders` шлёт событие за 5 мс до ответа, `/flood` — 1200 событий, `/cut` рвёт сокет, `/drop` закрывает его."""
    w = feeds.get((trace_of(q), "/ws")); two = feeds.get((trace_of(q), "/ws/two")); orders[0] += 1; n = orders[0]
    if q.path == "/orders":
        await w.send_json({"type": "order", "order_id": n})
        if two: await two.send_json({"type": "order", "order_id": -n})
        await asyncio.sleep(0.005)
    if q.path == "/flood":
        for k in range(1200): await w.send_json({"type": "tick", "n": k})
        await asyncio.sleep(0.1)
    if q.path == "/later": loop.call_later(0.15, lambda: asyncio.ensure_future(w.send_json({"type": "order", "order_id": n})))
    if q.path == "/last":
        # Событие и закрытие одним куском: шаг должен дождаться своего прежде, чем сессии придёт конец.
        said = json.dumps({"type": "order", "order_id": n}).encode()
        loop.call_later(0.1, lambda: w._req.transport.write(bytes([0x81, len(said)]) + said + bytes([0x88, 2, 0x03, 0xE8])))
    if q.path == "/cut": w._req.transport.abort(); await asyncio.sleep(0.02)
    if q.path == "/drop": await w.close(code=1011); await asyncio.sleep(0.02)
    answered[trace_of(q)] = time.monotonic()
    return web.json_response({"id": n, "back": -n})
async def feed_serve():
    app = web.Application(); app.router.add_get("/ws{rest:.*}", feed_ws); app.router.add_post("/{rest:.*}", feed_post)
    runner = web.AppRunner(app, access_log=None); await runner.setup(); await web.TCPSite(runner, "127.0.0.1", 0, backlog=4096).start(); return runner.addresses[0][1]
LX, WX = "x-capacitylab-load", "x-capacitylab-websocket"
def on(id, op, messages=None, name="feed", path="/ws", more={}, ws={}, **session):
    """Шаг сессии `name`."""
    sends = [m["send"] for m in messages or [] if "send" in m]
    if sends: more = {"requestBody": {"contentType": "application/json", "payload": sends}, **more}
    return authored(path, id=id, status=101, **{LX: {"session": {op: name, **session}}, **({WX: {**({"messages": messages} if messages else {}), **ws}} if op != "close" else {}), **more})
def post(path, id="order", **more): return authored(path, "post", id=id, **more)
HELLO = [{"send": {"type": "subscribe"}, "reply": {"pointer": "/type", "equals": "subscribed"}}]
def awaits(value, pointer="/order_id", timeout="1s"): return [{"expect": {"pointer": pointer, "equals": value}, "timeout": timeout}]
ORDER = post("/orders", outputs={"id": "$response.body#/id", "back": "$response.body#/back"})
def named_run(steps, flags=("--rps", "50", "--duration", "2s"), **k):
    p = load(f"http://127.0.0.1:{ports['feed']}", steps, flags=flags); return p, threads(p, **k)
BACK = {"messages": 100, "age": "30s"}

@check
def load_background_session():
    """Событие за 5 мс до ответа на POST: с просмотром назад удачны все, без него — нет; закрытие встречное."""
    steps = [on("feed", "open", HELLO, lookback=BACK), ORDER, on("confirmed", "use", awaits("$steps.order.outputs.id")), on("bye", "close")]
    p, runs = named_run(steps, ("--rps", "500", "--duration", "20s"))
    same("requires", sorted(p["requires"]), ["websocket.background-session", "websocket.lookback"])
    for name, s, code, err in runs:
        w = s["websocket"]; same(f"{name}: сошлось", (s.get("failures"), w["sessions"], w["endings"], {**w["named"], "lookback_hits": 0}, w["closed"]), (None, 10_000, {"done": 10_000}, {"opened": 10_000, "dropped_idle": 0, "forgotten": 0, "lookback_hits": 0, "lookback_evicted": 0}, {"s1000": 10_000}))
        true(f"{name}: найдено в буфере", w["named"]["lookback_hits"] > 9_900, w["named"])
        same(f"{name}: шаги", {o["operation"]: o["requests"] for o in s["operations"]}, dict.fromkeys(("feed", "order", "confirmed", "bye"), 10_000)); same(f"{name}: сокетов на сервере", len(feeds), 0)
    steps[0] = on("feed", "open", HELLO)
    for name, s, code, err in named_run(steps)[1]:
        true(f"{name}: без просмотра назад", s["failures"][0]["reasons"].get("timeout", 0) > 0 and "lookback" not in str(s.get("requires")), s.get("failures")); same(f"{name}: провал шага сессию не рвёт", s["websocket"]["named"]["dropped_idle"], 0)

@check
def load_session_lookback():
    """1200 событий при буфере 1000; две сессии с одинаковыми сообщениями; переменные сессии общие."""
    for name, s, code, err in named_run([on("feed", "open", HELLO, lookback={"messages": 1000, "age": "30s"}), post("/flood"), on("last", "use", awaits(1199, "/n")), on("lost", "use", awaits(200, "/n")), on("bye", "close")], ("--rps", "5", "--duration", "2s"))[1]:
        same(f"{name}: вытеснено", (s.get("failures"), s["websocket"]["named"]["lookback_evicted"], s["websocket"]["named"]["lookback_hits"]), (None, 2000, 20)); true(f"{name}: память", s["generator"]["rss_max_mb"] < 200, s["generator"])
    two = [on("feed", "open", HELLO, lookback=BACK, ws={"capture": [{"when": {"pointer": "/order_id", "present": True}, "set": {"seen": "/order_id"}}]}), on("other", "open", HELLO, "other", "/ws/two", lookback=BACK), ORDER,
        on("a", "use", awaits("$steps.order.outputs.id")), on("b", "use", awaits("$steps.order.outputs.back"), "other", "/ws/two"),
        on("say", "use", [{"send": {"type": "say"}, "reply": {"pointer": "/type", "equals": "said"}, "timeout": "1s", "name": "say"}]), on("bye", "close"), on("bye2", "close", name="other", path="/ws/two")]
    for name, s, code, err in named_run(two)[1]:
        w = s["websocket"]; same(f"{name}: две сессии", (s.get("failures"), w["sessions"], w["endings"], w["named"]["lookback_hits"], w["moves"]["say"]["replies"], w["moves"]["say"]["step"]), (None, 200, {"done": 200}, 200, 100, "say"))

@check
def load_session_breaks():
    """Обрыв между шагами; забытая сессия; закрытая и неоткрытая; немой собеседник; остановка прогона."""
    for path, closed in (("/cut", "r1006"), ("/drop", "r1011")):
        for name, s, code, err in named_run([on("feed", "open", HELLO), post(path)])[1]:
            same(f"{path} {name}: никто не ждал", (s.get("failures"), s["websocket"]["named"]["dropped_idle"], s["websocket"]["endings"], s["websocket"]["closed"]), (None, 100, {"closed_early": 100}, {closed: 100}))
        for name, s, code, err in named_run([on("feed", "open", HELLO), post(path), on("late", "use", awaits(1, timeout="10s"))])[1]:
            same(f"{path} {name}: ждали", reasons(s), [{"session_closed": 100}]); true(f"{path} {name}: сразу", next(o for o in s["operations"] if o["operation"] == "late")["latency_ms"]["p99"] < 50 and s["duration_s"] < 4, s["operations"])
    for name, s, code, err in named_run([on("feed", "open", HELLO), post("/last", outputs={"id": "$response.body#/id"}), on("got", "use", awaits("$steps.order.outputs.id"))])[1]:
        same(f"событие и закрытие вместе {name}", (s.get("failures"), s["websocket"]["endings"], s["websocket"]["named"]["dropped_idle"]), (None, {"closed_early": 100}, 100))
    closes.clear()
    for name, s, code, err in named_run([on("feed", "open", HELLO), ORDER])[1]:
        same(f"забыта {name}", (s.get("failures"), s["websocket"]["named"]["forgotten"], s["websocket"]["endings"]), (None, 100, {"done": 100})); time.sleep(0.2)
        true(f"забыта {name}: закрыта за 100 мс", max(late for _, late in closes) < 0.1, closes[:5])
        same(f"забыта {name}: коды у сервера", ({c for c, _ in closes}, len(closes), len(feeds)), ({1000}, 100, 0)); closes.clear()
    retry = {"onFailure": [{"name": "wait", "type": "retry", "retryAfter": 0, "retryLimit": 5}]}
    for name, s, code, err in named_run([on("feed", "open", HELLO), post("/later", outputs={"id": "$response.body#/id"}), on("got", "use", awaits("$steps.order.outputs.id", timeout="100ms"), more=retry), on("bye", "close")])[1]:
        same(f"повтор {name}", (s["workflows"][0]["outcomes"]["completed"], s["websocket"]["named"]["opened"], s["websocket"]["endings"]), (100, 100, {"done": 100}))
    for name, s, code, err in named_run([on("feed", "open", HELLO), on("bye", "close"), on("again", "open", HELLO), on("bye2", "close")])[1]:
        same(f"снова {name}", (s.get("failures"), s["websocket"]["named"]["opened"]), (None, 200))
    p = load(f"http://127.0.0.1:{ports['feed']}", [on("feed", "open", HELLO), on("bye", "close"), on("late", "open", HELLO)]); late = p["workflows"][0]["program"]["steps"][2]
    late["session"] = {"name": "feed", "op": "use"}
    for name, s, code, err in threads(p): same(f"закрыта {name}", reasons(s), [{"session_not_open": 10}])
    p["workflows"][0]["program"]["steps"][1:] = [{**late, "session": {"name": "feed", "op": "open"}}]
    p["operations"] = [o for o in p["operations"] if o["id"] != "bye"]
    for name, s, code, err in threads(p): same(f"уже открыта {name}", (reasons(s), s["websocket"]["named"]["opened"]), ([{"session_already_open": 10}], 10))
    p = load(f"http://127.0.0.1:{ports['feed']}", [on("feed", "open", HELLO), on("wait", "use", [{"hold": "60s"}])])
    for name, s, code, err in threads(p, wrap=("timeout", "-s", "TERM", "3")): same(f"остановка {name}", (reasons(s), s["websocket"]["endings"], s["websocket"]["named"]["opened"]), ([], {"aborted": 10}, 10))

def main():
    if sys.argv[1] == "prepare": return build()
    server, got = go_server(); ports.update(got)
    ws = call(ws_serve()); ports["ws"] = ws.sockets[0].getsockname()[1]; ports["feed"] = call(feed_serve())
    bad = 0
    try:
        for name, f in checks.items():
            if only and name not in only or name.startswith("load_") and not EDGE: continue
            try: f(); print("same", name, flush=True)
            except Exception as e: bad += 1; print("DIFF", name, f"{type(e).__name__} (строка {e.__traceback__.tb_next.tb_lineno if e.__traceback__.tb_next else 0}): {e}"[:3000], flush=True)
    finally: server.kill()
    if not EDGE: print("случаев с LOAD/ пропущено, нужен EDGE_DIR:", sum(name.startswith("load_") for name in checks))
    sys.exit(1 if bad else 0)
if __name__ == "__main__": main()

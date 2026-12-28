"""Стенд сверок этапа 3: цель, план и запуск движка. Цель на asyncio отвечает так, как велит строка запроса."""
import asyncio, collections, json, os, subprocess, sys, tempfile, threading, time, urllib.parse
B = os.path.abspath(sys.argv[1]); tmp = tempfile.mkdtemp()
hits = []  # (время, метод, путь, параметры, заголовки, байт прочитано)
seen = collections.Counter()
conns = [0]

async def serve(r, w):
    """ms — задержка ответа (from — лишь после стольких запросов, every — каждому такому по счёту; счёт — на ключ k), codes — коды по кругу для ключа k, size — байт тела, h.<имя> — заголовок ответа, chunk — кусками, close — закрыть после ответа, to — Location."""
    conns[0] += 1
    try:
        while True:
            raw = await r.readuntil(b"\r\n\r\n"); lines = raw.decode().split("\r\n")
            head = {k.lower(): v.strip() for k, _, v in (x.partition(":") for x in lines[1:] if x)}
            body = await r.readexactly(int(head.get("content-length", 0)))
            method, target, _ = lines[0].split(" "); url = urllib.parse.urlsplit(target); q = dict(urllib.parse.parse_qsl(url.query))
            hits.append((time.monotonic(), method, url.path, q, head, len(raw) + len(body)))
            turn = seen[q.get("k")]; seen[q.get("k")] += 1
            if q.get("ms") and turn >= int(q.get("from", 0)) and (turn + 1) % int(q.get("every", 1)) == 0: await asyncio.sleep(float(q["ms"]) / 1000)
            codes = q.get("codes", "200").split(",")
            code = int(codes[turn % len(codes)])
            answer = b"x" * int(q["size"]) if "size" in q else json.dumps({"ok": True, "id": 7, "echo": q.get("echo", "")}).encode()
            out = {"content-type": "application/json", **{k[2:]: v for k, v in q.items() if k.startswith("h.")}}
            if q.get("to"): out["location"] = q["to"]
            if q.get("close"): out["connection"] = "close"
            if q.get("chunk"):
                out["transfer-encoding"] = "chunked"; n = int(q["chunk"])
                answer = b"".join(b"%x\r\n%s\r\n" % (len(answer[i:i + n]), answer[i:i + n]) for i in range(0, len(answer), n)) + b"0\r\n\r\n"
            else: out["content-length"] = str(len(answer))
            w.write((f"HTTP/1.1 {code} X\r\n" + "".join(f"{k}: {v}\r\n" for k, v in out.items()) + "\r\n").encode() + answer)
            if q.get("close"): await w.drain(); return
    except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
    finally: w.close()
loop = asyncio.new_event_loop(); threading.Thread(target=loop.run_forever, daemon=True).start()
def listen(handler, **x):
    s = asyncio.run_coroutine_threadsafe(asyncio.start_server(handler, "127.0.0.1", 0, backlog=4096, **x), loop).result()
    return s.sockets[0].getsockname()[1]
port = listen(serve)

def step(id="a", operation=None, **x): return {"stepId": id, "operationId": operation or id, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def q(**kw): return [{"in": "query", "name": k.replace("__", "."), "value": v} for k, v in kw.items()]
def ph(id, after, dur, rate, **x): return {"id": id, "startsAfterSeconds": after, "durationSeconds": dur, "startRateMilli": int(rate * 1000), "rateMilli": int(rate * 1000), **x}
def flow(phases, steps, id="w", inputs=None, **x):
    program = {"id": id, "name": id, "steps": steps, **({"inputs": inputs} if inputs else {})}
    return {"id": id, "deploymentId": "target", "operationId": steps[0]["operationId"], "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 5, "phases": phases, "program": program, **x}
def op(id, **x): return {"id": id, "method": "GET", "path": "/" + id, "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": [], **x}
def plan(flows, ops=None, **x):
    """Операции — по именам шагов; `ops` заменяет поля."""
    names = dict.fromkeys(s["operationId"] for f in flows for s in f["program"]["steps"])
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": f"http://127.0.0.1:{port}"}, "operations": [op(n, **(ops or {}).get(n, {})) for n in names], "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": flows, **x}
async def one(i, p, threads, stop, env, args):
    a, s = f"{tmp}/{i}.json", f"{tmp}/{i}.out.json"
    json.dump(p, open(a, "w"))
    proc = await asyncio.create_subprocess_exec(B, "run", "--plan", a, "--summary", s, "--run-id", "same", *args, stdout=-1, stderr=-1, env={**os.environ, "LOADGEN_THREADS": str(threads), **env})
    if stop: asyncio.get_running_loop().call_later(stop, proc.terminate)
    out, err = await proc.communicate()
    got = json.load(open(s)) if os.path.exists(s) else {}
    if os.path.exists(s): os.remove(s)
    return got, proc.returncode, out.decode(), err.decode()
def run(*plans, threads=1, stop=0, env={}, args=()):
    """Прогоны разом; ответ — [(сводка, код, stdout, stderr)]. `hits` — запросы только этих прогонов."""
    hits.clear(); seen.clear(); conns[0] = 0
    async def all(): return await asyncio.gather(*(one(i, p, threads, stop, env, args) for i, p in enumerate(plans)))
    return asyncio.run(all())
def summary(p, **x):
    s, code, out, err = run(p, **x)[0]
    if not s: raise AssertionError(f"сводки нет: код {code} {out[-500:]} {err[-800:]}")
    return s
def refused(p, why):
    r = run(p)[0]
    if r[1] == 0 or why not in r[2] + r[3]: raise AssertionError(f"нет отказа {why!r}: код {r[1]} {r[2][-300:]} {r[3][-500:]}")
def threads(make):
    """Один и четыре потока: (имя, сводка)."""
    for n in (1, 4): yield f"потоков {n}", summary(make(), threads=n)
PARTS = [("0:47/100", "0,47/100,1"), ("47/100:1", "0,47/100,1")]
def same(name, got, want):
    if got != want: raise AssertionError(f"{name}: {got!r}, а нужно {want!r}")
def near(name, got, want, slack):
    if not abs(got - want) <= slack: raise AssertionError(f"{name}: {got!r}, а нужно {want!r} ± {slack}")
moments = []  # записи /v1/logs: (время прихода, запись LogRecord)
heads = []  # заголовки запросов приёмнику, строчными
peers = []  # сертификаты, предъявленные приёмнику
asked = []  # запросы приёмнику OTLP: (время, сигнал, байт тела)
def otlp(mute=lambda: False, code=lambda signal: 200, ctx=None):
    """Приёмник OTLP: разбирает чужая библиотека (pip install opentelemetry-proto); пока `mute()`, принимает и молчит; `code` — код ответа сигналу; `ctx` — свой сертификат приёмника. Ответ — (план telemetry, флаги, метрики, spans)."""
    import ssl
    from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
    from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
    d = tempfile.mkdtemp(); metrics, spans = [], []; asked.clear(); peers.clear(); moments.clear(); heads.clear()
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost", "-keyout", f"{d}/key.pem", "-out", f"{d}/cert.pem"], check=True, capture_output=True)
    async def take(r, w):
        try:
            peers.append(w.get_extra_info("peercert"))
            while True:
                head = (await r.readuntil(b"\r\n\r\n")).decode().lower(); body = await r.readexactly(int(head.split("content-length:")[1].split("\r")[0]))
                if mute(): await asyncio.sleep(3600)
                if "content-encoding: gzip" in head: import gzip; body = gzip.decompress(body)
                signal = head.split("\r")[0].split("/v1/")[1].split(" ")[0]; asked.append((time.monotonic(), signal, len(body))); heads.append(head)
                if code(signal) != 200:
                    w.write(b"HTTP/1.1 %d X\r\ncontent-length: 0\r\n\r\n" % code(signal)); continue
                if not body: pass
                elif signal == "metrics": metrics.append(ExportMetricsServiceRequest.FromString(body))
                elif signal == "logs": moments.extend((time.time(), x) for a in ExportLogsServiceRequest.FromString(body).resource_logs for y in a.scope_logs for x in y.log_records)
                else: spans.extend(s for x in ExportTraceServiceRequest.FromString(body).resource_spans for y in x.scope_spans for s in y.spans)
                w.write(b"HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: 0\r\n\r\n")
        except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
        finally: w.close()
    if ctx is None: ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(f"{d}/cert.pem", f"{d}/key.pem")
    at = listen(take, ssl=ctx)
    return {"otlp": {"endpoint": f"https://localhost:{at}/otlp", "headers": []}, "traces": {"exportRatio": 1, "propagateSampled": 1}}, ("--ca-cert", f"{d}/cert.pem"), metrics, spans
def attrs(x): return {a.key: getattr(a.value, a.value.WhichOneof("value")) for a in x.attributes}
def points(metrics, name):
    """Все точки метрики по всем посылкам: (вид, единица, атрибуты, точка)."""
    return [(m.WhichOneof("data"), m.unit, attrs(p), p) for r in metrics for x in r.resource_metrics for y in x.scope_metrics for m in y.metrics if m.name == name for p in getattr(m, m.WhichOneof("data")).data_points]
checks = {}
def check(f): checks[f.__name__] = f; return f
def main():
    bad = 0; only = sys.argv[2:]
    for name, f in checks.items():
        if only and name not in only: continue
        try: f(); print("same", name, flush=True)
        except AssertionError as e: bad += 1; print("DIFF", name, e, flush=True)
    sys.exit(bad > 0)

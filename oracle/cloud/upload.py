"""Приёмка 7.16: загрузка частями. Настоящее хранилище — moto за прокси, что рвёт каждую пятую часть; отказы — заглушка. upload.py LOADGEN"""
import atexit, hashlib, http.client, http.server, json, os, re, signal, socket, ssl, subprocess, sys, tempfile, threading, time
here = os.path.dirname(os.path.abspath(__file__)); sys.path[:0] = [here, os.path.dirname(here)]
from loadfolder import B, EDGE, done, folder, run, same
from stub import *
import boto3, botocore.config
MIB = 1 << 20
work = tempfile.mkdtemp(); cert = certificate(work); SECRETS = {"AWS_ID": ID, "AWS_KEY": KEY}; TRUST = ["--ca-cert", cert[0]]
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
moto = subprocess.Popen(["moto_server", "-H", "127.0.0.1", "-p", str(port)], stdout=subprocess.DEVNULL, stderr=open(work + "/moto.log", "w")); atexit.register(moto.kill)
s3 = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{port}", region_name="eu-west-1", aws_access_key_id=ID, aws_secret_access_key=KEY, config=botocore.config.Config(s3={"addressing_style": "path"}))
for _ in range(60):
    try: s3.list_buckets(); break
    except Exception: time.sleep(0.5)
class Front:
    """TLS перед moto. torn — сколько частей оборвано; slow — задержка части в секундах."""
    def __init__(self, tear=0, slow=0):
        self.parts, self.torn, self.lock, self.live, self.most, self.calls = 0, 0, threading.Lock(), 0, 0, []
        front = self
        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, *_): pass
            def go(self):
                n = int(self.headers.get("Content-Length") or 0); part = "partNumber=" in self.path
                with front.lock:
                    front.calls.append((self.command, self.path)); front.parts += part; tear_it = part and tear and front.parts % tear == 0
                    front.live += part; front.most = max(front.most, front.live)
                try:
                    if tear_it:
                        front.torn += 1; self.rfile.read(n // 2); self.close_connection = True; self.connection.close(); return
                    body = self.rfile.read(n)
                    if part and slow: time.sleep(slow)
                    c = http.client.HTTPConnection("127.0.0.1", port); c.request(self.command, self.path, body, {k: v for k, v in self.headers.items()}); r = c.getresponse(); out = r.read(); c.close()
                    self.send_response(r.status)
                    for k, v in r.getheaders():
                        if k.lower() not in ("content-length", "connection", "date", "server", "transfer-encoding"): self.send_header(k, v)
                    if r.status != 204: self.send_header("Content-Length", str(len(out)))
                    self.end_headers(); self.wfile.write(out)
                except OSError: self.close_connection = True
                finally:
                    with front.lock: front.live -= part
            do_GET = do_POST = do_PUT = do_DELETE = go
        class S(http.server.ThreadingHTTPServer):
            request_queue_size = 256; daemon_threads = True
            def handle_error(self, *_): pass
        self.http = S(("127.0.0.1", 0), H); tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); tls.load_cert_chain(*cert)
        self.http.socket = tls.wrap_socket(self.http.socket, server_side=True, do_handshake_on_connect=False)
        self.url = f"https://127.0.0.1:{self.http.server_port}"; threading.Thread(target=self.http.serve_forever, daemon=True).start()
AUTH = {"type": "aws-sigv4", "service": "s3", "region": "eu-west-1", "accessKeyId": {"secret": "AWS_ID"}, "secretAccessKey": {"secret": "AWS_KEY"}}
def make(upload, more=(), **block):
    steps = [{"stepId": "up", "x-capacitylab-load": {"auth": AUTH, "s3": {"bucket": "big", "upload": {"key": "load/{$inputs.id}/a b", **upload}}}}, *more]
    return folder(steps, inputs={"id": {"kind": "uuid"}}, block={"secrets": list(SECRETS), **block}, secrets=SECRETS)
def ops(s): return {o["operation"]: o["requests"] for o in s["operations"]}
def left(): return [u["Key"] for u in s3.list_multipart_uploads(Bucket="big").get("Uploads", [])]
def aborted(s): return [(a["operation"], a["requests"], a["failed"]) for a in s.get("auxiliary", []) if a["purpose"] == "abort"]
def block():
    """Тот же блок, что порождает движок (cloud.blood)."""
    out, x, m = bytearray(), 0x9E3779B97F4A7C15, (1 << 64) - 1
    while len(out) < MIB: x ^= x << 13 & m; x ^= x >> 7; x ^= x << 17 & m; out += x.to_bytes(8, "little")
    return bytes(out)
BLOCK = block()
def made(sizes):
    h = hashlib.sha256()
    for size in sizes:
        for _ in range(size // MIB): h.update(BLOCK)
        h.update(BLOCK[:size % MIB])
    return h.hexdigest()
s3.create_bucket(Bucket="big", CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
def answers(service, h, body, size, md5):
    """Заглушка: конец — ошибка при 200, отмена — как скажет ключ."""
    if h.command == "POST" and h.path.split("?")[1].startswith("uploads"): return 200, {}, b'<?xml version="1.0"?>\n<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><UploadId>id/1+x=</UploadId></InitiateMultipartUploadResult>'
    if h.command == "PUT": return 200, {"ETag": f'"{md5}"'}, b""
    if h.command == "POST" and body.count(b"<Part>") >= 600: return 200, {}, b'<CompleteMultipartUploadResult><ETag>&quot;x-600&quot;</ETag></CompleteMultipartUploadResult>'
    if h.command == "POST": return 200, {}, b'<?xml version="1.0"?>\n  \n<Error><Code>InternalError</Code><Message>user 7</Message></Error>'
    return (503, {}, b"") if stub.stuck else (204, {}, b"")
for threads in (1, 4):
    front = Front(tear=5)
    s, out = run(make({"bytes": "203MiB"}, [{"stepId": "tag", "x-capacitylab-load": {"labels": {"etag": "$steps.up.outputs.etag", "parts": "$steps.up.outputs.parts"}} , "operationPath": "{$sourceDescriptions.shop.url}#/paths/~1big/get", "successCriteria": [{"condition": "$statusCode == 200"}]}]), front.url, threads, "--iterations", "2", *TRUST, env=SECRETS, timeout=400)
    objects = s3.list_objects_v2(Bucket="big").get("Contents", [])
    want = made([8 * MIB] * 25 + [3 * MIB])
    sums = {hashlib.sha256(s3.get_object(Bucket="big", Key=o["Key"])["Body"].read()).hexdigest() for o in objects}
    same(f"{threads}: 2 объекта по 203 МиБ целы, частей оборвано {front.torn}", ([o["Size"] for o in objects], sums, front.torn > 5), ([203 * MIB] * 2, {want}, True))
    if len(objects) != 2: print(json.dumps({k: s.get(k) for k in ("workflows", "failures", "expression_failures", "generator_errors")})[:2500], out[-1500:]); done()
    same(f"{threads}: операции", (ops(s), left(), aborted(s)), ({"up_create": 2, "up_part": 52 + front.torn, "up_complete": 2, "tag": 2}, [], []))
    same(f"{threads}: частей сразу не больше 4 на загрузку", 2 <= front.most <= 8, True)
    same(f"{threads}: группа up", [(g["path"], g["runs"], g.get("failed", 0)) for g in s.get("groups", [])], [("up", 2, 0)])
    same(f"{threads}: etag и parts — выходы шага", all(w in json.dumps(s.get("labels", s)) for w in ("-26", "26")), True)
    for o in objects: s3.delete_object(Bucket="big", Key=o["Key"])
    # Ctrl-C посреди загрузки
    front = Front(slow=0.4); d = make({"bytes": "200MiB"}); summary = tempfile.mkdtemp() + "/s.json"
    p = subprocess.Popen(["bun", f"{EDGE}/cli/enterprise-cli.ts", "run", d, "--target", front.url, "--iterations", "3", *TRUST, "--summary", summary, "--stop-grace", "0s"], env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, "LOADGEN_THREADS": str(threads), **SECRETS}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
    for _ in range(300):
        if front.parts >= 6 or p.poll() is not None: break
        time.sleep(0.1)
    before = left(); os.killpg(p.pid, signal.SIGINT) if p.poll() is None else None
    out = p.communicate(timeout=90)[0]; time.sleep(1)
    same(f"{threads}: отмена посреди: брошенных загрузок нет (было {len(before)})", (len(before) > 0, left()), (True, []))
    s = json.load(open(summary)) if os.path.exists(summary) else {}
    same(f"{threads}: отмены в сводке", aborted(s), [("up_create", len(before), 0)])
    if left() or not s: print(out[-2500:])
    # Ошибка в теле конца при 200; отмена с третьей попытки не вышла
    for stuck in (False, True):
        stub = Stub(cert, answers); stub.stuck = stuck
        s, out = run(make({"bytes": "12MiB", "partSize": "6MiB"}), stub.url, threads, "--iterations", "1", *TRUST, env=SECRETS)
        gone = [x[2] for x in stub.seen if x[1] == "DELETE"]
        same(f"{threads}: Complete с ошибкой при 200{', отмена не выходит' if stuck else ''}", ([f["reasons"] for f in s.get("failures", []) if f["operation"] == "up_complete"], len(gone), {g.split("?")[1] for g in gone}, aborted(s), stub.wrong), ([{"s3_error:InternalError": 1}], 3 if stuck else 1, {"uploadId=id%2F1%2Bx%3D"}, [("up_create", 3 if stuck else 1, 3 if stuck else 0)], []))
        same(f"{threads}: об оставшейся загрузке сказано {stuck}", ("is not aborted" in out and "id/1+x=" in out, "user 7" in out + json.dumps(s)), (stuck, False))
        # То же в подготовке: прогон кончается сразу за ней, а отмена всё равно уходит
        stub = Stub(cert, answers); stub.stuck = stuck
        d = make({"bytes": "12MiB", "partSize": "6MiB"}); f = d + "/shop.arazzo.yaml"; doc = json.load(open(f)); load = doc["x-capacitylab-load"]
        doc["workflows"].append({"workflowId": "home", "steps": [{"stepId": "home", "operationPath": "{$sourceDescriptions.shop.url}#/paths/~1big/get", "successCriteria": [{"condition": "$statusCode == 200"}]}]})
        load.update(setup="buy", mix={"home": 1}, units={"home": {"one": "visit", "many": "visits"}}); json.dump(doc, open(f, "w"))
        s, out = run(d, stub.url, threads, "--iterations", "1", *TRUST, env=SECRETS)
        same(f"{threads}: подготовка упала{', отмена не выходит' if stuck else ''}", (len([x for x in stub.seen if x[1] == "DELETE"]), "is not aborted" in out, stub.wrong), (3 if stuck else 1, stuck, []))
stub = Stub(cert, answers); stub.stuck = False
s, out = run(make({"bytes": "3000MiB", "partSize": "5MiB", "parallel": 8}), stub.url, 4, "--iterations", "1", *TRUST, env=SECRETS, timeout=400)
same("600 частей", (ops(s), s["failed_rate"], aborted(s)), ({"up_create": 1, "up_part": 600, "up_complete": 1}, 0, []))
if s["failed_rate"] or len(ops(s)) < 3: print(json.dumps({k: s.get(k) for k in ("workflows", "failures", "expression_failures", "generator_errors")})[:2500])
done()

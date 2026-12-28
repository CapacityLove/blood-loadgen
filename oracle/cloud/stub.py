"""HTTPS-цель стенда облака: подпись каждого запроса сверяет botocore, ответы — с отказами, которых moto не даёт."""
import base64, hashlib, http.server, json, ssl, subprocess, threading, urllib.parse
from botocore.auth import SigV4Auth, S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
ID, KEY = "AKIDEXAMPLE", "stand/secret+value"
def certificate(d):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", d + "/key.pem", "-out", d + "/cert.pem"], check=True, capture_output=True)
    return d + "/cert.pem", d + "/key.pem"
class Stub:
    """seen — (сервис, метод, путь, заголовки, тело или (размер, md5)); wrong — запросы с чужой подписью."""
    def __init__(self, cert=None, answer=None):
        self.seen, self.wrong, self.lock, self.live, self.most = [], [], threading.Lock(), 0, 0
        stub = self
        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, *_): pass
            def go(self):
                with stub.lock: stub.live += 1; stub.most = max(stub.most, stub.live)
                n = int(self.headers.get("Content-Length") or 0); small, md5, left = n <= 1 << 20, hashlib.md5(), n; body = b""
                while left:
                    part = self.rfile.read(min(left, 1 << 18)); left -= len(part); md5.update(part)
                    if small: body += part
                scope = (self.headers.get("Authorization") or "").split("Credential=")[-1].split(",")[0].split("/")
                service = scope[3] if len(scope) > 3 else ""
                if service: stub.judge(self, service, scope[2], body, small)
                with stub.lock: stub.seen.append((service, self.command, self.path, dict(self.headers), body if small else (n, md5.hexdigest())))
                status, headers, out = (answer or canned)(service, self, body, n, md5.hexdigest())
                self.send_response(status)
                for k, v in headers.items(): self.send_header(k, v)
                if status != 204: self.send_header("Content-Length", str(len(out)))
                self.end_headers(); self.wfile.write(out)
                with stub.lock: stub.live -= 1
            do_GET = do_POST = do_PUT = do_DELETE = go
        class S(http.server.ThreadingHTTPServer): request_queue_size = 256; daemon_threads = True
        self.http = S(("127.0.0.1", 0), H)
        if cert:
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); tls.load_cert_chain(*cert); self.http.socket = tls.wrap_socket(self.http.socket, server_side=True, do_handshake_on_connect=False)
        self.url = f"http{'s' if cert else ''}://127.0.0.1:{self.http.server_port}"; threading.Thread(target=self.http.serve_forever, daemon=True).start()
    def judge(self, h, service, region, body, small):
        """Каноничный запрос заново собирает botocore из того, что пришло по проводу."""
        signed = h.headers["Authorization"].split("SignedHeaders=")[1].split(",")[0].split(";")
        r = AWSRequest(h.command, self.url + h.path, headers={k: h.headers[k] for k in signed if k not in ("x-amz-date",)}, data=body)
        r.context["timestamp"] = h.headers["X-Amz-Date"]; r.context["payload_signing_enabled"] = h.headers.get("X-Amz-Content-Sha256") != "UNSIGNED-PAYLOAD"
        auth = (S3SigV4Auth if service == "s3" else SigV4Auth)(Credentials(ID, KEY), service, region)
        r.headers["X-Amz-Date"] = h.headers["X-Amz-Date"]
        sums = h.headers.get("X-Amz-Content-Sha256")
        if service == "s3" and sums not in (None, "UNSIGNED-PAYLOAD") and small and sums != hashlib.sha256(body).hexdigest(): self.wrong.append((h.path, "sha256"))
        auth.payload = (lambda _: sums) if sums else auth.payload
        path = urllib.parse.urlsplit(h.path)
        canonical = "\n".join([h.command, path.path if service == "s3" else urllib.parse.quote(path.path, safe="/~"), "&".join(sorted(path.query.split("&"))) if path.query else "", auth.canonical_headers({k: h.headers[k] for k in signed}) if False else "\n".join(f"{k}:{' '.join(h.headers[k].split())}" for k in signed) + "\n", ";".join(signed), sums or hashlib.sha256(body).hexdigest()])
        want = auth.signature(auth.string_to_sign(r, canonical), r)
        if want != h.headers["Authorization"].split("Signature=")[1]: self.wrong.append((h.path, canonical))
def canned(service, h, body, size, md5):
    q = urllib.parse.parse_qs(body.decode()) if service == "sns" else {}
    if service == "lambda": return (200, {"X-Amz-Function-Error": "Unhandled"}, b'{"errorMessage":"user 7"}') if "/broken/" in h.path else (200, {}, b'{"ok":true}')
    if service == "kinesis":
        n = len(json.loads(body)["Records"]); bad = min(3, n) if n >= 10 else 0
        return 200, {"Content-Type": "application/x-amz-json-1.1"}, json.dumps({"FailedRecordCount": bad, "Records": [{"ErrorCode": "ProvisionedThroughputExceededException"}] * bad + [{"SequenceNumber": "1"}] * (n - bad)}).encode()
    if service == "sns":
        return 200, {"Content-Type": "text/xml"}, ('<PublishBatchResponse xmlns="http://sns.amazonaws.com/doc/2010-03-31/"><PublishBatchResult><Successful/><Failed><member><Id>0</Id><Code>InternalError</Code></member></Failed></PublishBatchResult></PublishBatchResponse>').encode()
    if service == "events": return 200, {}, b'{"FailedEntryCount":2,"Entries":[]}'
    if service == "sqs": return 200, {}, b'{"Successful":[],"Failed":[{"Id":"0","Code":"x","SenderFault":true}]}'
    if service == "s3" and h.headers.get("x-amz-copy-source"): return 200, {}, b'<?xml version="1.0"?>\n<Error><Code>InternalError</Code><Message>user 7</Message></Error>'
    if service == "s3" and h.command == "PUT": return 200, {"ETag": f'"{md5}"'}, b""
    return 200, {"Content-Type": "application/json"}, b'{"messageIds":["1"]}'

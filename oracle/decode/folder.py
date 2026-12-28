"""Приёмка 4.23: папка LOAD/ → движок → сервер с завёрнутыми ответами; образцы заворачивает и разворачивает Go. folder.py LOADGEN"""
import base64, gzip, http.server, json, os, resource, subprocess, sys, tempfile, threading
here = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(here))
from loadfolder import check, done, folder, run, same, step
work = tempfile.mkdtemp()
open(work + "/go.mod", "w").write("module pack\ngo 1.24\nrequire google.golang.org/protobuf v1.36.12\n"); open(work + "/main.go", "w").write(open(here + "/pack.go").read())
got = subprocess.run(["go", "run", "."], cwd=work, capture_output=True, text=True, env={**os.environ, "GOFLAGS": "-mod=mod", "GOPROXY": "off", "GONOSUMDB": "*", "GONOSUMCHECK": "1", "GOSUMDB": "off"})
if got.returncode: raise SystemExit(got.stderr[-2000:])
WANT = json.loads(got.stdout); WRAPPED = {k: v["wrapped"] for k, v in WANT.items()}
PROTO = 'syntax = "proto3";\npackage shop.v1;\nmessage Item { string sku = 1; int32 count = 2; }\nmessage Cart { repeated Item items = 1; int64 total = 2; string note = 3; }\n'
b64 = lambda b: base64.b64encode(b if isinstance(b, bytes) else b.encode()).decode()
KNOWN, NAMED = "known-secret-0451", "hunter2-hunter2"
SECRET_BODY = json.dumps({"password": NAMED, "id": KNOWN})
PRIVATE_WHOLE, PRIVATE_LONG = b64(SECRET_BODY), b64(json.dumps({"password": NAMED, "pad": "x" * 60000, "state": "closed"}))
bomb = b64(gzip.compress(bytes(200 << 20)))
WHOLE = b64(gzip.compress(b'{"deep":{"n":41}}'))
PRIVATE = b64(json.dumps({"password": NAMED, "id": KNOWN, "state": "closed"}))
BAD = {"base64": ["*"], "base64url": ["+/+/"], "hex": ["zz"], "gunzip": [b64("text")], "cut": [b64(gzip.compress(b"x" * 5000)[:-20])], "inflate": [b64("no")], "form": ["a=%zz"], "json": ["{x"], "jwt": ["a.b"], "proto": [b64(b"\x0a\xff")], "binary": [b64(b"\xff\xfe\xfd")]}
seen = []
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def answer(self, status, body, kind="application/json"):
        body = body if isinstance(body, bytes) else body.encode(); self.send_response(status); self.send_header("Content-Type", kind); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def do_GET(self):
        p = self.path.split("?")[0][1:]
        if p == "all": return self.answer(200, json.dumps(WRAPPED))
        if p == "whole": return self.answer(200, WHOLE, "text/plain")
        if p == "bomb": return self.answer(200, json.dumps({"v": bomb}))
        if p == "error": return self.answer(500, "<html>oops</html>", "text/html")
        if p == "refused": return self.answer(409, json.dumps({"v": "SOLD_OUT"}))
        if p == "private": return self.answer(200, json.dumps({"v": PRIVATE}))
        if p in ("bare", "half"): return self.answer(200, PRIVATE_WHOLE, "text/plain")
        if p == "long": return self.answer(200, json.dumps({"v": PRIVATE_LONG}))
        if p == "none": return self.answer(200, "{}")
        if p == "number": return self.answer(200, '{"v":5}')
        if p == "nojson": return self.answer(200, "plain")
        self.answer(200, json.dumps({"v": BAD[p][0]}))
    def do_POST(self): seen.append(json.loads(self.rfile.read(int(self.headers["Content-Length"])))); self.answer(200, "{}")
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=server.serve_forever, daemon=True).start(); URL = f"http://127.0.0.1:{server.server_address[1]}"
CART = {"protobuf": {"schema": "shop", "message": "shop.v1.Cart"}}
RULES = [{"at": "/payload", "as": ["base64", "gunzip", CART]}, {"at": "/token", "as": ["jwt_payload"]}, {"at": "/zlib", "as": ["base64", "inflate"]}, {"at": "/hex", "as": ["hex"]}, {"at": "/url", "as": ["base64url"]}, {"at": "/form", "as": ["urlencoded"]}, {"at": "/text", "as": ["json_string"]}]
DATA = {"data": {"shop": "data/shop.proto"}, "files": {"data/shop.proto": PROTO}}
def v(id, *as_, path=None, **x): return step(id, path, load={"decode": [{"at": "/v", "as": list(as_)}], **x.pop("load", {})}, **x)
def why(s): return {f["operation"]: f["reasons"] for f in s.get("failures", [])}
BADS = [v("base64", "base64"), v("base64url", "base64url"), v("hex", "hex"), v("gunzip", "base64", "gunzip"), v("cut", "base64", "gunzip"), v("inflate", "base64", "inflate"), v("form", "urlencoded"), v("json", "json_string"), v("jwt", "jwt_payload"), v("proto", "base64", CART), v("binary", "base64"), v("none", "hex"), v("number", "hex"), v("nojson", "hex")]
NAMES = {"base64": "base64", "base64url": "base64url", "hex": "hex", "gunzip": "gunzip", "cut": "gunzip", "inflate": "inflate", "form": "urlencoded", "json": "json_string", "jwt": "jwt_payload", "proto": "protobuf", "binary": "base64", "none": "exists", "number": "exists", "nojson": "exists"}
for threads in () if "check" in sys.argv else (1, 4):
    N = 6; seen.clear()
    steps = [step("all", load={"decode": RULES}, outputs={k: f"$response.body#/{k}" for k in WANT} | {"sku": "$response.body#/payload/items/0/sku"}),
        step("tell", method="post", requestBody={"contentType": "application/json", "payload": {k: f"$steps.all.outputs.{k}" for k in [*WANT, "sku"]}}),
        step("whole", load={"decode": [{"as": ["base64", "gunzip"]}]})]
    s, out = run(folder(steps, block={"limits": {"buy": {"whole": {"maxResponseBytes": 100000}}}, "checks": {"buy": {"whole": [{"name": "n", "kind": "json_pointer_equals", "pointer": "/deep/n", "expected": 41}]}}}, **DATA), URL, threads, "--iterations", str(N))
    same(f"{threads}: провалов нет", (s["failed_rate"], why(s)), (0, {}))
    same(f"{threads}: всё раскодировано как в Go", (len(seen), [k for k in WANT if any(x[k] != WANT[k]["plain"] for x in seen)], {x["sku"] for x in seen}), (N, [], {"чай-1"}))
    if seen and any(seen[0][k] != WANT[k]["plain"] for k in WANT): print({k: (seen[0][k], WANT[k]["plain"]) for k in WANT if seen[0][k] != WANT[k]["plain"]})
    flows = [{"workflowId": x["stepId"], "steps": [x]} for x in BADS]
    s, out = run(folder([], workflows=flows, **DATA), URL, threads, "--iterations", str(2 * len(flows))); n = {o["operation"]: o["requests"] for o in s["operations"]}
    same(f"{threads}: испорченное — decode_failed", why(s), {k: {"decode_failed": n[k]} for k in NAMES})
    details = {x["operation"]: x["check"] for x in s.get("exemplars", []) if "check" in x}
    same(f"{threads}: пример называет правило и преобразование", {k: (d["name"], d["condition"]) for k, d in details.items()}, {k: ("decode 1", w) for k, w in NAMES.items()})
    before = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    flows = [{"workflowId": x["stepId"], "steps": [x]} for x in (v("bomb", "base64", "gunzip"), v("error", "base64"), {**v("refused", "base64"), "successCriteria": [{"condition": "$statusCode == 200"}]}, v("private", "base64", load={"auth": {"type": "basic", "username": "u", "password": {"secret": "KNOWN"}}, "capture": {"on": "failure", "perStep": 20}}))]
    s, out = run(folder([], workflows=flows, secrets=["KNOWN"], block={"secrets": ["KNOWN"], "limits": {"bomb": {"bomb": {"maxResponseBytes": 1 << 20}}}, "businessRefusals": {"refused": {"refused": [{"id": "sold_out", "statuses": [409], "match": {"kind": "json_pointer_equals", "pointer": "/v", "expected": "SOLD_OUT"}}]}}, "checks": {"private": {"private": [{"name": "open", "kind": "json_pointer_equals", "pointer": "/v/state", "expected": "open"}]}}}), URL, threads, "--iterations", "40", "--failures", work + f"/c{threads}", env={"KNOWN": KNOWN}); n = {o["operation"]: o["requests"] for o in s["operations"]}
    CATCH = {"capture": {"on": "failure", "perStep": 20}}
    open_ = lambda at: [{"name": "open", "kind": "json_pointer_equals", "pointer": at, "expected": "open"}]
    more = [step("bare", load={"decode": [{"as": ["base64"]}], **CATCH}), step("half", load={"decode": [{"as": ["base64", "hex"]}], **CATCH}), v("long", "base64", load=CATCH)]
    x, xout = run(folder([], workflows=[{"workflowId": y["stepId"], "steps": [y]} for y in more], block={"checks": {"bare": {"bare": open_("/id")}, "long": {"long": open_("/v/state")}}}), URL, threads, "--iterations", "12", "--failures", work + f"/d{threads}")
    text = json.dumps(x) + xout + "".join(open(os.path.join(d, f)).read() for d, _, fs in os.walk(work) for f in fs if f.startswith(f"d{threads}"))
    same(f"{threads}: тело целиком, ошибка на полпути, длинное значение: секрета в образцах нет", (sorted(why(x)), "[redacted:" in text, [w for w in (PRIVATE_WHOLE[:24], PRIVATE_LONG[:24]) if w in text]), (["bare", "half", "long"], True, []))
    same(f"{threads}: бомба, статус 500, проверка", why(s), {"bomb": {"decode_failed": n["bomb"]}, "error": {"500": n["error"]}, "private": {"check": n["private"]}})
    same(f"{threads}: бомба упёрлась в предел", next(x["check"]["why"] for x in s["exemplars"] if x["operation"] == "bomb"), "decode_limit")
    same(f"{threads}: память движка от бомбы не выросла, МиБ", s["generator"]["rss_max_mb"] < 150, True)
    text = json.dumps(s) + out + "".join(open(os.path.join(d, f)).read() for d, _, fs in os.walk(work) for f in fs if f.startswith(f"c{threads}"))
    same(f"{threads}: образцы есть, секретов в них нет", ("private" in text, [w for w in (KNOWN, NAMED, PRIVATE) if w in text]), (True, []))
def said(what, one, word, code=1, **x):
    c, out = check(folder([one], **{**DATA, **x})); same(f"check: {what}", (c != 0, word in out), (code != 0, True))
    if word not in out: print(out[-1500:])
said("нет сообщения", v("a", {"protobuf": {"schema": "shop", "message": "shop.v1.No"}}), "shop.v1.No")
said("нет схемы", v("a", {"protobuf": {"schema": "nope", "message": "A"}}), "nope")
said("тело больше 1 МиБ", step("a", load={"decode": [{"as": ["base64"]}]}), "maxResponseBytes", code=0)
said("protobuf целиком", step("a", load={"decode": [{"as": [CART]}]}), "protobuf: {schema, response}", code=0)
done()

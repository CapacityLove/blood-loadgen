#!/usr/bin/env python3
"""Проверки тела (8.3): EDGE=/w/edge python3 oracle/body/check.py ./loadgen — LOAD/ → движок → сводка на 1 и 4 потоках.
Хеши сверяются с программами sha256sum, sha1sum и md5sum; 100 МиБ — ещё и по памяти движка."""
import gzip, http.server, json, os, subprocess, sys, tempfile, threading
B, EDGE = os.path.abspath(sys.argv[1]), os.environ["EDGE"]
W = tempfile.mkdtemp(); BIG = 100 << 20
block = os.urandom(1 << 20)
with open(W + "/big", "wb") as f:
    for i in range(100): f.write(i.to_bytes(4, "big") + block[4:])
text = ("строка %d\n" * 1000 % tuple(range(1000))).encode()
open(W + "/text", "wb").write(text); open(W + "/text.gz", "wb").write(gzip.compress(text))
subprocess.run(f"gzip -1 -k {W}/big", shell=True, check=True)
def tool(name, file): return subprocess.run([name, W + "/" + file], capture_output=True, text=True, check=True).stdout.split()[0]
XML = '<z:Order xmlns:z="urn:o">\n<z:Id>7</z:Id>\n</z:Order>\n'
PNG = bytes.fromhex("89504e470d0a1a0a") + b"\0rest"
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def do_GET(self):
        path = self.path.split("?")[0][1:]; zipped = "gzip" in self.headers.get("Accept-Encoding", "")
        if path in ("big", "biggz", "text", "plain"):
            file = {"big": "big", "biggz": "big.gz", "text": "text.gz" if zipped else "text", "plain": "text"}[path]
            self.send_response(200); size = os.path.getsize(W + "/" + file)
            if file.endswith("gz"): self.send_header("Content-Encoding", "gzip")
            self.send_header("ETag", '"%s"' % MD5["text"] if path == "text" else 'W/"%s"' % MD5["text"] if path == "plain" else '"%s-12"' % MD5["text"])
            self.send_header("Content-Length", str(size)); self.end_headers()
            with open(W + "/" + file, "rb") as f:
                while part := f.read(1 << 18): self.wfile.write(part)
            return
        body = {"xml": XML.encode(), "cut": XML[:XML.index("</z:Order")].encode(), "none": b"", "png": PNG}[path]
        self.send_response(200); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
MD5 = {"text": tool("md5sum", "text")}
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=server.serve_forever, daemon=True).start()

def step(id, **load): return {"stepId": id, "operationPath": f"{{$sourceDescriptions.shop.url}}#/paths/~1{id}/get", "successCriteria": [{"condition": "$statusCode == 200"}], **({"x-capacitylab-load": load} if load else {})}
def go(steps, checks, threads, *flags):
    d = tempfile.mkdtemp()
    open(d + "/README.md", "w").write('---\ncapacitylab: "load-folder/1"\napplication: "shop.example.com"\narazzo: "shop.arazzo.yaml"\nopenapi: {kind: "none"}\ndata: {}\nsecrets: []\n---\nx\n')
    json.dump({"arazzo": "1.1.0", "info": {"title": "t", "version": "1"}, "sourceDescriptions": [{"name": "shop", "url": "./a.yaml", "type": "openapi"}], "workflows": [{"workflowId": "buy", "steps": steps}],
        "x-capacitylab-load": {"schema": "capacitylab.workload-arazzo/1", "model": {"kind": "open", "nominalRate": 2}, "mix": {"buy": 1}, "objective": {"kind": "none"}, "units": {"buy": {"one": "order", "many": "orders"}}, "checks": {"buy": checks},
        "correlation": {"loadRunIdHeader": "x-capacitylab-load-run-id", "profile": "capacitylab_target_telemetry", "traceContext": "w3c"}}}, open(d + "/shop.arazzo.yaml", "w"))
    o = tempfile.mkdtemp(); wrap = o + "/engine"; open(wrap, "w").write(f'#!/usr/bin/env python3\nimport os, resource, subprocess, sys\nif sys.argv[1] != "run": os.execv("{B}", ["{B}", *sys.argv[1:]])\nc = subprocess.run(["{B}", *sys.argv[1:]]).returncode\nopen("{o}/rss", "w").write(str(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss))\nsys.exit(c)\n'); os.chmod(wrap, 0o755)
    p = subprocess.run(["bun", EDGE + "/cli/enterprise-cli.ts", "run", d, "--target", f"http://127.0.0.1:{server.server_port}", *flags, "--summary", o + "/s.json"], env={**os.environ, "CAPACITYLAB_ENGINE_BIN": wrap, "LOADGEN_THREADS": str(threads)}, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=180)
    if not os.path.exists(o + "/s.json"): raise SystemExit(p.stdout[-2500:] + p.stderr[-2500:])
    s = json.load(open(o + "/s.json"))
    return s, {(o["operation"], c["name"]): (c["passed"], c["failed"]) for o in s["operations"] for c in o.get("checks", [])}, int(open(o + "/rss").read().split()[-1]) // 1024
bad = 0
def same(what, got, want):
    global bad
    ok = got == want; bad += not ok; print("ok    " if ok else "ПРОВАЛ", what, "" if ok else f"\n  вышло {got}\n  ждали {want}")

ns = {"o": "urn:o"}
def h(name, algorithm, equals, **x): return {"kind": "hash", "name": name, "algorithm": algorithm, "equals": equals, **x}
for t in (1, 4):
    checks = {
        "text": [h("sha256", "sha256", tool("sha256sum", "text")), h("sha1", "sha1", tool("sha1sum", "text")), h("etag", "md5", {"header": "ETag"}), h("wire", "sha256", tool("sha256sum", "text.gz"), of="wire"), h("other", "sha256", tool("sha256sum", "text.gz"))],
        "plain": [h("weak etag", "md5", {"header": "ETag"}), h("wire", "sha256", tool("sha256sum", "text"), of="wire"), h("said", "sha256", "$steps.text.outputs.sum")],
        "xml": [{"kind": "xml", "name": "whole", "wellFormed": True}, {"kind": "xml", "name": "id", "xpath": "/o:Order/o:Id", "namespaces": ns, "equals": 7}, {"kind": "xml", "name": "other", "xpath": "/o:Order/o:Id", "namespaces": ns, "equals": "8"}],
        "cut": [{"kind": "xml", "name": "whole", "wellFormed": True}], "none": [{"kind": "xml", "name": "whole", "wellFormed": True}],
        "png": [{"kind": "bytes", "name": "magic", "startsWith": "89 50 4E 47"}, {"kind": "bytes", "name": "at", "at": {"offset": 8, "hex": "00"}}, {"kind": "bytes", "name": "in", "contains": "72657374"}, {"kind": "bytes", "name": "absent", "contains": "ffff"}],
    }
    steps = [step("text", compression={"accept": ["gzip"]}) | {"outputs": {"sum": "$response.body.sha256"}}] + [step(x) for x in ("plain", "xml", "png", "cut", "none")]
    for one in list(checks):
        names = {"text": [], "plain": ["text"]}.get(one, [])
        s, rows, _ = go([x for x in steps if x["stepId"] in [*names, one]], {k: v for k, v in checks.items() if k in [*names, one]} if one != "plain" else {"plain": checks["plain"]}, t, "--rps", "20", "--duration", "2s")
        n = 40
        want = {"text": {"other"}, "plain": set(), "xml": {"other"}, "cut": {"whole"}, "none": {"whole"}, "png": {"absent"}}[one]
        same(f"{one}, потоков {t}", {k[1]: v for k, v in rows.items() if k[0] == one}, {c["name"]: ((0, n) if c["name"] in want else (n, 0)) for c in checks[one]})
        if one == "cut": same("строка обрыва", {(e["check"]["why"], e["check"].get("selector")) for e in s["exemplars"] if "check" in e}, {("xml_broken", "line 3")})
    base = go([step("text")], {}, t, "--rps", "1", "--duration", "2s")[2]
    s, rows, rss = go([step("big"), step("biggz", compression={"accept": ["gzip"]})], {"big": [h("sha256", "sha256", tool("sha256sum", "big")), h("part etag", "md5", {"header": "ETag"}, severity="warn")], "biggz": [h("sha256", "sha256", tool("sha256sum", "big")), h("wire", "md5", tool("md5sum", "big.gz"), of="wire")]}, t, "--rps", "1", "--duration", "2s")
    same(f"100 МиБ, потоков {t}", rows, {("big", "sha256"): (2, 0), ("big", "part etag"): (0, 2), ("biggz", "sha256"): (2, 0), ("biggz", "wire"): (2, 0)})
    print(f"      RSS: {base} МиБ без большого тела, {rss} МиБ с ним"); same("память не выросла", rss - base < 24, True)
sys.exit(bad > 0)

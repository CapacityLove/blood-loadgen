#!/usr/bin/env python3
"""Обход сайта (8.4): EDGE=/w/edge python3 oracle/html/site.py ./loadgen — LOAD/ → движок → сводка на 1 и 4 потоках.
Каталог из 200 товаров по ссылкам страниц и карта сайта из трёх частей; счёт ведёт сервер."""
import collections, gzip, http.server, json, os, subprocess, sys, tempfile, threading, urllib.parse
B, EDGE = os.path.abspath(sys.argv[1]), os.environ["EDGE"]
hits, lock = collections.Counter(), threading.Lock()
EXIT = "/" + urllib.parse.quote("выход")
def listing(page):
    links = "".join(f'<a class="product" href="{i}">товар {i}</a>' for i in range(page * 50, page * 50 + 50))
    return f'<base href="/product/"><a href="/logout">x</a><a class="product" href="/logout">x</a><a href="{EXIT}">x</a><a class="product" href="https://evil.example/product/1">x</a><a class="product" href="mailto:a@b.c">x</a><a class="product" href="javascript:x()">x</a><a class="product" href="#top">x</a><a class="product" href="7/delete">x</a>{links}'
def urls(home, a, b, more=""): return f'<?xml version="1.0"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">' + "".join(f"<url><loc>{home}/page/{i}?a=1&amp;b={i}</loc><lastmod>2026-12-0{1 + i % 9}</lastmod><priority>0.{i % 10}</priority></url>" for i in range(a, b)) + more + "</urlset>"
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def do_GET(self):
        path = self.path.split("?")[0]; home = "http://" + self.headers["Host"]; body, code = b"ok", 200
        with lock: hits[self.path] += 1
        if path == "/list": body = listing(int(self.path.split("=")[1])).encode()
        elif path == "/sitemap.xml": body = ('<x:sitemapindex xmlns:x="u">' + "".join(f"<x:sitemap><x:loc>{home}/map{i}.xml{'.gz' if i else ''}</x:loc></x:sitemap>" for i in range(3)) + "<!-- <x:sitemap><x:loc>no</x:loc></x:sitemap> --></x:sitemapindex>").encode()
        elif path.startswith("/map"): i = int(path[4]); body = urls(home, i * 4000, i * 4000 + 4000, "<url><loc>https://evil.example/x</loc></url>" if i == 0 else "").encode(); body = gzip.compress(body) if i else body
        elif path == "/empty.xml": body = b'<urlset><url><loc>https://evil.example/x</loc></url></urlset>'
        elif path == "/cut.xml": body = urls(home, 0, 9).encode()[:400]
        self.send_response(code); self.send_header("Content-Type", "text/html; charset=utf-8"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
class S(http.server.ThreadingHTTPServer): request_queue_size = 512
server = S(("127.0.0.1", 0), H); threading.Thread(target=server.serve_forever, daemon=True).start(); HOME = f"http://127.0.0.1:{server.server_port}"

def step(id, path, load={}, **x): return {"stepId": id, "operationPath": "{$sourceDescriptions.shop.url}#/paths/" + path.replace("/", "~1") + "/get", "successCriteria": [{"condition": "$statusCode == 200"}], **({"x-capacitylab-load": load} if load else {}), **x}
def folder(steps, data={}, inputs={}):
    d = tempfile.mkdtemp()
    open(d + "/README.md", "w").write(f'---\ncapacitylab: "load-folder/1"\napplication: "shop.example.com"\narazzo: "shop.arazzo.yaml"\nopenapi: {{kind: "none"}}\ndata: {json.dumps(data)}\nsecrets: []\n---\nx\n')
    json.dump({"arazzo": "1.1.0", "info": {"title": "t", "version": "1"}, "sourceDescriptions": [{"name": "shop", "url": "./a.yaml", "type": "openapi"}], "workflows": [{"workflowId": "buy", **({"inputs": {"type": "object", "properties": {k: {"type": "object"} if v.get("kind") == "row" else {"type": "integer"} for k, v in inputs.items()}}} if inputs else {}), "steps": steps}],
        "x-capacitylab-load": {"schema": "capacitylab.workload-arazzo/1", "model": {"kind": "open", "nominalRate": 2}, "mix": {"buy": 1}, "objective": {"kind": "none"}, "units": {"buy": {"one": "order", "many": "orders"}}, **({"inputs": {"buy": inputs}} if inputs else {}),
        "correlation": {"loadRunIdHeader": "x-capacitylab-load-run-id", "profile": "capacitylab_target_telemetry", "traceContext": "w3c"}}}, open(d + "/shop.arazzo.yaml", "w"))
    return d
def cli(*args, threads=1):
    return subprocess.run(["bun", *args], env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, "LOADGEN_THREADS": str(threads)}, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=180)
def go(d, threads, *flags):
    out = tempfile.mkdtemp() + "/s.json"; hits.clear()
    p = cli(EDGE + "/cli/enterprise-cli.ts", "run", d, "--target", HOME, *flags, "--summary", out, threads=threads)
    if not os.path.exists(out): raise SystemExit(p.stdout[-2500:] + p.stderr[-2500:])
    return json.load(open(out)), p.stdout + p.stderr
bad = 0
def same(what, got, want):
    global bad
    ok = got == want; bad += not ok; print("ok    " if ok else "ПРОВАЛ", what, "" if ok else f"\n  вышло {got}\n  ждали {want}")

for t in (1, 4):
    walk = folder([step("list", "/list", parameters=[{"name": "page", "in": "query", "value": "$inputs.page"}]), step("product", "/product/{id}", {"follow": {"from": "$steps.list", "selector": "a.product", "match": "random", "path": "/product/**", "exclude": ["**/delete*"]}})], inputs={"page": {"kind": "random", "min": 0, "max": 3}})
    s, _ = go(walk, t, "--rps", "200", "--duration", "10s")
    goods = {k: v for k, v in hits.items() if k.startswith("/product/")}
    same(f"каталог, потоков {t}", (s["requests"], s["failed_rate"], sum(goods.values()), len(goods), [k for k in hits if "logout" in k or k == EXIT or "delete" in k]), (4000, 0, 2000, 200, []))
    none = folder([step("list", "/list", parameters=[{"name": "page", "in": "query", "value": "1"}]), step("product", "/product/{id}", {"follow": {"from": "$steps.list", "selector": "a.product", "match": "random", "path": "/none/*"}})])
    s, _ = go(none, t, "--rps", "5", "--duration", "2s")
    same("не осталось ссылок", ([x["code"] for f in s["failures"] for x in f["transport"]], [k for k in hits if not k.startswith("/list")]), (["link_not_found"], []))
    site = folder([step("page", "/page", {"url": "$inputs.page#/path"})], {"pages": {"sitemap": HOME + "/sitemap.xml"}}, {"page": {"kind": "row", "data": "pages", "order": "sequential"}})
    s, text = go(site, t, "--rps", "500", "--duration", "20s")
    pages = {k: v for k, v in hits.items() if k.startswith("/page/")}
    same(f"карта, потоков {t}", (s["requests"], s["failed_rate"], len(pages), set(pages.values()), "/page/9999?a=1&b=9999" in pages, "/page/10000?a=1&b=10000" in pages), (10000, 0, 10000, {1}, True, False))
    same("предупреждение", ("the first 10000 are taken" in text, "1 addresses of other hosts are dropped" in text), (True, True))
digests = []
for i in range(2):
    p = cli(EDGE + "/cli/cli.ts", "compile", site, "--engine", "blood", "--target", HOME, "--rps", "1", "--duration", "10s"); found = [x for x in p.stderr.replace('"', " ").split() if x.startswith("sha256:")]; digests.append(found)
same("две сборки равны", (digests[0] == digests[1], len(digests[0]) > 0), (True, True))
for name, why in (("empty", "sitemap_empty"), ("cut", "not a whole sitemap"), ("list?page=1", "not a whole sitemap")):
    p = cli(EDGE + "/cli/cli.ts", "check", folder([step("page", "/page", {"url": "$inputs.page#/path"})], {"pages": {"sitemap": f"{HOME}/{name}" + ("" if "?" in name else ".xml")}}, {"page": {"kind": "row", "data": "pages", "order": "sequential"}}), "--engine", "blood")
    same(name, (p.returncode, why in p.stdout + p.stderr), (2, True))
sys.exit(bad > 0)

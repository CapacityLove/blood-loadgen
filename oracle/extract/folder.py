#!/usr/bin/env python3
"""Группы regex, отношения CSS и JMESPath (8.1, 8.2) путём LOAD/ → движок → сводка: EDGE=/w/edge python3 oracle/extract/folder.py ./loadgen"""
import collections, http.server, json, os, sys, threading, urllib.parse
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import *
seen, lock = collections.Counter(), threading.Lock()
PAGES = {"/text": "order=42 from Ann; order-7", "/page": "<table><tr><td>1<td><a href=/a>a</a><tr><td>2<td><a href=/b>b</a><tr><td>3<td><a class='x y' href=/c>c</a></table><p>last",
         "/json": json.dumps({"items": [{"id": "a", "price": 5}, {"id": "b", "price": 9}], "count": 0}), "/empty": json.dumps({"items": [], "count": 0})}
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def do_GET(self):
        path, _, q = self.path.partition("?"); body = PAGES.get(path, "ok").encode()
        if path == "/got":
            with lock: seen[tuple(sorted(urllib.parse.parse_qsl(q, True)))] += 1
        self.send_response(200); self.send_header("Content-Type", "application/json" if body[:1] == b"{" else "text/html"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
class S(http.server.ThreadingHTTPServer): request_queue_size = 256
server = S(("127.0.0.1", 0), H); threading.Thread(target=server.serve_forever, daemon=True).start(); HOME = f"http://127.0.0.1:{server.server_port}"
def out(type, selector, **x): return {"context": "$response.body", "type": type, "selector": selector, **x}
def got(**x): return step("got", parameters=[{"name": k, "in": "query", "value": v} for k, v in x.items()])
def one(what, first, last, t, want):
    seen.clear(); s, _ = run(folder([first, last]), HOME, t, "--rps", "50", "--duration", "2s")
    same(f"{what}, потоков {t} {s['workflows'][0].get('failed_at')}", (s["requests"], s["failed_rate"], dict(seen)), (200, 0, {tuple(sorted(want.items())): 100}))
for t in (1, 4):
    o = "$steps.%s.outputs."
    one("regex", step("text", outputs={"all": out("regex", r"order=(?<id>\d+) from (\w+)", groups="object"), "made": out("regex", r"order=(?<id>\d+) from (\w+)", template="$2-$id-$$")}),
        got(a=o % "text" + "all#/id", b=o % "text" + "all#/2", c=o % "text" + "made"), t, {"a": "42", "b": "Ann", "c": "Ann-42-$"})
    one("css", step("page", outputs={"third": out("css", "tr:nth-child(3) > td + td a", take="attribute:href"), "has": out("css", "tr:has(> td a[class~=y]) > td:first-child"), "not": out("css", "td:not(:has(a)):not(:first-child), p")}),
        got(a=o % "page" + "third", b=o % "page" + "has", c=o % "page" + "not"), t, {"a": "/c", "b": "3", "c": "last"})
    one("jmespath", step("json", outputs={"best": out("jmespath", "max_by(items, &price).id"), "n": out("jmespath", "length(items)")}), got(a=o % "json" + "best", b=o % "json" + "n"), t, {"a": "b", "b": "2"})
    for name, want in (("items", 1), ("count", 0), ("items == `[]`", 0)):
        s, _ = run(folder([step("empty", successCriteria=[{"condition": "$statusCode == 200"}, {"context": "$response.body", "type": "jmespath", "condition": name}])]), HOME, t, "--rps", "50", "--duration", "2s")
        same(f"критерий {name}, потоков {t}", (s["requests"], s["failed_rate"]), (100, want))
    s, _ = run(folder([step("text", outputs={"made": out("regex", r"order-(\d)(x)?", template="$1$2")}), got(a=o % "text" + "made")]), HOME, t, "--rps", "50", "--duration", "2s")
    same(f"группа не участвовала, потоков {t}", (s["requests"], s["workflows"][0]["failed_at"]), (100, [{"step": "text", "count": 100}]))
done()

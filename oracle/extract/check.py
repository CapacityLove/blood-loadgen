#!/usr/bin/env python3
"""`loadgen extract` (1.71) против настоящего прогона: oracle/extract/check.py ДВИЖОК. Рабочая папка — WORK."""
import json, os, socket, subprocess, sys, threading

ENGINE, W, PORT = os.path.abspath(sys.argv[1]), os.path.abspath(os.environ.get("WORK", "/tmp/extract-oracle")), 21765
os.makedirs(W, exist_ok=True)
HTML = '<!doctype html><html><head><base href="/shop/"><title>Каталог &amp; цены</title></head><body><form><input type="hidden" name="csrf" value="tok-1"><input name="csrf" value="tok-2"></form><a href="item?id=5&amp;c=1">пять</a><a href="/item?id=6">шесть</a><p class="price">19.90 €</p><p class="price">7.00 €</p></body></html>'
XML = '<s:Envelope xmlns:s="urn:s"><s:Body><o:Order xmlns:o="urn:o" state="new"><o:Id>7</o:Id></o:Order><o:Order xmlns:o="urn:o"><o:Id>8</o:Id></o:Order></s:Body></s:Envelope>'
NS = {"s": "urn:s", "o": "urn:o"}
JSON = json.dumps({"id": 7, "items": [{"sku": "a1", "price": 10.5}, {"sku": "b2", "price": 20}, {"sku": "c3", "price": 3}], "empty": "", "none": None, "text": " Привет ", "big": 12345678901234, "nested": {"on": True, "raw": "{\"k\": [1]}"}, "url": "https://x.example/a/b?q=1&r=%D1%8F#top"}, ensure_ascii=False)
TEXT = "order=17; order=18; order=19\nstate=ok\nИмя: Анна\nend"
HEAD = [["Content-Type", "text/html"], ["X-Id", "h-1"], ["X-Id", "h-2"], ["Set-Cookie", "sid=abc; Path=/"], ["Location", "/next?step=2"]]
B = "$response.body"
def rx(s, **x): return {"context": B, "type": "regex", "selector": s, **x}
def jp(s, **x): return {"context": B, "type": "jsonpath", "selector": s, **x}
def jm(s, **x): return {"context": B, "type": "jmespath", "selector": s, **x}
def ptr(s, **x): return {"context": B, "type": "jsonpointer", "selector": s, **x}
def css(s, **x): return {"context": B, "type": "css", "selector": s, **x}
def xp(s, **x): return {"context": B, "type": "xpath", "selector": s, **x}
def val(c, **x): return {"context": c, "type": "value", **x}
CASES = [
    (TEXT, rx(r"order=(\d+)")), (TEXT, rx(r"order=(\d+)", match="last")), (TEXT, rx(r"order=(\d+)", match=1)), (TEXT, rx(r"order=(\d+)", match=9)), (TEXT, rx(r"order=(\d+)", match="all")),
    (TEXT, rx(r"order=(\d+)", match="count")), (TEXT, rx(r"order=(\d+)", group=0)), (TEXT, rx(r"(?P<k>\w+)=(?P<v>\w+)", group="v", match=3)), (TEXT, rx("^state=(.*)$", flags="m")), (TEXT, rx("STATE=(ok)", flags="i")),
    (TEXT, rx("nothing")), (TEXT, rx(r"Имя: (\S+)")), (TEXT, rx(r"order=(\d+)", match="all", transform=["integer"])), (TEXT, rx(r"order=(\d+)", transform=["number"])), (TEXT, rx(r"order=(\d+)", match={"sample": 3})),
    (TEXT, rx(r"order=(\d+)", match="all", transform=[{"join": "+"}])), (TEXT, rx(r"order=(\d+)", match="all", transform=[{"slice": [1, 2]}])), (TEXT, rx(r"(order)=(\d+)", transform=[{"replace": ["d", "_"]}, "upper"])), (TEXT, rx("end$")), (TEXT, rx("x*", match="count")),
    (JSON, jp("$.id")), (JSON, jp("$.items[*].sku")), (JSON, jp("$.items[?@.price>5].sku")), (JSON, jp("$.items[*].price", match="first")), (JSON, jp("$.items[*].price", match="last")),
    (JSON, jp("$.items[*]", match="count")), (JSON, jp("$.absent")), (JSON, jp("$.items[9].sku")), (JSON, jp("$..sku", match="all")), (JSON, jp("$.items[*].sku", match=2, transform=["upper"])),
    (JSON, ptr("/id")), (JSON, ptr("/items/1")), (JSON, ptr("/none")), (JSON, ptr("/empty")), (JSON, ptr("/absent")), (JSON, ptr("/text", transform=["trim", "lower"])), (JSON, ptr("/big")), (JSON, ptr("/nested/on")),
    (JSON, ptr("/nested/raw", transform=["parse_json"])), (JSON, ptr("/url", transform=[{"url": {"param": "r"}}])), (JSON, ptr("/url", transform=[{"url": "path"}])), (JSON, ptr("/url", transform=[{"url": "hash"}])),
    (HTML, xp("//input[@name='csrf']/@value")), (HTML, xp("//input[@name='csrf']/@value", match="last")), (HTML, xp("//input[@name='csrf']/@value", match="all")), (HTML, xp("//input[@name='none']/@value")),
    (HTML, css("title")), (HTML, css("input[name=csrf]", take="value")), (HTML, css("input[name=csrf]", take="value", match="all")), (HTML, css("a", take="attribute:href", match="last", transform=[{"url": "absolute"}])),
    (HTML, css("form", take="html")), (HTML, css("p.price", match="count")), (HTML, css("p.price", match=1, transform=["number"])), (HTML, css("li")), (HTML, css("a:nth-of-type(2)")), (HTML, css("input", take="attribute:none")),
    (HTML, xp("//p[@class='price'][2]")), (HTML, xp("//a/@href", match="all")), (HTML, xp("count(//input)")), (HTML, xp("//a[starts-with(@href,'/')]", take="xml")), (HTML, xp("//p | //title", match="count")), (HTML, xp("//input", take="attribute:value", match="last")),
    (XML, xp("//s:Body/o:Order[@state='new'][1]/o:Id/text()", namespaces=NS)), (XML, xp("//o:Id", namespaces=NS, match="all", transform=["integer"])), (XML, xp("//*[local-name()='Id']", parse="xml", match="last")), (XML, xp("//o:Order", namespaces=NS, take="xml", match=1)), (XML, xp("//s:None", namespaces=NS)), ("<a>", xp("//a", parse="xml")), ("<!DOCTYPE a><a/>", xp("//a", parse="xml")),
    (HTML, rx('href="([^"]+)"', match="all", transform=["html_unescape", {"url": "absolute"}])), (HTML, rx('class="price">([0-9.]+)', match="all", transform=["number"])), (HTML, rx("<title>(.*?)</title>", transform=["html_unescape"])),
    (TEXT, rx(r"(?P<k>\w+)=(?P<v>\w+)", groups="object")), (TEXT, rx(r"(?P<k>\w+)=(?P<v>\w+)", groups="object", match="all")), (TEXT, rx(r"(order)=(\d+)(!)?", groups="object", match="last")), (TEXT, rx(r"(?P<k>\w+)=(?P<v>\w+)", template="$v:${k}_$$", match="all")),
    (TEXT, rx(r"(order)=(\d+)(!)?", template="$1$3")), (HTML, css("p:has(+ p)")), (HTML, css("a:not(form a)", take="attribute:href", match="all")), (HTML, css("p:nth-last-of-type(1)")),
    (JSON, jm("max_by(items, &price).sku")), (JSON, jm("items[?price > `5`].sku")), (JSON, jm("sort_by(items, &price)[*].{s: sku, p: price}")), (JSON, jm("length(items)")), (JSON, jm("none")), (JSON, jm("absent.x")), (JSON, jm("empty")), (JSON, jm("nested.raw", transform=["parse_json"])), (JSON, jm("join('+', items[].sku)", transform=["upper"])),
    (TEXT, val("$response.header.X-Id")), (TEXT, val("$response.header.X-Id", match="all")), (TEXT, val("$response.header.Location", transform=[{"url": "absolute"}])), (TEXT, val("$response.cookie.sid")), (TEXT, val("$response.bodyLength")), (TEXT, val("$statusCode")), (JSON, val("$response.body#/items/0/sku")),
]

def serve(c):
    buf = b""
    try:
        while True:
            while b"\r\n\r\n" not in buf:
                part = c.recv(65536)
                if not part: return
                buf += part
            head, buf = buf.split(b"\r\n\r\n", 1)
            data = CASES[int(head.split(b" ")[1].split(b"/")[-1])][0].encode()
            c.sendall(("HTTP/1.1 200 OK\r\n" + "".join("%s: %s\r\n" % tuple(h) for h in HEAD) + "Content-Length: %d\r\n\r\n" % len(data)).encode() + data)
    except OSError: pass
def listen():
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); s.bind(("127.0.0.1", PORT)); s.listen(64)
    while True: threading.Thread(target=serve, args=(s.accept()[0],), daemon=True).start()
threading.Thread(target=listen, daemon=True).start()

def extract(output, body, headers=HEAD, url="", raw=None):
    r = subprocess.run([ENGINE, "extract"], input=raw if raw is not None else json.dumps({"output": output, "url": url, "status": 200, "headers": headers, "body": body}, ensure_ascii=False).encode(), capture_output=True, timeout=60)
    return r.returncode, json.loads(r.stdout), r.stderr.decode()

def outputs(n, output):
    """Что тот же селектор дал настоящему прогону; None — выхода нет."""
    plan = {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "requiredSecretEnv": [], "secrets": [], "debug": {"mode": "headers"},
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "targets": {"d": "http://127.0.0.1:%d" % PORT},
        "operations": [{"id": "o", "deploymentId": "d", "method": "GET", "path": "/shop/%d" % n, "expectedStatuses": [200], "headers": {}, "responseChecks": [], "businessRefusals": [], "maxResponseBytes": 1048576}],
        "workflows": [{"id": "w", "deploymentId": "d", "operationId": "w", "role": "load", "arrivals": {"kind": "once"}, "maxInFlight": 1, "drainSeconds": 5, "phases": [{"id": "s", "startsAfterSeconds": 0, "durationSeconds": 1, "startRateMilli": 1000, "rateMilli": 1000, "measure": True}],
            "program": {"id": "w", "name": "w", "steps": [{"stepId": "s", "operationId": "o", "parameters": [], "replacements": [], "successCriteria": [], "outputs": {"value": output}}]}}]}
    path = lambda x: "%s/%d.%s" % (W, n, x)
    if os.path.exists(path("jsonl")): os.remove(path("jsonl"))
    json.dump(plan, open(path("json"), "w"))
    r = subprocess.run([ENGINE, "run", "--plan", path("json"), "--summary", path("sum"), "--debug-journal", path("jsonl")], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr[-500:]
    end = [x for x in map(json.loads, open(path("jsonl"), encoding="utf-8")) if x["type"] == "step_end"][0]
    return end.get("outputs", {}).get("value", "<нет>")

bad = []
def want(name, got, need):
    if got != need: bad.append(name); print("DIFF %s: %r, а нужно %r" % (name, got, need))
hidden = 0
for n, (body, output) in enumerate(CASES):
    code, seen, _ = extract(output, body, url="http://127.0.0.1:%d/shop/%d" % (PORT, n))
    ran = outputs(n, output)
    if isinstance(ran, str) and ran.startswith("[redacted:"): hidden += 1; continue  # cookie в журнале скрыта всегда
    want("%d %s" % (n, json.dumps(output, ensure_ascii=False)), (seen.get("value", "<нет>"), code), (ran, 1 if ran == "<нет>" else 0))

code, seen, _ = extract(rx(r"order=(\d+)", match="last"), TEXT)
want("счёт, номер и места", (seen["count"], seen["picked"], [m["at"] for m in seen["matches"]], seen["type"]), (3, 2, [0, 10, 20], "string"))
code, seen, _ = extract(rx("(?=a)"), TEXT)
want("опережающая проверка", (code, "character" in seen["error"]), (2, True)); print("   ", seen["error"][-60:])
want("преобразование не вышло", [extract(rx("([a-z]+)", transform=["number"]), TEXT)[1]["reason"], extract(rx("zzz", transform=["number"]), TEXT)[1]["reason"]], ["transform", "not_found"])
want("чужой XPath", extract(xp("//a[1]/text()/x|"), HTML)[0], 2)
code, seen, _ = extract(jm("length(id)"), JSON); print("   ", seen); want("JMESPath: функция не вышла", code, 1)
code, seen, _ = extract(jm("size(id)"), JSON); want("JMESPath: места", (code, "character 1: JMESPath has no function size" in seen["error"]), (2, True))
want("не JSON", extract(None, None, raw=b"{")[0], 2)
want("длинный список", len(extract(rx("a"), "a" * 5000)[1]["matches"]), 100)
print("%d пар сверено, %d скрыто журналом, расхождений %d" % (len(CASES) - hidden, hidden, len(bad)))
sys.exit(1 if bad else 0)

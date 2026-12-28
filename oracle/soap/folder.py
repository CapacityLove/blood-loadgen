"""Приёмка 7.14: папка LOAD/ → движок → SoapServer PHP (пакет php-soap). folder.py LOADGEN на 1 и 4 потоках."""
import atexit, json, os, socket, subprocess, sys, tempfile, time, xml.etree.ElementTree as xml
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import check, done, folder, run, same, step
here = os.path.dirname(os.path.abspath(__file__))
if "soap" not in subprocess.run(["php", "-m"], capture_output=True, text=True).stdout.split(): sys.exit("нужен пакет php-soap")
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
target, seen_dir = f"http://127.0.0.1:{port}", tempfile.mkdtemp()
server = subprocess.Popen(["php", "-S", f"127.0.0.1:{port}", here + "/server.php"], env={**os.environ, "SEEN": seen_dir}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); atexit.register(server.kill); time.sleep(1)
def seen(name):
    found = [json.load(open(f"{seen_dir}/{f}")) for f in os.listdir(seen_dir) if f.startswith(name + ".")]
    for f in os.listdir(seen_dir): os.unlink(f"{seen_dir}/{f}")
    return found
def call(id, code, version="1.1", path=None, statuses="$statusCode == 200", **x):
    return step(id, path or "/" + id, "post", {"soap": {"version": version, "action": "urn:GetRate", "namespaces": {"r": "urn:rates"}, "body": f"<r:GetRate><r:code>{code}</r:code></r:GetRate>", **x}}, successCriteria=[{"condition": statuses}])
def why(s, operation): return next((f["reasons"] for f in s.get("failures", []) if f["operation"] == operation), {})
NASTY = "a&b<c>\"'я"
for threads in (1, 4):
    ns = {"1.1": "http://schemas.xmlsoap.org/soap/envelope/", "1.2": "http://www.w3.org/2003/05/soap-envelope"}
    data, files = {"rates": "data/rates.json"}, {"data/rates.json": json.dumps([{"code": NASTY, "part": "<r:code>raw</r:code>"}], ensure_ascii=False)}
    inputs = {"rate": {"kind": "row", "data": "rates", "order": "sequential"}}
    back = {"successCriteria": [{"condition": "$statusCode == 200"}], "outputs": {"rate": {"context": "$response.body", "selector": "//return", "type": "xpath", "parse": "xml"}}}
    steps = [{**call("old", "{$inputs.rate#/code}", header="<r:Session><r:id>{$inputs.rate#/code}</r:id></r:Session>"), **back}, {**call("new", "{$steps.old.outputs.rate}", "1.2"), **back},
             {**call("raw", "", body="<r:GetRate>{xml: $inputs.rate#/part}</r:GetRate>"), **back}]
    s, out = run(folder(steps, data, inputs, files=files), target, threads, "--iterations", "4")
    same(f"{threads}: 1.1, 1.2 и готовый кусок без провалов", (s["failed_rate"], s.get("failures", [])), (0, []))
    got = {name: seen_one for name in ("old", "new", "raw") for seen_one in [None]}
    kept = {}
    for f in os.listdir(seen_dir): kept.setdefault(f.split(".")[0], []).append(json.load(open(f"{seen_dir}/{f}")))
    seen("")
    for name, version, want in (("old", "1.1", NASTY), ("new", "1.2", NASTY), ("raw", "1.1", "raw")):
        for one in kept[name]:
            root = xml.fromstring(one["body"].encode())
            same(f"{threads}: {name}: конверт, значение и заголовки", (root.tag, root.findtext(".//{urn:rates}GetRate/{urn:rates}code"), one["type"], one["action"]),
                 ("{%s}Envelope" % ns[version], want, "text/xml; charset=utf-8" if version == "1.1" else 'application/soap+xml; charset=utf-8; action="urn:GetRate"', '"urn:GetRate"' if version == "1.1" else None))
        same(f"{threads}: {name}: запросов", len(kept[name]), 4)
    same(f"{threads}: значение и в Header", xml.fromstring(kept["old"][0]["body"].encode()).findtext(".//{urn:rates}id"), NASTY)
    flows, want = [], {}
    for id, one, reason in (
        ("quiet", call("quiet", "none"), "soap_fault:Client"), ("loud", call("loud", "none"), "soap_fault:Client"), ("env", call("env", "none"), "soap_fault:Client"),
        ("sender", call("sender", "none", "1.2"), "soap_fault:Sender"), ("page", call("page", "none"), "soap_not_xml"),
        ("wanted", call("wanted", "none", statuses="$statusCode == 500", expectFault=True), ""), ("missing", call("missing", "EUR", expectFault=True), "soap_no_fault")):
        flows.append({"workflowId": id, "steps": [one]}); want[id] = reason
    s, out = run(folder([], workflows=flows), target, threads, "--iterations", str(len(flows)))
    n = {o["operation"]: o["requests"] for o in s["operations"]}
    same(f"{threads}: причины", {id: why(s, id) for id in want}, {id: {r: n[id]} if r else {} for id, r in want.items()})
    same(f"{threads}: faultstring не в отчёте", "user-7" in json.dumps(s) + out, False)
    seen("")
for what, one, words in (("сломанный XML", call("a", "</r:oops>"), "Not well-formed XML"), ("чужой префикс", call("a", "<q:x/>"), "Not well-formed XML"), ("своё тело", {**call("a", "x"), "requestBody": {"contentType": "text/xml", "payload": "<a/>"}}, "drop `requestBody`"),
                         ("не POST", {**step("a", method="get", load={"soap": {"version": "1.1", "body": "<a/>"}})}, "is a POST")):
    code, text = check(folder([one])); same(f"check: {what}", (code != 0, words in text), (True, True))
done()

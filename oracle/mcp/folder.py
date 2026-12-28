"""Приёмка 4.20: папка LOAD/ → движок → сервер MCP на официальном SDK и заглушка с ошибками. folder.py LOADGEN"""
import atexit, collections, json, os, socket, subprocess, sys, tempfile, time
here = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(here))
from loadfolder import check, cli, done, folder, run, same, step
NEW, OLD = "2026-07-28", "2025-11-25"
work = tempfile.mkdtemp(); PAGE = work + "/r.html"; LOG = work + "/log"; open(LOG, "w").close()
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
server = subprocess.Popen([sys.executable, here + "/server.py", str(port), LOG], stderr=open(work + "/err", "w")); atexit.register(server.kill)
URL = f"http://127.0.0.1:{port}"
for _ in range(100):
    try: socket.create_connection(("127.0.0.1", port), 1).close(); break
    except OSError: time.sleep(0.2)
def rows(): out = [json.loads(l) for l in open(LOG)]; open(LOG, "w").close(); return out
def m(id, path, version, load={}, **x):
    return step(id, path, "post", {"mcp": {"version": version, **x}, **load})
def tool(id, path, version, name, args=None, load={}, outputs=None, **x):
    s = m(id, path, version, load, call={"tool": name, **({"arguments": args} if args is not None else {})}, **x); del s["successCriteria"]
    return {**s, **({"outputs": outputs} if outputs else {})}
ID = {"id": {"kind": "uuid"}}
def ops(s): return {o["operation"]: o for o in s["operations"]}
def reasons(s): return {f["operation"]: f["reasons"] for f in s.get("failures", [])}
def aux(s): return {a["operation"]: a for a in s.get("auxiliary", [])}
def calls(log): return collections.Counter((r["http"], r["method"]) for r in log if "http" in r)
got = subprocess.run(["bun", os.environ["EDGE"] + "/cli/cli.ts", "mcp", "describe", URL + "/mcp", "--out", work + "/tools.json"], capture_output=True, text=True, stdin=subprocess.DEVNULL)
same("describe: новая версия", (got.returncode, "2026-07-28" in got.stdout, "7 tools" in got.stdout), (0, True, True))
if got.returncode: print(got.stdout, got.stderr); done()
TOOLS = open(work + "/tools.json").read(); FILE = {"data": {"mcp-tools": "data/mcp-tools.json"}, "files": {"data/mcp-tools.json": TOOLS}}
rows()
got = subprocess.run(["bun", os.environ["EDGE"] + "/cli/cli.ts", "mcp", "describe", URL + "/old", "--out", work + "/x.json"], capture_output=True, text=True, stdin=subprocess.DEVNULL)
same("describe: старый сервер", (got.returncode, "Version 2025-11-25, a session per iteration; 1 tool" in got.stdout), (0, True)); rows()
for path, word in (("/next", "2027-01-01"), ("/html", "502")):
    got = subprocess.run(["bun", os.environ["EDGE"] + "/cli/cli.ts", "mcp", "describe", URL + path, "--out", work + "/x.json"], capture_output=True, text=True, stdin=subprocess.DEVNULL)
    same(f"describe {path}: отказ с причиной", (got.returncode != 0, word in got.stdout + got.stderr), (True, True))
rows()
for threads in () if "check" in sys.argv else (1, 4):
    N = 8
    greet = {"query": "Hello, 世界", "where": {"region": " eu ", "limit": 5}}
    whole = {"r": "$response.body#/result", "t": "$response.body#/result/content/0/text"}
    steps = [tool("json", "/mcp", NEW, "search_docs", greet, outputs=whole, tools="mcp-tools"), tool("sse", "/mcp", NEW, "slow", {"query": "$inputs.id"}, outputs=whole),
        tool("both", "/mcp", NEW, "report", {"a": "$steps.json.outputs.r", "b": "$steps.sse.outputs.r"}), m("list", "/mcp", NEW, list="tools"), m("read", "/mcp", NEW, read="demo://{$inputs.id}/я"), m("prompt", "/mcp", NEW, prompt={"name": "hi", "arguments": {"who": "$inputs.id"}})]
    s, out = run(folder(steps, inputs=ID, **FILE), URL, threads, "--iterations", str(N), "--report", PAGE); log = rows(); o = ops(s)
    if s["failed_rate"]: print(json.dumps({k: s.get(k) for k in ("failures", "expression_failures", "generator_errors")}, ensure_ascii=False)[:3000], [r for r in log if r.get("status", 200) >= 400][:2])
    same(f"{threads}: новая: провалов нет, имена строк", (s["failed_rate"], sorted(o)), (0, ["both", "json", "list", "prompt", "read", "sse"]))
    same(f"{threads}: новая: N вызовов, без сессии, GET и DELETE", calls(log), {("POST", "tools/call"): 3 * N, ("POST", "tools/list"): 3 * N, ("POST", "resources/read"): N, ("POST", "prompts/get"): N})
    same(f"{threads}: сервер исполнил", collections.Counter(r["tool"] for r in log if "tool" in r), {"search_docs": N, "slow": N, "report": N})
    h = next(r["headers"] for r in log if r.get("rpc", {}).get("params", {}).get("name") == "search_docs")
    same(f"{threads}: заголовки как в спецификации", {k: v for k, v in h.items() if k.startswith("mcp-") or k == "accept"}, {"accept": "application/json, text/event-stream", "mcp-protocol-version": NEW, "mcp-method": "tools/call", "mcp-name": "search_docs", "mcp-param-query": "=?base64?SGVsbG8sIOS4lueVjA==?=", "mcp-param-region": "=?base64?IGV1IA==?=", "mcp-param-limit": "5"})
    both = [r["args"] for r in log if r.get("tool") == "report"]
    same(f"{threads}: ответ JSON и ответ потоком одинаковы", (all(b["a"] == b["b"] for b in both), both[0]["a"]["content"][0]["text"]), (True, "привет"))
    same(f"{threads}: первое уведомление только у потока", ("first_notification_ms" in o["json"]["mcp"], o["sse"]["mcp"]["first_notification_ms"]["med"] >= 25, o["sse"]["mcp"]["notifications"], o["sse"]["mcp"]["sse"], o["json"]["mcp"]["json"]), (False, True, 3 * N, N, N))
    same(f"{threads}: в отчёте есть строка MCP", "MCP results 8" in open(PAGE).read(), True)
    steps = [tool("a", "/mcp", OLD, "search_docs", {"query": "$inputs.id"}, outputs=whole), tool("b", "/mcp", OLD, "slow", {"query": "x"}), tool("c", "/mcp", OLD, "report", {"a": 1})]
    s, out = run(folder(steps, inputs=ID), URL, threads, "--iterations", str(N), "--report", PAGE); log = rows(); o = ops(s); x = aux(s)
    same(f"{threads}: старая: одна сессия на итерацию", (s["failed_rate"], calls(log)), (0, {("POST", "initialize"): N, ("POST", "notifications/initialized"): N, ("POST", "tools/call"): 3 * N, ("DELETE", None): N}))
    same(f"{threads}: старая: заголовки", {r["headers"].get("mcp-protocol-version") for r in log if r.get("method") == "tools/call"} | {("mcp-method" in r["headers"], "mcp-session-id" in r["headers"]) for r in log if r.get("method") == "tools/call"}, {OLD, (False, True)})
    same(f"{threads}: рукопожатие — служебные запросы", {k: (v["requests"], v["purpose"]) for k, v in x.items()}, {k: (N, "session") for k in ("mcp.initialize", "mcp.initialized", "mcp.close")})
    same(f"{threads}: сессий", sum(v["mcp"].get("sessions", 0) for v in o.values()), N); same(f"{threads}: сказано про сессию на итерацию", "one per iteration" in open(PAGE).read(), True)
    s, out = run(folder([tool("a", "/forget", OLD, "search_docs", {"query": "$inputs.id"})], inputs=ID), URL, threads, "--iterations", str(N), "--report", PAGE); log = rows()
    same(f"{threads}: сессия забыта", (s["failed_rate"], calls(log)[("POST", "initialize")], calls(log)[("POST", "tools/call")], sum("tool" in r for r in log), ops(s)["a"]["mcp"]["sessions_lost"]), (0, 2 * N, 2 * N, N, N))
    s, out = run(folder([tool("a", "/resume", OLD, "drop", {"query": "$inputs.id"})], inputs=ID, block={"model": {"kind": "closed", "users": 1, "maxRate": 100, "think": "0ms-0ms"}}), URL, threads, "--iterations", str(N), "--report", PAGE); log = rows()
    same(f"{threads}: поток возобновлён, инструмент исполнен один раз", (s["failed_rate"], sum("tool" in r for r in log), ops(s)["a"]["mcp"].get("resumed"), calls(log)[("GET", None)]), (0, N, N, N))
    if s["failed_rate"]: print(reasons(s))
    flows = [{"workflowId": i, "steps": [t]} for i, t in (("broken", tool("broken", "/mcp", NEW, "broken")), ("refused", tool("refused", "/mcp", NEW, "refused")), ("refusedOld", tool("refusedOld", "/mcp", OLD, "refused")), ("ask", tool("ask", "/mcp", NEW, "ask")),
        ("cut", tool("cut", "/cut", NEW, "cut")), ("cutOld", tool("cutOld", "/cut", OLD, "cutOld")), ("old", tool("old", "/old", NEW, "old")), ("next", tool("next", "/next", NEW, "next")), ("odd", tool("odd", "/odd", OLD, "odd")), ("html", tool("html", "/html", NEW, "html")),
        ("loop", m("loop", "/loop", NEW, list="tools")), ("ping", tool("ping", "/ping", OLD, "ping", outputs={"t": "$response.body#/result/content/0/text"})), ("hang", tool("hang", "/hang", NEW, "hang", timeout="5s")))]
    s, out = run(folder([], workflows=flows), URL, threads, "--iterations", str(2 * len(flows))); log = rows(); o = ops(s); n = {k: v["requests"] for k, v in o.items()}
    want = {"broken": "mcp_tool_error", "refused": "mcp_error", "refusedOld": "mcp_error", "ask": "mcp_input_required", "cut": "closed_early", "cutOld": "closed_early", "old": "mcp_version", "next": "mcp_version", "odd": "mcp_version", "html": "502", "loop": "mcp_error"}
    same(f"{threads}: причины", {k: list(v) for k, v in reasons(s).items()}, {k: [v] for k, v in want.items()})
    same(f"{threads}: код ошибки в словаре", (o["refused"]["mcp"]["errors"], o["refusedOld"]["mcp"]["errors"]), ({"-32602": n["refused"]}, {"-32602": n["refusedOld"]}))
    same(f"{threads}: обрыв не повторён", sum(r.get("path") == "/cut" and r["method"] == "tools/call" for r in log), n["cut"] + n["cutOld"])
    side = [r["rpc"] for r in log if r.get("path") == "/ping" and r["method"] is None and r["http"] == "POST"]
    same(f"{threads}: запросы сервера отвечены", collections.Counter(json.dumps(r.get("result", r.get("error", {}).get("code"))) + str(r["id"]) for r in side), {"{}p1": n["ping"], "-326011": n["ping"]})
    same(f"{threads}: незакрытый поток не держит шаг", o["hang"]["latency_ms"]["p99"] < 1000, True)
    same(f"{threads}: подсказка describe", "mcp describe" in out, True); same(f"{threads}: чужих слов в отчёте нет", "customer 7" in out, False)
    flows = [{"workflowId": i, "steps": [tool(i, p, NEW, "big")]} for i, p in (("json", "/bigjson"), ("sse", "/bigsse"), ("tightJson", "/bigjson"), ("tightSse", "/bigsse"))]
    s, out = run(folder([], workflows=flows, block={"limits": {i: {i: {"maxResponseBytes": 1500000}} for i in ("tightJson", "tightSse")}}), URL, threads, "--iterations", "8"); rows()
    same(f"{threads}: ответ 2 МиБ: предел один у JSON и потока", {k: list(v) for k, v in reasons(s).items()}, {"tightJson": ["stream_error"], "tightSse": ["stream_error"]})
def said(what, steps, *words, code=1, **x):
    c, out = check(folder(steps, inputs=ID, **x)); same(f"check: {what}", (c != 0, [w for w in words if w not in out]), (code != 0, []))
    if any(w not in out for w in words): print(out[-1500:])
said("аргумента нет", [tool("a", "/mcp", NEW, "search_docs", {}, tools="mcp-tools")], "needs the argument `query`", **FILE)
said("лишний аргумент", [tool("a", "/mcp", NEW, "search_docs", {"query": "x", "z": 1}, tools="mcp-tools")], "no argument `z`", **FILE)
said("тип аргумента", [tool("a", "/mcp", NEW, "search_docs", {"query": 5}, tools="mcp-tools")], "takes string", **FILE)
said("нет инструмента", [tool("a", "/mcp", NEW, "nope", tools="mcp-tools")], "no tool `nope`", **FILE)
said("нет записи data", [tool("a", "/mcp", NEW, "slow", tools="x")], 'No data entry "x"')
said("своё тело", [{**tool("a", "/mcp", NEW, "slow"), "requestBody": {"contentType": "application/json", "payload": {}}}], "drop `requestBody`")
said("два действия", [m("a", "/mcp", NEW, read="a", list="tools")], "one of call, read, prompt, list")
said("сжатие тела", [tool("a", "/mcp", NEW, "slow", load={"requestCompression": "gzip"})], "requestCompression")
said("подпись тела", [tool("a", "/mcp", NEW, "slow", load={"sign": {"algorithm": "hmac-sha256", "key": {"secret": "K"}, "message": "{$request.body}", "encoding": "hex", "into": [{"header": "X-S"}]}})], "sign: none", secrets=["K"], block={"secrets": ["K"]})
said("подпись AWS", [tool("a", "/mcp", NEW, "slow", load={"auth": {"type": "aws-sigv4", "service": "lambda", "region": "eu-west-1", "accessKeyId": {"secret": "K"}, "secretAccessKey": {"secret": "K"}}})], "auth: none", secrets=["K"], block={"secrets": ["K"]})
said("заголовки у старой версии", [tool("a", "/mcp", OLD, "slow", {"query": "x"}, headers={"Q": "/query"})], "2026-07-28")
said("заголовки у списка", [m("a", "/mcp", NEW, list="tools", headers={"Q": "/query"})], "no arguments")
said("описания у чтения", [m("a", "/mcp", NEW, read="demo://a", tools="mcp-tools")], "drop `tools`", **FILE)
said("файл другой версии", [tool("a", "/mcp", OLD, "slow", tools="mcp-tools")], "written from 2026-07-28", code=0, **FILE)
said("напоминания", [tool("a", "/mcp", NEW, "slow"), tool("b", "/mcp", NEW, "report")], "really calls slow, report", "mcp describe", code=0)
done()

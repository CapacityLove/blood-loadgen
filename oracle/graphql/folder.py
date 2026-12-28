"""Приёмка 2.71: папка LOAD/ → движок → сервер graphql-js. folder.py LOADGEN на 1 и 4 потоках."""
import atexit, json, os, socket, subprocess, sys, urllib.request
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import B, EDGE, check, done, folder, run, same, step
here = os.path.dirname(os.path.abspath(__file__))
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
target = f"http://127.0.0.1:{port}"
server = subprocess.Popen(["node", here + "/server.mjs", str(port)], env={**os.environ, "EDGE": EDGE}, stdout=subprocess.PIPE, text=True); atexit.register(server.kill); server.stdout.readline()
seen = lambda: json.load(urllib.request.urlopen(target + "/seen"))

CART = "query Cart($id: ID!) {\n  cart(id: $id) { id items(first: 2) { sku } }\n}\nquery Half($id: ID!) { cart(id: $id) { id broken } }\nquery Code($n: Int!) { code(n: $n) { id } }\n"
ONE = CART.split("query Half")[0]
data, files = {"cart": "data/cart.graphql"}, {"data/cart.graphql": CART}
def ask(id, operation, variables, errors=None, path="/graphql", **x):
    return step(id, path, "post", {"graphql": {"document": "cart", "operation": operation, "variables": variables, **({"errors": errors} if errors else {})}}, **x)
# Вид ответа → (шаг, причина в any_error, no_data, ignore, счёт).
KINDS = {
    "good": (("Cart", {"id": "a"}), "", "", "", None),
    "coded": (("Cart", {"id": "none"}), "graphql:NOT_FOUND", "", "", {"errors": 1, "partial": 1}),
    "partial": (("Half", {"id": "a"}), "graphql:HALF", "", "", {"errors": 1, "partial": 1}),
    "empty": (("Cart", {"id": "a"}), "", "", "", None),
    "html": (("Cart", {"id": "a"}), "graphql_not_json", "graphql_not_json", "graphql_not_json", None),
    "nodata": (("Cart", {}), "graphql_error", "graphql_error", "", {"errors": 1, "partial": 0}),
}
def why(s, operation):
    """Причины провалов операции."""
    return next((f["reasons"] for f in s.get("failures", []) if f["operation"] == operation), {})
NAMES = ("any_error", "no_data", "ignore")
for threads in (1, 4):
    flows, want = [], {}
    for kind, ((op, variables), *reasons, count) in KINDS.items():
        for mode, reason in zip(NAMES, reasons):
            id = f"{kind}_{mode}"
            # Без обязательной переменной `check` не пустит: значение неверного вида решает сервер.
            values = {"id": {"a": 1}} if kind == "nodata" else variables
            flows.append({"workflowId": id, "steps": [ask(id, op, values, None if mode == "any_error" else mode, "/" + (kind if kind in ("html", "empty") else "graphql"), description=id)]})
            want[id] = ({reason: 1} if reason else {}, count)
    s, out = run(folder([], data, files=files, workflows=flows), target, threads, "--iterations", str(len(flows)))
    ops = {o["operation"]: o for o in s["operations"]}
    got = {id: (why(s, id), ops[id].get("graphql")) for id in want}
    n = max(o["requests"] for o in ops.values())
    want = {id: ({k: n for k in r}, c and {k: v * n for k, v in c.items()}) for id, (r, c) in want.items()}
    got = {id: (r, c if c and any(c.values()) else None) for id, (r, c) in got.items()}
    same(f"{threads}: исходы 6 × 3", got, want)
    same(f"{threads}: сообщения сервера не в отчёте", "user-7" in json.dumps(s), False)
    seen()
    # Тот же запрос библиотекой: `npm install --prefix /w/ext/graphql graphql-request graphql`.
    subprocess.run(["node", "--input-type=module", "-e", f"""import {{ createRequire }} from "node:module"
      const {{ request }} = await import(createRequire("/w/ext/graphql/x.js").resolve("graphql-request"))
      await request("{target}/graphql", {json.dumps(ONE)}, {{ id: "07" }})"""], check=True)
    library = seen()[-1]["body"]
    steps = [ask("one", "Cart", {"id": "$inputs.id"})]
    run(folder(steps, data, {"id": {"kind": "counter", "start": 7, "pad": 2}}, files={"data/cart.graphql": ONE}), target, threads, "--iterations", "1")
    body = seen()[0]
    same(f"{threads}: тело как у graphql-request", body["body"], library)
    same(f"{threads}: тело", body, {"type": "application/json", "body": {"query": ONE, "variables": {"id": "07"}, "operationName": "Cart"}})
    s, _ = run(folder([ask("codes", "Code", {"n": "$inputs.n"})], data, {"n": {"kind": "counter", "start": 0}}, files=files), target, threads, "--iterations", "20")
    op = s["operations"][0]; reasons = why(s, op["operation"])
    same(f"{threads}: 20 кодов — 16 строк и other", (op["operation"], len([r for r in reasons if r != "graphql:other"]), reasons.get("graphql:other"), sum(reasons.values()), op["graphql"]), ("codes", 16, 4, 20, {"errors": 20, "partial": 20}))
code, text = check(folder([ask("typo", "A", {})], data, files={"data/cart.graphql": "query A {\n  cart(id: 1 {\n}"}))
if "2:14: Syntax Error" not in text: print(text[-600:])
same("опечатка: файл, строка и колонка", (code != 0, "data/cart.graphql" in text, "2:14: Syntax Error" in text), (True, True, True))
done()

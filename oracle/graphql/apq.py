"""Приёмка 8.21: папка LOAD/ → движок → Apollo Server 4. apq.py LOADGEN на 1 и 4 потоках."""
import atexit, json, os, socket, subprocess, sys, urllib.request
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import B, check, done, folder, run, same, step
here = os.path.dirname(os.path.abspath(__file__))
def start():
    """Сервер с пустым кешем."""
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
    p = subprocess.Popen(["node", here + "/apollo.mjs", str(port)], stdout=subprocess.PIPE, text=True); atexit.register(p.kill); p.stdout.readline()
    return p, f"http://127.0.0.1:{port}"
def ask(id, path, method="POST", name="я & b=1", says=True, **more):
    block = {"document": "query Me($name: String) { me(name: $name) }", "variables": {"name": name}, **({"method": "GET"} if method == "GET" else {}), **more}
    return step(id, path, method.lower(), {"graphql": block}, description=id, successCriteria=[{"condition": "$statusCode == 200"}, *([{"condition": f"$response.body#/data/me == '{name}'"}] if says else [])])
fails = lambda s: [f["reasons"] for f in s.get("failures") or []]
for threads in (1, 4):
    for method in ("POST", "GET"):
        p, target = start()
        seen = lambda: json.load(urllib.request.urlopen(target + "/seen"))
        go = lambda steps, n: run(folder(steps), target, threads, "--iterations", str(n))[0]
        at = f"{threads} {method}: "
        flags = lambda: [x["text"] for x in seen()]
        s = go([ask("first", "/apq", method, persisted="automatic")], 1)
        same(at + "пустой кеш — хеш, потом текст", flags(), [False, True])
        op = s["operations"][0]; aux = [(a["purpose"], a["requests"]) for a in s.get("auxiliary", [])]
        same(at + "шаг один и удачен", (op["requests"], fails(s), aux), (1, [], [("persisted", 1)]))
        s = go([ask("next", "/apq", method, persisted="automatic")], 8)
        same(at + "дальше по одному", (flags(), fails(s), s.get("auxiliary", [])), ([False] * 8, [], []))
        s = go([ask("a", "/off", method, persisted="automatic"), ask("b", "/off", method, persisted="automatic"), ask("c", "/off", method, persisted="automatic")], 1)
        same(at + "сервер без APQ: один отказ на итерацию", (flags(), fails(s)), ([False, True, True, True], []))
        s = go([ask("only", "/apq", method, says=False, persisted="only", document="query Me($name: String) { again: me(name: $name) }")], 1)
        same(at + "only второго запроса не делает", (flags(), s["failures"][0]["reasons"]), ([False], {"graphql:PERSISTED_QUERY_NOT_FOUND": 1}))
        s = go([ask("plain", "/apq", method)], 1)
        got = seen()
        same(at + "кириллица и & доходят целыми", (json.loads(got[0]["answer"])["data"]["me"], got[0]["method"], got[0]["type"], fails(s)), ("я & b=1", method, "" if method == "GET" else "application/json", []))
        if method == "GET":
            # `/bare`: сервер вычёркивает заголовок, как если бы его не было.
            s = go([ask("bare", "/bare", method)], 1)
            same(at + "без Apollo-Require-Preflight — 400", [x["status"] for x in seen()], [400])
        p.kill()
code, text = check(folder([step("add", "/apq", "get", {"graphql": {"document": "mutation A { add }", "method": "GET"}})]))
same("мутация через GET — отказ", (code != 0, "never sent with GET" in text), (True, True))
done()

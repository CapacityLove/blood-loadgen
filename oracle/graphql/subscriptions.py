"""Приёмка 4.18: подписки GraphQL из LOAD/ против graphql-ws и subscriptions-transport-ws. subscriptions.py LOADGEN."""
import atexit, json, os, socket, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import done, folder, run, same, step
UP = [{"condition": "$statusCode == 101"}]
def true(what, ok, seen): same(what, bool(ok) or seen, True)
here = os.path.dirname(os.path.abspath(__file__))
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
target = f"http://127.0.0.1:{port}"
server = subprocess.Popen(["node", here + "/subscriptions.mjs", str(port)], stdout=subprocess.PIPE, text=True); atexit.register(server.kill); server.stdout.readline()

def ask(name, id="7", fields="status n", **more):
    """Документ подписки `name`: из своих пауз — свои ряды."""
    args = "".join(f", {k}: {v}" for k, v in more.items())
    return {"document": f"subscription {name}($id: ID!) {{ orderChanged(id: $id{args}) {{ {fields} }} }}", "variables": {"id": id}}
def watch(subscriptions, path="/new", id="watch", load={}, **graphql): return step(id, path, "get", {"graphql": {"subscriptions": subscriptions, **graphql}, **load}, successCriteria=UP)
def play(steps, threads, n=40): return run(folder(steps, {}), target, threads, "--iterations", str(n))
def reasons(s): return [f["reasons"] for f in s.get("failures") or []]

for threads in (1, 4):
    for path, protocol in (("/new", "graphql-transport-ws"), ("/old", "graphql-ws")):
        s, _ = play([watch([{**ask("OrderChanged"), "events": 3, "checks": [{"pointer": "/data/orderChanged/status", "in": ["secret"]}], "capture": {"last": "/data/orderChanged/n"}}], path, protocol=protocol, connectionParams={"token": "secret"} if path == "/new" else {})
                     if path == "/new" else watch([{**ask("OrderChanged"), "events": 3}], path, protocol=protocol)], threads)
        w = s["websocket"]; m = w["moves"]; n = w["sessions"]
        same(f"{threads} {path}: события", (s.get("failures"), w["endings"], {k: (v["sent"], v["replies"]) for k, v in m.items()}), (None, {"done": n}, {"ack": (n, n), "order_changed_first": (n, n), "order_changed_next": (2 * n, 2 * n)}))
        true(f"{threads} {path}: ack, первое и между — разные ряды", m["ack"]["reply_ms"]["med"] < 15 and 38 <= m["order_changed_first"]["reply_ms"]["med"] < 60 and 13 <= m["order_changed_next"]["reply_ms"]["med"] < 30, {k: v["reply_ms"] for k, v in m.items()})
        same(f"{threads} {path}: имя строки", [o["name"] for o in s["operations"] if "name" in o] or None, ["subscription OrderChanged"]) if any("name" in o for o in s["operations"]) else None
    # Две подписки, чьи события идут вперемешку: у каждой свой счёт и своё время.
    s, _ = play([watch([{**ask("Fast", first=10, gap=10, count=9), "events": 9}, {**ask("Slow", first=25, gap=30, count=3), "events": 3}])], threads)
    m = s["websocket"]["moves"]; n = s["websocket"]["sessions"]
    same(f"{threads}: вперемешку", (s.get("failures"), m["fast_next"]["replies"], m["slow_next"]["replies"]), (None, 8 * n, 2 * n))
    true(f"{threads}: времена не смешаны", m["fast_next"]["reply_ms"]["med"] < 20 and 28 <= m["slow_next"]["reply_ms"]["med"] < 50, m)
    three = {**ask("Order"), "events": 3}
    for what, steps, why in [
        ("error подписки", [watch([{**ask("Order", "boom"), "events": 3}])], "stream_error"),
        ("errors у события", [watch([{**ask("Order", "half", "status bad"), "events": 3}])], "stream_error"),
        ("данные есть — no_data терпит", [watch([{**ask("Order", "half", "status bad"), "events": 3}], errors="no_data")], None),
        ("complete раньше", [watch([{**ask("Order", "short"), "events": 3}])], "closed_early"),
        ("проверка события", [watch([{**three, "checks": [{"pointer": "/data/orderChanged/n", "lt": 2}]}])], "check"),
        ("срок", [watch([{**three, "timeout": "60ms"}])], "timeout"),
    ]:
        s, _ = play(steps, threads, 10); same(f"{threads}: {what}", [list(r) for r in reasons(s)], [] if why is None else [[why]])
    s, _ = play([watch([three], "/plain")], threads, 3); same(f"{threads}: не тот подпротокол", [list(r) for r in reasons(s)], [["no_response"]])
    true(f"{threads}: оба имени в отказе", "the step speaks graphql-transport-ws, the server chose no subprotocol" in json.dumps(s), s.get("failures"))
    s, _ = play([watch([three], connectionParams={"token": "wrong"})], threads, 3); same(f"{threads}: 4403 виден", s["websocket"]["closed"], {"r4403": s["websocket"]["sessions"]})
    # Соединение живёт между шагами: события ждёт use, а из прошлого их берёт просмотр назад.
    live = [watch([ask("Order", count=4)], id="open", load={"session": {"open": "live", "lookback": {"messages": 10, "age": "10s"}}}), watch([{**ask("Order", count=4), "events": 2}], id="two", load={"session": {"use": "live"}}),
            watch([{**ask("Order", count=4), "events": 2}], id="more", load={"session": {"use": "live"}}), step("bye", "/new", "get", {"session": {"close": "live"}}, successCriteria=UP)]
    s, _ = play(live, threads); n = s["websocket"]["named"]["opened"]; same(f"{threads}: между шагами", (s.get("failures"), s["websocket"]["moves"]["order_next"]["replies"]), (None, 2 * n))
    # Новая подписка в use, повторённая циклом, берёт тот же номер: сервер не должен закрыть за него соединение (4409).
    for path, protocol in (("/new", "graphql-transport-ws"), ("/old", "graphql-ws")):
        again = {"stepId": "loop", "x-capacitylab-load": {"repeat": 3, "steps": [watch([{**ask("Next"), "events": 2}], path, id="next", load={"session": {"use": "live"}})]}}
        s, _ = play([watch([ask("Order")], path, id="open", protocol=protocol, load={"session": {"open": "live"}}), again, step("bye", path, "get", {"session": {"close": "live"}}, successCriteria=UP)], threads)
        n = s["websocket"]["named"]["opened"]; same(f"{threads} {path}: подписка в цикле", (s.get("failures"), s["websocket"]["moves"]["next_next"]["replies"]), (None, 3 * n))
s, _ = play([watch([{**ask("Order"), "events": 3}], "/silent")], 1, 2); same("молчит на init", (reasons(s), round(s["websocket"]["session_ms"]["med"] / 1000)), ([{"timeout": s["websocket"]["sessions"]}], 10))
done()

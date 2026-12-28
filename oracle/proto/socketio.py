"""Приёмка 4.19: шаг Socket.IO из LOAD/ против настоящих серверов версий 4 и 2. socketio.py LOADGEN."""
import atexit, json, os, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import check, done, folder, run, same, step
UP = [{"condition": "$statusCode == 101"}]
def true(what, ok, seen): same(what, bool(ok) or seen, True)
PORT = 40791
server = subprocess.Popen(["node", os.path.dirname(os.path.abspath(__file__)) + "/socketio.mjs", str(PORT)], stdout=subprocess.PIPE, text=True); atexit.register(server.kill); server.stdout.readline()
def chat(messages, id="chat", load={}, **io): return step(id, "/socket.io/", "get", {"socketio": {"messages": messages, **io}, **load})
def play(steps, threads, n=10, port=PORT): return run(folder([{**s, "successCriteria": UP} for s in steps], {}), f"http://127.0.0.1:{port}", threads, "--iterations", str(n))
def reasons(s): return sorted({r for f in s.get("failures") or [] for r in f["reasons"]})
def io(s): return s["websocket"].get("socketio") or (s.get("failures"), s["websocket"])
JOIN = {"emit": ["join", {"room": 7}], "ack": {"args": {"pointer": "/0/ok", "equals": True}, "timeout": "5s"}, "name": "join"}
SAID = {"expect": {"event": "message", "args": {"pointer": "/0/text", "contains": "hello"}}}
AUTH = {"namespace": "/chat", "auth": {"token": "secret"}}

for threads in (1, 4):
    for transport in ("websocket", "polling"):
        s, _ = play([chat([JOIN, {"emit": ["talk"]}, SAID, {"hold": "900ms"}], transport=transport, **AUTH)], threads); n = s["websocket"]["sessions"]
        same(f"{threads} {transport}: пространство с токеном", (reasons(s), n, io(s)), ([], 10, {"emitted": 2 * n, "events": 2 * n, "acks": n, "ack_missing": 0}))
        true(f"{threads} {transport}: время ack не меньше задержки сервера", 20 <= s["websocket"]["moves"]["join"]["reply_ms"]["med"] < 40, s["websocket"]["moves"])
    s, _ = play([chat([{"repeat": {"count": 100, "messages": [{"emit": ["tick", "$repeat.index"], "ack": {}, "name": "tick"}]}}])], threads)
    same(f"{threads}: 1 000 подтверждений", (reasons(s), io(s)["acks"], s["websocket"]["moves"]["tick"]["replies"]), ([], 1000, 1000)); true(f"{threads}: время не ноль", s["websocket"]["reply_ms"]["med"] > 0, s["websocket"]["reply_ms"])
    s, _ = play([chat([{"emit": ["ask"]}, {"hold": "200ms"}], answer=[{"when": {"event": "a"}, "emit": ["slow", "$message/1"], "ack": {}, "name": "slow"}, {"when": {"event": "b"}, "emit": ["fast", "$message/1"], "ack": {}, "name": "fast"}])], threads)
    m = s["websocket"]["moves"]; true(f"{threads}: ack в обратном порядке", reasons(s) == [] and 60 <= m["slow"]["reply_ms"]["med"] < 85 and 10 <= m["fast"]["reply_ms"]["med"] < 30, m)
    s, _ = play([chat([{"emit": ["blob"]}, {"expect": {"event": "blob", "args": {"pointer": "/0/data/_placeholder", "equals": True}}}])], threads); same(f"{threads}: вложение", (reasons(s), io(s)["events"]), ([], 10))
    for what, steps, port, why in [
        ("неверный токен", [chat([JOIN], namespace="/chat", auth={"token": "wrong"})], PORT, ["connect_error"]),
        ("нет такого пространства", [chat([JOIN], namespace="/nope")], PORT, ["connect_error"]),
        ("версия 2", [chat([JOIN])], PORT + 1, ["unsupported_version"]),
        ("версия 2, polling", [chat([JOIN], transport="polling")], PORT + 1, ["unsupported_version"]),
        ("сервер замолчал", [chat([{"hold": "3s"}])], PORT + 2, ["timeout"]),
        ("сервер выгнал", [chat([{"emit": ["kick"]}, {"hold": "1s"}])], PORT, ["closed_early"]),
        ("ack не тот", [chat([{**JOIN, "emit": ["join", {"room": 8}]}])], PORT, ["check"]),
        ("ack не пришёл", [chat([{"emit": ["nobody"], "ack": {"timeout": "50ms"}}])], PORT, ["timeout"]),
    ]:
        s, _ = play(steps, threads, 4, port); same(f"{threads}: {what}", reasons(s), why)
    # Обрыв: обратно тем же рукопожатием, в пространство имён входят заново.
    for transport in ("websocket", "polling"):
        s, _ = play([chat([{"emit": ["cut"]}, {"hold": "300ms"}, JOIN], transport=transport, reconnect={"delay": "50ms", "jitter": 0, "on": ["broken", 1000, 1005]}, **AUTH)], threads); a = s["websocket"].get("reconnect") or {}
        same(f"{threads} {transport}: переподключение", (reasons(s), a.get("drops"), a.get("restored")), ([], 10, 10))
    s, _ = play([chat([JOIN], id="open", load={"session": {"open": "live"}}, capture=[{"event": "message", "set": {"last": "/0/id"}}], **AUTH), {**chat([{"emit": ["talk"]}, SAID], id="more", load={"session": {"use": "live"}}), "outputs": {"id": "$session.last"}}, step("bye", "/socket.io/", "get", {"session": {"close": "live"}})], threads)
    same(f"{threads}: между шагами", (reasons(s), s["websocket"]["named"]["opened"], io(s)["emitted"]), ([], 10, 20))
code, out = check(folder([{**chat([{"emit": ["x"], "name": "x"}, {"expect": {"event": "a", "args": {"pointer": "/text", "equals": 1}}}]), "successCriteria": UP}], {}))
true("check: места отказов", code and "/socketio/messages/0/name" in out and "/socketio/messages/1/expect/args/pointer" in out, out[-1500:])
done()

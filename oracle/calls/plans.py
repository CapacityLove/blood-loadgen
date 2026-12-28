"""Планы сверки звонков: plans.py ПАПКА ПОРТ АДРЕС-TURN. Цели: SFU на ПОРТ, стенды SmallWebRTC на ПОРТ+1…, TURN на ПОРТ+9, с TLS на ПОРТ+10."""
import base64, json, os, sys
out, port, relay = sys.argv[1], int(sys.argv[2]), sys.argv[3]
os.makedirs(out, exist_ok=True)

def op(id, method, path, statuses=(200,), body=None):
    o = {"id": id, "method": method, "path": path, "headers": {}, "expectedStatuses": list(statuses), "responseChecks": [], "businessRefusals": []}
    if body is not None: o["body"] = {"kind": "json", "value": body}
    return o
def step(id, operation, **x):
    return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def q(**kw): return [{"in": "query", "name": k, "value": v} for k, v in kw.items()]
def plan(name, ops, steps, at=0, rate=2, dur=3, files=None, slo=None, **x):
    ph = {"id": "s1", "startsAfterSeconds": 0, "durationSeconds": dur, "startRateMilli": rate * 1000, "rateMilli": rate * 1000}
    flow = {"id": "w", "deploymentId": "target", "operationId": steps[0]["operationId"], "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 8000,
        "drainSeconds": 40, "phases": [ph], "program": {"id": "w", "name": "w", "steps": steps}, **x}
    json.dump({"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:" + name, "targets": {"target": f"https://localhost:{port + at}"},
        "operations": ops, "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": [flow], **({"files": files} if files else {}), **({"stopConditions": slo} if slo else {})}, open(f"{out}/{name}.json", "w"))

tone = {"kind": "say", "clip": "tone", "durationMs": 1020}
hear = {"kind": "listen", "timeoutMs": 5000, "silenceMs": 400, "thresholdDb": -40}
def hold(ms): return {"kind": "hold", "durationMs": ms}

token = op("token", "GET", "/token")
def livekit(name, turns, host=None, rate=2, dur=3, **query):
    plan(name, [token], [step("call", "token", parameters=q(**query), voice={"transport": "livekit", "host": host or f"localhost:{port}",
        "livekit": {"token": "$response.body#/token", "url": "$response.body#/url"}, "turns": turns})], rate=rate, dur=dur)
livekit("load-lk", [tone, hear], rate=5, dur=20, room="many", mode="agent")
livekit("load-lk-late", [hold(1500), tone, hear], rate=5, dur=20, room="many", mode="agent")
livekit("lk-call", [tone, hear], room="a", mode="agent")
livekit("lk-ipv6", [tone, hear], room="six", mode="agent6")
livekit("lk-tcp", [tone, hear], room="tcp", mode="agenttcp")
livekit("lk-tcp-turns", [tone, hear, tone, hear, hold(1000)], room="tcp2", mode="agenttcp")
livekit("lk-turns", [hold(300), tone, hear, tone, hear, hold(200)], room="a", mode="agent")
livekit("lk-early", [tone, {**hear, "timeoutMs": 60}], room="a", mode="agent")
livekit("lk-short", [tone, {**hear, "timeoutMs": 450}], room="a", mode="agent")
livekit("lk-mute", [tone, {**hear, "timeoutMs": 1000}], mode="silent")
livekit("lk-denied", [tone, hear], room="a", mode="denied")
livekit("lk-host", [tone, hear], host="other.example.com", room="a", mode="agent")
livekit("lk-drop", [tone, hear, hold(3000)], mode="drop")

init = op("init", "POST", "/api/v1/public/embed/init", body={})
def small(name, turns, at=1, rate=2, dur=3, files=None, slo=None, mode=None, **x):
    first = op("init", "POST", f"/api/v1/public/embed/init?mode={mode}", body={}) if mode else init
    plan(name, [first], [step("call", "init", voice={"transport": "smallwebrtc", "host": f"localhost:{port + at}", "smallwebrtc": {
        "signaling": f"wss://localhost:{port + at}/api/v1/ws/public/signaling/{{$response.body#/session_token}}", **x}, "turns": turns})], at, rate, dur, files, slo)
ice = {"get": "/api/v1/public/embed/turn-credentials/{$response.body#/session_token}", "urls": "/uris", "username": "/username", "credential": "/password"}
turn = lambda kind: [{"urls": [f"turn:{relay}:{port + 9}?transport={kind}"], "username": "u", "credential": "p"}]
small("sw-call", [tone, hear])
speech = base64.b64encode(open(os.environ["SPEECH"], "rb").read()).decode()
own = {"ask": {"filename": "ask.ogg", "contentType": "audio/ogg", "content": speech}}
small("sw-own-clip", [{"kind": "say", "clip": "ask"}, hear], files=own)
small("sw-turns", [tone, hear, tone, hear])
small("sw-optional", [tone, hear], ice={**ice, "optional": True})
small("sw-required", [tone, hear], ice={**ice, "optional": False})
small("sw-relay-udp", [tone, hear], iceTransportPolicy="relay", iceServers=turn("udp"))
small("sw-relay-tcp", [tone, hear], iceTransportPolicy="relay", iceServers=turn("tcp"))
small("sw-relay-tls", [tone, hear], iceTransportPolicy="relay", iceServers=[{"urls": [f"turns:localhost:{port + 10}?transport=tcp"], "username": "u", "credential": "p"}])
small("sw-relay-get", [tone, hear], at=2, iceTransportPolicy="relay", ice=ice)
for name, path in (("sw-hop1", "hop/1"), ("sw-hop4", "hop/4"), ("sw-hop5", "hop/5"), ("sw-away", "away")):
    small(name, [tone, hear], at=5, iceTransportPolicy="relay", ice={**ice, "get": f"/{path}/{{$response.body#/session_token}}"})
small("sw-silent", [tone, {**hear, "timeoutMs": 1000}], at=3)
small("sw-cut", [tone, hear, hold(3000)], at=4)

def turn_under(ms): return {"windowSeconds": 5, "conditions": [{"label": "turn", "bounds": [{"metric": "turn", "percentile": 95, "maxMs": ms}]}]}
small("sw-slo-stop", [tone, hear], rate=5, dur=20, slo=turn_under(60))
small("sw-slo-pass", [tone, hear], rate=5, dur=12, slo=turn_under(2000))

# Живой Pipecat: oracle/pipecat. Голос узнаёт Silero, поэтому реплика — речь, а не тон.
ask = {"kind": "say", "clip": "ask"}
def pipecat(name, turns, mode="call", **x): small("pc-" + name, turns, at=6, files=own, mode=mode, **x)
pipecat("one", [ask, hear], rate=1, dur=1)
pipecat("call", [ask, hear])
pipecat("turns", [ask, hear, ask, hear])
pipecat("greet", [hear, ask, hear], mode="greet")
pipecat("bye", [ask, hear, hold(4000)], mode="bye")
pipecat("barge", [ask, hold(1500), ask, {**hear, "timeoutMs": 8000}], mode="long")
pipecat("mute", [ask, {**hear, "timeoutMs": 1500}], mode="mute")
pipecat("relay", [ask, hear], iceTransportPolicy="relay", iceServers=turn("udp"))
pipecat("relay-tls", [ask, hear], iceTransportPolicy="relay", iceServers=[{"urls": [f"turns:localhost:{port + 10}?transport=tcp"], "username": "u", "credential": "p"}])
for calls in (2, 5): pipecat(f"load-{calls}", [ask, hear, ask, hear], rate=calls, dur=12)

# Много звонков сразу: load.sh.
for calls in (200, 500, 700, 1000, 2000, 3000, 4000): small(f"load-{calls}", [tone, hear, hold(7900)], rate=calls // 10, dur=15)

game = op("game", "GET", "/game", (101,), [None])
def media(name, ms=5000, size=3, rate=1, mode="", extra="", **lk):
    path = ["/token?room=", "$room.steps.make.outputs.id", f"&mode={mode}{extra}"]
    plan(name, [token, game], [step("make", "token", seats=[0], parameters=q(room="x"), outputs={"id": "$response.body#/id"}),
        step("play", "game", websocket={"media": {"when": {"contains": "start"}, "livekit": {"tokenPath": path, "tokenPointer": "/token", "urlPointer": "/url", "host": f"localhost:{port}", **lk}},
            "messages": [{"reply": {"contains": "start"}, "timeoutMs": 5000}, {"barrier": "seated", "timeoutMs": 20000}, {"holdMs": ms}]})], rate=rate, room={"size": size})
media("room-speech", publish="speech")
media("room-tone", publish="tone", rate=2)
media("room-tcp", publish="speech", mode="tcp")
media("room-tcp-camera", publish="speech", video="camera", mode="tcp", rate=2)
media("room-camera", publish="speech", video="camera")
media("room-server", publish="speech", subscribe="server")
media("room-none", publish="none")
# Срывы участников разведены на 300 мс: первый проваливает комнату, остальные отменены. Разом (-all) — гонка, кто заметит первым.
apart = "&apart=300"
media("room-silent", ms=14000, mode="silent", extra=apart)
media("room-drop", mode="drop", extra=apart)
media("room-bye", mode="bye", extra=apart)
media("room-denied", mode="denied", extra=apart)
media("room-500", extra="&status=500" + apart)
media("room-empty", extra="&empty=1" + apart)
media("room-drop-all", mode="drop")
media("room-bye-all", mode="bye")
media("room-refresh", ms=14000, extra="&ttl=10")

#!/usr/bin/env python3
"""Вход с кодом (1.26) против настоящего Keycloak путём LOAD/ → движок → сводка.
KEYCLOAK=/w/ext/keycloak/keycloak-26.0.7 EDGE=/w/edge python3 oracle/auth/code.py ./loadgen"""
import base64, collections, hashlib, http.server, json, os, socket, subprocess, sys, tempfile, threading, time, urllib.parse, urllib.request
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import *
def failed(s): (x,) = s["workflows"][0]["failed_at"]; return (x["step"].removeprefix("buy_").rsplit("_", 1)[0], x["count"])
HOME = os.environ.get("KEYCLOAK", "/w/ext/keycloak/keycloak-26.0.7")
with socket.socket() as s: s.bind(("127.0.0.1", 0)); PORT = s.getsockname()[1]
AT = f"http://127.0.0.1:{PORT}"
REALM = {"realm": "load", "enabled": True, "sslRequired": "none",
    "clients": [{"clientId": "shop", "publicClient": True, "enabled": True, "standardFlowEnabled": True, "redirectUris": ["http://shop.test/*"], "attributes": {"pkce.code.challenge.method": "S256"}}],
    "users": [{"username": f"u{i}", "enabled": True, "email": f"u{i}@shop.test", "emailVerified": True, "firstName": "U", "lastName": "N", "credentials": [{"type": "password", "value": f"p-{i}"}]} for i in range(20)]}
work = tempfile.mkdtemp(); json.dump(REALM, open(f"{work}/load-realm.json", "w"))
os.makedirs(f"{HOME}/data/import", exist_ok=True); json.dump(REALM, open(f"{HOME}/data/import/load-realm.json", "w"))
kc = subprocess.Popen([f"{HOME}/bin/kc.sh", "start-dev", "--import-realm", f"--http-port={PORT}", "--http-host=127.0.0.1", "--db=dev-mem"], stdout=open(f"{work}/log", "w"), stderr=subprocess.STDOUT, start_new_session=True)
def flow(bad_state=False):
    q = lambda **x: [{"name": k, "in": "query", "value": v} for k, v in x.items()]
    o = "$steps.%s.outputs.%s"
    return [
        step("authorize", "/realms/load/protocol/openid-connect/auth", parameters=q(response_type="code", client_id="shop", redirect_uri="http://shop.test/cb", scope="openid", state="$inputs.pkce#/state", nonce="$inputs.pkce#/nonce", code_challenge="$inputs.pkce#/challenge", code_challenge_method="$inputs.pkce#/method")),
        step("login", "/realms/load/login-actions/authenticate", method="post", successCriteria=[{"condition": "$statusCode == 302"}],
            load={"redirects": "off", "form": {"from": "$steps.authorize", "selector": "form#kc-form-login", "fields": {"username": "$inputs.user#/name", "password": "$inputs.user#/word"}}},
            outputs={"code": {"context": "$response.header.Location", "transform": [{"url": {"param": "code"}}]}, "state": {"context": "$response.header.Location", "transform": [{"url": {"param": "state"}}]}}),
        step("token", "/realms/load/protocol/openid-connect/token", method="post", requestBody={"contentType": "application/x-www-form-urlencoded", "payload": "grant_type=authorization_code&client_id=shop&redirect_uri=http%3A%2F%2Fshop.test%2Fcb&code={$steps.login.outputs.code}&code_verifier={$inputs.pkce#/" + ("challenge" if bad_state else "verifier") + "}"},
            successCriteria=[{"condition": "$statusCode == 200"}, {"condition": "$response.body#/token_type == 'Bearer'"}], outputs={"access": "$response.body#/access_token"})]
INPUTS = {"pkce": {"kind": "pkce"}, "user": {"kind": "row", "data": "users", "order": "random"}}
def go(t, rows, **x):
    d = folder(flow(**x), data={"users": "data/users.csv"}, inputs=INPUTS, files={"data/users.csv": "name,word\n" + "".join(f"{a},{b}\n" for a, b in rows)})
    return run(d, AT, t, "--rps", "5", "--duration", "6s")
try:
    for _ in range(120):
        try: urllib.request.urlopen(f"{AT}/realms/load/.well-known/openid-configuration", timeout=2).read(); break
        except OSError: time.sleep(1)
    else: raise SystemExit(open(f"{work}/log").read()[-3000:])
    good = [(f"u{i}", f"p-{i}") for i in range(20)]
    for t in (1, 4):
        s, text = go(t, good); same(f"вход: форма, код, токен, потоков {t} {s['workflows'][0].get('failed_at')} {s.get('failures')} {json.dumps(s['workflows'])[:1500] if not s['requests'] else ''}"[:2400], (s["requests"], s["failed_rate"]), (90, 0))
        s, _ = go(t, good, bad_state=True); same(f"чужой verifier: Keycloak отказывает, потоков {t}", failed(s), ("token", 30))
        s, _ = go(t, [("u1", "wrong")]); same(f"неверный пароль: кода нет, потоков {t}", failed(s), ("login", 30))
finally:
    os.killpg(kc.pid, 15); kc.wait(60)

# Чужой отказ и неповторяемость: сервер, который отвечает сам.
seen, lock = [], threading.Lock()
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def do_GET(self):
        path, _, q = self.path.partition("?")
        if path == "/deny": self.send_response(302); self.send_header("Location", "http://shop.test/cb?error=access_denied"); self.send_header("Content-Length", "0"); self.end_headers(); return
        with lock: seen.append(dict(urllib.parse.parse_qsl(q)))
        self.send_response(200); self.send_header("Content-Length", "2"); self.end_headers(); self.wfile.write(b"ok")
class S(http.server.ThreadingHTTPServer): request_queue_size = 512; daemon_threads = True
server = S(("127.0.0.1", 0), H); threading.Thread(target=server.serve_forever, daemon=True).start(); OWN = f"http://127.0.0.1:{server.server_port}"
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
F = ("verifier", "challenge", "method", "state", "nonce")
for t in (1, 4):
    seen.clear(); d = folder([step("ok", parameters=[{"name": k, "in": "query", "value": f"$inputs.pkce#/{k}"} for k in F])], inputs={"pkce": {"kind": "pkce"}})
    s, text = run(d, OWN, t, "--rps", "1000", "--duration", "10s")
    same(f"не повторяются, потоков {t}", (len(seen) >= 9900, *[len({x[k] for x in seen}) == len(seen) for k in ("verifier", "state", "nonce")]), (True,) * 4)
    same(f"вид, потоков {t}", {(len(x["verifier"]), len(x["state"]), len(x["nonce"]), x["method"], x["challenge"] == b64(hashlib.sha256(x["verifier"].encode()).digest())) for x in seen}, {(43, 22, 22, "S256", True)})
    s, _ = run(folder([step("deny", successCriteria=[{"condition": "$statusCode == 302"}], load={"redirects": "off"}, outputs={"code": {"context": "$response.header.Location", "transform": [{"url": {"param": "code"}}]}})]), OWN, t, "--rps", "20", "--duration", "1s")
    same(f"error=access_denied: кода нет, потоков {t}", (s["workflows"][0]["failed_at"], [list(f["reasons"]) for f in s["failures"]]), ([{"step": "deny", "count": 20}], [["check"]]))
c, text = check(folder([step("ok", parameters=[{"name": "a", "in": "query", "value": "$inputs.pkce#/chalenge"}])], inputs={"pkce": {"kind": "pkce"}})); same("check: опечатка в поле", (c != 0, "#/challenge" in text), (True, True))
done()

"""8.16: свой сертификат у каждого пользователя — настоящий nginx, папка LOAD/, сводка. certs.py LOADGEN"""
import collections, csv, datetime, io, os, sys, time
sys.path[:0] = [os.path.join(os.path.dirname(__file__), p) for p in ("..", "../http", "../voice")]
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from nginx import *
from loadfolder import *
import loadfolder
now = datetime.datetime.now(datetime.timezone.utc)
P = serialization
def pem(k): return k.private_bytes(P.Encoding.PEM, P.PrivateFormat.PKCS8, P.NoEncryption()).decode()
def cert(cn, key, issuer, by, serial, days=30, ca=False):
    return x509.CertificateBuilder().subject_name(x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, cn)])).issuer_name(issuer).public_key(key.public_key()).serial_number(serial).not_valid_before(now - datetime.timedelta(60)).not_valid_after(now + datetime.timedelta(days)).add_extension(x509.BasicConstraints(ca, None), True).sign(by, hashes.SHA256())
root = ec.generate_private_key(ec.SECP256R1()); name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "ca")]); ca = cert("ca", root, name, root, 1, ca=True)
work = tempfile.mkdtemp(); os.chmod(work, 0o755); open(work + "/ca.pem", "wb").write(ca.public_bytes(P.Encoding.PEM))
def pair(i, **x): k = ec.generate_private_key(ec.SECP256R1()); return [f"user{i}", cert(f"user{i}", k, name, root, 1000 + i, **x).public_bytes(P.Encoding.PEM).decode(), pem(k)]
def table(rows):
    f = tempfile.mkstemp(suffix=".csv")[1]; t = io.StringIO(); csv.writer(t).writerows([["login", "cert", "key"], *rows]); open(f, "w").write(t.getvalue()); return f
def load(order, columns=("login", "cert", "key"), source="$inputs.who", steps=None, block={}, user=False, setup=False, **x):
    flow = {"workflowId": "buy", "inputs": {"type": "object", "properties": {"who": {"type": "object"}}}, "steps": [step("ok"), step("more")], "x-capacitylab-load": {"user": {"keep": ["cookies", "connections"]}}}
    if setup: flow["x-capacitylab-load"]["userSetup"] = {"steps": [{**step("ok"), "stepId": "enter"}]}
    return folder(steps or [step("ok"), step("more")], workflows=[flow] if user else None, inputs={"who": {"kind": "row", "data": "certs", "order": order, **x}}, block={"connections": {"clientCertificate": source}, **block}, front={"secretData": {"certs": {"columns": list(columns)}}})
pairs = [pair(i) for i in range(100)]; TRUST = ["--ca-cert", f"{tmp}/ca.pem"]
FAST = ["--rps", "100", "--duration", "10s"]
with serving_with(conf=f"ssl_client_certificate {work}/ca.pem; ssl_verify_client on;") as n:
    for t in (1, 4):
        f = table(pairs)
        s, text = run(load("sequential"), n.url, t, *FAST, *TRUST, "--secret-data", f"certs={f}")
        rows = n.rows(); own = collections.Counter(int(r[5], 16) - 1000 for r in rows)
        same(f"100 пар, 1000 итераций по 2 запроса, потоков {t}", (s["requests"], s["failed_rate"], len(own), set(own.values())), (2000, 0, 100, {20}))
        if s["failed_rate"] or not s["requests"]: print(json.dumps(s.get("failures"))[:600], json.dumps(s.get("generator_errors"))[:600], json.dumps(s["workflows"])[:900], text[-900:])
        # Соединение принадлежит одному сертификату: второй запрос шёл по своему.
        same(f"новых соединений не больше пар × итераций, потоков {t}", len([r for r in rows if r[0] == "1"]) <= 1000, True)
        secret = pairs[7][2].split("\n")[1]
        same(f"ключей нет в выводе и сводке, потоков {t}", (secret in text, secret in json.dumps(s), pairs[7][1].split("\n")[1] in json.dumps(s)), (False,) * 3)
        s, text = run(load("shuffle", scope="user", block={"model": {"kind": "closed", "users": 20, "maxRate": 200, "think": "100ms-100ms"}}, user=True), n.url, t, "--duration", "2s", *TRUST, "--secret-data", f"certs={f}")
        rows = n.rows(); same(f"сертификат на пользователя: соединений столько же, сколько людей, потоков {t}", (s["failed_rate"], len([r for r in rows if r[0] == "1"]), len({r[5] for r in rows})), (0, 20, 20))
        s, text = run(load("shuffle", scope="user", block={"model": {"kind": "closed", "users": 20, "maxRate": 200, "think": "100ms-100ms"}}, user=True, setup=True), n.url, t, "--duration", "2s", *TRUST, "--secret-data", f"certs={f}")
        rows = n.rows(); same(f"вход пользователя идёт по его же сертификату, потоков {t}", (s["failed_rate"], (s.get("user_setup") or {}).get("failed", 0), len({r[5] for r in rows}), s["requests"] > 100), (0, 0, 20, True)); print(text[-400:] if s["failed_rate"] or s["requests"] < 100 else "")
    def refused(what, d, rows, *words, flags=FAST):
        p = cli("run", d, "--target", n.url, *flags, *TRUST, "--secret-data", f"certs={table(rows)}", "--summary", work + "/no.json"); text = p.stdout + p.stderr
        same(what, (p.returncode != 0, len(n.rows()), [w for w in words if w not in text], "PRIVATE" in text), (True, 0, [], False)) or print(text[-600:] if any(w not in text for w in words) else "")
    for t in (1, 4):
        s, text = run(load("once"), n.url, t, *FAST, *TRUST, "--secret-data", f"certs={table(pairs[:50])}")
        own = collections.Counter(r[5] for r in n.rows()); same(f"50 пар по одному разу: лишние итерации не начаты, об этом сказано, потоков {t}", (len(own), set(own.values()), "certs" in text and "50" in text), (50, {2}, True)); print(text[-500:])
    refused("ключ чужой: строка 3", load("sequential"), [*pairs[:2], [*pairs[2][:2], pairs[3][2]], *pairs[4:9]], "row 3", "does not belong")
    refused("не PEM: строка 2", load("sequential"), [pairs[0], ["x", "not-a-cert", "not-a-key"]], "row 2")
    refused("просрочен: строка 1", load("sequential"), [pair(200, days=-1)], "row 1", "expired")
    many = [pair(i) for i in range(10_000)]; f = table(many)
    for t in (1, 4):
        began = time.time(); s, _ = run(load("sequential"), n.url, t, "--rps", "10", "--duration", "1s", *TRUST, "--secret-data", f"certs={f}"); n.rows()
        took = time.time() - began; same(f"10 000 пар: весь запуск {took:.1f} с вместе с секундой нагрузки, потоков {t}", (s["failed_rate"], took < 6), (0, True))
c, text = check(load("sequential", columns=("login", "cert"))); same("check: нет столбца key", (c != 0, "`cert` and `key`" in text), (True, True))
c, text = check(load("sequential", source="$inputs.nobody")); same("check: нет входа", (c != 0, "clientCertificate" in text), (True, True))
c, text = check(load("sequential")); same("check: годная папка", c, 0); print(text[-300:] if c else "")
done()

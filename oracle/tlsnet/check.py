"""TLS плана на живом движке: check.py LOADGEN [случай…]. Сверка — с журналом nginx и с OpenSSL: сервером, x509 и его журналом ключей."""
import os, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../http"))
from stand import *
from nginx import *

def visits(target, rate=100, dur=2, tls=None, more=None, **x):
    """Каждая итерация — своё соединение."""
    return plan([flow([step()], [ph(dur=dur, rate=rate)], connections="per-iteration", **x)], target=target, **({"tls": tls} if tls else {}), **(more or {}))

# tls-net.tls-versions, tls-net.key-groups
@check
@threads
def agreed(n):
    """Версия, шифр и группа сводки — те же, что записал сервер."""
    with serving_with(conf="ssl_ecdh_curve X25519MLKEM768:X25519:prime256v1:secp521r1;") as ng:
        for tls, want in (({}, "X25519"), ({"groups": ["X25519MLKEM768", "X25519"]}, "X25519MLKEM768"), ({"max": "1.2", "groups": ["P-521", "P-256"]}, "P-521"), ({"min": "1.3", "ciphers": ["TLS_CHACHA20_POLY1305_SHA256"], "groups": ["P-256"]}, "P-256")):
            s = run(visits(ng.url, tls=tls), threads=n); rows = ng.fresh()
            same("соединения", (len(rows), sum(r["connections"] for r in s["tls_connections"])), (200, 200))
            [r] = s["tls_connections"]; same("версия", {x[2] for x in rows}, {"TLSv" + r["version"]}); same("группа", r["group"], want)
            curve = {x[4] for x in rows}; same("группа у nginx", curve, {{"P-521": "secp521r1", "P-256": "prime256v1", "X25519MLKEM768": "0x11ec"}.get(want, want)})
            if tls.get("ciphers"): same("шифр", {x[3] for x in rows}, {r["cipher"]})
@check
def refused():
    for tls, why in (({"min": "1.4"}, "min"), ({"groups": ["X448"]}, "known: X25519MLKEM768"), ({"ciphers": ["TLS_AES_128_GCM_SHA256"]}, "no cipher of TLS 1.2"), ({"zero": 1}, "unknown field")):
        refuses(visits("https://localhost:1", tls=tls), why)
    with serving_with(protocols="TLSv1.2") as ng:
        s = run(visits(ng.url, tls={"min": "1.3"}, dur=1)); same("код", faults(s), {("tls", "tls"): 100})

# tls-net.session-resumption
@check
@threads
def resumed(n):
    """Возобновлённых столько, сколько увидел nginx; без настройки — ни одного."""
    for version in ("TLSv1.2", "TLSv1.3"):
        with serving_with(protocols=version) as ng:
            for on in (True, False):
                s = run(visits(ng.url, tls={"resume": on}), threads=n); got = collections.Counter(x[1] for x in ng.fresh()); h = s["tls_handshakes"]
                same(f"{version} {on}", (h["resumed"], h["full"]), (got["r"], got["."])); same("всего", h["resumed"] + h["full"], 200)
                if on and h["full"] > 20: raise AssertionError(f"{version}: полных {h['full']}")
                if on: same("время", set(h) , {"full", "resumed", "full_ms", "resumed_ms"})
@check
@threads
def rotated(n):
    """Сервер сменил ключ билетов посреди прогона: снова полные рукопожатия, ошибок нет."""
    with serving_with() as ng:
        t = threading.Timer(1.5, ng.rotate); t.start()
        s = run(visits(ng.url, dur=3, tls={"resume": True}), threads=n); got = collections.Counter(x[1] for x in ng.fresh()); h = s["tls_handshakes"]
        same("ошибки", (s["failed_rate"], faults(s)), (0, {})); same("счёт", (h["resumed"], h["full"]), (got["r"], got["."]))
        if h["full"] < 2 or h["resumed"] < 200: raise AssertionError(str(h))
@check
@threads
def own_tickets(n):
    """У пользователя с памятью билеты свои: у нового человека первое соединение — полное рукопожатие."""
    with serving_with() as ng:
        users = {"arrivals": {"kind": "closed", "maxRateMilli": 10**8, "thinkMinMs": 50, "thinkMaxMs": 50, "rampUpSeconds": 0, "holdSeconds": 2}, "maxInFlight": 4, "user": {"keep": ["cookies"]}}
        s = run(visits(ng.url, tls={"resume": True}, rate=4, **users), threads=n); h = s["tls_handshakes"]; got = collections.Counter(x[1] for x in ng.fresh())
        same("полных по одному на человека", h["full"], 4); same("nginx", (got["."], got["r"]), (4, h["resumed"]))
        if h["resumed"] < 40: raise AssertionError(str(h))

# tls-net.certificate-info
def x509(*a): return subprocess.run(["openssl", "x509", "-noout", *a], check=True, capture_output=True, text=True).stdout.strip()
@check
@threads
def certificate(n):
    leaf("short", "DNS:localhost,DNS:a.test,IP:127.0.0.1", days="13"); leaf("long", "DNS:localhost", days="15")
    for name, warned in (("short", True), ("long", False)):
        port = listen(tls=context(cert=name)); s = run(visits(f"https://localhost:{port}", dur=1), threads=n); [c] = s["certificates"]
        path = f"{tmp}/{name}.pem"; same("host", c["host"], f"localhost:{port}")
        same("subject", c["subject"], x509("-subject", "-nameopt", "RFC2253", "-in", path).removeprefix("subject=")); same("issuer", c["issuer"], x509("-issuer", "-nameopt", "RFC2253", "-in", path).removeprefix("issuer="))
        same("срок", c["not_after"].replace("T", " "), x509("-enddate", "-dateopt", "iso_8601", "-in", path).removeprefix("notAfter="))
        same("имена", ["DNS:" + x if not x[0].isdigit() else "IP Address:" + x for x in c["names"]], [x.strip() for x in x509("-ext", "subjectAltName", "-in", path).split("\n", 1)[1].split(",")])
        same("дней", c["days_left"] in ((12, 13) if warned else (14, 15)), True); same("цепочка", c["chain_len"], 1)
        same("предупреждение", [w["code"] for w in s.get("warnings", [])], ["certificate_expires"] if warned else [])
    root("alien"); leaf("wrong", "DNS:elsewhere.test", ca="alien"); port = listen(tls=context(cert="wrong"))
    s = run(visits(f"https://localhost:{port}", dur=1, more={"insecureSkipTLSVerify": True}), threads=n); same("не проверен", s["certificates"][0].get("unverified"), True)

# debug.tls-keylog
@check
@threads
def keylog(n):
    """Файл ключей — тот же, что у OpenSSL: сервер ведёт свой."""
    for version in ("-tls1_2", "-tls1_3"):
        for resume in (False, True):
            port = free(); theirs, mine = f"{tmp}/theirs{port}", f"{tmp}/mine{port}"
            server = subprocess.Popen(["openssl", "s_server", "-accept", str(port), "-www", version, "-cert", f"{tmp}/server.pem", "-key", f"{tmp}/server.key", "-keylogfile", theirs], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                up(port); _, code, _, err = runs(visits(f"https://localhost:{port}", rate=20, dur=1, tls={"resume": resume}), threads=n, args=("--tls-keylog", mine))[0]
            finally: server.terminate(); server.wait()
            lines = lambda p: sorted({x for x in open(p).read().split("\n") if x and x[0] != "#" and not x.startswith("EXPORTER")})
            if lines(mine) != lines(theirs): raise AssertionError(f"{version} возобновление {resume}: строк {len(lines(mine))}, у OpenSSL {len(lines(theirs))}, общих {len(set(lines(mine)) & set(lines(theirs)))}")
            same("строк", len(lines(mine)), 20 * (1 if version == "-tls1_2" else 4)); same("права", oct(os.stat(mine).st_mode & 0o777), "0o600"); same("предупреждений", err.count("holds the TLS keys"), 2)
main(sys.argv[2:])

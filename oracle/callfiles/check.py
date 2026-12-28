"""Сокеты звонков — файлы генератора: их нехватка названа до старта, а посреди прогона не становится ошибкой цели.
Сорок адресов: проверок ICE больше, чем агент держит в пути, и прогон обязан кончиться сам.
Запуск: check.py ДВИЖОК [shortage] [many]; в WORK лежит рядом bin/sfu (oracle/calls/main.go). Нужны права на unshare."""
import json, os, socket, subprocess, sys, tempfile, time
B = os.path.abspath(sys.argv[1]); HERE = os.path.dirname(os.path.abspath(__file__)); WORK = os.path.abspath(os.environ.get("WORK") or tempfile.mkdtemp())
SFU = os.environ.get("SFU") or os.path.join(WORK, "..", "bin", "sfu"); PORT = 19500
if "INSIDE" not in os.environ:
    # Своя сеть с восемью адресами: участник комнаты открывает по сокету UDP на адрес в каждую сторону.
    net = "ip link set lo up; ip link add d0 type dummy; ip link set d0 up; for i in $(seq 8); do ip addr add 10.98.0.$i/24 dev d0; done; exec \"$@\""
    sys.exit(subprocess.run(["unshare", "-n", "bash", "-c", net, "sh", sys.executable, os.path.abspath(__file__), *sys.argv[1:]], env={**os.environ, "INSIDE": "1", "WORK": WORK}).returncode)
tmp = tempfile.mkdtemp(dir=WORK)
for args in (["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", "ca.key", "-out", "ca.pem", "-days", "30", "-subj", "/CN=calls-ca"],
             ["req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", "cert.key", "-out", "cert.csr", "-subj", "/CN=localhost"],
             ["x509", "-req", "-in", "cert.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-days", "30", "-out", "cert.pem", "-extfile", "ext"]):
    open(f"{tmp}/ext", "w").write("subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth")
    subprocess.run(["openssl", *args], cwd=tmp, check=True, capture_output=True)
os.environ["SPEECH"] = os.environ.get("SPEECH") or os.path.join(WORK, "..", "edge/stand/voice/clips/speech.ogg")
subprocess.run([sys.executable, f"{HERE}/../calls/plans.py", f"{tmp}/plans", str(PORT), "10.98.0.1"], check=True)
sfu = subprocess.Popen([SFU, str(PORT), f"{tmp}/cert.pem", f"{tmp}/cert.key"], stderr=open(f"{tmp}/sfu.log", "w"), preexec_fn=lambda: __import__("resource").setrlimit(7, (65535, 65535)))

def run(most, wrap, threads):
    """Комнаты по три участника, одна в секунду; `most` — предел мест, `wrap` — чем ограничены файлы."""
    p = json.load(open(f"{tmp}/plans/room-tone.json")); p["workflows"][0]["maxInFlight"] = most; json.dump(p, open(f"{tmp}/plan.json", "w"))
    if os.path.exists(f"{tmp}/out.json"): os.remove(f"{tmp}/out.json")
    r = subprocess.run([*wrap, B, "run", "--plan", f"{tmp}/plan.json", "--summary", f"{tmp}/out.json", "--ca-cert", f"{tmp}/ca.pem"], capture_output=True, text=True, timeout=90, env={**os.environ, "LOADGEN_THREADS": str(threads), "SSL_CERT_FILE": f"{tmp}/ca.pem"})
    return r, json.load(open(f"{tmp}/out.json")) if os.path.exists(f"{tmp}/out.json") else {}
def reasons(s): return {x: n for f in s.get("failures", []) for x, n in f.get("reasons", {}).items()}

try:
    for _ in range(50):
        try: socket.create_connection(("127.0.0.1", PORT), 1).close(); break
        except OSError: time.sleep(.1)
    # 30 мест: 30 соединений, по сигналингу и 2 × 8 сокетов на место, 64 своих. Предел прогона раньше называл только 94.
    if not sys.argv[2:]:
        r, _ = run(30, ["prlimit", "--nofile=600:600"], 1); need = 30 + 30 * 17 + 64
        assert r.returncode != 0 and "files_limit" in r.stderr and f"needs {need} open files" in r.stderr, r.stderr
        print("same refused")
    for threads in (1, 4) if sys.argv[2:] != ["many"] else ():
        r, s = run(96, [], threads); assert s["requests"] > 0 and not s.get("generator_errors") and not reasons(s), (r.stderr[-500:], s.get("generator_errors"), reasons(s))
        # Предел падает на ходу: сокетов хватает соединениям, но не звонкам.
        r, s = run(96, ["sh", "-c", 'me=$$; (sleep 1; prlimit --pid $me --nofile=200:200) & exec "$@"', "sh"], threads)
        own = {x["code"]: x["count"] for x in s.get("generator_errors", [])}; told = json.dumps(s.get("media", {}).get("failed", {}))
        assert own.get("generator_files", 0) > 0 and "media" not in reasons(s) and "generator" not in told, (threads, own, reasons(s), told, r.stderr[-500:])

        print("same shortage, потоков", threads, own, "причины цели", reasons(s), "медиа", told)
    if sys.argv[2:] != ["shortage"]:
        for i in range(9, 41): subprocess.run(["ip", "addr", "add", f"10.98.0.{i}/24", "dev", "d0"], check=True)
        # Ответов ICE нет, как за закрытым брандмауэром: проверки копятся до предела агента.
        subprocess.run(["iptables", "-A", "INPUT", "-p", "udp", "-j", "DROP"], check=True)
        for threads in (1, 4):
            began = time.time(); r, s = run(96, [], threads); took = time.time() - began
            m = s["media"]
            assert s["requests"] > 0 and m["participants"] > 0 and m["packets"] == 0 and took < 60, (r.returncode, took, m, r.stderr[-500:])
            print(f"same many, потоков {threads}, адресов 40, UDP закрыт, {took:.0f} с, участников", m["participants"], "пакетов", m["packets"])
finally: sfu.kill(); sfu.wait()

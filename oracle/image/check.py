"""Движок в пустом корне: check.py ДВИЖОК [случай…]. Корень только для чтения, пользователь 65532, сети наружу нет.
Для статического файла — ещё состав пустого образа и суммы (FILES=папка от image/build.sh). Обычному движку в корень кладутся три библиотеки, как в image/Dockerfile."""
import os, shutil, socket, struct, subprocess, sys, threading, time
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(HERE, "../http"))
from stand import *

STATIC = b"/ld-linux" not in open(B, "rb").read(4096) and b"/ld-musl" not in open(B, "rb").read(4096)
R = f"{tmp}/root"; os.chmod(tmp, 0o755)
if STATIC:
    for d in ("etc/ssl/certs", "proc", "out", "in"): os.makedirs(f"{R}/{d}")
    shutil.copy(B, f"{R}/loadgen"); shutil.copy("/etc/ssl/certs/ca-certificates.crt", f"{R}/etc/ssl/certs/")
else:
    subprocess.run(["bash", f"{HERE}/../../image/root.sh", B, R], check=True); os.makedirs(f"{R}/out"); os.makedirs(f"{R}/in"); os.link(f"{R}/usr/bin/capacitylab-engine", f"{R}/loadgen")
os.chmod(f"{R}/loadgen", 0o755); out = f"{tmp}/out"; os.makedirs(out); os.chown(out, 65532, 65532); given = f"{tmp}/in"; os.makedirs(given)
def boxed(*args, threads=1, volume=True, resolv="", timeout=60):
    """То же, что `docker run --read-only --user 65532`: /out — том, /in — только чтение, /tmp нет."""
    open(f"{R}/etc/resolv.conf", "w").write(resolv); open(f"{R}/etc/hosts", "w").write("127.0.0.1 localhost\n")
    script = f"""mount --bind {R} {R} && mount --bind {given} {R}/in && {f"mount --bind {out} {R}/out &&" if volume else ""} mount -t proc proc {R}/proc && mount -o remount,bind,ro {R} && exec chroot --userspec=65532:65532 --groups= {R} /loadgen "$@" """
    return subprocess.run(["unshare", "-m", "sh", "-c", script, "sh", *args], capture_output=True, text=True, timeout=timeout, env={"LOADGEN_THREADS": str(threads), "PATH": os.environ["PATH"]})
def given_plan(p, name="plan.json"): open(f"{given}/{name}", "w").write(json.dumps(p)); return f"/in/{name}"
def summary(name="s.json"): return json.load(open(f"{out}/{name}"))

@check
def bare():
    """`version` без тома, без сети и без единого файла рядом; для статического — `ldd`, размер, суммы и порченый байт."""
    r = boxed("version", volume=False); same("version", (r.returncode, r.stdout.startswith("capacitylab-engine ")), (0, True)); print("  ", r.stdout.strip())
    if not STATIC: print("   файл не статический: ldd, суммы и состав не проверялись"); return
    l = subprocess.run(["ldd", B], capture_output=True, text=True); same("ldd", "not a dynamic executable" in l.stdout + l.stderr, True)
    files = os.environ.get("FILES")
    if not files: print("   суммы не проверялись: нет FILES"); return
    [sums] = [f for f in os.listdir(files) if f.endswith(".SHA256SUMS")]; copy = f"{tmp}/files"; shutil.copytree(files, copy); verify = lambda: subprocess.run(["sha256sum", "-c", "--quiet", sums], cwd=copy, capture_output=True, text=True)
    same("суммы", verify().returncode, 0); own = next(l.split()[1] for l in open(f"{copy}/{sums}") if hashlib.sha256(open(B, "rb").read()).hexdigest() in l)
    with open(f"{copy}/{own}", "r+b") as f: f.seek(1000); b = f.read(1); f.seek(1000); f.write(bytes([b[0] ^ 1]))
    bad = verify(); same("порченый байт", (bad.returncode, f"{own}: FAILED" in bad.stdout), (1, True))
    box = json.load(open(f"{files}/{own}.spdx.json")); same("состав назван", {"blood:tls", "blood:http", "vendor:vtls", "musl", "ca-certificates.crt"} <= {p["name"] for p in box["packages"]}, True); print("   пакетов в составе", len(box["packages"]), "| байт", os.path.getsize(B))
@check
@threads
def readonly(n):
    """Прогон с томом для сводки; без тома — отказ до первого соединения."""
    p = given_plan(simple(rate=50, dur=2)); reqs.clear(); conns.clear()
    r = boxed("run", "--plan", p, "--summary", "/s.json", volume=False, threads=n); print("  ", r.stderr.strip()[-200:]); same("без тома", (r.returncode, "read-only file system" in r.stderr, len(conns)), (2, True, 0))
    r = boxed("run", "--plan", p, "--summary", "/out/s.json", threads=n); same("с томом", (r.returncode, summary()["requests"], len(reqs), sorted(os.listdir(out))), (0, 100, 100, ["s.json"]))
@check
@threads
def trust(n):
    """Свой корень смонтирован файлом: `--ca-cert`; без него — отказ в доверии, а не падение."""
    shutil.copy(f"{tmp}/ca.pem", f"{given}/ca.pem"); os.chmod(f"{given}/ca.pem", 0o644); p = given_plan(simple(target=f"https://localhost:{tls_port}", rate=20, dur=1))
    r = boxed("run", "--plan", p, "--summary", "/out/s.json", "--ca-cert", "/in/ca.pem", threads=n); same("с корнем", (r.returncode, summary()["failed_rate"]), (0, 0))
    r = boxed("run", "--plan", p, "--summary", "/out/s.json", threads=n); same("без корня", summary()["failed_rate"], 1)

class Names:
    """Сервер имён на 127.0.0.N:53: `say(имя, вид)` → список адресов, код ошибки или None (молчит). Длиннее 512 байт — обрезка и TCP."""
    def __init__(self, ip, say):
        self.ip, self.say, self.asked, self.tcp = ip, say, [], 0; self.u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); self.u.bind((ip, 53)); self.t = socket.socket(); self.t.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); self.t.bind((ip, 53)); self.t.listen()
        self.asks = threading.Thread(target=self.udp, daemon=True); self.asks.start(); threading.Thread(target=self.over_tcp, daemon=True).start()
    def reply(self, q):
        name, i = [], 12
        while q[i]: name.append(q[i + 1:i + 1 + q[i]].decode()); i += q[i] + 1
        end = i + 5; kind = struct.unpack(">H", q[i + 1:i + 3])[0]; name = ".".join(name); self.asked.append((name, kind)); got = self.say(name, kind)
        if got is None: return None
        code, ips = (got, []) if isinstance(got, int) else (0, got if kind == 1 else [])
        return q[:2] + struct.pack(">HHHHH", 0x8180 | code, 1, len(ips), 0, 0) + q[12:end] + b"".join(b"\xc0\x0c\0\x01\0\x01" + struct.pack(">IH", 60, 4) + socket.inet_aton(x) for x in ips)
    def udp(self):
        while True:
            try: q, who = self.u.recvfrom(4096)
            except OSError: return
            if not q: return
            a = self.reply(q)
            if a and len(a) > 512: i = q.index(b"\0", 12) + 5; a = q[:2] + struct.pack(">HHHHH", 0x8380, 1, 0, 0, 0) + q[12:i]
            if a: self.u.sendto(a, who)
    def over_tcp(self):
        while True:
            try: c, _ = self.t.accept()
            except OSError: return
            self.tcp += 1
            # glibc шлёт A и AAAA в одно соединение.
            while len(n := c.recv(2, socket.MSG_WAITALL)) == 2:
                a = self.reply(c.recv(struct.unpack(">H", n)[0], socket.MSG_WAITALL)); c.sendall(struct.pack(">H", len(a)) + a) if a else None
            c.close()
    def stop(self):
        # Порт держит и ждущий поток: сперва он выходит, потом сокет закрывается.
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM).sendto(b"", (self.ip, 53)); self.asks.join(5); self.u.close(); self.t.shutdown(socket.SHUT_RDWR); self.t.close()
@check
@threads
def resolver(n):
    """Имена через /etc/resolv.conf: ответ длиннее 512 байт, `search`, молчащий и сломанный первый сервер, отказ первого."""
    every = listen(host="0.0.0.0")
    def ask(host, one, two=None, extra=""):
        made = [Names("127.0.0.53", one), *([Names("127.0.0.54", two)] if two else [])]; time.sleep(.05)
        try:
            p = given_plan(simple(target=f"http://{host}:{every}", rate=5, dur=1)); t = time.time()
            r = boxed("run", "--plan", p, "--summary", "/out/s.json", threads=n, resolv="".join(f"nameserver {m.ip}\n" for m in made) + extra); took = time.time() - t
            s = summary(); return s["failed_rate"], [len(m.asked) for m in made], made[0], took
        finally: [m.stop() for m in made]
    only = lambda name, ips: lambda asked, kind: ips if asked == name else 3
    many = [f"127.0.1.{i}" for i in range(1, 61)]
    failed, _, m, _ = ask("big.corp", only("big.corp", many)); same("60 адресов", (failed, m.tcp > 0), (0, True))
    failed, _, m, _ = ask("one", only("one.team.corp", ["127.0.0.1"]), extra="search other.corp team.corp\n"); same("search", failed, 0); print("   search спрошено:", sorted({x[0] for x in m.asked}))
    ok = only("a.corp", ["127.0.0.1"])
    failed, asked, _, took = ask("a.corp", lambda *_: None, ok); same("первый молчит", failed, 0); print(f"   первый молчит: {took:.1f} с, вопросов {asked}")
    failed, asked, _, took = ask("a.corp", lambda *_: 2, ok); same("первый сломан", failed, 0); print(f"   первый сломан: {took:.1f} с, вопросов {asked}")
    failed, asked, _, _ = ask("a.corp", lambda *_: 3, ok); print(f"   первый говорит «нет такого имени»: провалов {failed}, вопросов {asked}")
main(sys.argv[2:])

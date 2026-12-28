"""Свои серверы имён на живом движке: dns.py LOADGEN [случай…]. Настоящие dnsmasq и unbound, сверка с dig; молчание, подделки и мусор — свой сервер."""
import os, random, re, socket, struct, subprocess, sys, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../http"))
from stand import *
from nginx import free

BIG = [f"127.0.1.{i}" for i in range(1, 61)]
def dig(port, name, kind="A"): return sorted(x for x in subprocess.run(["dig", "+short", "+tries=1", "+time=2", "-p", str(port), "@127.0.0.1", name, kind], capture_output=True, text=True).stdout.split() if not x.endswith("."))
def ready(port, name):
    for _ in range(100):
        if dig(port, name): return
        time.sleep(.05)
    raise AssertionError(f"сервер имён на {port} не поднялся")
class Dnsmasq:
    def __init__(self, change="127.0.0.1"):
        self.port, self.dir = free(), tempfile.mkdtemp(dir=tmp); os.chmod(tmp, 0o755); os.chmod(self.dir, 0o755); self.start(change)
    def start(self, change):
        big = "\n".join(f"{a} big.corp" for a in BIG); open(f"{self.dir}/hosts", "w").write(f"127.0.0.1 one.corp\n127.0.0.1 both.corp\n::1 both.corp\n::1 six.corp\n{change} change.corp\n{big}\n"); os.chmod(f"{self.dir}/hosts", 0o644)
        self.p = subprocess.Popen(["dnsmasq", "-k", "-C", "/dev/null", "-R", "-h", "-H", f"{self.dir}/hosts", "-p", str(self.port), "-i", "lo", "--bind-interfaces", "--local=/corp/", "--cname=alias.corp,one.corp", "-T", "2", "-u", "root", "-q", f"--log-facility={self.dir}/log"], stderr=subprocess.DEVNULL); ready(self.port, "one.corp")
    def change(self, to): self.stop(); self.start(to)
    def asked(self): return re.findall(r"query\[(\w+)\] (\S+)", open(f"{self.dir}/log").read())
    def stop(self): self.p.terminate(); self.p.wait()
class Unbound:
    def __init__(self):
        self.port, self.dir = free(), tempfile.mkdtemp(dir=tmp); big = "\n".join(f'  local-data: "big.corp. 60 A {a}"' for a in BIG)
        open(f"{self.dir}/conf", "w").write(f'''server:
  interface: 127.0.0.1@{self.port}
  access-control: 127.0.0.0/8 allow
  username: ""
  chroot: ""
  pidfile: ""
  use-syslog: no
  do-daemonize: no
  max-udp-size: 512
  local-zone: "corp." static
  local-data: "one.corp. 60 A 127.0.0.1"
  local-data: "both.corp. 60 A 127.0.0.1"
  local-data: "both.corp. 60 AAAA ::1"
  local-data: "six.corp. 60 AAAA ::1"
{big}
''')
        self.p = subprocess.Popen(["unbound", "-c", f"{self.dir}/conf"], stderr=subprocess.DEVNULL); ready(self.port, "one.corp")
    def stop(self): self.p.terminate(); self.p.wait()
class Own:
    """Свой сервер: `say(вопрос, откуда, сокет)` отвечает как хочет; порты спросивших — в `ports`, номера — в `ids`."""
    def __init__(self, say):
        self.s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); self.s.bind(("127.0.0.1", 0)); self.port = self.s.getsockname()[1]; self.ports, self.ids, self.at = [], [], []
        def loop():
            while True:
                try: q, who = self.s.recvfrom(4096)
                except OSError: return
                self.ports.append(who[1]); self.ids.append(q[:2]); self.at.append(time.time()); say(q, who, self.s)
        threading.Thread(target=loop, daemon=True).start()
    def stop(self): self.s.close()
def kind(q): return q[-3]
def reply(q, ip="127.0.0.1", ttl=60, id=None, code=0, question=None):
    a = b"" if code or kind(q) != 1 else b"\xc0\x0c\0\x01\0\x01" + struct.pack(">IH", ttl, 4) + socket.inet_aton(ip)
    return (id or q[:2]) + struct.pack(">HHHHH", 0x8180 | code, 1, 1 if a else 0, 0, 0) + (question or q[12:]) + a
class using:
    def __init__(self, *made): self.made = made
    def __enter__(self): return self.made[0] if len(self.made) == 1 else self.made
    def __exit__(self, *_): [m.stop() for m in self.made]
def at(*servers): return [f"127.0.0.1:{s if isinstance(s, int) else s.port}" for s in servers]
def named(host, *servers, rate=10, dur=1, to=None, more=None, **dns): return simple(target=f"http://{host}:{to or port}", rate=rate, dur=dur, more={"dns": {"servers": at(*servers), **dns}, **(more or {})})
six = listen(host="::1")

@check
@threads
def real(n):
    """Каждое имя: движок ходит туда же, куда ведёт dig."""
    with using(Dnsmasq(), Unbound()) as made:
        for s_ in made:
            who = type(s_).__name__
            for host, to in (("one.corp", port), ("both.corp", port), ("six.corp", six), *((("alias.corp", port),) if who == "Dnsmasq" else ())):
                want = dig(s_.port, host) + dig(s_.port, host, "AAAA"); s = run(named(host, s_, to=to), threads=n)
                same(f"{who} {host}", (s["requests"], s["failed_rate"], {r.h("host") for r in reqs}), (10, 0, {f"{host}:{to}"}))
                got = {r.conn.sock[0] for r in reqs}; same(f"{who} {host}: адреса", got <= set(want) and bool(got), True)
            s = run(named("none.corp", s_), threads=n); same(f"{who}: нет имени", faults(s), {("dns_not_found", "dns"): 10})
@check
@threads
def large(n):
    """60 адресов в 512 байт не влезают: ответ добирается по TCP целиком."""
    with using(Unbound()) as u:
        same("dig видит обрезку", "truncated" in subprocess.run(["dig", "+bufsize=512", "+noedns", "-p", str(u.port), "@127.0.0.1", "big.corp"], capture_output=True, text=True).stdout.lower(), True); same("у dig 60", dig(u.port, "big.corp"), sorted(BIG))
        every = listen(host="0.0.0.0"); s = run(plan([flow([step()], [ph(dur=1, rate=120)], connections="per-iteration")], target=f"http://big.corp:{every}", dns={"servers": at(u), "select": "roundRobin"}), threads=n)
        same("дошло", (s["requests"], s["failed_rate"]), (120, 0)); got = {r.conn.sock[0] for r in reqs}
        # Каждый поток идёт по кругу сам: у одного — все 60, у четырёх по 30 соединений очереди перекрываются. В 512 байт входит 29 адресов.
        same("адреса", (got <= set(BIG), len(got) == 60 if n == 1 else len(got) > 29), (True, True))
@check
@threads
def silent(n):
    """Первый молчит — второй через 5 с; SERVFAIL и закрытый порт передают вопрос сразу; NXDOMAIN — нет."""
    good = lambda q, w, s: s.sendto(reply(q), w); mute = lambda q, w, s: None
    with using(Own(mute), Own(good), Own(lambda q, w, s: s.sendto(reply(q, code=2), w)), Own(lambda q, w, s: s.sendto(reply(q, code=3), w))) as (quiet, fine, broken, missing):
        s = run(named("a.corp", quiet, fine, rate=1, dur=1), threads=n); near("второй спрошен через", fine.at[0] - quiet.at[0], 5, .4); same("дошло", (s["failed_rate"], len(quiet.ids)), (0, 2))
        fine.at.clear(); s = run(named("a.corp", broken, free(), fine), threads=n); same("после SERVFAIL и отказа порта", (s["failed_rate"], s["requests"]), (0, 10)); near("сразу", fine.at[0] - broken.at[0], 0, .3)
        fine.ids.clear(); s = run(named("a.corp", missing, fine), threads=n); same("NXDOMAIN", (faults(s), fine.ids), ({("dns_not_found", "dns"): 10}, []))
        s = run(named("a.corp", broken), threads=n); same("все сломаны", faults(s), {("dns_failed", "dns"): 10})
        s = run(simple(target=f"http://a.corp:{port}", rate=1, more={"dns": {"servers": at(quiet)}}), threads=n); same("все молчат", faults(s), {("dns_timeout", "dns"): 1})
@check
@threads
def forged(n):
    """Чужой номер, вопрос и адрес не принимаются; настоящий ответ после них — да. Порты и номера не повторяются."""
    other = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); other.bind(("127.0.0.1", 0)); BAD = "127.0.0.9"
    def say(q, w, s):
        s.sendto(reply(q, BAD, id=bytes([q[0] ^ 1, q[1]])), w); s.sendto(reply(q, BAD, question=b"\x01b" + q[14:]), w); other.sendto(reply(q, BAD), w)
        time.sleep(.05); s.sendto(reply(q), w)
    with using(Own(say)) as own:
        s = run(plan([flow([step()], [ph(dur=2, rate=20)], connections="per-iteration")], target=f"http://a.corp:{port}", dns={"servers": at(own), "ttlMs": 0}), threads=n)
        same("дошло до настоящего", (s["requests"], s["failed_rate"], {r.conn.sock[0] for r in reqs}), (40, 0, {"127.0.0.1"})); assert len(own.ids) >= 20, len(own.ids)  # соединения, ждущие одно имя, делят вопрос
        assert len(set(own.ports)) > len(own.ports) * .9 and len(set(own.ids)) > len(own.ids) * .9, (len(own.ids), len(set(own.ports)), len(set(own.ids)))
@check
@threads
def garbage(n):
    """10 000 испорченных ответов: движок жив, а целый ответ после них принят."""
    rng = random.Random(7); sent = [0]
    def say(q, w, s):
        for _ in range(5000):
            b = bytearray(reply(q, "127.0.0.9")); b = bytearray(rng.randbytes(rng.randrange(600))) if rng.random() < .3 else b[:rng.randrange(len(b))]
            s.sendto(bytes(b), w); sent[0] += 1
        time.sleep(.1); s.sendto(reply(q), w)
    with using(Own(say)) as own:
        s = run(named("a.corp", own, rate=5), threads=n); same("дошло", (s["requests"], s["failed_rate"], sent[0] >= 10000), (5, 0, True))
@check
@threads
def record(n):
    """TTL записи 2 с: смена видна новым соединениям не позже 3 с."""
    listen(host="127.0.0.2", port=port) if not getattr(record, "two", 0) else None; record.two = 1
    with using(Dnsmasq()) as d:
        when = []; t = threading.Timer(3, lambda: (d.change("127.0.0.2"), when.append(time.time()))); start = time.time(); t.start()
        s = run(plan([flow([step()], [ph(dur=10, rate=20)], connections="per-iteration")], target=f"http://change.corp:{port}", dns={"servers": at(d), "ttlMs": "record"}), threads=n)
        same("оба адреса", {r.conn.sock[0] for r in reqs}, {"127.0.0.1", "127.0.0.2"}); same("ошибок", s["failed_rate"], 0)
        [seen_] = s["dns"]; same("одна смена", [c["addresses"] for c in seen_["changes"]], [["127.0.0.2"]]); late = start + seen_["changes"][0]["at_s"] - when[0]
        assert late <= 3, f"новый адрес через {late:.1f} с"
        assert 3 * n <= seen_["lookups"] <= 7 * n, seen_
@check
@threads
def apart(n):
    """/etc/hosts и search не читаются; негодный план отвергнут."""
    with using(Dnsmasq()) as d:
        s = run(named("only.host", d), threads=n, prefix=names(only_host="127.0.0.1")); same("hosts не читается", s["failed_rate"], 1)
        same("вопросы те же", {q for q in d.asked() if "one" not in q[1]}, {("A", "only.host"), ("AAAA", "only.host")})
    if n == 1:
        for dns, why in (({"servers": ["ns.corp"]}, "is not an IP address"), ({"servers": ["127.0.0.1"] * 5}, "at most 4"), ({"ttlMs": "record"}, "needs dns.servers")): refuses(simple(more={"dns": dns}), why)
main(sys.argv[2:])

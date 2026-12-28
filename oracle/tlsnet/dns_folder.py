"""`dns.servers` путём LOAD/ → движок → сводка: EDGE=/w/edge python3 oracle/tlsnet/dns_folder.py ./loadgen. Настоящий dnsmasq."""
import http, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import loadfolder as lf
from loadfolder import folder, step, run, check
sys.argv = [sys.argv[0], sys.argv[1], "nothing"]
p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dns.py"); ns = {"__file__": p, "__name__": "dns"}; exec(compile(open(p).read().replace("main(sys.argv[2:])", ""), "dns.py", "exec"), ns)
same = lf.same; to = f"http://one.corp:{ns['port']}"
with ns["using"](ns["Dnsmasq"]()) as d:
    for t in (1, 4):
        block = {"dns": {"servers": [f"127.0.0.1:{d.port}"], "ttl": "record"}}
        s, out = run(folder([step("ok")], block=block), to, t, "--rps", "10", "--duration", "3s")
        same(f"потоков {t}", (s["requests"], s["failed_rate"], [(x["host"], x["failures"]) for x in s["dns"]]), (30, 0, [("one.corp", 0)]))
        s, out = run(folder([step("ok")]), to, t, "--rps", "10", "--duration", "1s"); same(f"без серверов, потоков {t}", (s["failed_rate"], [x["code"] for f in s["failures"] for x in f["transport"]]), (1, ["dns_not_found"]))
for name, x, why in (("имя вместо адреса", {"servers": ["ns.corp"]}, "is an IP address"), ("срок без серверов", {"ttl": "record"}, "needs `servers`"), ("облако", {"servers": ["127.0.0.1"]}, "dns_servers_not_allowed")):
    code, text = check(folder([step("ok")], block={"dns": x})); same(name, (why in text, (code == 0) == (name == "облако")) if why in text else text[-600:], (True, True))
lf.done()

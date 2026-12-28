"""Каналы gRPC (4.10): channels.py ./loadgen [случаи]; окружение — как у check.py. Сервер — net/http на Go по h2c: предел потоков, GOAWAY, разбор кадров клиента."""
import json, os, subprocess, urllib.request
os.environ.setdefault("EDGE_DIR", os.environ.get("EDGE", ""))
import check as c
from check import B, check, load, rpc, same, tmp, true, with_testing

def ask(path, body=None): return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{c.ports['h1c']}{path}", data=body), timeout=10).read().decode()
def seen(): return json.loads(ask("/channels"))
def ran(pool, server, threads=1, flags=("--rps", "100", "--duration", "1s"), host="127.0.0.1", more={}, change=lambda p: p, **block):
    port = ask(f"/channels?{server}", b""); seen()
    p = change(load(f"http://{host}:{port}", [rpc()], with_testing(), workload={"sources": {"target": {"connections": pool}}, **block}, flags=flags)); true("requires", "rpc.grpc-channels" in p["requires"], p["requires"])
    names = [f"{tmp}/channels.{x}" for x in ("json", "sum")]; json.dump(p, open(names[0], "w")); os.path.exists(names[1]) and os.remove(names[1])
    r = subprocess.run([B, "run", "--plan", names[0], "--summary", names[1], "--run-id", "same"], capture_output=True, text=True, env={**os.environ, "LOADGEN_LOCK": "off", "LOADGEN_THREADS": str(threads)}, timeout=120)
    if not os.path.exists(names[1]): raise AssertionError((r.returncode, r.stderr[-1500:]))
    s = json.load(open(names[1])); same(f"потоков {threads}: ошибок нет", s.get("failures"), None); return s, seen()

@check
def load_stream_limit():
    """Предел 10 потоков, 2 канала, 100 вызовов разом: `wait` — 2 соединения и 80 ждали, `dial` — 10 соединений."""
    for threads in (1, 4):
        for limit, conns, waited in (("wait", 2, 80), ("dial", 10, None)):
            s, got = ran({"channels": 2, "onStreamLimit": limit}, "limit=10&hold=1200ms", threads)
            same(f"{threads} {limit}", (s["requests"], sum(got["Calls"].values()), sum(got["Conns"].values()), s["connections"]["opened"], s["connections"].get("stream_waited")), (100, 100, conns, conns, waited))
            if waited: true(f"{threads}: ожидание в `blocked`", "blocked" in json.dumps(s["operations"][0]), s["operations"][0])

@check
def load_spread():
    """Три адреса одного имени, `roundRobin`, 6 каналов: по 2 соединения и вызовы поровну."""
    for threads in (1, 4):
        s, got = ran({"channels": 6}, "limit=100&hold=5ms", threads, ("--rps", "600", "--duration", "4s"), "shop.test", dns={"select": "roundRobin"}, hosts={"shop.test": ["127.0.0.1", "127.0.0.2", "127.0.0.3"]})
        same(f"{threads}: соединений всего", sum(got["Conns"].values()), 6); mean = s["requests"] / 3
        if threads == 1: same("по 2 на адрес", sorted(got["Conns"].values()), [2, 2, 2]); true("вызовы поровну", all(abs(n - mean) <= mean * 0.05 for n in got["Calls"].values()), got)

@check
def load_two_parts():
    """Две части прогона вместе держат те же каналы."""
    total = 0
    for part in ("0:1/2", "1/2:1"):
        def half(p): p["executionSegment"] = part; p["executionSegmentSequence"] = "0,1/2,1"; return p
        for_part = ran({"channels": 6}, "limit=100&hold=5ms", 4, ("--rps", "400", "--duration", "2s"), change=half)[1]; total += sum(for_part["Conns"].values())
    same("соединений", total, 6)

@check
def load_goaway():
    """GOAWAY каждые 100 вызовов соединения: новые вызовы идут на другое, ошибок нет."""
    for threads in (1, 4):
        s, got = ran({"channels": 4}, "limit=100&each=100&hold=5ms", threads, ("--rps", "500", "--duration", "4s"))
        same(f"{threads}: вызовов", sum(got["Calls"].values()), s["requests"]); true(f"{threads}: GOAWAY", 15 <= s["connections"]["goaway"] <= 20 and s["connections"]["goaway"] <= s["connections"]["opened"], s["connections"])

@check
def load_goaway_waiting():
    """GOAWAY, пока идёт долгий вызов: ждущие потока открывают другое соединение сразу, а не после его конца. Пять вызовов по секунде: 2,2 с у последнего вместо 4,2."""
    for threads in (1, 4):
        s, got = ran({"channels": 1, "onStreamLimit": "wait"}, "limit=1&each=1&hold=1s&early=1", threads, ("--rps", "5", "--duration", "1s"))
        same(f"{threads}: вызовов", sum(got["Calls"].values()), s["requests"]); true(f"{threads}: никто не ждал чужого конца", s["latency_ms"]["max"] < 2700, s["latency_ms"])

@check
def load_ping():
    """PING раз в 10 с виден серверу, пока открыт вызов; без вызовов его нет."""
    s, got = ran({"channels": 1, "keepAlive": "10s"}, "limit=100&hold=25s", 1, ("--rps", "1", "--duration", "1s")); same("за 25 с вызова", (got["Pings"], got["Quiet"]), (2, 0))
    s, got = ran({"channels": 1, "keepAlive": "10s"}, "limit=100&hold=1ms", 1, ("--rps", "1", "--duration", "24s")); same("короткие вызовы: в простое PING нет", got["Quiet"], 0)

if __name__ == "__main__":
    import letters
    letters.main("__main__")

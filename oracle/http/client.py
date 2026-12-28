"""Обрыв запроса клиентом и `Expect: 100-continue` на живом движке: client.py LOADGEN [случай…]."""
import resource, socket, subprocess
from stand import *

left = []  # мс от запроса до закрытия соединения клиентом
@route("/stall")
async def stall(req, rep):
    if isinstance(rep, H2): return await asyncio.sleep(2) or await rep.send()
    try: await asyncio.wait_for(req.reader.read(), 2)
    except asyncio.TimeoutError: return await rep.send()
    left.append((now() - req.at) * 1000); rep.close()
def cut(lo, hi=None, share=None): return {"abort": {"minMs": lo, "maxMs": hi or lo, **({"share": share} if share else {})}}
def row(s, name="ok"): return next(o for o in s["operations"] if o["operation"] == name)

@check
@threads
def abort_all(n):
    """Цель отвечает через 2 с, клиент уходит через 500 мс: ошибок нет, обрыв виден цели вовремя, HTTP/2 служит дальше."""
    after = step("b", operation="next")
    for name, target, x in (("HTTP/1.1", HTTP, {}), ("HTTP/2", HTTPS, {"connections": "h2-multiplex"})):
        never = [{"left": "$statusCode", "op": "==", "right": 418}]
        left.clear(); first = step(http=cut(500), successCriteria=never, outputs={"n": "$response.body#/id"})
        s = run(plan([flow([first, after], [ph(dur=1, rate=10)], **x)], ops=[op(path="/stall"), op("next", "/next")], target=target), threads=n)
        same(f"{name}: итог", (row(s)["requests"], row(s)["aborted"], s["requests"], s["failed_rate"], faults(s), reasons(s), "target_stop" in s), (10, 10, 20, 0, {}, {}, False))
        same(f"{name}: следующий шаг", (row(s, "next")["requests"], "aborted" in row(s, "next"), len([r for r in reqs if r.path == "/next"])), (10, False, 10))
        same(f"{name}: времени у оборванных нет", row(s)["latency_ms"]["med"], 0)
        if target == HTTP:
            same(f"{name}: обрывов у цели", len(left), 10)
            for t in left: near(f"{name}: миг обрыва", t, 500, 30)
        else: same("HTTP/2: сброшены потоки, соединение на поток генератора", (sum(len(c.resets) for c in conns), {code for c in conns for _, code in c.resets}, len(conns) <= n), (10, {8}, True))

@check
@threads
def abort_share(n):
    """Каждый десятый из 10 000; ответ раньше срока — обычный."""
    s = run(simple(cut(60, share=.1), rate=1000, dur=10, parameters=q(ms="120")), threads=n)
    near("доля", row(s)["aborted"], 1000, 100); same("остальное", (s["requests"] + lost(s), s["failed_rate"]), (10000, 0))
    s = run(simple(cut(1000)), threads=n)
    same("успели", (row(s).get("aborted"), s["requests"], s["failed_rate"]), (None, 10, 0))

@check
def abort_spread():
    """Случайный миг — во всём отрезке."""
    left.clear(); run(simple(cut(100, 700), [op(path="/stall")], rate=50)); took = sorted(left)
    near("раньше всех", took[0], 120, 50); near("позже всех", took[-1], 680, 50); near("середина", took[25], 400, 120)

# Expect: 100-continue
BIG = 10 * 1024 * 1024
got = []  # байт тела до решения сервера, байт после, мс от заголовков до тела
async def agree(req, rep):
    """`ms` — когда ответить 100; `final` — сразу итоговый ответ; без них молчим."""
    r, at = req.reader, now()
    if req.h("expect") is None: return False
    if "final" in req.q:
        await rep.head(int(req.q["final"]), [("content-type", "text/plain")], 0)
        if req.q["final"] == "417": reqs.append(req)
        left = 0
        # curl после отказа ждёт, что закроет сервер.
        try:
            while b := await asyncio.wait_for(r.read(1 << 20), .5): left += len(b)
        except asyncio.TimeoutError: pass
        got.append((0, left, 0)); return True
    if "ms" in req.q: await asyncio.sleep(int(req.q["ms"]) / 1000)
    early = len(r._buffer)
    if "ms" in req.q: await rep.raw(b"HTTP/1.1 100 Continue\r\n\r\n")
    while not r._buffer and not r.at_eof(): await asyncio.sleep(.002)
    got.append((early, 0, (now() - at) * 1000)); return False
routes[("head", "/up")] = agree

def BODY(size, want=200): return [op(path="/up", method="POST", expectedStatuses=[want], headers={"Content-Type": "text/plain"}, body={"kind": "text", "value": "x" * size})]

@check
@threads
def expect(n):
    """Согласие, молчание, отказ до тела и 417."""
    got.clear(); s = run(simple({"expectContinue": {"afterMs": 2000}}, BODY(1000), parameters=q(ms="200")), threads=n)
    same("100: тело ждало", ([e for e, _, _ in got], s["failed_rate"], {len(r.body) for r in reqs}), ([0] * 10, 0, {1000}))
    for _, _, t in got: near("100: тело сразу после согласия", t, 200, 40)
    got.clear(); s = run(simple({"expectContinue": {"afterMs": 1000}}, BODY(1000)), threads=n)
    for _, _, t in got: near("молчание: тело через секунду", t, 1000, 40)
    same("молчание", (len(got), s["failed_rate"], {r.h("expect") for r in reqs}), (10, 0, {"100-continue"})); near("ожидание — в `send`", s["timing_ms"]["send"]["med"], 1000, 40)
    got.clear(); s = run(simple({"expectContinue": {"afterMs": 1000}}, BODY(BIG, 413), rate=5, parameters=q(final="413")), threads=n)
    same("413 до тела", ([x for _, x, _ in got], s["failed_rate"], len(conns), row(s)["traffic"].get("body_out", 0)), ([0] * 5, 0, 5, 0))
    got.clear(); s = run(simple({"expectContinue": {"afterMs": 1000}}, BODY(1000), parameters=q(final="417")), threads=n)
    same("417: повтор без заголовка", (row(s)["resent"], s["requests"], s["failed_rate"], sorted(collections.Counter(r.h("expect") for r in reqs).items(), key=str)), ({"stale": 0, "refused": 0, "expect": 10}, 10, 0, [("100-continue", 10), (None, 10)]))


async def agree2(req, rep):
    """То же для HTTP/2: ответ на заголовки, пока тело не пришло."""
    if req.h("expect") is None: return
    if "final" in req.q: await rep.send(int(req.q["final"]), [], b""); return
    if "ms" in req.q: await asyncio.sleep(int(req.q["ms"]) / 1000); rep.link.c.send_headers(rep.stream, [(":status", "100")]); await rep.link.flush()
routes[("head2", "/up")] = agree2
@check
@threads
def expect_h2(n):
    """HTTP/2: то же, соединение служит дальше."""
    def go(wait, size, want=200, rate=10, **query): return run(plan([flow([step(http={"expectContinue": {"afterMs": wait}}, parameters=q(**query))], [ph(rate=rate)], connections="h2-multiplex")], ops=BODY(size, want), target=HTTPS), threads=n)
    s = go(2000, 1000, ms="200"); same("100", (s["failed_rate"], {len(r.body) for r in reqs}, len(conns) <= n), (0, {1000}, True))
    for r in reqs: near("100: тело после согласия", (r.data_at - r.at) * 1000, 200, 40)
    s = go(1000, 1000); same("молчание", (s["failed_rate"], len(reqs)), (0, 10))
    for r in reqs: near("молчание: через секунду", (r.data_at - r.at) * 1000, 1000, 40)
    s = go(1000, BIG, 413, 5, final="413"); same("413 до тела", (s["failed_rate"], len(reqs), sum(c.data for c in conns), len(conns) <= n), (0, 0, 0, True))
    s = go(1000, 1000, final="417"); same("417", (row(s)["resent"], s["failed_rate"], len(reqs), {r.h("expect") for r in reqs}, len(conns) <= n), ({"stale": 0, "refused": 0, "expect": 10}, 0, 10, {None}, True))

@check
def expect_curl():
    """curl на том же сервере ведёт себя так же."""
    def curl(query):
        reqs.clear(); conns.clear(); got.clear(); f = f"{tmp}/big"; open(f, "wb").write(b"x" * BIG)
        subprocess.run(["curl", "-s", "-o", "/dev/null", "--expect100-timeout", "1", "-H", "Expect: 100-continue", "--data-binary", f"@{f}", f"{HTTP}/up?{query}"], check=False)
        return [(e, x) for e, x, _ in got], got[0][2]
    same("413", curl("final=413")[0], [(0, 0)]); near("молчание", curl("")[1], 1000, 60)
    print("  417: curl повторил:", (curl("final=417"), [r.h("expect") for r in reqs]))

# Медленная сеть
def line(down=100_000_000, up=100_000_000, rtt=0, name="own", weight=1): return {"name": name, "weight": weight, "downBps": down, "upBps": up, "rttMs": rtt}
def slow(*shares): return {"network": list(shares)}
def each(p): return {**p, "workflows": [{**w, "connections": "per-iteration"} for w in p["workflows"]]}
MB = 1_000_000

@check
@threads
def network_speed(n):
    """1 МБ вниз при 1,6 Мбит/с — 5 с, вверх при 750 кбит/с — 10,7 с; HTTP/1.1 и HTTP/2; малый ответ тоже небесплатен."""
    for name, target in (("HTTP/1.1", HTTP), ("HTTPS, HTTP/2", HTTPS)):
        s = run(simple(slow(line(1_600_000, 750_000)), target=target, rate=3, parameters=q(size=str(MB)), timeoutMilliseconds=30000), threads=n)
        same(f"{name}: вниз", s["failed_rate"], 0); near(f"{name}: вниз, мс", s["latency_ms"]["med"], 5000, 300)
        s = run(simple(slow(line(1_600_000, 750_000)), BODY(MB), target=target, rate=2, timeoutMilliseconds=30000), threads=n)
        same(f"{name}: вверх", (s["failed_rate"], {len(r.body) for r in reqs}), (0, {MB})); near(f"{name}: вверх, мс", s["latency_ms"]["med"], 10700, 600)
        s = run(simple(slow(line(1_600_000)), target=target, parameters=q(size="10000")), threads=n)
        near(f"{name}: 10 КБ, мс", s["latency_ms"]["med"], 51, 15)

@check
@threads
def network_rtt(n):
    """Оборот виден отдельно: порог 50 мс по задержке цели пройден; срок шага его считает."""
    for name, target, trips in (("HTTP/1.1", HTTP, 2), ("TLS 1.3", HTTPS, 3)):
        s = run(each(simple(slow(line(rtt=150)), target=target, parameters=q(ms="10"))), threads=n)
        near(f"{name}: задержка цели", s["latency_ms"]["p95"], 12, 12); near(f"{name}: добавлено", row(s)["network"]["delay_ms"]["med"], 150 * trips, 8); same(f"{name}: доля", row(s)["network"]["profiles"], {"own": 10})
    s = run(simple(slow(line(rtt=600)), timeoutMilliseconds=500), threads=n); same("срок", faults(s), {("timeout", "receive"): 10}); near("срок, мс", s["latency_ms"]["med"], 500, 20)
    s = run(each(plan([flow([step(http=slow(line(rtt=100))), step("b", operation="next", http=slow(line(rtt=100)))])], ops=[op(), op("next", "/next")])), threads=n)
    near("второй запрос — один оборот", row(s, "next")["network"]["delay_ms"]["med"], 100, 5); same("соединений", len(conns), 10)

@check
@threads
def network_shares(n):
    """70/30 на 10 000 итераций; сеть одна на всю итерацию."""
    both = slow(line(name="4g", weight=70, rtt=1), line(name="3g", weight=30, rtt=2))
    s = run(plan([flow([step(http=both), step("b", operation="next", http=both)], [ph(dur=10, rate=1000)])], ops=[op(), op("next", "/next")]), threads=n)
    got = row(s)["network"]["profiles"]; near("доля 4g", got["4g"] / 10000, .7, .02); same("сумма", sum(got.values()), 10000)
    same("обе — одной сетью", row(s, "next")["network"]["profiles"], got)

@check
def network_idle():
    """2000 медленных соединений ждут цель: цикл не крутится вхолостую."""
    spent = []
    for http in (None, slow(line(1_600_000, 750_000, 150))):
        before = resource.getrusage(resource.RUSAGE_CHILDREN); s = run(plan([flow([step(**({"http": http} if http else {}), parameters=q(ms="8000"))], [ph(rate=2000)], drainSeconds=15)]))
        after = resource.getrusage(resource.RUSAGE_CHILDREN); spent.append(after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime); same("ответы", (s["requests"], s["failed_rate"]), (2000, 0))
    print("  CPU без сети и с ней, с:", [round(x, 2) for x in spent])
    if spent[1] > spent[0] * 1.3 + .3: raise AssertionError(f"процессор {spent}")

# Память под тела ответов
MIB = 1 << 20
async def pour(rep, size, pause=0, first=0):
    """Большой JSON кусками: сервер не держит его целиком. `pause` — тишина после `first` байт."""
    await rep.head(200, [("content-type", "application/json")], size); await rep.data(b'{"id":7,"x":"'); left, part = size - 15, b"x" * 65536
    while left:
        k = min(left, len(part)); await rep.data(part[:k]); left -= k
        if pause and size - left >= first: await asyncio.sleep(pause); pause = 0
    await rep.data(b'"}'); await rep.end()
@route("/big")
async def big(req, rep):
    # Цель на той же машине: её очереди отправки не должны занять память TCP, которая у ядра одна на всех.
    if isinstance(rep, H1):
        own = rep.w.get_extra_info("socket"); own.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)
        own.setsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1400)  # как в сети: 64-КиБ сегменты петли ждали бы отложенных подтверждений
    await pour(rep, int(req.q["size"]), float(req.q.get("pause", 0)), int(req.q.get("first", 0)))
def BIGS(size, **kw): return {"operation": "big", "parameters": q(size=str(size), **{k: str(v) for k, v in kw.items() if k in ("pause", "first")}), "outputs": {"n": "$response.body#/id"}, "timeoutMilliseconds": kw.get("timeout", 120000)}
OPS = [op("big", "/big", maxResponseBytes=16 * MIB), op("next", "/next")]
def lost(s): return s.get("unsent_dispatch", 0) + s.get("unsent_slot", 0)  # машина занята стендом: старт не успел
def held(s): return {c["code"] for st in s["stages"] for c in st.get("causes", [])}

@check
@threads
def memory_limit(n):
    """2000 ответов по 5 МиБ разом при пределе 256 МиБ. Сама итерация с соединением стоит около 70 КБ и без тела."""
    s = run(plan([flow([step(**BIGS(5 * MIB))], [ph(dur=1, rate=2000)], drainSeconds=120)], ops=OPS), threads=n, args=("--response-memory", str(256 * MIB)))
    m = s["response_memory"]; print("  ", open("/proc/net/sockstat").read().split("\n")[1]) or print("  ", n, m, "RSS", s["generator"]["rss_max_mb"], faults(s), reasons(s))
    same("все дошли", (s["requests"] + lost(s), s["failed_rate"], m["limit"]), (2000, 0, 256 * MIB))
    same("память", (s["generator"]["rss_max_mb"] <= 256 + 150 + 2000 * .07, m["paused_ms"] > 0, m["paused_reads"] > 0, m["peak"] <= (256 + 40) * MIB), (True, True, True, True))
    same("секунды помечены", ("response_memory" in held(s), s["generator"]["invalid_seconds"] > 0), (True, True))

@check
@threads
def memory_h2(n):
    """HTTP/2: большие ответы ждут места, мелкие по тому же соединению идут; тело больше предела дочитано."""
    wide = {"connections": "h2-multiplex"}
    s = run(plan([flow([step(**BIGS(3 * MIB, pause=.5, first=MIB))], [ph(dur=1, rate=12)], id="a", maxInFlight=500, **wide), flow([step(operation="next")], [ph(dur=3, rate=50)], id="b", maxInFlight=500, **wide)], ops=OPS, target=HTTPS), threads=n, args=("--response-memory", str(MIB)))
    same("итог", (row(s, "big")["requests"], row(s, "next")["requests"], s["failed_rate"], s["response_memory"]["paused_reads"] > 0), (12, 150, 0, True))
    near("мелкие", row(s, "next")["latency_ms"]["p95"], 0, 100)

@check
def memory_timeout():
    """Срок вышел, пока ответ ждал места, — вина генератора, а не цели."""
    s = run(plan([flow([step(**BIGS(3 * MIB, pause=3, first=2 * MIB))], [ph(dur=1, rate=1)], id="a", maxInFlight=500), flow([step(operation="next"), step("w", **BIGS(3 * MIB, timeout=1000))], [ph(dur=1, rate=5)], id="b", maxInFlight=500)], ops=OPS), args=("--response-memory", str(MIB)))
    same("причина", (faults(s), [e["code"] for e in s.get("generator_errors", [])]), ({}, ["generator_memory"]))

@check
def memory_quiet():
    """Без нехватки сводка молчит; предел меньше мебибайта — отказ."""
    same("поля нет", "response_memory" in run(simple()), False)
    same("поле с флагом", run(simple(outputs={"n": "$response.body#/id"}), args=("--response-memory", str(64 * MIB)))["response_memory"]["paused_reads"], 0)
    s, code, out, err = runs(simple(), args=("--response-memory", "5"))[0]; same("отказ", (code != 0, "at least 1048576" in out + err), (True, True))

main(sys.argv[2:])

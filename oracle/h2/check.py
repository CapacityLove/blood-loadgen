"""HTTP/2 к целям на живом движке: check.py LOADGEN [случай…]. Соединения считают nginx и свой сервер, окна — их SETTINGS."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../http"))
from stand import *
from nginx import *

def many(target, n=6, rate=5, dur=2, path="/ok", http2=None, more=None, **x):
    """`n` запросов итерации разом: шаги ни от кого не зависят."""
    steps = [step(f"s{i}") for i in range(n)]
    return plan([flow(steps, [ph(dur=dur, rate=rate)], **{"connections": "per-iteration", "program": together(steps), **x})], ops=[op(path=path)], target=target, **({"pool": {"http2": http2}} if http2 else {}), **(more or {}))

# http.h2-learned
@check
@threads
def learned(n):
    """Со второй итерации потока одно соединение вместо шести; с `prior` — и в первой."""
    with serving_with(http2="on") as ng:
        for prior in (False, True):
            s = run(many(ng.url, http2={"prior": True} if prior else None), threads=n); opened = len(ng.fresh())
            same("запросов", (s["requests"], s["failed_rate"]), (60, 0))
            same("соединений по сводке", s["new_conns"], opened)
            # Память у каждого потока своя: первая итерация каждого открывает шесть.
            if not (opened == 10 if prior else 10 < opened <= 10 + 5 * n): raise AssertionError(f"соединений {opened} при prior={prior}, потоков {n}")
@check
@threads
def fallen_back(n):
    """Сервер посреди прогона перешёл на HTTP/1.1: ошибок нет, соединений снова по шесть, ждать никто не остался."""
    import threading
    with serving_with(http2="on") as ng:
        def turn(): time.sleep(2); ng.reload(lambda c: c.replace("http2 on;", "http2 off;"))
        t = threading.Thread(target=turn); t.start(); s = run(many(ng.url, dur=5, http2={"prior": True}), threads=n); t.join(); rows = ng.rows()
        same("запросов", (s["requests"], s["failed_rate"]), (150, 0)); opened = sum(x[0] == "1" for x in rows)
        if not 75 < opened < 125: raise AssertionError(f"соединений {opened}: ждали около 10 + 15·6")
@check
def http1():
    """Цель без HTTP/2: `prior` ничего не ломает, у каждого запроса своё соединение."""
    port = listen(tls=context(alpn=("http/1.1",)))
    s = run(many(f"https://localhost:{port}", http2={"prior": True})); same("итог", (s["requests"], s["failed_rate"], len(conns)), (60, 0, 60))

# http.h2-tuning
@check
def windows():
    """Окна видны в SETTINGS и WINDOW_UPDATE; без настройки — прежние."""
    for tuning, want in ((None, (4_259_840, 16_777_216)), ({"streamWindow": 65535, "connectionWindow": 65535}, (65535, 65535)), ({"streamWindow": 6 << 20, "connectionWindow": 15 << 20}, (6 << 20, 15 << 20)), ({"streamWindow": 2**31 - 1, "connectionWindow": 2**31 - 1}, (2**31 - 1, 2**31 - 1))):
        s = run(many(HTTPS, n=1, dur=1, http2=tuning)); same("провалов", s["failed_rate"], 0); same(str(tuning), {c.windows for c in conns}, {want})
@check
def streams():
    """Предел потоков: сверх него — второе соединение; у предела сервера то же."""
    s = run(many(HTTPS, n=6, http2={"prior": True, "maxConcurrentStreams": 2}, dur=1)); same("свой предел", (s["failed_rate"], sorted({c.n for c in conns}), len(conns)), (0, [2], 15))
    # Лишние потоки nginx отвергает RST_STREAM(REFUSED_STREAM); файл отдаётся около 0,2 с, поэтому потоки живут разом.
    conf = f"http2_max_concurrent_streams 2; location /slow {{ alias {tmp}/slow; limit_rate 100k; limit_rate_after 1; }}"; open(f"{tmp}/slow", "w").write("x" * 30_000); os.chmod(f"{tmp}/slow", 0o644)
    with serving_with(http2="on", conf=conf) as ng:
        s = run(many(ng.url, n=6, dur=1, connections="shared", path="/slow")); same("предел сервера", (s["requests"], s["failed_rate"]), (30, 0)); print("  соединений", len(ng.fresh()))
@check
def slow_line():
    """Линия с оборотом 100 мс, 8 МиБ: окно 64 КиБ держит скорость, с обычным файл приходит вдвое быстрее; дальше упирается сама линия: у curl то же время."""
    line = "ip link set lo up; tc qdisc add dev lo root netem delay 50ms limit 100000; exec python3 " + " ".join([os.path.abspath(__file__), B, "_line"])
    got = subprocess.run(["unshare", "-n", "bash", "-c", line], capture_output=True, text=True, timeout=120); words = got.stdout.split()
    if got.returncode or len(words) != 2: raise AssertionError((got.stdout + got.stderr)[-600:])
    small, usual = map(float, words); print(f"  окно 64 КиБ {small:.0f} мс, обычное {usual:.0f} мс")
    if small < 8000 or usual * 2 > small: raise AssertionError(f"{small} и {usual} мс")
def _line():
    """Меряет в своей сети с задержкой: время ответа с окном 64 КиБ и с обычным."""
    open(f"{tmp}/big", "wb").write(b"x" * (8 << 20)); os.chmod(f"{tmp}/big", 0o644)
    with serving_with(http2="on", conf=f"location /big {{ alias {tmp}/big; }}") as ng:
        # Чужая нагрузка на машине время только прибавляет: у обычного окна берётся лучший замер из трёх.
        for tuning, times in (({"streamWindow": 65535, "connectionWindow": 65535}, 1), (None, 3)):
            took = []
            for _ in range(times):
                s = run(many(ng.url, n=1, rate=1, dur=1, path="/big", http2=tuning)); assert (s["requests"], s["failed_rate"]) == (1, 0), s.get("failures")
                took.append(s["latency_ms"]["med"])
            print(min(took), flush=True)
@check
def bad_tuning():
    for tuning, why in (({"streamWindow": 65534}, "65535"), ({"connectionWindow": 2**31}, "2147483647"), ({"maxConcurrentStreams": 0}, "1 to 1000"), ({"maxConcurrentStreams": 1001}, "1 to 1000"), ({"frame": 1}, "frame")):
        refuses(many(HTTPS, http2=tuning), why)

if sys.argv[2:] == ["_line"]: _line()
else: main(sys.argv[2:])

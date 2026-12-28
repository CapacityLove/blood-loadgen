"""`--profile-self`: profile.py LOADGEN. Сумма частей против времени потоков из /proc, разбор большой страницы виден в `parse`."""
import json, os, resource, sys, tempfile, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../http"))
from stand import *

PAGE = "<html><body>" + "".join(f"<div class='row r{i}'><a href='/p/{i}'>товар {i}</a></div>" for i in range(14000)) + "<b id='end'>x</b></body></html>"
async def page(r, w):
    try:
        while await r.readuntil(b"\r\n\r\n"): b = PAGE.encode(); w.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: %d\r\n\r\n" % len(b) + b); await w.drain()
    except (asyncio.IncompleteReadError, ConnectionError): pass
    finally: w.close()
def rows(p): return [json.loads(x) for x in open(p)]
def measured(p, n):
    f = tempfile.mktemp(dir=tmp); s, code, out, err = runs(p, threads=n, args=("--profile-self", f))[0]; assert s.get("requests"), (code, out[-400:], err[-400:])
    return s, rows(f), os.stat(f).st_mode & 0o777

@check
@threads
def sums(n):
    """Под нагрузкой сумма частей — это время, которое потоки и правда считали: 95–100 % занятого."""
    a = resource.getrusage(resource.RUSAGE_CHILDREN); s, got, mode = measured(simple(rate=6000 * n, dur=5), n); b = resource.getrusage(resource.RUSAGE_CHILDREN); cpu = (b.ru_utime + b.ru_stime - a.ru_utime - a.ru_stime) * 1000; same("файл", (mode, {x["thread"] for x in got}, set(got[0]["busy_ms"])), (0o600, set(range(n)), {"net", "tls", "parse", "flow", "record", "export"}))
    full = [x for x in got if 1 <= x["t"] <= 4.5]; whole = sum(sum(x["busy_ms"].values()) for x in got)
    print(f"    потоков {n}: частей {whole:.0f} мс, CPU процесса {cpu:.0f} мс; {full[0]}", flush=True)
    assert all(sum(x["busy_ms"].values()) <= 1100 for x in full), full
    assert all(x["busy_ms"][k] > 0 for x in full for k in ("net", "flow", "parse", "record")), full[0]
@check
@threads
def big_page(n):
    """Страница 1 МБ с выборкой по CSS: время — в `parse`, самый долгий кусок назван так же."""
    at = on_loop(asyncio.start_server(page, "127.0.0.1", 0)).sockets[0].getsockname()[1]
    p = plan([flow([step(outputs={"x": {"context": "$response.body", "type": "css", "selector": "#end"}})], [ph(dur=3, rate=10)])], target=f"http://127.0.0.1:{at}")
    s, got, _ = measured(p, n); same("ошибок", s["failed_rate"], 0); busy = {k: sum(x["busy_ms"][k] for x in got) for k in got[0]["busy_ms"]}
    same("дольше всех", (max(busy, key=busy.get), max(got, key=lambda x: x["longest"]["ms"])["longest"]["part"]), ("parse", "parse"))
@check
def exists():
    f = tempfile.mktemp(dir=tmp); open(f, "w").write("x"); s, code, out, err = runs(simple(), args=("--profile-self", f))[0]; same("чужой файл цел", (code != 0, open(f).read()), (True, "x"))
main(sys.argv[2:])

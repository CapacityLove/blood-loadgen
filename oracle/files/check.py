"""3.67, 3.34: файлы, которые прогон пишет по ходу. EDGE не нужен: python3 oracle/files/check.py ./loadgen [имя…]"""
import collections, csv, datetime, hashlib, json, math, os, resource, subprocess, sys, tempfile, threading, time, zlib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../metrics")
from stand import B, check, flow, hits, main, near, op, ph, plan, port, q, run, same, step

NEED = ["report.summary-detail-file"]
def blocks(data):
    """Целые блоки gzip подряд; обрыв последнего не мешает."""
    out = []
    while data:
        z = zlib.decompressobj(31)
        try: text = z.decompress(data)
        except zlib.error: break
        if not z.eof: break
        out.append(text.decode()); data = z.unused_data
    return out
def read(path):
    """(шапка, строки, последняя строка или None, блоков)."""
    parts = blocks(open(path, "rb").read()); lines = [json.loads(x) for x in "".join(parts).splitlines()]
    end = lines.pop() if lines and lines[-1].get("end") else None
    return lines[0], lines[1:], end, len(parts)
def total(rows):
    """Сумма строк: число, провалы и корзины на масштабе 7."""
    counts = collections.Counter()
    for r in rows:
        h = r.get("hist") or {"counts": [], "offset": 0}
        for i, n in enumerate(h["counts"]):
            if n: counts[h["offset"] + i] += n
        if h.get("zero"): counts["zero"] += h["zero"]
    return sum(r["n"] for r in rows), sum(r.get("failed", 0) for r in rows), counts
def coarse(counts, scale):
    out = collections.Counter()
    for i, n in counts.items(): out[i if i == "zero" else i >> (7 - scale)] += n
    return +out
def buckets(h):
    c = collections.Counter({h["offset"] + i: n for i, n in enumerate(h["counts"]) if n})
    if h.get("zero"): c["zero"] = h["zero"]
    return c
def mixed(rate=300, long=6, **x):
    """Две ступени, два шага; третий ответ шага b — 500."""
    return plan([flow([ph("s1", 0, long // 2, rate), ph("s2", long // 2, long - long // 2, rate * 2)], [step("a", parameters=q(ms="20")), step("b", parameters=q(ms="3", k="b", codes="200,200,500"))])], detail=True, requires=NEED, **x)
def agrees(name, s, rows):
    for o in s["operations"]:
        n, failed, counts = total([r for r in rows if r["step"] == o["operation"]])
        same(f"{name} {o['operation']}", n, o["requests"])
        same(f"{name} {o['operation']}: корзины", coarse(counts, o["latency_hist"]["scale"]), buckets(o["latency_hist"]))
    same(f"{name}: провалы", round(total(rows)[1] / s["requests"], 6), round(s["failed_rate"], 6))
    for x in s["stages"]: same(f"{name} ступень {x['id']}", sum(r["n"] for r in rows if r["stage"] == x["id"]), x["requests"])

@check
def detail():
    """3.67: сложенные строки файла равны сводке по шагам и ступеням, конец и контрольная сумма на месте, на 1 и 4 потоках."""
    for threads in (1, 4):
        path = f"{tempfile.mkdtemp()}/d.jsonl.gz"; s, code, _, err = run(mixed(), threads=threads, args=("--detail", path))[0]
        head, rows, end, n = read(path); d = s["detail"]; raw = open(path, "rb").read()
        same(f"потоков {threads}", (code, d), (0, {"path": path, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(), "rows": len(rows), "complete": True}))
        same("шапка", (head["schema"], head["run_id"], head["steps"], head["stages"], head["started_at"]), ("capacitylab.detail/1", "same", ["a", "b"], ["s1", "s2"], s["started_at"])); same("конец", end, {"end": True, "rows": len(rows)})
        agrees(f"потоков {threads}", s, rows); same("секунды", {r["s"] for r in rows} - {6}, set(range(6))); same("права", oct(os.stat(path).st_mode)[-3:], "600")
    s, code, _, _ = run(plan([flow([ph("s", 0, 2, 50)], [step()])]))[0]; same("не просили", (code, "detail" in s), (0, False))

@check
def detail_beside():
    """3.67: `detail: true` плана без флага — файл рядом со сводкой; папки нет — отказ до нагрузки."""
    d = tempfile.mkdtemp(); json.dump(mixed(50, 2), open(d + "/p.json", "w"))
    r = subprocess.run([B, "run", "--plan", d + "/p.json", "--summary", d + "/s.json"], capture_output=True, text=True); same("код", r.returncode, 0)
    s = json.load(open(d + "/s.json")); same("путь", s["detail"]["path"], d + "/s.json.detail.jsonl.gz"); agrees("рядом", s, read(s["detail"]["path"])[1])
    s, code, out, err = run(mixed(50, 2), args=("--detail", d + "/no/d.gz"))[0]; same("нет папки", (code != 0, "detail: create" in err + out, s), (True, True, {}))

@check
def detail_killed():
    """3.67: `kill -9` — читается всё до последнего блока, потеряно не больше 10 с; без конца файл неполный."""
    long = int(os.environ.get("KILL_AT", "27")); d = tempfile.mkdtemp(); json.dump(mixed(200, 600), open(d + "/p.json", "w"))
    p = subprocess.Popen([B, "run", "--plan", d + "/p.json", "--summary", d + "/s.json", "--detail", d + "/d.gz"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env={**os.environ, "LOADGEN_THREADS": "4"})
    time.sleep(long); p.kill(); p.wait(); head, rows, end, n = read(d + "/d.gz")
    last = max(r["s"] for r in rows); same("нет конца и сводки", (end, os.path.exists(d + "/s.json")), (None, False)); same(f"последняя секунда {last} из {long}", long - 10 <= last + 1 <= long, True); same(f"блоков {n}", n >= long // 10 - 1, True)

@check
def detail_disk():
    """3.67: диск полон — нагрузка прежняя, одно предупреждение, файл неполный; предел части — то же."""
    want = run(mixed(300, 6))[0][0]["requests"]
    s, code, _, err = run(mixed(300, 6), args=("--detail", "/dev/full"))[0]; same("устройство цело", os.path.isfile("/dev/full"), False); same("диск полон", (code, s["detail"]["complete"], s["detail"]["bytes"], err.count("cannot write")), (0, False, 0, 1)); near("запросы", s["requests"], want, want * 0.005)
    path = f"{tempfile.mkdtemp()}/d.gz"
    s, code, _, err = run(mixed(2_000_000, 34, executionSegment="0:1/40000", executionSegmentSequence="0,1/40000,1"), args=("--detail", path))[0]
    same("предел", (code, s["detail"]["complete"], os.path.exists(path) and os.path.getsize(path) <= 64 * 1024 * 1024 // 40000, "the limit of" in err), (0, False, True, True))

@check
def detail_parts():
    """3.67: у двух частей прогона по файлу, `merge` кладёт их списком; часть без файла — неполно."""
    from stand import PARTS
    d = tempfile.mkdtemp(); files = []
    for i, (a, b) in enumerate(PARTS):
        s, code, _, err = run(mixed(200, 4, executionSegment=a, executionSegmentSequence=b), args=("--detail", f"{d}/{i}.gz"))[0]; same("часть", (code, s["detail"]["complete"]), (0, True)); json.dump(s, open(f"{d}/{i}.json", "w")); files.append(s)
    def merged():
        r = subprocess.run([B, "merge", "--out", d + "/all.json", d + "/0.json", d + "/1.json"], capture_output=True, text=True); same("merge", (r.returncode, r.stderr), (0, "")); return json.load(open(d + "/all.json"))
    s = merged(); x = s["detail"]; same("части", (x["complete"], x["rows"], [p["path"] for p in x["parts"]], [p["sha256"] for p in x["parts"]]), (True, sum(f["detail"]["rows"] for f in files), [f"{d}/0.gz", f"{d}/1.gz"], [f["detail"]["sha256"] for f in files]))
    agrees("вместе", s, [r for i in (0, 1) for r in read(f"{d}/{i}.gz")[1]])
    files[1].pop("detail"); json.dump(files[1], open(f"{d}/1.json", "w")); same("одна без файла", merged()["detail"]["complete"], False)

@check
def detail_price():
    """3.67: процессор на запрос с файлом — плюс не больше 5 %."""
    def cost(*args):
        a = resource.getrusage(resource.RUSAGE_CHILDREN); s = run(plan([flow([ph("s", 0, 12, 3000)], [step(x) for x in "ab"])]), threads=2, args=args)[0][0]; b = resource.getrusage(resource.RUSAGE_CHILDREN)
        return (b.ru_utime + b.ru_stime - a.ru_utime - a.ru_stime) / s["requests"]
    rows = [(cost(), cost("--detail", f"{tempfile.mkdtemp()}/d.gz")) for _ in range(4)]; bare, full = (sorted(x)[1] for x in zip(*rows))
    print("мкс на запрос: без файла", [round(a * 1e6, 1) for a, _ in rows], "с файлом", [round(b * 1e6, 1) for _, b in rows], f"{(full / bare - 1) * 100:+.1f} %"); same("цена", full <= bare * 1.05, True)

# --- 3.34, 3.35: сырые запросы.
RAW = ["output.raw-samples"]
def unpack(path):
    if path.endswith(".gz"): return subprocess.run(["gzip", "-dc", path], capture_output=True).stdout.decode()
    return subprocess.run(["zstd", "-dcq", path], capture_output=True).stdout.decode() if path.endswith(".zst") else open(path).read()
def lines(path):
    """(шапка, строки, последняя строка или None) файла JSONL."""
    x = [json.loads(y) for y in unpack(path).split("\n")[:-1]]; end = x.pop() if x[-1].get("end") else None; return x[0], x[1:], end
def wants(steps=None, rate=400, long=5, **x):
    return plan([flow([ph("s1", 0, long, rate)], steps or [step("a", parameters=q(ms="5")), step("b", parameters=q(k="b", codes="200,200,500"))])], **{"requires": RAW, "samples": {}, **x})
def place(ext="jsonl.zst"): return f"{tempfile.mkdtemp()}/out.{ext}"
def rank(values, p): v = sorted(values); return v[max(0, math.ceil(p * len(v)) - 1)]
def raw(p, path, *more, threads=1):
    s, code, out, err = run(p, threads=threads, args=("--samples", path, *more))[0]
    if not s: raise AssertionError(f"сводки нет: {code} {out[-300:]} {err[-400:]}")
    if not s.get("samples", {}).get("files"): raise AssertionError(f"файла нет: {s.get('samples')} {s['requests']} {err[-600:]}")
    return s, code, err

@check
def raw_rows():
    """3.34: строк столько же, сколько запросов, перцентили файла — в корзине сводки, на 1 и 4 потоках; архив чист."""
    for threads, ext, test in ((1, "jsonl.zst", ["zstd", "-tq"]), (4, "jsonl.gz", ["gzip", "-t"]), (4, "jsonl", ["true"])):
        path = place(ext); s, _, _ = raw(wants(rate=2000, long=6), path, threads=threads)
        same("архив", subprocess.run([*test, path]).returncode, 0); head, rows, end = lines(path); data = open(path, "rb").read(); failed = [r for r in rows if "reason" in r]
        same(f"{ext}: итог", end, {"end": True, "written": s["requests"], "dropped": 0, "requests": s["requests"], "failed": len(failed)}); same("строк", len(rows), s["requests"])
        same("сводка", s["samples"], {"written": len(rows), "dropped": 0, "share": 1, "files": [{"path": path, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(), "rows": len(rows)}]})
        same("шапка", (head["schema"], head["run_id"], head["share"], head["fields"][:4]), ("capacitylab.samples/1", "same", 1, ["t", "stage", "workflow", "step"])); near("провалы", len(failed) / len(rows), s["failed_rate"], 1e-6)
        for name in ("a", "b"):
            own = [r["ms"] for r in rows if r["step"] == name]; o = next(o for o in s["operations"] if o["operation"] == name)
            for p, k in ((.5, "med"), (.95, "p95"), (.99, "p99")): near(f"{name} {k}", rank(own, p), o["latency_ms"][k], max(.002, o["latency_ms"][k] * .011))
        r = rows[len(rows) // 2]; same("поля", {"t", "stage", "workflow", "step", "iteration", "attempt", "method", "path", "status", "ms", "intended_ms", "ttfb_ms", "body_in", "new_conn", "trace_id", "in_flight"} - set(r), set()); same("права", oct(os.stat(path).st_mode)[-3:], "600")
        got = sorted(datetime.datetime.fromisoformat(r["t"]).timestamp() for r in rows); near("время", got[-1] - got[0], 6, .3)

@check
def raw_secrets():
    """3.34: в файле нет ни параметров адреса, ни заголовков, ни тела; метки и метаданные — столбцами."""
    st = step("a", parameters=[*q(token="TOPSECRET"), {"in": "header", "name": "authorization", "value": "Bearer HIDDEN"}], labels={"tier": "gold"}, metadata={"order": "=1+1"})
    for ext in ("jsonl", "csv"):
        path = place(ext); s, _, _ = raw(wants([st], 50, 2, labels=[{"name": "tier", "values": []}]), path)
        text = open(path).read(); same("тайн нет", [x for x in ("TOPSECRET", "HIDDEN", "token", "echo") if x in text], []); same("строк", s["samples"]["written"], s["requests"])
        if ext == "jsonl": r = lines(path)[1][0]; same("метки", (r["label.tier"], r["meta.order"], r["path"]), ("gold", "=1+1", "/a"))
        else: x = text.splitlines(); same("шапка", (x[0][:3], x[-1][:14]), ('# {', '# {"end":true,')); r = list(csv.DictReader(x[1:-1])); same("CSV", (len(r), r[0]["label.tier"], r[0]["meta.order"], r[0]["path"], r[0]["reason"]), (s["requests"], "gold", "'=1+1", "/a", ""))

@check
def raw_share():
    """3.34: доля 0,1 — итерации целые; `errors` с долей берёт провалы и сверх неё."""
    path = place(); s, _, _ = raw(wants(rate=2000, samples={"share": .1}), path, threads=4); _, rows, end = lines(path)
    whole = collections.Counter(r["trace_id"] for r in rows); same("целые", set(whole.values()), {2}); near("доля", len(whole) / (s["requests"] / 2), .1, .01); same("итог", (end["requests"], end["written"]), (s["requests"], len(rows)))
    path = place(); s, _, _ = raw(wants(rate=1000, samples={"only": "errors", "share": .1}, requires=[*RAW, "output.raw-selection"]), path); _, rows, end = lines(path)
    kinds = collections.Counter(r["kept_by"] for r in rows); same("отбор", (kinds["error"], all(("reason" in r) == (r["kept_by"] == "error") for r in rows), kinds["share"] > 0, end["failed"]), (round(s["requests"] * s["failed_rate"]), True, True, kinds["error"]))

@check
def raw_only():
    """3.35: 1 % ошибок — 100 строк из 10 000, в итоге все 10 000; медленные; только названные шаги и поля."""
    pick = [*RAW, "output.raw-selection"]; codes = ",".join(["200"] * 99 + ["500"])
    path = place(); raw(wants([step("a", parameters=q(k="z", codes=codes))], 2000, 5, samples={"only": "errors"}, requires=pick), path); _, rows, end = lines(path)
    same("ошибки", (len(rows), end["requests"], end["failed"], {r["kept_by"] for r in rows}), (100, 10000, 100, {"error"}))
    path = place(); raw(wants([step("a", parameters=q(ms="60", every="10", k="s")), step("b")], 500, 4, samples={"only": {"slowerThanMs": 50}, "fields": ["ms", "step", "kept_by"]}, requires=pick), path); head, rows, end = lines(path)
    same("медленные", (len(rows), end["requests"], min(r["ms"] for r in rows) > 50, head["fields"], set(rows[0])), (200, 4000, True, ["step", "ms", "kept_by"], {"step", "ms", "kept_by"}))
    path = place(); s, _, _ = raw(wants(rate=100, long=2, samples={"steps": ["b"]}, requires=pick), path); same("шаг", ({r["step"] for r in lines(path)[1]}, s["samples"]["written"]), ({"b"}, 200))
    for bad, why in (({"steps": ["zzz"]}, "the steps are a, b"), ({"fields": ["zzz"]}, "the fields are t, stage"), ({"share": 0}, "share"), ({"maxBytes": 5}, "maxBytes")):
        s, code, out, err = run(wants(rate=1, long=1, samples=bad, requires=pick), args=("--samples", place()))[0]; same(f"отказ {why}", (code != 0, why in out + err), (True, True))

@check
def raw_roles():
    """3.34: setup, teardown, фон и `measure: off` — с полем `role`, в счёт запросов не входят."""
    f = flow([ph("s1", 0, 3, 50)], [step("a"), step("quiet", measure="off")], maxInFlight=200); b = flow([ph("s1", 0, 3, 10)], [step("bg")], id="bg", role="background", maxInFlight=200)
    side = lambda n: {"id": n, "deploymentId": "target", "program": {"id": n, "name": n, "steps": [step(n)]}}
    p = plan([f, b], requires=RAW, samples={}); p["operations"] += [op("before"), op("after")]; p["setup"] = side("before"); p["teardown"] = side("after")
    for threads in (1, 4):
        path = place(); s, _, _ = raw(p, path, threads=threads); _, rows, end = lines(path); c = collections.Counter((r["step"], r.get("role")) for r in rows)
        same("роли", dict(c), {("before", "setup"): 1, ("after", "teardown"): 1, ("a", None): 150, ("quiet", "unmeasured"): 150, ("bg", "background"): 30}); same("счёт", (end["requests"], s["requests"]), (150, 150))

@check
def raw_split():
    """3.35: части по 1 МиБ — у каждой шапка и итог, вместе все строки; предел — `max_bytes`, прогон цел."""
    more = ["output.raw-files", *RAW]; path = place("jsonl"); s, _, _ = raw(wants(rate=3000, samples={"split": {"bytes": 1048576}}, requires=more), path, threads=4); files = s["samples"]["files"]
    same("имена", [f["path"] for f in files], [path] + [path.replace(".jsonl", f".{i:04}.jsonl") for i in range(2, len(files) + 1)]); same("частей", len(files) > 3, True); parts = [lines(f["path"]) for f in files]
    same("строк", (sum(len(p[1]) for p in parts), sum(p[2]["requests"] for p in parts), sum(p[2]["failed"] for p in parts)), (s["requests"], s["requests"], round(s["requests"] * s["failed_rate"]))); same("целы", [(len(p[1]), p[0]["schema"]) for p in parts], [(p[2]["written"], "capacitylab.samples/1") for p in parts])
    path = place("jsonl"); s, code, err = raw(wants(rate=3000, samples={"maxBytes": 1048576}, requires=more), path, threads=4); x = s["samples"]; _, rows, end = lines(path)
    same("предел", (code, x["stopped"], end["stopped"], len(rows), x["written"] + x["dropped"], end["requests"], os.path.getsize(path) <= 1048576, "limit of 1 MiB" in err), (0, "max_bytes", "max_bytes", x["written"], s["requests"], s["requests"], True, True))

@check
def raw_refuses():
    """3.34: файл уже есть — отказ до нагрузки, `--overwrite` заменяет вместе с прежними частями; чужое расширение — отказ."""
    path = place(); second = path.replace(".jsonl", ".0002.jsonl"); open(path, "w").write("mine"); open(second, "w").write("old")
    s, code, out, err = run(wants(rate=5, long=1), args=("--samples", path))[0]; same("есть", (code != 0, "--overwrite" in out + err, open(path).read(), len(hits)), (True, True, "mine", 0))
    _, code, _ = raw(wants(rate=50, long=1), path, "--overwrite"); same("поверх", (code, len(lines(path)[1]), os.path.exists(second)), (0, 100, False))
    s, code, out, err = run(wants(rate=5, long=1), args=("--samples", path + ".txt"))[0]; same("имя", (code != 0, ".jsonl or .csv" in out + err), (True, True))
    s = run(wants(rate=50, long=1))[0][0]; same("без флага", (s["samples"]["files"][0]["path"].endswith(".out.json.samples.jsonl.zst"), s["samples"]["written"]), (True, 100))

@check
def raw_slow_disk():
    """3.34: приёмник 1 МБ/с (канал) — нагрузка по плану, `dropped` > 0, сумма сходится."""
    path = place("jsonl"); os.mkfifo(path); got = []; fd = os.open(path, os.O_RDWR | os.O_NONBLOCK); live = [True]; long = 12; until = time.monotonic() + long
    def reader():
        while True:
            try: got.append(os.read(fd, 65536)); time.sleep(len(got[-1]) / 1e6 if time.monotonic() < until else 0)
            except BlockingIOError:
                if not live[0]: return
                time.sleep(.005)
    t = threading.Thread(target=reader, daemon=True); t.start(); s, code, _ = raw(plan([flow([ph("s1", 0, long, 2000)], [step(x) for x in "abcdefgh"])], requires=RAW, samples={}), path, threads=4); live[0] = False; t.join(5)
    x = s["samples"]; rows = [json.loads(y) for y in b"".join(got).decode().splitlines()]; print("записано", x["written"], "пропало", x["dropped"], "запросов", s["requests"])
    near("нагрузка", s["requests"], 2000 * 8 * long, 2000 * 8 * long * .01); same("пропало", (code, x["dropped"] > 0, x["written"] + x["dropped"]), (0, True, s["requests"])); same("в канале", (len(rows) - 2, rows[-1]["dropped"]), (x["written"], x["dropped"]))

@check
def raw_disk_full():
    """3.35: раздел 3 МБ — прогон закончен, причина `disk_full`, закрытые части читаются, счёт всех строк верен."""
    d = tempfile.mkdtemp(); subprocess.run(["mount", "-t", "tmpfs", "-o", "size=3m", "tmpfs", d], check=True)
    try:
        s, code, err = raw(wants(rate=3000, samples={"split": {"bytes": 1048576}}, requires=["output.raw-files", *RAW]), d + "/out.jsonl", threads=4); x = s["samples"]
        same("причина", (code, x["stopped"], err.count("disk_full"), x["written"] + x["dropped"], len(x["files"]) >= 2), (0, "disk_full", 1, s["requests"], True))
        for f in x["files"][:-1]: _, rows, end = lines(f["path"]); same("часть цела", (len(rows), end["written"]), (f["rows"], f["rows"]))
        same("хеш последней", hashlib.sha256(open(x["files"][-1]["path"], "rb").read()).hexdigest(), x["files"][-1]["sha256"])
    finally: subprocess.run(["umount", d])

@check
def raw_killed():
    """3.35: `kill -9` на 30-й секунде — закрытые части целы, потеряно не больше 3 с."""
    d = tempfile.mkdtemp(); json.dump(wants(rate=1500, long=600, samples={"split": {"seconds": 10}}, requires=["output.raw-files", *RAW]), open(d + "/p.json", "w")); path = d + "/out.jsonl.zst"
    p = subprocess.Popen([B, "run", "--plan", d + "/p.json", "--summary", d + "/s.json", "--samples", path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env={**os.environ, "LOADGEN_THREADS": "4"})
    time.sleep(30); p.kill(); p.wait(); names = [path] + sorted(f"{d}/{x}" for x in os.listdir(d) if ".0" in x); parts = [lines(x) for x in names if os.path.getsize(x)]
    same("частей", len(parts) >= 3, True); same("закрытые", [len(r) for _, r, e in parts[:-1]], [e["written"] for _, r, e in parts[:-1]]); rows = sum(len(r) for _, r, _ in parts); same(f"строк {rows}", rows >= 3000 * 27, True)

@check
def raw_price():
    """3.34: процессор на запрос с флагом и без — напечатать; байт на строку до и после сжатия."""
    def cost(*args, **x):
        a = resource.getrusage(resource.RUSAGE_CHILDREN); s = run(plan([flow([ph("s", 0, 10, 3000)], [step(x) for x in "ab"])], **x), threads=2, args=args)[0][0]; b = resource.getrusage(resource.RUSAGE_CHILDREN)
        return (b.ru_utime + b.ru_stime - a.ru_utime - a.ru_stime) / s["requests"], s
    bare, full = [], []
    for _ in range(3): bare.append(cost()[0]); path = place(); c, s = cost("--samples", path, requires=RAW, samples={}); full.append(c)
    print("мкс на запрос: без файла", [round(a * 1e6, 1) for a in bare], "с файлом", [round(b * 1e6, 1) for b in full], f"{(sorted(full)[1] / sorted(bare)[1] - 1) * 100:+.1f} %;", "байт на строку", round(len(unpack(path)) / s["requests"]), "сжато", round(os.path.getsize(path) / s["requests"], 1))

main()

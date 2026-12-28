"""Сводки двух движков на одном плане: compare.py ПАПКА; THREADS — сколько потоков было у Blood. Печатает расхождения состава полей и чисел за допуском."""
import glob, json, os, re, sys
d = sys.argv[1]
SKIP = {"timeline", "generator", "self", "latency_hist", "exemplars", "exact_from_s"}
MS = lambda k: k.endswith("_ms") or k in ("med", "p95", "p99", "avg", "p50", "p90", "max", "min")
THREADS = int(os.environ.get("THREADS", 1))
# Поля, которых нет у движка на Go. Сверяется всё остальное.
NEW = set(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../new-fields.txt")).read().split())
def load(p):
    try: return json.load(open(p))
    except Exception as e: return {"_error": str(e)}
def walk(path, a, b, out):
    k = path.split(".")[-1].split("[")[0]
    if isinstance(a, dict) and isinstance(b, dict) and "counts" in a and "counts" in b:
        # Границы корзин гуляют с задержкой цели; сверяется число замеров.
        walk(path + ".n", sum(a["counts"]) + a.get("zero", 0), sum(b["counts"]) + b.get("zero", 0), out)
    elif isinstance(a, dict) and isinstance(b, dict):
        for x in sorted(set(a) | set(b)):
            # В какой ступени поток откроет недостающее соединение, решает гонка: у ступени есть замер, у соседней нет. Число соединений сверяет new_conns.
            if THREADS > 1 and path.startswith(".stages[") and (x not in a or x not in b) and (x == "dial" or ".timing_ms" in path and x in ("dns", "connect", "tls", "dial")): continue
            if x not in a and (x in NEW or x == "p99" and ".timing_ms." in f"{path}."): continue
            if x not in a: out.append(f"{path}.{x}: только у blood = {json.dumps(b[x])[:80]}")
            elif x not in b: out.append(f"{path}.{x}: только у go = {json.dumps(a[x])[:80]}")
            elif x not in SKIP: walk(f"{path}.{x}", a[x], b[x], out)
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b): out.append(f"{path}: длина {len(a)} / {len(b)}")
        elif len(a) <= 30 and not (a and isinstance(a[0], (int, float))):
            for i, (x, y) in enumerate(zip(a, b)): walk(f"{path}[{i}]", x, y, out)
    elif isinstance(a, bool) or isinstance(a, str) or a is None or type(b) is bool or not isinstance(b, (int, float)):
        if ".breached" in path and isinstance(a, str) and isinstance(b, str):  # измеренная задержка в тексте своя у каждого прогона
            a, b = (re.sub(r"(: \w+ )[\d.]+ ms", r"\1… ms", x) for x in (a, b))
        if a != b and "trace" not in k: out.append(f"{path}: {json.dumps(a)[:80]} / {json.dumps(b)[:80]}")
    else:
        # У каждого потока Blood свой пул: соединений до стольких раз больше, сколько потоков. Меньше, чем у Go, быть не должно.
        if THREADS > 1 and any(p.split("[")[0] in ("new_conns", "dial") for p in path.split(".")) and a <= b <= (a + 1) * THREADS: return
        # rps_actual — частное запросов и длительности, а они сверены; несколько потоков замечают конец до 0,1 с позже.
        if k == "rps_actual" or k == "duration_s" and abs(a - b) <= .15: return
        # Закрытая модель: Go досиживает после конца прогона раздумье последнего пользователя (в плане до 0,4 с), Blood кончает в срок (работа 0.2).
        if (n, path) == ("closed", ".duration_s") and 0 <= a - b <= .45: return
        # Хвосты задержек на занятой машине гуляют у обоих: их меряет bench/ на тихой, здесь только показываются. Медиана обязана не отставать.
        leaf = path.split(".")[-1]
        if (leaf in ("p90", "p95", "p99", "max", "avg", "min") or "p99" in leaf) and any(MS(q.split("[")[0]) for q in path.split(".")[:-1] + [leaf]) or MS(leaf) and b < a:
            if abs(a - b) > max(3, .25 * abs(a)): late.append(f"{path}: {a} / {b}")
            return
        slack = max(3, .25 * abs(a)) if any(MS(p.split("[")[0]) for p in path.split(".")) else max(1.5 if isinstance(a, int) else .06, .03 * abs(a))
        if abs(a - b) > slack: out.append(f"{path}: {a} / {b}")
bad, late, n = 0, [], ""  # n — имя плана, у сводного отчёта приёмника пустое
if os.path.exists(f"{d}/otlp.go.json"):
    out = []; walk("", load(f"{d}/report.go"), load(f"{d}/report.bl"), out)
    print("DIFF" if out else "same", "otlp-report")
    print("приёмник OTLP:", len(load(f"{d}/report.go")), "полей,", "расхождений" if out else "без расхождений"); [print("     ", x) for x in out[:20]]
names = sorted(os.path.basename(p)[:-8] for p in glob.glob(f"{d}/*.go.json"))
for n in names:
    out = []; late.clear()
    b = load(f"{d}/{n}.bl.json")
    if "_error" in b: out.append("нет сводки: " + open(f"{d}/{n}.bl.err").read()[-400:])
    else: walk("", load(f"{d}/{n}.go.json"), b, out)
    la, lb = [open(f"{d}/{n}.{e}.out").read().strip().split("\n") for e in ("go", "bl")]
    ra, rb = la[-1], lb[-1]
    try:
        ja, jb = json.loads(ra), json.loads(rb)
        for k in ("run_id",): ja.pop(k, 0); jb.pop(k, 0)
        if ja != jb: out.insert(0, f"итог: {ja} / {jb}")
        if len(la) > 1 and len(lb) > 1:
            ka, kb = [set().union(*(json.loads(x).keys() for x in l[:-1])) for l in (la, lb)]
            kb -= NEW - ka
            if ka != kb: out.append(f"поля снимков: go-blood {ka - kb}, blood-go {kb - ka}")
            if abs(len(la) - len(lb)) > 1: out.append(f"снимков {len(la)} / {len(lb)}")
    except Exception: out.insert(0, f"итог: {ra[:200]} / {rb[:200]}")
    ca, cb = [open(f"{d}/{n}.{e}.code").read().strip() for e in ("go", "bl")]
    if ca != cb: out.insert(0, f"код {ca} / {cb}")
    bad += bool(out)
    print(f"{'DIFF' if out else 'same'} {n}")
    for x in out[:14]: print("     ", x)
    if late: print("       время:", "; ".join(late[:3]), f"… всего {len(late)}")
    if len(out) > 14: print("      … ещё", len(out) - 14)
print(f"{len(names) - bad} из {len(names)} без расхождений")
sys.exit(bad > 0)

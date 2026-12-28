"""Не стал ли движок медленнее: oldnew.py СТАРЫЙ НОВЫЙ [СЦЕНАРИЙ:ЧАСТОТА…]. Движки идут по очереди на одной машине, порядок в паре
чередуется, сравнивается медиана CPU на запрос. Код возврата 1 — медиана нового хуже больше чем на LIMIT процентов (5) или ответов меньше.
RUNS — повторов (5), LOADGEN_THREADS — потоков. Цель и сертификаты берёт у стенда e2e: E2E_DIR, как у heavy.py; нужны ядра 0-15 (другие — GEN_CORES и TARGET_CORES).
Сценарии: keep — готовые соединения, fresh — новое соединение HTTP на итерацию, tls — новое соединение TLS."""
import json, os, re, statistics, subprocess, sys
here = os.path.dirname(os.path.abspath(__file__)); old, new = map(os.path.abspath, sys.argv[1:3])
cases = sys.argv[3:] or ["keep:15000", "tls:2000"]; RUNS = int(os.environ.get("RUNS", 5)); LIMIT = float(os.environ.get("LIMIT", 5))
row = re.compile(r"^\S+\s+(go|blood)\s+(\d+)\s+(\d+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)")
bad = False
for case in cases:
    got = {"старый": [], "новый": []}
    for i in range(RUNS):
        pair = [("старый", old), ("новый", new)][:: 1 if i % 2 == 0 else -1]
        # heavy.py запускает два файла подряд: первый в строке go, второй в строке blood.
        out = subprocess.run([sys.executable, f"{here}/e2e/heavy.py", pair[1][1], pair[0][1], case], capture_output=True, text=True).stdout
        for m in filter(None, map(row.match, out.splitlines())):
            got[pair[0 if m[1] == "go" else 1][0]].append({"n": int(m[2]), "unsent": int(m[3]), "failed": float(m[4]), "cpu": float(m[9]), "rss": float(m[10])})
    if any(len(v) != RUNS for v in got.values()): print(f"{case}: прогонов {({k: len(v) for k, v in got.items()})} вместо {RUNS}\n{out}"); bad = True; continue
    med = {k: {f: statistics.median(r[f] for r in v) for f in v[0]} for k, v in got.items()}
    change = 100 * (med["новый"]["cpu"] / med["старый"]["cpu"] - 1); fewer = med["новый"]["n"] < 0.99 * med["старый"]["n"]
    verdict = "ХУЖЕ" if change > LIMIT or fewer or med["новый"]["failed"] > med["старый"]["failed"] else "ok"
    bad |= verdict != "ok"
    print(f"{verdict:<5}{case}: мкс CPU на запрос {med['старый']['cpu']:.1f} → {med['новый']['cpu']:.1f} ({change:+.1f} %), память {med['старый']['rss']:.0f} → {med['новый']['rss']:.0f} МБ, ответов {med['старый']['n']:.0f} → {med['новый']['n']:.0f}")
    print("     разброс: " + "; ".join(f"{k} " + " ".join(f"{r['cpu']:.1f}" for r in v) for k, v in got.items()), flush=True)
sys.exit(bad)

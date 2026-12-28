"""Звонки двух движков рядом: compare.py ПАПКА. Расходится счёт — строка с «!»; времена и битрейт — только показать."""
import glob, json, os, sys
d = sys.argv[1]
# Поля, которых у Go нет, — тот же список, что у e2e/compare.py; пропускаются, только если их нет у Go.
NEW = set(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../new-fields.txt")).read().split())
def load(p):
    try: return json.load(open(p))
    except Exception as e: return {"_error": str(e)}
def flat(v, path=""):
    if isinstance(v, dict) and "counts" not in v: return {k: x for n, y in v.items() for k, x in flat(y, f"{path}.{n}" if path else n).items()}
    return {} if isinstance(v, (dict, list)) else {path: v}
def pick(s):
    out = {"итог": f"{s.get('completed')}/{s.get('failed')}" if "completed" in s else None}
    out["вердикт"] = json.dumps([{k: v for k, v in x.items() if k in ("id", "verdict", "outcome", "status", "stopped_by", "reason")} for x in s.get("stages") or []], ensure_ascii=False)
    for name in ("voice", "media", "websocket"): out.update({f"{name}.{k}": v for k, v in flat(s.get(name) or {}).items()})
    out.update({f"отказ.{f['operation']}.{reason}": n for f in s.get("failures") or [] for reason, n in f["reasons"].items()})
    return out
FREE = ("_ms", "kbps", "jitter", "loss", "packets", "hist", "bytes", "frames")
# Комната живёт, пока не сорвался звонок одного участника: он провален, остальные отменены. Срывы разведены на 300 мс (plans.py), поэтому
# у Blood в каждой комнате ровно один проваленный; у Go горутины соседа отменяются не сразу, лишний проваленный на прогон бывает.
# В планах -all комната рвётся у всех разом, и делёж — гонка у обоих движков: постоянны сумма, хотя бы один проваленный в комнате и хотя бы одна отмена.
APART = {"room-drop": "disconnected", "room-bye": "disconnected", "room-denied": "token", "room-500": "token", "room-empty": "token", "room-silent": "no_media"}
ALL = {"room-drop-all": "disconnected", "room-bye-all": "disconnected"}
def broken(n, who, x):
    """Чего движок не выполнил сам: одинаковое нарушение у обоих — тоже расхождение."""
    out = []
    f, c = x.pop("websocket.endings.media", None) or 0, x.pop("websocket.endings.cancelled", None) or 0
    x["websocket.endings.media+cancelled"], rooms = f + c, (f + c) // 3
    low, high = (rooms, rooms + (who == "go")) if n in APART else (rooms, f + c - 1)
    if not rooms or not low <= f <= high: out.append(f"проваленных {f} из {f + c}, должно быть от {low} до {high}")
    reason = f"media.failed.{(APART | ALL)[n]}"
    for name in (reason, "websocket.sessions", "отказ.game.media"):
        got = x.pop(name, None) or 0
        if got != f: out.append(f"{name} {got}, а проваленных {f}")
    # Звонок, отменённый до начала, в отменённых звонках не виден: их не больше, чем отменённых сессий.
    calls = x.pop("media.cancelled", None) or 0
    if n in ALL and calls != c or calls > c: out.append(f"media.cancelled {calls}, а отменённых {c}")
    return out
bad, names = 0, sorted(os.path.basename(p)[:-8] for p in glob.glob(f"{d}/*.go.json"))
for n in names:
    a, b = pick(load(f"{d}/{n}.go.json")), pick(load(f"{d}/{n}.bl.json"))
    lines, wrong = [], False
    if n in APART or n in ALL:
        lines = [f"!{who}: {why}" for who, x in (("go", a), ("bl", b)) for why in broken(n, who, x)]
        wrong = bool(lines)
    for k in list(dict.fromkeys([*a, *b])):
        x, y = a.get(k), b.get(k)
        if k not in a and NEW & set(k.split(".")): continue
        if any(f in k for f in FREE):
            if k.endswith((".med", ".p95", "kbps", "packets", "loss", "jitter_ms", "rtt_ms")) and not k.startswith("websocket"): lines.append(f"{k} {x}/{y}")
        elif x != y: wrong = True; lines.insert(0, f"!{k} {x}/{y}")
    codes = [open(f"{d}/{n}.{e}.code").read().strip() for e in ("go", "bl")]
    if codes[0] != codes[1]: wrong = True; lines.insert(0, f"!код {codes}")
    bad += wrong
    print("DIFF" if wrong else "same", n, "|", "; ".join(lines))
    if codes[1] != "0": print("    ", open(f"{d}/{n}.bl.err").read()[-300:])
print(f"{len(names) - bad} из {len(names)}: счёт сошёлся")
sys.exit(bad > 0)

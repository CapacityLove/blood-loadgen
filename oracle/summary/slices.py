"""Эталон свёртки меток (src/summary/slices.blood, src/merge.ts capacitylab-edge): slices.py > slices.json.
Третья, независимая запись правила: части прогона, их блоки `labels` и блок после склейки."""
import json, math, random
M = 2 ** 64 - 1; FREE = 2 ** 63; DIGITS = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

def digest(names, v):
    h = 0xcbf29ce484222325
    data = b"\x01" + b"".join(n.encode() + b"\x1f" + x.encode() + b"\x1e" for n, x in zip(names, v))
    for b in data: h = ((h ^ b) * 0x100000001b3) & M
    h = ((h ^ h >> 30) * 0xbf58476d1ce4e5b9) & M
    h = ((h ^ h >> 27) * 0x94d049bb133111eb) & M
    return h ^ h >> 31

def fold(case, records, limit):
    """Правило целиком, без памяти о порядке: сначала все сочетания, потом отбор."""
    names, lists = case["names"], case["values"]
    total = {}
    for record in records:
        v, ms, failed = record["v"], record["ms"], record["failed"]
        row = total.setdefault(tuple(v), {"requests": 0, "failed": 0, "hist": {}})
        row["requests"] += 1; row["failed"] += failed
        bucket = (math.ceil(math.log2(ms * 1000) * 128) - 1) >> 4
        row["hist"][bucket] = row["hist"].get(bucket, 0) + 1
    marks = [0] * 64; places = {}; dropped = []
    for v in total:
        h = digest(names, v); bits = f"{h:064b}"[6:]
        marks[h >> 58] = max(marks[h >> 58], bits.find("1") + 1 if "1" in bits else 59)
        known = [not l or x in l for x, l in zip(v, lists)]
        if not all(known): dropped.append((h >> 1, v)); continue
        places[v] = h >> 1 | (0 if all(lists) else FREE)
    kept = sorted(places, key=places.get)[:limit]; out = [v for v in places if v not in set(kept)]
    dropped += [(places[v] & ~FREE, v) for v in out]
    def row(vs):
        hist = {}
        for v in vs:
            for k, n in total[v]["hist"].items(): hist[k] = hist.get(k, 0) + n
        lo, hi = min(hist), max(hist)
        return {"requests": sum(total[v]["requests"] for v in vs), "failed": sum(total[v]["failed"] for v in vs),
                "hist": {"scale": 3, "offset": lo, "counts": [hist.get(k, 0) for k in range(lo, hi + 1)]}}
    rows = [{"v": list(v), **({"pinned": True} if places[v] < FREE else {}), **row([v])} for v in sorted(kept, key=lambda v: (-total[v]["requests"], places[v]))]
    block = {"of": case["of"], "kind": "step", "names": names, "limit": limit, "rows": rows}
    if dropped:
        empty = marks.count(0); raw = 0.709 * 4096 / sum(2.0 ** -m for m in marks)
        seen = math.floor((64 * math.log(64 / empty) if raw <= 160 and empty else raw) + 0.5)
        block["other"] = row([v for _, v in dropped])
        block["folded"] = {"values": max(seen - len(rows), min(3, len(dropped))), "examples": [list(v) for _, v in sorted(dropped)[:3]],
                           **({"cut": f"{min(places[v] for v in out):016x}"} if out else {}), "marks": "".join(DIGITS[m] for m in marks)}
    return block

def case(name, seed, names, lists, n, limits, pick):
    r = random.Random(seed); c = {"name": name, "of": name, "names": names, "values": lists}
    records = [{"v": pick(r, i), "ms": r.choice([5, 20, 80, 300]), "failed": r.random() < 0.1} for i in range(n)]
    # Записи раскладываются по частям подряд, поэтому у частей разные значения.
    cut = [n * i // len(limits) for i in range(len(limits) + 1)]
    parts = [records[a:b] for a, b in zip(cut, cut[1:])]
    c["parts"] = [{"limit": l, "records": p, "labels": fold(c, p, l)} for l, p in zip(limits, parts)]
    c["merged"] = fold(c, records, min(limits))
    return c

def cases():
    one = lambda n: (lambda r, i: [f"v{r.randrange(n)}"])
    yield case("one", 1, ["tier"], [[]], 40, [4, 4], one(1))
    yield case("exact", 2, ["tier"], [[]], 60, [4, 4], one(4))
    yield case("over", 3, ["tier"], [[]], 60, [4, 4], one(5))
    yield case("many", 4, ["id"], [[]], 600, [8, 8, 8], one(500))
    yield case("unequal", 5, ["id"], [[]], 200, [16, 4], one(100))
    yield case("declared", 6, ["tier", "region"], [["free", "premium"], ["eu", "us"]], 150, [8, 8],
        lambda r, i: [r.choice(["free", "premium", "trial"]), r.choice(["eu", "us", "mars"])])
    yield case("mixed", 7, ["tier", "page"], [["free", "premium"], []], 200, [6, 6],
        lambda r, i: [r.choice(["free", "premium", "trial"]), f"страница {r.randrange(30)}"])
    yield case("pinned-first", 8, ["tier"], [[f"v{i}" for i in range(6)]], 100, [6, 3], one(6))

print(json.dumps(list(cases()), ensure_ascii=False, separators=(",", ":")))

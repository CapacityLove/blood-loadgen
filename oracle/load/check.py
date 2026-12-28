"""Приёмка расписания на живом движке: check.py LOADGEN [имя…]. Моменты стартов сверяются с формулой по журналу своего сервера."""
import collections, hashlib, json, math, os, re, sys
here = os.path.dirname(os.path.abspath(__file__))
# Сервер, сборка плана и запуск — те же, что у этапа 0.
src = open(os.path.join(here, "../stage0/check.py")).read()
exec(compile(src[:src.index("@check")], "stage0", "exec"))
exec(compile(re.search(r"^PARTS = .*?(?=^retry = )", src, re.S | re.M).group(), "stage0", "exec"))
exec(compile(re.search(r"^def leaf.*?(?=^def goto)", src, re.S | re.M).group(), "stage0", "exec"))

def times(pick=lambda h: True):
    """Моменты запросов от первого из них."""
    t = sorted(h[0] for h in hits if pick(h)); return [x - t[0] for x in t] if t else []
def between(t, a, b): return sum(a <= x < b for x in t)
def phases(*rows):
    """(длительность, от, до, {поля}) подряд."""
    out, at = [], 0
    for i, (dur, a, b, *x) in enumerate(rows):
        out.append({**ph(f"stage_{i + 1}", at, dur, 0, **(x[0] if x else {})), "startRateMilli": round(a * 1000), "rateMilli": round(b * 1000)}); at += dur
    return out
def law(rows):
    """Плановые моменты равномерных тиков: независимая от движка формула N(t) = k."""
    out, at = [], 0
    for dur, a, b, *x in rows:
        area = (a + b) / 2 * dur; n = (x[0] if x else {}).get("count"); k = 0
        while (k < n) if n else k < area - 1e-9:
            m = k * area / n if n else k
            out.append(at + (0 if m == 0 else 2 * m / (a + math.sqrt(max(0, a * a + 2 * m * (b - a) / dur))))); k += 1
        at += dur
    return out
def on_time(name, rows, slack=0.03):
    """Каждый запрос пришёл в свой плановый момент."""
    got, want = times(), law(rows); same(f"{name}: запросов", len(got), len(want))
    late = sorted(abs(g - (w - want[0])) for g, w in zip(got, want))
    if late[int(len(late) * 0.99)] > slack: raise AssertionError(f"{name}: p99 отклонения от формулы {late[int(len(late) * 0.99)]:.3f} с")

@check
def jump():
    """Прыжок без рампы, окно без стартов в середине и в конце."""
    rows = [(2, 50, 50), (2, 400, 400), (3, 0, 0, {"measure": False}), (2, 50, 50), (3, 0, 0, {"measure": False})]
    for name, got in layouts(lambda **x: plan([flow(phases(*rows), [step()])], **x)):
        t = times(); on_time(name, rows)
        near(f"{name}: первая секунда прыжка", between(t, 1.99, 2.99), 400, 8)
        same(f"{name}: тишина", between(t, 4.1, 6.9), 0)
        for s in got: near(f"{name}: длительность", s["duration_s"], 12, 0.3)

@check
def shape():
    """Отрезки формы помечены в сводке."""
    s, code, *_ = run(plan([flow(phases((1, 10, 50, {"shape": "bell"}), (1, 50, 10, {"shape": "bell"})), [step()])]))[0]
    same("ступени", ([x["shape"] for x in s["stages"]], code), (["bell", "bell"], 0))
    r = run(plan([flow(phases((1, 10, 10, {"shape": "bell"})), [step()]), flow(phases((1, 10, 10)), [step()], id="v")]))[0]
    if r[1] == 0 or "shape" not in r[3]: raise AssertionError(f"разные формы одной ступени приняты: {r[3]}")

@check
def count():
    """Ровно столько стартов, сколько просили: ровная полка, рампа, случайные прибытия."""
    for rows, n in (([(10, 119.048, 119.048, {"count": 1190})], 1190), ([(8, 0, 100, {"count": 333})], 333)):
        for kind in ({"kind": "open"}, {"kind": "open", "intervals": "poisson"}):
            for name, got in layouts(lambda **x: plan([flow(phases(*rows), [step()], arrivals=kind)], **x)):
                same(f"{name} {kind}: запросов", (len(hits), total(got, lambda s: s["stages"][0]["planned"])), (n, n))
                if len(kind) == 1: on_time(name, rows)

@check
def burst():
    """Залп по готовым соединениям, повтор залпа и нехватка слотов."""
    for n in (1, 4):
        # Первый залп открывает соединения: ответ держит их занятыми, второй идёт по готовым.
        rows = [(5, 2000, 2000, {"burst": {"size": 2000}}), (1, 2000, 2000, {"burst": {"size": 2000}})]
        s = run(plan([flow(phases(*rows), [step(parameters=q(ms="2000"))])]), threads=n)[0][0]; b = s["stages"][1]["burst"]
        same(f"потоков {n}", (b["size"], b["count"], b["unsent_slot"], between(times(), 3.5, 9)), (2000, 1, 0, 2000))
        print(f"   потоков {n}: залп {b['spread_ms']} мс, на сервере {(lambda t: t[-1] - t[2000])(times()) * 1000:.0f} мс")
        if n > 1 and b["spread_ms"] >= 100: raise AssertionError(f"потоков {n}: залп растянут на {b['spread_ms']} мс")
        # Хвост залпа не считается опозданием генератора; тесная машина секунду испортить может.
        same(f"потоков {n}: опоздание секунды залпа", max(t.get("dispatch_delay_p99_ms", 0) for t in s["timeline"] if 4 <= t["t_s"] <= 6), 0)
    every = [(6, 50, 50, {"burst": {"size": 100, "everySeconds": 2}})]
    for name, got in layouts(lambda **x: plan([flow(phases(*every), [step()])], **x)):
        t = times(); same(f"{name}: залпы", [between(t, a - 0.5, a + 0.5) for a in (0, 2, 4)], [100] * 3)
    s = run(plan([flow(phases((1, 500, 500, {"burst": {"size": 500}})), [step(parameters=q(ms="3000"))], maxInFlight=300)]))[0][0]
    same("300 слотов", (s["stages"][0]["burst"]["unsent_slot"], len(hits)), (200, 300))

def closed(stages=None, users=20, **x):
    a = {"kind": "closed", "maxRateMilli": 100_000_000, "thinkMinMs": 0, "thinkMaxMs": 0, "rampUpSeconds": 0, "holdSeconds": sum(s[2] for s in stages) if stages else 1}
    if stages: a["stages"] = [{"startUsers": f, "users": t, "durationSeconds": d} for f, t, d in stages]
    return {**a, **x}
def busy(at):
    """Сколько запросов держит сервер в миг `at` от первого: ответ идёт 200 мс."""
    t0 = min(h[0] for h in hits); return sum(h[0] - t0 <= at < h[0] - t0 + 0.2 for h in hits)

@check
def staff():
    """Население по ступеням: сеансов на сервере столько, сколько людей; ушедших обрывают после срока."""
    stages = [(0, 20, 2), (20, 20, 3), (20, 100, 3), (40, 40, 3)]
    for n in (1, 4):
        s = run(plan([flow(phases(*[(d, 1000, 1000) for *_, d in stages]), [step(parameters=q(ms="200"))], arrivals=closed(stages), maxInFlight=100, drainSeconds=5)]), threads=n)[0][0]
        for at, want in ((3.5, 20), (9.5, 40), (10.4, 40)): near(f"потоков {n}: сеансов через {at} с", busy(at), want, 3)
        near(f"потоков {n}: в конце подъёма", busy(7.8), 96, 6)
        same(f"потоков {n}: ступени", [(x["users_start"], x["users_end"]) for x in s["stages"]], [t[:2] for t in stages])
        for x, want in zip(s["stages"], (10, 20, 60, 40)): near(f"потоков {n}: в среднем {x['id']}", x["users_avg"], want, 1.5)
    slow = [(10, 10, 2), (4, 4, 6)]
    s = run(plan([flow(phases(*[(d, 1000, 1000) for *_, d in slow]), [step(parameters=q(ms="50000"))], arrivals=closed(slow, rampDownGraceSeconds=2), maxInFlight=10, drainSeconds=1)]))[0][0]
    same("обрыв", (s["stages"][0]["outcomes"]["interrupted"], s["failed_rate"]), (10, 0))

    back = [(4, 4, 1), (1, 1, 1), (4, 4, 1)]
    run(plan([flow(phases(*[(d, 1000, 1000) for *_, d in back]), [step(parameters=q(u="$user.id", i="$user.iteration"))], arrivals=closed(back, thinkMinMs=20, thinkMaxMs=20), maxInFlight=4, user={"keep": ["cookies", "connections"], "values": {}})]))
    first = [h[2]["u"] for h in hits if h[2]["i"] == "0"]
    same("на место ушедшего приходит новый человек", sorted(first), ["0", "1", "1", "2", "2", "3", "3"])

@check
def budget():
    """Прогон на число итераций: ровно столько первых шагов, и он кончается сам."""
    one = [(60, 1000, 1000)]
    for n in (1, 3, 24):
        s, code, *_ = run(plan([flow(phases(*one), [step()], arrivals=closed(iterations={"total": 1000}, maxDurationSeconds=60), maxInFlight=400)]), threads=n)[0]
        same(f"потоков {n}", (len(hits), s["iteration_budget"], code), (1000, {"planned": 1000, "started": 1000, "finished": 1000, "cut": 0, "not_started": 0}, 0))
        if s["duration_s"] > 10: raise AssertionError(f"не остановился сам: {s['duration_s']} с")
        near("частота ступени по настоящей длине", s["stages"][0]["duration_s"], s["duration_s"], 0.01) if s["stages"] else None
    run(plan([flow(phases(*one), [step()], arrivals=closed(iterations={"perUser": 50}, maxDurationSeconds=60), maxInFlight=20)])); same("на каждого", len(hits), 1000)
    s = run(plan([flow(phases((2, 1000, 1000)), [step(parameters=q(ms="500"))], arrivals=closed(iterations={"total": 1000}, maxDurationSeconds=2), maxInFlight=10, drainSeconds=5)]))[0][0]
    b = s["iteration_budget"]; same("не успел", (b["started"], b["started"] + b["not_started"], b["cut"]), (len(hits), 1000, 0))
    r = run(plan([flow(phases(*one), [step()], arrivals=closed(iterations={"total": 10}, maxDurationSeconds=60), maxInFlight=20)]))[0]
    if r[1] == 0 or "fewer" not in r[3]: raise AssertionError(f"10 итераций на 20 человек приняты: {r[3]}")
    for name, got in layouts(lambda **x: plan([flow(phases((2, 100, 100), (60, 200, 200)), [step()], arrivals={"kind": "open", "iterations": {"total": 500}, "maxDurationSeconds": 62})], **x)):
        same(f"{name}: открытая модель", (len(hits), total(got, lambda s: s["iteration_budget"]["planned"])), (500, 500)); on_time(name, [(2, 100, 100), (1.5, 200, 200)])

@check
def seed():
    """С одним зерном повторяются моменты, паузы, числа, строки и ветки; uuid — никогда. На 1 и 4 потоках и на частях."""
    inputs = {"i": {"kind": "iteration"}, "n": {"kind": "random", "min": 1, "max": 1000000}, "r": {"kind": "row", "data": "t", "order": "random"}, "s": {"kind": "row", "data": "t", "order": "shuffle"}, "u": {"kind": "uuid"}}
    args = q(i="$inputs.i", n="$inputs.n", r="$inputs.r#/n", s="$inputs.s#/n", u="$inputs.u")
    pause = {"client": {"pause": {"beforeMinMs": 100, "beforeMaxMs": 900}}}
    def one(**x): return plan([flow(phases((4, 50, 50)), [step(parameters=args), step("b", parameters=q(b="$inputs.i"), **pause)], inputs=inputs, arrivals={"kind": "open", "intervals": "poisson"})], data={"t": [{"n": i} for i in range(500)]}, **x)
    def seen(): return {h[2]["i"]: (h[2]["n"], h[2]["r"], h[2]["s"]) for h in hits if "i" in h[2]}, {h[2]["u"] for h in hits if "u" in h[2]}, {h[2]["i"]: h[0] for h in hits if "i" in h[2]}, {h[2]["b"]: h[0] for h in hits if "b" in h[2]}
    (got, *_), = run(one(seed="42")); first = seen(); ids = set(first[1])
    same("зерно в сводке", got["seed"], "42")
    t0 = min(first[2].values())
    for name, got in layouts(lambda **x: one(seed="42", **x)):
        now = seen(); same(f"{name}: значения", now[0], first[0]); same(f"{name}: uuid повторились", ids & now[1], set()); ids |= now[1]
        at = min(now[2].values())
        for what, k in (("моменты", lambda s, i: s[2][i]), ("паузы", lambda s, i: s[3][i] - s[2][i])):
            # Процессы частей стартуют каждый в свой миг: их общий старт сверяет coordinated.
            if what == "моменты" and "част" in name: continue
            off = sorted(abs((k(now, i) - (at if what == "моменты" else 0)) - (k(first, i) - (t0 if what == "моменты" else 0))) for i in first[0])
            if off[int(len(off) * 0.95)] > 0.03: raise AssertionError(f"{name}: {what} разошлись: медиана {off[len(off) // 2]:.3f}, p95 {off[int(len(off) * 0.95)]:.3f} с")
    run(one(seed="43")); same("другое зерно", seen()[0] == first[0], False)
    (got, *_), = run(one()); own = seen(); run(one(seed=got["seed"])); same("повтор с зерном из сводки", seen()[0], own[0])
    many = closed(users=5, thinkMinMs=100, thinkMaxMs=900, holdSeconds=4)
    who = {"w": {"kind": "user"}, "v": {"kind": "userIteration"}}
    starts = []
    for n in (1, 4):
        run(plan([flow(phases((4, 1000, 1000)), [step(parameters=q(w="$inputs.w", v="$inputs.v"))], inputs=who, arrivals=many, maxInFlight=5)], seed="42"), threads=n)
        t = min(h[0] for h in hits); starts.append({(h[2]["w"], h[2]["v"]): h[0] - t for h in hits})
    both = starts[0].keys() & starts[1].keys()
    if len(both) < 25 or max(abs(starts[0][k] - starts[1][k]) for k in both) > 0.1: raise AssertionError("паузы закрытой модели разошлись")

@check
def pace():
    """Темп: от начала до начала итераций человека и блока; ожидание в длительность не входит."""
    def go(n, ms, **x): return run(plan([flow(phases((8, 1000, 1000)), [step(parameters=q(ms=ms, u="$inputs.u"))], inputs={"u": {"kind": "user"}}, arrivals=closed(holdSeconds=8, paceMinMs=1000, paceMaxMs=1000, **x), maxInFlight=40)]), threads=n)[0][0]
    row = lambda s: (s["workflows"][0]["iterations"], s["workflows"][0].get("pace_missed", 0))
    for n in (1, 4):
        s = go(n, "200"); near(f"потоков {n}: итераций", len(hits), 320, 8); same("темп выдержан", row(s)[1], 0); near("длительность без ожидания", s["workflows"][0]["duration_ms"]["med"], 202, 12)
        by = collections.defaultdict(list)
        for h in hits: by[h[2]["u"]].append(h[0])
        gaps = sorted(b - a for t in by.values() for a, b in zip(sorted(t), sorted(t)[1:])); near("промежуток", gaps[len(gaps) // 2], 1, 0.02); near("наименьший", gaps[0], 1, 0.05)
        s = go(n, "1500"); near(f"потоков {n}: медленная цель", len(hits), 240, 10); same("все длиннее темпа", row(s)[1], row(s)[0])
        s = go(n, "200", thinkMinMs=2000, thinkMaxMs=2000); near(f"потоков {n}: темп от паузы", len(hits), 160, 8); same("пауза не нарушение", row(s)[1], 0)
    for ms, wait, missed in (("200", 1, None), ("1300", 1.3, 1)):
        a, b = node("a", [], parameters=q(ms=ms, w="a")), node("b", ["g"], parameters=q(w="b"))
        block = node("g", [], kind="block", steps=[a]); block["controls"].update({"paceMinMs": 1000, "paceMaxMs": 1000, "group": "g"})
        f = tree("w", [ph("stage_1", 0, 1, 1)], [a, b]); f["program"]["program"]["workflows"]["w"]["steps"] = [block, b]
        s = run(plan([f]))[0][0]
        at = {h[2]["w"]: h[0] for h in hits}; near(f"блок {ms} мс", at["b"] - at["a"], wait, 0.05)
        near("группа без ожидания", s["groups"][0]["duration_ms"]["med"], int(ms), 30); same("узел", [x.get("pace_missed") for x in s.get("flow_nodes", []) if x["step"] == "g"] or [None], [missed])

@check
def drain():
    """`drain`: после расписания ждут не дольше срока; оборванные — не ответы и не ошибки."""
    data = {"t": [{"ms": "300000" if i % 5 == 0 else "20"} for i in range(40)]}
    slow = [step(parameters=q(ms="$inputs.r#/ms"))]; rows = {"r": {"kind": "row", "data": "t", "order": "sequential"}}
    def cut(got): return (total(got, lambda s: s.get("iterations_cut")), total(got, lambda s: s["stages"][0].get("iterations_cut")))
    for name, got in layouts(lambda **x: plan([flow([ph("stage_1", 0, 2, 20)], slow, inputs=rows, hardDrainSeconds=2)], data=data, **x)):
        same(f"{name}: не дождались", cut(got), (8, 8)); same("не ошибки", [s["failed_rate"] for s in got], [0] * len(got)); same("ответов", total(got, lambda s: s["requests"]), 32)
        for s in got: near(f"{name}: длительность", s["duration_s"], 4, 0.4)
    s = run(plan([flow([ph("stage_1", 0, 2, 20)], slow, inputs=rows, hardDrainSeconds=0)], data=data))[0][0]; same("обрыв сразу", cut([s]), (8, 8)); near("конец", s["duration_s"], 2, 0.3)
    def nap(sec):
        a, b = node("a", []), node("b", ["a"]); a["controls"]["afterSeconds"] = sec; return {**tree("w", [ph("stage_1", 0, 2, 20)], [a, b], maxDurationSeconds=120), "hardDrainSeconds": 5}
    for n in (1, 4):
        s = run(plan([nap(60)]), threads=n)[0][0]; same(f"потоков {n}: паузу за сроком не досыпают", cut([s]), (40, 40)); near("конец", s["duration_s"], 2, 0.4)
        s = run(plan([nap(1)]), threads=n)[0][0]; same(f"потоков {n}: пауза в сроке", (cut([s]), s["requests"]), ((0, 0), 80))
        s = run(plan([flow(phases((2, 1000, 1000)), [step(parameters=q(ms="300000"))], arrivals=closed(holdSeconds=2), maxInFlight=5, hardDrainSeconds=1)]), threads=n)[0][0]; same(f"потоков {n}: закрытая модель", cut([s]), (5, 5)); near("конец", s["duration_s"], 3, 0.4)

@check
def stop():
    """`--stop-grace`: после сигнала новых стартов нет, начатые доработают свой срок, остальные оборваны и не ошибки цели."""
    data = {"t": [{"ms": "300000" if i % 5 == 0 else "1500"} for i in range(40)]}
    slow = [step(parameters=q(ms="$inputs.r#/ms"))]; rows = {"r": {"kind": "row", "data": "t", "order": "sequential"}}
    def make(**x): return plan([flow([ph("stage_1", 0, 60, 50)], slow, inputs=rows)], data=data, **x)
    def grace(v): return ("sh", "-c", f'exec "$0" "$@" --stop-grace {v}')
    for n in (1, 4):
        for v, wait in (("3s", 3), ("0s", 0)):
            s, code, _, err = run(make(), threads=n, prefix=grace(v), stop=4)[0]; x = s["stop"]; t = times()
            long = sum(h[2]["ms"] == "300000" for h in hits)
            same(f"потоков {n}, {v}: кто и срок", (x["by"], x["grace_ms"], code, s["failed_rate"]), ("signal", wait * 1000, 0, 0))
            same("все старты на счету", s["requests"] + x["cut"], len(hits)); near("конец", s["duration_s"], t[-1] + wait, 0.4)
            if wait: same("оборваны только зависшие", x["cut"], long); near("доработали", x["finished"], 60, 6)
            else: same("не ждали", x["finished"], 0)
    s = run(make(), threads=1, stop=2)[0][0]; same("без флага", s["stop"]["grace_ms"], 2000)
    r = run(make(), prefix=grace("3m"))[0]
    if r[1] != 2 or "stop-grace" not in r[3]: raise AssertionError(f"срок длиннее предела принят: {r[3]}")

@check
def skip():
    """`onBusy`: занятый слот — тик ждёт или пропускается; пачки после паузы при `skip` нет."""
    rows = [(16, 100, 100)]
    def go(n, **a): return run(plan([flow(phases(*rows), [step(parameters=q(freeze="2-12"))], arrivals={"kind": "open", **a}, maxInFlight=48)]), threads=n)[0][0]
    for n in (1, 4):
        s = go(n, onBusy="skip"); t = times(); near(f"потоков {n}: пропущено", s["unsent_slot"], 952, 12); near("после паузы сразу 100/с", between(t, 12.05, 13.05), 100, 5); same("все тики на счету", (len(hits) + s["unsent_slot"], s["planned"]), (1600, 1600))
        s = go(n); near(f"потоков {n}: ждущий тик", s["unsent_slot"], 0, 0); near("пачка после паузы", between(times(), 11.9, 13), 1060, 40)

@check
def own():
    """Свои расписания: людей ведут с пятой секунды, ступени рядом и не сложены; соседние частоты не меняются."""
    rows = [(4, 10, 10), (4, 40, 40), (4, 20, 20)]
    def three(prefix, off, *rows): return [{**p, "id": f"{prefix}.{p['id']}", "startsAfterSeconds": p["startsAfterSeconds"] + off} for p in phases(*rows)]
    def go(n, **x):
        people = flow(three("1", 5, (2, 500, 500), (3, 500, 500), (1, 500, 500)), [step(parameters=q(w="b"))], id="b",
            arrivals=closed(holdSeconds=6, startAfterSeconds=5, stages=[(0, 10, 2), (10, 10, 3), (10, 4, 1)], rampDownGraceSeconds=1, thinkMinMs=500, thinkMaxMs=500), maxInFlight=10)
        return run(plan([flow(three("0", 0, *rows), [step(parameters=q(w="a"))], id="a"), people]), threads=n, **x)[0][0]
    for n in (1, 4):
        s = go(n); first = min(h[0] for h in hits); a, b = ([h[0] - first for h in hits if h[2]["w"] == w] for w in "ab")
        same(f"потоков {n}: строки", [(x["id"], x["workflow"], x["start_s"], x["duration_s"], x["target_rps"]) for x in s["stages"]],
            [("0.stage_1", "a", 0, 4, 10), ("0.stage_2", "a", 4, 4, 40), ("0.stage_3", "a", 8, 4, 20), ("1.stage_1", "b", 5, 2, 500), ("1.stage_2", "b", 7, 3, 500), ("1.stage_3", "b", 10, 1, 500)])
        same("открытая часть", (len(a), between(a, 3.99, 7.99)), (280, 160)); same("итераций по ступеням", [x["planned"] for x in s["stages"][:3]], [40, 160, 80])
        if not 5 <= min(b) < 5.4: raise AssertionError(f"люди пришли в {min(b):.2f} с")
        near("людей на полке", s["stages"][4]["users_avg"], 10, 0.2); near("конец", s["duration_s"], 12, 0.3)
        same("все запросы в ступенях", sum(x["requests"] for x in s["stages"]), s["requests"]); same("достоверно", [x["unreliable"] for x in s["stages"]], [False] * 6)
    r = run(plan([flow(phases((2, 10, 10)), [step()], arrivals=closed(holdSeconds=2, startAfterSeconds=5))]))[0]
    if r[1] == 0 or "startAfterSeconds" not in r[3]: raise AssertionError(f"фаза раньше начала принята: {r[3]}")

@check
def chain():
    """`after`: следующий начинается после последнего ответа предшественника; не дождался — не начинается с причиной."""
    def part(i, name, ms, *rows, wait=3, on=None, **x):
        ps = [{**p, "id": f"{i}.{p['id']}"} for p in phases(*rows)]
        return {**flow(ps, [step(parameters=q(w=name, ms=str(ms)))], id=name, **{"maxInFlight": 200, **x}), **({"after": {"workflow": on, "maxWaitSeconds": wait}} if on else {})}
    def of(name): t = [(h[0], h[2]) for h in hits if h[2]["w"] == name]; return [at for at, _ in t]
    def turns(s): return {w["workflow"]: w.get("started_at_s", w.get("not_started")) for w in s.get("workflows", [{"workflow": "нет сводки"}])}
    for n in (1, 4):
        s, _, _, err = run(plan([part(0, "a", 700, (2, 40, 40)), part(1, "b", 100, (1, 50, 50), on="a"), part(2, "c", 10, (1, 30, 30), on="b"), part(3, "d", 10, (1, 20, 20), on="a")]), threads=n)[0]
        if not s: raise AssertionError(err)
        a, b, c, d = map(of, "abcd"); at = turns(s)
        same(f"потоков {n}: все итерации", (len(a), len(b), len(c), len(d)), (80, 50, 30, 20))
        if not max(a) + 0.7 <= min(b) < max(a) + 0.95: raise AssertionError(f"b начался через {min(b) - max(a):.3f} с после последнего старта a")
        if not max(b) + 0.1 <= min(c) < max(b) + 0.35: raise AssertionError(f"c начался через {min(c) - max(b):.3f} с")
        near("дерево разом", min(d) - min(b), 0, 0.03); near("начало b в сводке", at["b"], min(b) - min(a), 0.05); near("начало c в сводке", at["c"], min(c) - min(a), 0.05)
        near("ступень c", [x for x in s["stages"] if x["workflow"] == "c"][0]["start_s"], at["c"], 0.001); same("ступени", [x["requests"] for x in s["stages"]], [80, 50, 30, 20])
        s = run(plan([part(0, "a", 300000, (1, 5, 5), hardDrainSeconds=4), part(1, "b", 10, (1, 50, 50), on="a", wait=2), part(2, "c", 10, (1, 30, 30), on="b")]), threads=n)[0][0]
        same(f"потоков {n}: не дождался", (len(of("b")), len(of("c")), turns(s)["b"], turns(s)["c"]), (0, 0, "after_timeout", "after_dropped"))
        people = part(1, "b", 10, (2, 500, 500), on="a", arrivals=closed(holdSeconds=2, thinkMinMs=100, thinkMaxMs=100), maxInFlight=8)
        s = run(plan([part(0, "a", 100, (1, 20, 20)), people]), threads=n)[0][0]; t = of("b"); near(f"потоков {n}: люди после", max(t) - min(t), 1.9, 0.2); near("людей разом", len(t) / 8, 18, 2)
    for bad, word in (({"workflow": "zz", "maxWaitSeconds": 1}, "zz"), ({"workflow": "b", "maxWaitSeconds": 1}, "circle")):
        r = run(plan([{**part(0, "a", 10, (1, 5, 5)), "after": bad}, part(1, "b", 10, (1, 5, 5), on="a")]))[0]
        if r[1] == 0 or word not in r[3]: raise AssertionError(f"принято: {r[3]}")

def sniffed(mark, go):
    """Моменты пакетов на lo с текстом `mark` по часам ядра: свой сервер на Python разбирает залп дольше, чем тот идёт."""
    import socket, struct
    s = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3)); s.bind(("lo", 0)); s.settimeout(0)
    s.setsockopt(socket.SOL_SOCKET, 33, 256 << 20); s.setsockopt(socket.SOL_SOCKET, 35, 1)
    try:
        out = go(); at = []
        while True:
            try: data, anc, _, src = s.recvmsg(4096, 128)
            except BlockingIOError: break
            if src[2] == 4 or mark not in data: continue
            sec, ns = struct.unpack("qq", anc[0][2][:16]); at.append(sec + ns / 1e9)
        return out, sorted(at)
    finally: s.close()

@check
def gather():
    """Точка сбора: партия бьёт разом, лишний ждёт следующую, по сроку уходят пришедшие, `all`, конец расписания, отказы."""
    def ask(name, *after): return node(name, after, parameters=q(w=name, ms="1"))
    def point(users, ms, *after, id="sale"): return node(id, after, kind="gather", users=users, timeoutMs=ms)
    def nodes(users, ms): return [ask("ready"), point(users, ms, "ready"), ask("hit", "sale")]
    def wf(ps, ns, **x): return {**tree("w", ps, ns, maxDurationSeconds=120), **x}
    def people(n, ns, hold, **a): return wf(phases((hold, 500, 500)), ns, maxInFlight=n, drainSeconds=30, arrivals=closed(holdSeconds=hold, **{"thinkMinMs": 60000, "thinkMaxMs": 60000, **a}))
    def go(w, n):
        (s, _, _, err), at = sniffed(b"w=hit", lambda: run(plan([w]), threads=n)[0])
        if not s: raise AssertionError(err)
        out = [[at[0]]] if at else []
        for a, b in zip(at, at[1:]):
            if b - a > 0.2: out.append([])
            out[-1].append(b)
        return s, s["gathers"], out
    for n in (1, 4):
        name = f"потоков {n}"
        s, g, got = go(people(501, nodes(500, 4000), 8), n); print(f"    {name}: окна партий, мс {[round((x[-1] - x[0]) * 1000, 1) for x in got]}, {g}")
        same(f"{name}: партии", [len(x) for x in got], [500, 1]); same("сводка", [g[0][k] for k in ("workflow", "step", "full", "partial", "size_min", "size_max")], ["w", "sale", 1, 1, 1, 500])
        # 10 мс обещаны четырём потокам: одному ядру 500 запросов стоят примерно столько же.
        if n == 4 and got[0][-1] - got[0][0] > 0.010: raise AssertionError(f"{name}: партия размазана на {(got[0][-1] - got[0][0]) * 1000:.1f} мс")
        s, g, got = go(wf(phases((1, 300, 300, {"count": 300}), (6, 0, 0, {"measure": False})), nodes(500, 3000), maxInFlight=500), n)
        first = min(h[0] for h in hits if h[2]["w"] == "ready"); hit = min(h[0] for h in hits if h[2]["w"] == "hit")
        same(f"{name}: по сроку", (len(got[0]), g[0]["full"], g[0]["size_max"]), (300, 0, 300)); near("срок первого", hit - first, 3.0, 0.1)
        s, g, got = go(people(40, nodes("all", 5000), 3, thinkMinMs=300, thinkMaxMs=300), n)
        if len(got) < 6 or any(len(x) != 40 for x in got[:-1]) or g[0]["full"] < 6: raise AssertionError(f"{name}: все люди: {[len(x) for x in got]} {g}")
        s, g, got = go(people(50, [*nodes(50, 60000), point(50, 60000, "hit", id="again"), ask("last", "again")], 3), n)
        same(f"{name}: две точки", [(x["step"], x["full"], x["partial"]) for x in g], [("sale", 1, 0), ("again", 1, 0)])
        s, g, got = go(wf(phases((2, 20, 20)), nodes(100, 60000), maxInFlight=100), n)
        same(f"{name}: конец расписания", (sum(map(len, got)), g[0]["full"]), (40, 0)); near("длительность", s["duration_s"], 2, 0.4)
    for bad, word in ((people(500, nodes(600, 3000), 2), "600"), (wf(phases((1, 5, 5)), nodes("all", 3000)), "closed"), ({**wf(phases((1, 5, 5)), nodes(5, 3000)), "role": "background"}, "background"), (people(5, nodes(1, 3000), 2), "users")):
        r = run(plan([bad] if bad["role"] != "background" else [bad, flow(phases((1, 5, 5)), [step()], id="v")]))[0]
        if r[1] == 0 or word not in r[3]: raise AssertionError(f"принято: {r[3]}")

def widest(t, span=1.0):
    """Больше всего запросов в любом окне `span`."""
    best = lo = 0
    for i, x in enumerate(t):
        while x - t[lo] >= span: lo += 1
        best = max(best, i - lo + 1)
    return best

@check
def throttle():
    """Потолок запросов: 800/с под 500, полная очередь, запас, обрыв ждущих, хост внутри прогона, повторы, ступени потолка, отказы."""
    def cap(*rows, scope={"kind": "run"}, **x): return {"scope": scope, "phases": phases(*rows), **x}
    def load(rate, dur, caps, w={}, **x): return plan([flow(phases((dur, rate, rate)), [step(**w)], drainSeconds=30)], requestCaps=caps, **x)
    def row(got, key, k=0): return total(got, lambda s: s["throttle"][k][key])
    for name, got in [] if os.environ.get("REST") else layouts(lambda **x: load(800, 6, [cap((1, 500, 500), queue=100000)], **x)):
        t = times(); print(f"    {name}: окно 1 с — {widest(t)}, всего {len(t)} за {t[-1]:.2f} с, {[s['throttle'] for s in got]}")
        same(f"{name}: дошли все", (len(t), row(got, "throttled"), max(s["failed_rate"] for s in got)), (4800, 0, 0)); near(f"{name}: в среднем", between(t, 1, 8) / 7, 500, 10)
        if widest(t) > 550: raise AssertionError(f"{name}: в окне {widest(t)}")
        # Ожидание — не время цели: оно отдельно.
        if max(s["latency_ms"]["p95"] for s in got) > 200 or min(s["throttle"][0]["wait_ms"]["p95"] for s in got) < 1500: raise AssertionError(f"{name}: {[(s['latency_ms'], s['throttle']) for s in got]}")
    for name, got in [] if os.environ.get("REST") else layouts(lambda **x: load(800, 10, [cap((1, 500, 500), queue=1000)], **x)):
        lost = row(got, "throttled"); print(f"    {name}: очередь полна — {lost} не ушло, пик очереди {row(got, 'queue_max')}")
        near(f"{name}: не ушло", lost, 2000, 80); same(f"{name}: сошлось", (len(hits) + lost, total(got, lambda s: s["requests"]), max(s["failed_rate"] for s in got), any("generator_errors" in s for s in got)), (8000, len(hits), 0, False))
        if row(got, "queue_max") > 1008: raise AssertionError(f"{name}: очередь {row(got, 'queue_max')}")
    for name, got in layouts(lambda **x: load(300, 4, [cap((1, 500, 500))], **x)):
        on_time(name, [(4, 300, 300)]); near(f"{name}: никто не ждал", row(got, "waited"), 0, 24)
    for n in (1, 4):
        p = load(800, 4, [cap((1, 200, 200), queue=100000)]); p["workflows"][0]["hardDrainSeconds"] = 1
        s = run(p, threads=n)[0][0]; t = times(); o = s["workflows"][0]["outcomes"]
        near(f"потоков {n}: ждущих оборвали", t[-1], 5, 0.4); same("исходы", o["completed"] + o["interrupted"], 3200); near("оборвали ждущих, а не ушедших", o["completed"], len(t), 3); near("длительность", s["duration_s"], 5, 0.5)
        two = {"target": f"http://127.0.0.1:{port}", "other": f"http://localhost:{port}"}
        v = flow(phases((6, 200, 200)), [step(parameters=q(w="v"))], id="v", deploymentId="other", hardDrainSeconds=0, maxInFlight=2000)
        s = run(plan([flow(phases((6, 600, 600)), [step(parameters=q(w="w"))], hardDrainSeconds=0, maxInFlight=4000), v], targets=two, requestCaps=[cap((1, 500, 500), queue=100000), cap((1, 50, 50), scope={"kind": "host", "id": "localhost"}, queue=100000)]), threads=n)[0]
        if not s[0] or not hits: raise AssertionError((s[3], json.dumps(s[0])[:1500]))
        s = s[0]; t0 = min(h[0] for h in hits); by = collections.Counter(h[2]["w"] for h in hits if 1 <= h[0] - t0 < 6); print(f"    потоков {n}: за 5 с {dict(by)}")
        near(f"потоков {n}: хосту", by["v"] / 5, 50, 4); near(f"потоков {n}: остальное — другим", by["w"] / 5, 450, 12)
        same("строки", [x["scope"] for x in s["throttle"]], ["run", "host localhost"])
        p = load(100, 5, [cap((1, 100, 100), scope={"kind": "workflow", "id": "w"}, queue=100000)], {"parameters": q(codes="503,200", k="$inputs.i"), "client": {"retry": {"maxAttempts": 2, "on": ["5xx"], "backoff": "fixed", "delayMs": 10, "maxDelayMs": 100, "jitter": "none", "respectRetryAfter": False}}}); p["workflows"][0]["program"]["inputs"] = {"i": {"kind": "iteration"}}
        s = run(p, threads=n)[0][0]; t = times(); same(f"потоков {n}: повторы", len(t), 1000); near("повторы тоже под потолком", between(t, 1, 9) / 8, 100, 3)
        run(load(400, 9, [cap((3, 100, 100), (3, 100, 300), (1, 300, 300), queue=100000)]), threads=n); t = times()
        near(f"потоков {n}: ступени потолка", [between(t, 0, 3), between(t, 3, 6), between(t, 6, 9)][1], 600, 25); near("первая", between(t, 0, 3), 300, 14); near("последняя", between(t, 6, 9), 900, 20)
    # Доля потока не меньше запроса в секунду.
    s = run(load(10, 6, [cap((1, 2, 2), queue=100)]), threads=4)[0][0]; near("два в секунду", between(times(), 0, 6), 12, 2)
    for bad, word in ((cap((1, 0, 0)), "above 0"), (cap((1, 5, 5), queue=0), "queue"), (cap((1, 5, 5), scope={"kind": "workflow", "id": "no"}), "no"), (cap((1, 5, 5), scope={"kind": "host"}), "id"), (cap(), "phases")):
        r = run(load(5, 1, [bad]))[0]
        if r[1] == 0 or word not in r[3]: raise AssertionError(f"принято: {r[3]}")

@check
def balance():
    """Несколько адресов цели: поровну и по весам, ни одной разорванной итерации, человек с памятью и комната — на одном, упавший адрес."""
    came, socks = {}, {}
    def handler(name):
        async def talk(r, w):
            socks[name].add(w)
            try:
                while True:
                    head = (await r.readuntil(b"\r\n\r\n")).decode(); came[name].append(dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(head.split(" ")[1]).query)))
                    w.write(b'HTTP/1.1 200 X\r\ncontent-type: application/json\r\nset-cookie: at=' + name.encode() + b'\r\ncontent-length: 2\r\n\r\n{}')
            except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
            finally: w.close()
        return talk
    def start(name, at=0):
        socks[name] = set(); srv = asyncio.run_coroutine_threadsafe(asyncio.start_server(handler(name), "127.0.0.1", at, backlog=4096), loop).result(5)
        return srv, srv.sockets[0].getsockname()[1]
    def kill(name):
        up[name][0].close()
        for w in list(socks[name]): w.transport.abort()
    up = {n: start(n) for n in "abcd"}; url = {n: f"http://127.0.0.1:{up[n][1]}" for n in "abcd"}
    def pool(**w): return [{"url": url[n], "weight": k} for n, k in w.items()]
    def go(p, n, pools, clear=True):
        for x in "abcd": came[x] = []
        p = {**p, "targets": {t: v[0]["url"] for t, v in pools.items()}, "targetPools": pools}
        return run(p, threads=n)[0]
    def held(key, names="ab"): sets = [{x[key] for x in came[n]} for n in names]; return [len(s) for s in sets], len(sets[0] & sets[1])
    def three(**x): return [step(i, parameters=q(i="$inputs.i", **x)) for i in ("one", "two", "three")]
    num = {"i": {"kind": "iteration"}}
    for n in (1, 4):
        w = flow(phases((5, 200, 200)), three(), inputs=num); name = f"потоков {n}"
        got = go(plan([w]), n, {"target": pool(a=1, b=1)}); s = got[0]
        if not s.get("target_addresses"): raise AssertionError((s, got[3]))
        same(f"{name}: поровну", (held("i"), len(came["a"]), len(came["b"])), (([500, 500], 0), 1500, 1500))
        same("сводка", [[x[k] for k in ("target", "url", "iterations", "requests", "failed")] for x in s["target_addresses"]], [["target", url["a"], 500, 1500, 0], ["target", url["b"], 500, 1500, 0]])
        go(plan([w]), n, {"target": pool(a=3, b=1)}); same(f"{name}: веса", held("i"), ([750, 250], 0))
        both = [step("one", parameters=q(i="$inputs.i")), step("two", "far", parameters=q(i="$inputs.i"))]; p = plan([flow(phases((5, 200, 200)), both, inputs=num)]); p["operations"].append({**p["operations"][0], "id": "far", "deploymentId": "far"})
        go(p, n, {"far": pool(c=1, d=1), "target": pool(a=1, b=1)}); x = [{y["i"] for y in came[k]} for k in "abcd"]
        same(f"{name}: две цели независимо", sorted(len(x[i] & x[j]) for i in (0, 1) for j in (2, 3)), [250] * 4)
        room = flow(phases((4, 5, 5)), [step(i, parameters=q(r="$room.id")) for i in ("one", "two")], room={"size": 4})
        got = go(plan([room]), n, {"target": pool(a=1, b=1)})
        if not got[0].get("requests"): raise AssertionError((got[3], json.dumps(got[0])[:900]))
        same(f"{name}: комната вместе", held("r"), ([10, 10], 0))
        # Человек с памятью: все его итерации — на один адрес.
        man = flow(phases((4, 40, 40)), three(u="$inputs.u"), inputs={**num, "u": {"kind": "user"}}, arrivals=closed(holdSeconds=4, thinkMinMs=100, thinkMaxMs=100), maxInFlight=40)
        man["user"] = {"keep": [], "values": {"seen": 1}}
        got = go(plan([man]), n, {"target": pool(a=1, b=1)})
        if not got[0].get("requests"): raise AssertionError(got[3])
        same(f"{name}: человек", held("u"), ([20, 20], 0))
        # Второй адрес гаснет: прогон доходит. Гаснут оба — останавливается.
        long = plan([flow(phases((16, 50, 50)), three(), inputs=num)])
        t = threading.Timer(1.5, lambda: loop.call_soon_threadsafe(kill, "b")); t.start(); s = go(long, n, {"target": pool(a=1, b=1)})[0]; t.join(); up["b"] = start("b", up["b"][1])
        a, b = s["target_addresses"]; near(f"{name}: дошёл", s["duration_s"], 16, 0.5); same("не остановлен", (s.get("target_stop"), a["failed"], a["iterations"]), (None, 0, 400))
        if b["failed"] < 0.85 * b["iterations"] or not 390 <= b["iterations"] <= 400: raise AssertionError(b)
        t = threading.Timer(1.5, lambda: [loop.call_soon_threadsafe(kill, x) for x in "ab"]); t.start(); s = go(long, n, {"target": pool(a=1, b=1)})[0]; t.join(); up.update({x: start(x, up[x][1]) for x in "ab"})
        same(f"{name}: оба погасли", s.get("target_stop", {}).get("reason"), "no_response"); near("остановка", s["duration_s"], 11.6, 1.2)
    for pools, word in (([{"url": url["b"], "weight": 1}], "first address"), ([{"url": url["a"], "weight": 0}], "weight"), ([{"url": url["a"], "weight": 1}] * 2, "listed twice")):
        r = run({**plan([flow(phases((1, 5, 5)), [step()])]), "targets": {"target": url["a"]}, "targetPools": {"target": pools}})[0]
        if r[1] == 0 or word not in r[3]: raise AssertionError(f"принято: {r[3]}")

def steered(p, cmds, threads=1):
    """Прогон с сокетом; `cmds` — (секунда от первого запроса, *слова команды[, id]). Ответ — сводка, stderr и ответы на команды."""
    sock = f"{tmp}/ctl.sock"; hits.clear(); seen.clear(); json.dump(p, open(f"{tmp}/c.json", "w")); got = []
    async def go():
        proc = await asyncio.create_subprocess_exec(B, "run", "--plan", f"{tmp}/c.json", "--summary", f"{tmp}/c.out.json", "--control", sock, "--allow-parallel", stdout=-1, stderr=-1, env={**os.environ, "LOADGEN_THREADS": str(threads)})
        done = asyncio.ensure_future(proc.communicate()); now = asyncio.get_running_loop().time
        while not hits and not done.done(): await asyncio.sleep(0.005)
        for at, *words in cmds:
            await asyncio.sleep(max(0, hits[0][0] + at - now()) if hits else 0)
            c = await asyncio.create_subprocess_exec(B, "control", sock, *words, stdout=-1, stderr=-1); out, err = await c.communicate(); got.append((c.returncode, (out + err).decode().strip()))
        return (await done)[1].decode()
    err = asyncio.run(go()); s = json.load(open(f"{tmp}/c.out.json")) if os.path.exists(f"{tmp}/c.out.json") else {}
    if s: os.remove(f"{tmp}/c.out.json")
    if os.path.exists(sock): raise AssertionError("сокет остался")
    return s, err, got

@check
def control():
    """Команды на ходу: рампа 20 → 50, пауза, продолжение, следующая ступень; отказы; закрытая модель."""
    plain = lambda **x: plan([flow(phases((40, 20, 20), (20, 50, 50)), [step()])], **x)
    for n in (1, 4):
        s, err, got = steered(plain(), [(2.3, "rate", "50", "--over", "10s"), (3, "rate", "51"), (17.3, "pause"), (24.3, "resume"), (29.3, "hold"), (33.3, "next")], n)
        if not s: raise AssertionError(err)
        same(f"потоков {n}: ответы", [c for c, _ in got], [0, 1, 0, 0, 0, 0]); same("отказ", "above the plan's peak of 50" in got[1][1], True)
        at = [json.loads(o)["applies_at_s"] for c, o in got if c == 0]; t = times(); r1, p1, r2, h, nx = at
        same(f"потоков {n}: управление", [(x["at_s"], x["command"], x.get("rate")) for x in s["control"]], [(r1, "rate", 50), (p1, "pause", None), (r2, "resume", None), (h, "hold", None), (nx, "next", None)])
        if not 2.3 < r1 <= 4: raise AssertionError(f"команда с {r1} с")
        for sec in range(0, nx + 20):
            want = 20 if sec < r1 else 20 + 3 * min(10, sec + 0.5 - r1) if sec < p1 else 0 if sec < r2 else 50
            near(f"потоков {n}: секунда {sec}", between(t, sec - 0.005, sec + 0.995), want, max(1.6, want * 0.05))
        near("конец", max(t), nx + 20, 0.1); same("не отправлено", s.get("unsent", 0), 0)
        ids = [(x["id"], x["start_s"], x["duration_s"], x.get("manual", False)) for x in s["stages"]]
        same("ступени", ids, [("stage_1", 0, r1, False), ("manual-1-ramp", r1, 10, True), ("manual-1", r1 + 10, p1 - r1 - 10, True), ("manual-2", p1, r2 - p1, True), ("manual-3", r2, h - r2, True), ("manual-4", h, nx - h, True), ("stage_2", nx, 20, False)])
        same("запросы ступеней", sum(x["requests"] for x in s["stages"]), len(t)); same("план ступеней", [x["planned"] for x in s["stages"]][-1], 1000)
        if (late := max(x.get("dispatch_delay_p99_ms", 0) for x in s["stages"])) > 50: raise AssertionError(f"опоздание {late} мс")
        people = [(20, 20, 6), (60, 60, 14)]
        s, err, got = steered(plan([flow(phases(*[(d, 1000, 1000) for *_, d in people]), [step(parameters=q(ms="200"))], arrivals=closed(people), maxInFlight=60)]), [(1.3, "rate", "40", "--over", "2s"), (6.3, "pause"), (10.3, "resume"), (11, "rate", "61")], n)
        if not s: raise AssertionError(err)
        same(f"потоков {n}: ответы людей", [c for c, _ in got], [0, 0, 0, 1]); a, b, c = (json.loads(o)["applies_at_s"] for x, o in got if x == 0)
        for sec, want in ((a - 0.5, 20), (a + 3, 40), (b - 0.3, 40), (b + 1, 0), (c - 0.3, 0), (c + 1, 40)): near(f"потоков {n}: людей через {sec} с", busy(sec), want, 3)

@check
def control_ramp():
    """20 → 50 за 30 с: секунды на рампе и после неё у цели."""
    for n in (1, 4):
        s, err, got = steered(plan([flow(phases((40, 20, 20), (5, 50, 50)), [step()])]), [(2.3, "rate", "50", "--over", "30s")], n)
        if not s: raise AssertionError(err)
        r, t = json.loads(got[0][1])["applies_at_s"], times()
        for sec in range(45): near(f"потоков {n}: секунда {sec}", between(t, sec - 0.005, sec + 0.995), 20 if sec < r else 20 + min(30, sec + 0.5 - r), 2)

@check
def control_limits():
    """Доли сценариев складываются в заданную частоту; планы, которыми не управляют, отвергнуты до начала."""
    s, err, got = steered(plan([flow(phases((6, 10, 10)), [step()], id="y", maxInFlight=100), flow(phases((6, 15, 15)), [step()], id="z", maxInFlight=100)]), [(1, "rate", "5")])
    if not s: raise AssertionError(err)
    same("доли", [x["target_rps"] for x in s["stages"]], [25, 5]); near("запросов", len(hits), 25 * json.loads(got[0][1])["applies_at_s"] + 5 * (6 - json.loads(got[0][1])["applies_at_s"]), 3)
    for p, word in ((plan([flow(phases((3, 10, 10)), [step()], arrivals={"kind": "once"})]), "one iteration"), (plan([flow(phases((3, 10, 10, {"count": 20})), [step()])]), "number of iterations")):
        s, err, _ = steered(p, [])
        if s or word not in err: raise AssertionError(f"не отказано: {err}")

@check
def pause():
    """Больше десяти минут на паузе прогон не стоит (долго: только с FULL=1); минута паузы — запросов нет."""
    if not os.environ.get("FULL"): print("   пропуск: десять минут, нужен FULL=1"); return
    s, err, got = steered(plan([flow(phases((900, 20, 20)), [step()])]), [(2, "pause")], 4)
    at = json.loads(got[0][1])["applies_at_s"]; same("запросов", len(hits), at * 20); near("конец", s["duration_s"], at + 600, 1.5); same("не отправлено", s.get("unsent", 0), 0)
    print("   причина:", err.strip().split("\n")[-1][:200])
    if "paused_too_long" not in err: raise AssertionError(err[-500:])

bad = 0
for name, f in checks.items():
    if only and name not in only: continue
    try: f(); print("same", name, flush=True)
    except AssertionError as e: bad += 1; print("DIFF", name, e, flush=True)
sys.exit(bad > 0)

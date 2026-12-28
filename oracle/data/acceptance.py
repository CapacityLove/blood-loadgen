"""Большие числа приёмки 2.51, 2.57 и 2.64: acceptance.py LOADGEN [имя…]. Идёт минуты, поэтому отдельно от check.py; цель и помощники — его."""
import os, subprocess, sys, tempfile, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check as c
from check import *
cases = {}
def case(f): cases[f.__name__] = f; return f
def parts(p, a, b): return segment(p, f"0,{a},1", f"0:{a}"), segment(p, f"0,{a},1", f"{a}:1")
def ways(n, a):
    """Один процесс и две его части с весами `a`."""
    return (("одна машина", lambda p: (p,)), (f"части {a}", lambda p: parts(p, a, None)))

@case
def rows_10k(n):
    """10 000 строк `once` при 100/с: все разные, конец на 100-й секунде ± 1; то же на частях 60:40."""
    p = plan([flow([ph(110, 100)], ROW, inputs=row(order="once"))], data=table(10000))
    for name, of in ways(n, "3/5"):
        got = run(*of(p), threads=n); same(name, (len(hits), len(set(drawn()))), (10000, 10000))
        ends = [g[0]["data"][0]["exhausted_at_s"] for g in got]
        for at in ends: near(name + ": кончились", at, 100, 1)
        print(f"     {name}: {len(hits)} запросов, {len(set(drawn()))} разных, конец на {ends} с", flush=True)

@case
def numbers_100k(n):
    """100 000 итераций: `$run.iteration` и счётчик без повтора; то же на частях 1:2."""
    p = plan([flow([ph(50, 2000)], [step("a", parameters=q(i="$run.iteration", v="$inputs.c"))], inputs={"c": {"kind": "counter"}})])
    for name, of in ways(n, "1/3"):
        run(*of(p), threads=n); i, v = [h.q["i"] for h in hits], [h.q["v"] for h in hits]
        near(name, len(i), 100000, 1); same(name + ": без повтора", (len(set(i)), len(set(v))), (len(i), len(i)))
        print(f"     {name}: {len(i)} запросов, номеров {len(set(i))}, счётчик {len(set(v))}", flush=True)

@case
def people_100k(n):
    """100 000 человек: почты разные и только в example.*, номера сверяет программа на Go."""
    here = os.path.dirname(os.path.abspath(__file__)); sums = f"{c.tmp}/sums"
    subprocess.run(["go", "build", "-o", sums, f"{here}/sums/main.go"], check=True)
    def judged(got, kinds):
        lines = "".join(f"{kind}\t{h[key]}\n" for h in got for key, kind in kinds.items())
        done = subprocess.run([sums], input=lines, capture_output=True, text=True); same("Go", (done.returncode, done.stdout.strip()), (0, f"{len(got) * len(kinds)} верных"))
        # Программа обязана замечать ошибку: последняя цифра каждого вида сдвинута.
        for key, kind in kinds.items():
            v = got[0][key]; wrong = v[:-1] + str((int(v[-1]) + 1) % 10); same("Go: неверный " + kind, subprocess.run([sums], input=f"{kind}\t{wrong}\n", capture_output=True, text=True).returncode, 1)
        return done.stdout.strip()
    for locale, kinds in (("en", {"card": "card", "iban": "iban"}), ("ru", {"inn": "inn", "inn_org": "inn", "ogrn": "ogrn", "snils": "snils"})):
        inputs = {"p": {"kind": "fake", "type": "person", "locale": locale}, **{k: {"kind": "fake", "type": k, "locale": locale} for k in kinds}}
        p = plan([flow([ph(50, 2000)], [step("a", parameters=q(m="$inputs.p#/email", **{k: "$inputs." + k for k in kinds}))], inputs=inputs)])
        for name, of in ways(n, "1/2"):
            run(*of(p), threads=n); got = [h.q for h in hits]; near(name, len(got), 100000, 1)
            same(name + ": почты", len({h["m"] for h in got}), len(got)); same("домены", {h["m"].split("@")[1] for h in got} <= {"example.com", "example.org"}, True)
            print(f"     {locale}, {name}: {len(got)} людей, почт {len({h['m'] for h in got})}, Go: {judged(got, kinds)}", flush=True)

bad = 0; only = sys.argv[2:]
for name, f in cases.items():
    if only and name not in only: continue
    for n in (1, 4):
        at = time.time()
        try: f(n); print(f"ok   {name} потоков {n}, {time.time() - at:.0f} с", flush=True)
        except Exception as e: bad += 1; print(f"FAIL {name} потоков {n}: {type(e).__name__} {str(e)[:600]}", flush=True)
sys.exit(1 if bad else 0)

"""Приёмка подготовки пользователя (2.12) на живом движке: users.py LOADGEN [имя…], каждый случай — на 1 и 4 потоках."""
import os, re, sys
here = os.path.dirname(os.path.abspath(__file__))
# Сервер, сборка плана и запуск — те же, что у проверок данных.
src = open(os.path.join(here, "../data/check.py")).read()
exec(compile(src[:src.index("# --- 2.50")], "data", "exec"))

TOKEN = {"token": "$response.body#/token"}
class Shop:
    """Вход выдаёт токен; `bad` — номера людей, которым отвечают 500; `ttl` — сколько секунд токен годен."""
    def __init__(s, bad=(), ttl=0): s.bad = bad; s.ttl = ttl; s.given = {}; s.logins = []; s.outs = []; s.live = {}; s.twice = 0
    def login(s, h):
        s.logins.append(h.q["u"])
        if int(h.q["u"]) in s.bad: return 500, {}, []
        t = f"t{len(s.logins)}"; s.given[t] = (h.q["u"], h.at); return 200, {"token": t}, []
    def cart(s, h):
        u, at = s.given.get(h.head.get("x-session"), (None, 0))
        if u != h.q["u"]: s.twice += 1
        return (401, {}, []) if s.ttl and h.at - at > s.ttl else (200, {}, [])
    def add(s, h): s.outs.append((h.q["u"], h.head.get("x-session"))); return 200, {}, []
    def reply(s): return {"/login": s.login, "/cart": s.cart, "/add": s.add}
def program(id, steps): return {"id": id, "name": id, "steps": steps}
SESSION = {"in": "header", "name": "X-Session", "value": "$user.token"}
def care(f, options=None, teardown=False, ms=0):
    f["program"]["steps"] = [step("cart", "cart", parameters=[SESSION, *q(u="$user.id", i="$user.iteration", **({"ms": str(ms)} if ms else {}))])]
    return {**f, "user": {"keep": [], "values": {"token": None}}, "userOptions": {"retryTimes": 1, "retryDelayMs": 100, **(options or {})},
        "userSetup": program("s", [step("login", "login", parameters=q(u="$user.id"), outputs=TOKEN, effects=[{"do": "user", "set": {"token": "$steps.login.outputs.token"}}])]),
        **({"userTeardown": program("t", [step("out", "add", parameters=[SESSION, *q(u="$user.id")])])} if teardown else {})}
def setup_of(got): return got["workflows"][0]["user_setup"]

@check
def once(n):
    """50 человек, 1000 итераций: 50 входов, свой токен у каждого, 50 соединений, 50 прощаний, вне ступеней."""
    s = Shop(); f = care(closed(50, 60, [], 0), teardown=True); f["arrivals"].update(iterations={"total": 1000}, maxDurationSeconds=60)
    got, code, _ = run(plan([f]), threads=n, reply=s.reply())[0]
    same("входы", (len(s.logins), len(set(s.logins))), (50, 50)); same("чужой токен", s.twice, 0); same("корзин", len(at("/cart")), 1000); same("соединений", conns[0], 50)
    same("прощания", (len(s.outs), len(set(s.outs))), (50, 50)); same("прощались со своим токеном", all(s.given[t][0] == u for u, t in s.outs), True)
    x = setup_of(got); same("сводка", (x["runs"], x["failed"], x["users_lost"], x["requests"], got["workflows"][0]["user_teardown"]), (50, 0, 0, 50, {"runs": 50, "failed": 0, "missed": 0}))
    same("ступень", (got["requests"], got["stages"][0]["planned"], got["iteration_budget"]["finished"], code), (1000, 1000, 1000, 0))

@check
def lost(n):
    """Двоим вход отвечает 500: они выбывают после повтора, остальные работают. Не вошёл никто — остановка."""
    s = Shop(bad=(3, 7)); got, *_ = run(plan([care(closed(10, 2, []))]), threads=n, reply=s.reply())[0]
    x = setup_of(got); same("выбыли", (x["users_lost"], x["failed"], x["runs"], x["failed_requests"]), (2, 4, 12, 4)); same("причина", [(r["step"], r["count"]) for r in x["failed_at"]], [("login", 4)])
    same("работают", sorted({int(h.q["u"]) for h in at("/cart")}), [0, 1, 2, 4, 5, 6, 8, 9])
    s = Shop(bad=range(10)); got, code, out = run(plan([care(closed(10, 30, []))]), threads=n, reply=s.reply())[0]
    if "user_setup_failed" not in out or got["duration_s"] > 5: raise AssertionError(f"не остановился: {code} {got.get('duration_s')} {out[-300:]}")
    same("итераций нет", (len(at("/cart")), setup_of(got)["all_lost"]), (0, True))

@check
def renew(n):
    """Токен живёт секунду: 401 — провал этой итерации, следующая — после нового входа. Вечные 401 — человек выбывает."""
    s = Shop(ttl=1); got, *_ = run(plan([care(closed(10, 5, []), {"renewStatuses": [401]})]), threads=n, reply=s.reply())[0]
    x = setup_of(got); w = got["workflows"][0]
    if not 30 <= x["renewed"] <= 50: raise AssertionError(f"обновлений {x['renewed']}")
    same("провал на обновление", w["outcomes"]["failed"], x["renewed"]); same("никто не выбыл", x["users_lost"], 0)
    s = Shop(ttl=-1); got, _, out = run(plan([care(closed(4, 30, []), {"renewStatuses": [401]})]), threads=n, reply=s.reply())[0]
    same("четыре итерации и конец", (len(at("/cart")), setup_of(got)["users_lost"], got["duration_s"] < 5), (16, 4, True))

@check
def pool(n):
    """Пул 20 сеансов при нужде в 40: нехватка — `unsent_slot`, сеанс не служит двоим сразу; входы до начала, ровно за `over`."""
    s = Shop(); f = care(flow([ph(4, 80)], []), {"pool": 20, "poolOverSeconds": 2}, teardown=True, ms=500)
    got, *_ = run(plan([f]), threads=n, reply=s.reply())[0]; st = got["stages"][0]
    same("входы", sorted(map(int, s.logins)), list(range(20))); near("половина не ушла", st["unsent_slot"], 160, 25); same("чужой сеанс", s.twice, 0)
    first = min(h.at for h in at("/cart")); near("входы ровно за две секунды", first - min(h.at for h in at("/login")), 2, 0.3)
    near("середина входов", sum(h.at < first - 1 for h in at("/login")), 10, 2)
    by = collections.defaultdict(list)
    for h in at("/cart"): by[h.q["u"]].append(h.at)
    same("двое в одном сеансе", [u for u, t in by.items() if any(b - a < 0.49 for a, b in zip(sorted(t), sorted(t)[1:]))], [])
    same("прощания", len(set(s.outs)), 20)

@check
def stop(n):
    """Остановка на разгоне не зависает; начатые успевают проститься. Медленный вход обрывает срок."""
    s = Shop(); f = care(closed(40, 60, []), teardown=True); f["arrivals"]["rampUpSeconds"] = 20
    t = threading.Timer(4, lambda: subprocess.run(["pkill", "-TERM", "-f", f"{B} run .*{tmp}/0.json"])); t.start()
    begin = loop.time(); got, code, out = run(plan([f]), threads=n, reply=s.reply())[0]
    if loop.time() - begin > 10: raise AssertionError("зависла")
    x = got["workflows"][0]["user_teardown"]; same("простились", x["runs"] + x["missed"], setup_of(got)["runs"])
    slow = care(closed(2, 20, []), {"timeoutSeconds": 1, "retryTimes": 0}); slow["userSetup"]["steps"][0]["parameters"] = q(u="$user.id", ms="3000")
    got, _, out = run(plan([slow]), threads=n, reply=Shop().reply())[0]
    same("срок", [r["step"] for r in setup_of(got)["failed_at"]], ["user_setup_timeout"])

@check
def new(n):
    """`returning: 0`: каждую итерацию проводит новый человек — со своим входом и прощанием, в обеих моделях."""
    for f in (closed(5, 2, [], 50), flow([ph(2, 40)], [])):
        opened = f["arrivals"]["kind"] == "open"
        s = Shop(); f = care(f, {"pool": 10, "poolOverSeconds": 1} if opened else None, teardown=True); f["user"]["returning"] = 0
        got, *_ = run(plan([f]), threads=n, reply=s.reply())[0]; carts = len(at("/cart"))
        if carts < 60: raise AssertionError(f"итераций мало: {carts}")
        used = [h.head["x-session"] for h in at("/cart")]; same("токен на итерацию", len(set(used)), carts)
        same("прощания", len(s.outs), setup_of(got)["runs"]); near("входов", len(s.logins), carts, 10)

@check
def smoke(n):
    """Разовый прогон: вход, одна итерация, прощание. Открытая модель без пула — отказ."""
    s = Shop(); f = care(flow([ph(1, 1)], []), {"pool": 20}, teardown=True); f["arrivals"] = {"kind": "once"}; f["maxInFlight"] = 1
    got, code, out = run(plan([f]), threads=n, reply=s.reply())[0]
    same("по разу", ([h.path for h in hits], code), (["/login", "/cart", "/add"], 0))
    got, code, out = run(plan([care(flow([ph(1, 1)], []))]), threads=n)[0]
    if code == 0 or "pool" not in out: raise AssertionError(f"принято: {out}")

if __name__ == "__main__":
    bad = 0
    for name, f in checks.items():
        if only and name not in only: continue
        for n in (1, 4):
            try: f(n); print(f"ok   {name} потоков {n}", flush=True)
            except Exception as e: bad += 1; print(f"FAIL {name} потоков {n}: {type(e).__name__} {str(e)[:600]}", flush=True)
    sys.exit(1 if bad else 0)

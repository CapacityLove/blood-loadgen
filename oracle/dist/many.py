"""Много машин под большой нагрузкой (3.51): many.py --bin ДВИЖОК --target-bin ЦЕЛЬ [--ssh "ssh -F …" --hosts dev,dev2 --target dev3] [--levels 6000:2,…] [--only …].

Без --ssh все машины — процессы этой: приёмка на малой нагрузке. С --ssh каждая «машина» — процесс движка на своих
четырёх ядрах, цель и координатор — на отдельной машине. --plan печатает, сколько замер длится, и ничего не запускает.
Коды: 0 — всё прошло, 1 — есть провал, 10 — машины заняты, замера не было."""
import argparse, datetime, json, os, shlex, subprocess, sys, tempfile, time

a = argparse.ArgumentParser()
a.add_argument("--bin", required=True); a.add_argument("--target-bin", required=True); a.add_argument("--ssh"); a.add_argument("--hosts", default="local"); a.add_argument("--target", default="local")
a.add_argument("--levels", default="6000:2,15000:3,30000:6,45000:8", help="запросов/с:машин"); a.add_argument("--hold", type=int, default=60); a.add_argument("--repeat", type=int, default=3)
a.add_argument("--squeeze", type=float, default=.2); a.add_argument("--cores", type=int, default=4); a.add_argument("--threads", type=int); a.add_argument("--port", type=int, default=18090); a.add_argument("--only", default="level,stop,lost,overload,size"); a.add_argument("--out"); a.add_argument("--plan", action="store_true"); a.add_argument("--dry", action="store_true", help="всё, кроме нагрузки: связь, файлы, цель, сбор машин, сигналы, уборка"); a.add_argument("--busy-ok", action="store_true"); a.add_argument("--counts-only", action="store_true", help="на занятой машине: счётчики сверяются, времена только печатаются")
o = a.parse_args(); hosts = o.hosts.split(","); levels = [tuple(map(int, x.split(":"))) for x in o.levels.split(",")]; kinds = o.only.split(","); STEPS = 3
SETUP, SHORT = 14, 30  # с: сбор машин, отсчёт и сводка; ступень служебных проверок

def seconds():
    one = {"level": sum(o.repeat * (o.hold + SETUP) + (min(o.hold, SHORT) + SETUP) for _ in levels), "stop": o.repeat * (SHORT // 2 + SETUP), "lost": o.repeat * (SHORT + SETUP), "overload": o.repeat * (SHORT + SETUP), "size": 100 + SETUP}
    return sum(one[k] for k in kinds)
if o.plan: print(f"замер: {seconds() / 60:.0f} мин, уровни {o.levels}, повторов {o.repeat}"); sys.exit(0)

def command(host, text): return ["bash", "-c", text] if o.ssh is None else [*shlex.split(o.ssh), host, text]
def ask(host, text, **x): return subprocess.run(command(host, text), capture_output=True, text=True, timeout=60, **x)
def clean(host, d): ask(host, f"rm -r {d}; for g in /sys/fs/cgroup/cpu,cpuacct /sys/fs/cgroup; do [ -d $g/many-check ] && {{ sleep .2; rmdir $g/many-check; }}; done")
class Remote:
    """Процесс на машине: первая строка вывода — его номер."""
    def __init__(self, host, text):
        self.host = host; self.log = tempfile.TemporaryFile("w+"); self.p = subprocess.Popen(command(host, f"echo $$; {text}"), stdout=-1, stderr=self.log, text=True, stdin=subprocess.DEVNULL); self.pid = int(self.p.stdout.readline())
    def said(self): self.log.flush(); at = self.log.tell(); self.log.seek(0); t = self.log.read(); self.log.seek(at); return t
    def signal(self, name): return ask(self.host, f"date +%s%N; kill -{name} {self.pid}").stdout.strip()
    def wait(self, limit): self.out = self.p.communicate(timeout=limit)[0]; return self.p.returncode
    def stop(self):
        if self.p.poll() is None: ask(self.host, f"kill -9 {self.pid}"); self.p.kill(); self.p.wait()

def address(host): return "127.0.0.1" if o.ssh is None else ask(host, "ip -6 -o addr show dev eth0 scope global | awk '{print $4}' | cut -d/ -f1 | grep ^fd | head -1").stdout.strip()
def quiet():
    """Чужая работа портит числа, а замер — чужую работу."""
    for h in {*hosts, o.target}:
        load = float(ask(h, "cut -d' ' -f1 /proc/loadavg").stdout)
        if load > 1.5: print(f"машина {h} занята: загрузка {load}, замера не будет"); sys.exit(10)

def stat(): return json.loads(ask(o.target, f"curl -gsf 'http://{at}/stat'").stdout)
def plan(rate, hold, phases=None, **x):
    """`rate` — запросов/с, по три в итерации."""
    phases = phases or [{"id": "s1", "startsAfterSeconds": 0, "durationSeconds": hold, "startRateMilli": rate * 1000 // STEPS, "rateMilli": rate * 1000 // STEPS}]
    steps = [{"stepId": f"a{i}", "operationId": "ok", "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}} for i in range(STEPS)]
    op = {"id": "ok", "method": "GET", "path": "/ok", "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": []}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": f"http://{at}"}, "operations": [op], "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"},
        "stopConditions": {"windowSeconds": 5, "conditions": [{"label": "errors<5%", "bounds": [], "errorRatio": 0.05}]},
        "workflows": [{"id": "w", "deploymentId": "target", "operationId": "ok", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 5, "phases": phases, "program": {"id": "w", "name": "w", "steps": steps}}], **x}

class Fleet:
    def __init__(self, p, n, during=None):
        """`during(fleet)` — что сделать на полке; итог: коды, сводка, сводки частей, счёт цели."""
        self.d = ask(o.target, "umask 077; mktemp -d").stdout.strip(); self.parts = []; stat()
        ask(o.target, f"cat > {self.d}/plan.json", input=json.dumps(p)); host = f"[{home}]" if ":" in home else home
        self.main = Remote(o.target, f"export LOADGEN_LOCK=off; exec {o.bin} coordinate --plan {self.d}/plan.json --summary {self.d}/sum.json --parts {n} --listen {host}:0 --code-file {self.d}/code --fail-on-slo")
        try:
            self.until("listening on"); join = self.main.said().split("listening on ")[1].split(",")[0]; code = ask(o.target, f"cat {self.d}/code").stdout
            for i in range(n):
                self.add(self.parts, self.d, i, join, code); self.until(f"joined as part {i + 1}")
            self.until("start in"); time.sleep(3)
            if during: during(self)
            total = max(f["startsAfterSeconds"] + f["durationSeconds"] for f in p["workflows"][0]["phases"]); self.code = self.main.wait(total + 60); self.codes = [x.wait(60) for x in self.parts]
            self.last = json.loads(self.main.out.strip().split("\n")[-1]); text = ask(o.target, f"cat {self.d}/sum.json").stdout; self.size = len(text.encode()); self.sum = json.loads(text); self.stat = stat()
            self.each = [json.loads(r.stdout) if (r := ask(x.host, f"cat {self.d}/part-{i}.json")).returncode == 0 and r.stdout else None for i, x in enumerate(self.parts)]
        finally:
            for x in (self.main, *self.parts): x.stop()
            for h in {*hosts, o.target}: clean(h, self.d)
    def add(self, parts, d, i, join, code):
        """Машина `i`: движок на своих ядрах."""
        h = hosts[i % len(hosts)]; slot = i // len(hosts); cores = int(ask(h, "nproc").stdout); first = slot * o.cores % max(cores, 1); pin = f"taskset -c {first}-{min(first + o.cores, cores) - 1}"
        ask(h, f"mkdir -p {d}; umask 077; cat > {d}/join-{i}", input=code)
        parts.append(Remote(h, f"export LOADGEN_LOCK=off LOADGEN_THREADS={o.threads or o.cores}; ulimit -n 100000 2>/dev/null; exec {pin} {o.bin} join '{join}' --code-file {d}/join-{i} --name gen-{i} --allow-target '{at}' --summary {d}/part-{i}.json"))
    def until(self, text, limit=60):
        end = time.time() + limit
        while text not in self.main.said():
            if time.time() > end or self.main.p.poll() is not None: raise AssertionError(f"не дождались {text!r}: {self.main.said()[-600:]}")
            time.sleep(.05)

rows = []; bad = 0
def report(name, facts, **conditions):
    global bad
    lost = [k for k, ok in conditions.items() if not ok and not (o.counts_only and k in ("ровность", "достоверность", "процессор", "замер"))]; bad += bool(lost); rows.append({"name": name, "facts": facts, "failed": lost})
    print("УПАЛА " if lost else "прошла", name, json.dumps(facts, ensure_ascii=False), *(["— не выполнено:", ", ".join(lost)] if lost else []), flush=True)
def p95(s): return max(x["latency_ms"]["p95"] for x in s["operations"])
def level(rate, n):
    alone = p95(Fleet(plan(rate // n // STEPS * STEPS, min(o.hold, SHORT)), 1).sum) if n > 1 else None
    for k in range(o.repeat):
        f = Fleet(plan(rate, o.hold), n); s = f.sum; planned = rate // STEPS * o.hold; unsent = s["unsent_dispatch"] + s["unsent_slot"]; want = rate / 10; sent = [i for i, x in enumerate(f.stat["windows"]) if x]; shelf = f.stat["windows"][sent[0] + 10:sent[-1] - 10]
        off = max(abs(x - want) for x in shelf) / want; wide = max(.1, 3 / want); starts = [datetime.datetime.fromisoformat(x["started_at"].replace("Z", "+00:00")).timestamp() for x in f.each]; busy = max(x["generator"]["cpu_pct_max"] for x in f.each); thread = max(x["generator"].get("thread_pct_max") or 0 for x in f.each)
        ran = sum(x["iterations"] for x in s["workflows"]) if "iterations" in s["workflows"][0] else s["requests"] // STEPS
        report(f"{rate}/с на {n} машинах, повтор {k + 1}", {"requests": s["requests"], "target": f.stat["total"], "failed": sum(x["failed"] for x in s.get("failures") or []), "unsent": unsent, "off_pct": round(off * 100, 1), "off_windows": sum(abs(x - want) / want > wide for x in shelf), "cpu_pct": busy, "thread_pct": thread, "invalid_s": s["generator"]["invalid_seconds"], "p95": p95(s), "p95_alone": alone, "starts_s": round(max(starts) - min(starts), 3), "conns": f.stat["conns"], "size": f.size},
            коды=(f.code, set(f.codes)) == (0, {0}), план=ran + unsent == planned, недослано=unsent <= planned / 1000, счётчик_цели=f.stat["total"] == s["requests"], ровность=off <= wide, достоверность=s["generator"]["invalid_seconds"] == 0, процессор=busy <= 70, замер=alone is None or abs(p95(s) - alone) <= max(2, alone * .05), старт=max(starts) - min(starts) <= 1, размер=f.size <= 524288)
def top(): return levels[-1]
def stopping(k):
    mark = []; f = Fleet(plan(top()[0], SHORT * 3), top()[1], lambda f: (time.sleep(SHORT / 2 - 3), mark.append(int(f.main.signal("INT"))))); late = (f.stat["last_ns"] - mark[0]) / 1e9
    report(f"остановка, повтор {k + 1}", {"after_s": round(late, 2), "code": f.code, "last": f.last.get("outcome")}, срок=late <= 8, код=f.code == 130, счётчик_цели=f.stat["total"] == f.sum["requests"])
def losing(k):
    mark = []; f = Fleet(plan(top()[0], SHORT * 3), top()[1], lambda f: (time.sleep(10), f.parts[-1].signal("KILL"), mark.append(int(ask(o.target, "date +%s%N").stdout)))); late = (f.stat["last_ns"] - mark[0]) / 1e9
    report(f"потеря, повтор {k + 1}", {"after_s": round(late, 2), "code": f.code, "reason": f.last.get("reason")}, срок=late <= 15, причина=f.last.get("reason") == "part_lost", код=f.code == 7)
def squeeze(x):
    """Машине оставляют `--squeeze` ядра: процессор у неё как будто занят другими."""
    return ask(x.host, f'd=/sys/fs/cgroup/cpu,cpuacct; [ -d $d ] || d=/sys/fs/cgroup; d=$d/many-check; mkdir -p $d; if [ -e $d/cpu.max ]; then echo {int(o.squeeze * 100000)} 100000 > $d/cpu.max; else echo 100000 > $d/cpu.cfs_period_us; echo {int(o.squeeze * 100000)} > $d/cpu.cfs_quota_us; fi && echo {x.pid} > $d/cgroup.procs')
def overloaded(k):
    def hog(f): r = squeeze(f.parts[-1]); assert r.returncode == 0, r.stderr
    f = Fleet(plan(top()[0], SHORT, overload={"afterSeconds": 6, "action": "stop"}), top()[1], hog)
    report(f"перегрузка одной машины, повтор {k + 1}", {"code": f.code, "verdict": f.last.get("verdict"), "stop": f.sum.get("generator_stop"), "throttled_s": f.each[-1] and f.each[-1]["generator"].get("throttled_seconds")}, вердикт=f.last.get("verdict") == "not_delivered", не_цель="slo_stop" not in f.sum and "target_stop" not in f.sum)
def size():
    each = top()[0] // STEPS; f = Fleet(plan(0, 0, [{"id": f"s{i}", "startsAfterSeconds": i * 2, "durationSeconds": 2, "startRateMilli": each * 20 * (i + 1), "rateMilli": each * 20 * (i + 1)} for i in range(50)]), top()[1])
    report("сводка 50 ступеней", {"size": f.size, "stages": len(f.sum["stages"]), "reduced": f.sum.get("reduced")}, предел=f.size <= 524288, ступени=len(f.sum["stages"]) == 50, код=f.code == 0)

def dry():
    """Не хватает одной машины, поэтому прогон не начинается: координатор ждёт её `--join-timeout` и расходится."""
    n = min(7, 4 * len(hosts)); d = ask(o.target, "umask 077; mktemp -d").stdout.strip(); parts = []; stat(); host = f"[{home}]" if ":" in home else home
    for h in {*hosts, o.target}: print("  ", h, "загрузка", ask(h, "cut -d' ' -f1 /proc/loadavg").stdout.strip(), "ядер", ask(h, "nproc").stdout.strip(), "движок", ask(h, f"md5sum < {o.bin}").stdout[:8], "до цели", ask(h, f"curl -gsf -o /dev/null -w '%{{time_total}}' 'http://{at}/stat'").stdout, "с")
    ask(o.target, f"cat > {d}/plan.json", input=json.dumps(plan(300, 5)))
    main = Remote(o.target, f"export LOADGEN_LOCK=off; exec {o.bin} coordinate --plan {d}/plan.json --summary {d}/sum.json --parts {n + 1} --listen {host}:0 --code-file {d}/code --join-timeout 25s")
    try:
        f = Fleet.__new__(Fleet); f.main = main; f.until("listening on"); join = main.said().split("listening on ")[1].split(",")[0]; code = ask(o.target, f"cat {d}/code").stdout
        for i in range(n):
            f.add(parts, d, i, join, code); f.until(f"joined as part {i + 1}")
        squeezed = squeeze(parts[-1]); killed = parts[0].signal("KILL"); same = {x.pid for x in parts}; code = main.wait(60); total = stat()["total"]
        report(f"вхолостую, машин {n}", {"code": code, "requests": total, "squeeze": squeezed.returncode, "killed_ns": killed, "pids": len(same)}, код=code == 2, без_нагрузки=total == 0, cgroup=squeezed.returncode == 0, сигнал=killed.isdigit())
    finally:
        for x in (main, *parts): x.stop()
        for h in {*hosts, o.target}: clean(h, d)
if o.ssh and not o.busy_ok and not o.dry: quiet()
home = address(o.target); at = f"[{home}]:{o.port}" if ":" in home else f"{home}:{o.port}"
began = time.time(); target = Remote(o.target, f"ulimit -n 200000 2>/dev/null; exec {o.target_bin} '{at}'")
def attempt(f, *args):
    try: f(*args)
    except Exception as e: report(f"{f.__name__} {args}", {"error": f"{type(e).__name__}: {e}"[:900]}, прогон=False)
try:
    for _ in range(50):
        if ask(o.target, f"curl -gsf 'http://{at}/stat'").returncode == 0: break
        time.sleep(.1)
    if o.dry: attempt(dry); kinds = []
    if "level" in kinds:
        for rate, n in levels: attempt(level, rate, n)
    for kind, f in (("stop", stopping), ("lost", losing), ("overload", overloaded)):
        for k in range(o.repeat if kind in kinds else 0): attempt(f, k)
    if "size" in kinds: attempt(size)
finally: target.stop()
if o.out: json.dump({"began": datetime.datetime.fromtimestamp(began, datetime.timezone.utc).isoformat(), "args": vars(o), "rows": rows}, open(o.out, "w"), ensure_ascii=False, indent=1)
print(f"проверок {len(rows)}, упало {bad}, {time.time() - began:.0f} с"); sys.exit(bad > 0)

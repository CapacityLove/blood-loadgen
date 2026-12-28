"""Много машин без облака: check.py LOADGEN [имя…]. Склейка сверяется с src/merge.ts из EDGE (папка capacitylab-edge), остальное — с целью стенда."""
import base64, functools, datetime, hashlib, http.client, http.server, signal, socket, ssl, time, json, os, subprocess, sys, tempfile, threading, asyncio, collections, urllib.parse, shutil, re
B = os.path.abspath(sys.argv[1]); only = sys.argv[2:]; HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.environ.get("WORK") or tempfile.mkdtemp(); os.makedirs(WORK, exist_ok=True); tmp = tempfile.mkdtemp(dir=WORK)
caps = os.environ.get("EDGE_CAPABILITIES")
EDGE = os.environ.get("EDGE") or (os.path.join(os.path.dirname(caps), "..") if caps else os.path.join(WORK, "..", "edge"))
checks = {}
print = functools.partial(print, flush=True)
os.environ["LOADGEN_LOCK"] = "off"  # стенд гоняет прогоны рядом нарочно
def check(f): checks[f.__name__] = f; return f
def same(name, got, want):
    if got != want: raise AssertionError(f"{name}: {got!r}, а нужно {want!r}")
def near(name, got, want, slack):
    if not abs(got - want) <= slack: raise AssertionError(f"{name}: {got!r}, а нужно {want!r} ± {slack}")
def write(name, value):
    path = f"{tmp}/{name}"; open(path, "w").write(value if isinstance(value, str) else json.dumps(value)); return path
def write_text(name, text): path = f"{tmp}/{name}"; open(path, "w").write(text); return path
def read(path): return json.load(open(path))
def sh(*args, **env):
    r = subprocess.run([B, *args], capture_output=True, text=True, env={**os.environ, **env}); return r.returncode, r.stdout, r.stderr

heads = []  # заголовки запросов
pace = collections.deque()
hits = []  # (время, путь, параметры)
async def serve(r, w):
    try:
        while True:
            head = (await r.readuntil(b"\r\n\r\n")).decode()
            size = next((int(x.split(":")[1]) for x in head.split("\r\n") if x.lower().startswith("content-length:")), 0)
            if size: await r.readexactly(size)
            url = urllib.parse.urlsplit(head.split(" ")[1]); q = dict(urllib.parse.parse_qsl(url.query))
            heads.append(head); hits.append((asyncio.get_running_loop().time(), url.path, q))
            # `over` — цель замедляется до 0,5 с, когда за последнюю секунду к ней пришло больше стольких запросов.
            if q.get("over"):
                now = asyncio.get_running_loop().time(); pace.append(now)
                while pace[0] < now - 1: pace.popleft()
                if len(pace) > int(q["over"]): await asyncio.sleep(.5)
            if q.get("ms"): await asyncio.sleep(int(q["ms"]) / 1000)
            # `slow` — машина, которой цель отвечает на 100 мс дольше; `m` — кто спросил.
            if "slow" in q and q["slow"] == q.get("m"): await asyncio.sleep(.1)
            # `every` — каждый N-й номер `i` получает 500.
            code = 500 if q.get("every") and int(q.get("i", 1)) % int(q["every"]) == 0 else 200
            w.write(f"HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: 11\r\n\r\n".encode() + b'{"ok":true}')
    except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
    finally: w.close()
loop = asyncio.new_event_loop(); server = loop.run_until_complete(asyncio.start_server(serve, "0.0.0.0", 0, backlog=4096)); port = server.sockets[0].getsockname()[1]
threading.Thread(target=loop.run_forever, daemon=True).start()

def step(id="a", operation="ok", **x): return {"stepId": id, "operationId": operation, "parameters": [], "replacements": [], "successCriteria": [], "outputs": {}, **x}
def q(**kw): return [{"in": "query", "name": k, "value": v} for k, v in kw.items()]
def ph(id, after, dur, rate, **x): return {"id": id, "startsAfterSeconds": after, "durationSeconds": dur, "startRateMilli": int(rate * 1000), "rateMilli": int(rate * 1000), **x}
def flow(phases, steps, id="w", inputs=None, **x):
    program = {"id": id, "name": id, "steps": steps, **({"inputs": inputs} if inputs else {})}
    return {"id": id, "deploymentId": "target", "operationId": "ok", "role": "load", "arrivals": {"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 5, "phases": phases, "program": program, **x}
def plan(flows, **x):
    op = {"id": "ok", "method": "GET", "path": "/ok", "headers": {}, "expectedStatuses": [200], "responseChecks": [], "businessRefusals": []}
    return {"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:t", "targets": {"target": f"http://127.0.0.1:{port}"}, "operations": [op], "requiredSecretEnv": [], "secrets": [],
        "correlation": {"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": flows, **x}
SHARES = [("0:1/5", "0,1/5,1/2,1"), ("1/5:1/2", "0,1/5,1/2,1"), ("1/2:1", "0,1/5,1/2,1")]
def cut(p, i): return {**p, "executionSegment": SHARES[i][0], "executionSegmentSequence": SHARES[i][1]}
def run(plans, threads=1, run_id="same"):
    """Прогоны разом: [(файл сводки, код, stdout, stderr)]; `hits` — запросы только этих прогонов."""
    hits.clear(); ps = []
    for i, p in enumerate(plans):
        out = f"{tmp}/part-{i}.json"
        if os.path.exists(out): os.remove(out)
        ps.append((out, subprocess.Popen([B, "run", "--plan", write(f"plan-{i}.json", p), "--summary", out, "--run-id", run_id], stdout=-1, stderr=-1, text=True, env={**os.environ, "LOADGEN_THREADS": str(threads)})))
    return [(out, *(lambda o: (p.returncode, *o))(p.communicate())) for out, p in ps]

def differ(a, b, path=""):
    """Первое расхождение; дробные — до 1e-9."""
    if isinstance(a, bool) or isinstance(b, bool) or a is None or b is None or isinstance(a, str) or isinstance(b, str): return None if a == b else f"{path}: {a!r} и {b!r}"
    if isinstance(a, dict) and isinstance(b, dict):
        for k in [*a, *(k for k in b if k not in a)]:
            if (k in a) != (k in b): return f"{path}.{k}: {'лишнее' if k in a else 'нет'}"
            if d := differ(a[k], b[k], f"{path}.{k}"): return d
        return None
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b): return f"{path}: строк {len(a)} и {len(b)}"
        return next((d for i, (x, y) in enumerate(zip(a, b)) if (d := differ(x, y, f"{path}[{i}]"))), None)
    if isinstance(a, (dict, list)) or isinstance(b, (dict, list)): return f"{path}: разный вид"
    return None if abs(a - b) <= 1e-9 * max(1, abs(a), abs(b)) else f"{path}: {a!r} и {b!r}"

@check
def merge_like_worker():
    """Каждый вызов mergeSummaries из тестов edge: тот же вход команде merge — та же сводка, кроме таблиц машин."""
    if "CHECK_STAGE_ROWS_MAX" not in open(f"{EDGE}/src/merge.ts").read(): print("   пропуск: в закреплённом edge склейка ещё старая, нужен EDGE"); return
    if not os.path.isdir(f"{EDGE}/node_modules"): subprocess.run(["bun", "install", "--frozen-lockfile"], cwd=EDGE, check=True, capture_output=True)
    cases = f"{tmp}/cases.jsonl"; print("  ", subprocess.run([f"{HERE}/merge-cases.sh", EDGE, cases], capture_output=True, text=True).stdout.strip().split("\n")[-1], "вызовов")
    bad, done = [], 0
    for n, line in enumerate(open(cases)):
        c = json.loads(line); total = sum(p["weight"] for p in c["parts"]); at = 0; files = []; short = False
        points = [0]
        for p in c["parts"]: points.append(points[-1] + p["weight"])
        for i, p in enumerate(c["parts"]):
            s = p.get("summary")
            if s is None or p.get("lostAtS") is not None or p.get("lost_at_s") is not None: short = True; continue
            mark = {"segment": f"{points[i]}/{total}:{points[i + 1]}/{total}", "sequence": ",".join(f"{x}/{total}" for x in points), "plan_digest": "d", "run_id": "r", "name": p["region"]}
            files.append(write(f"c{n}-{i}.json", {**s, "part": mark}))
        versions = {json.dumps(read(f).get("engine")) for f in files}
        if len(versions) > 1: continue  # разные сборки команда не склеивает: своя проверка ниже
        out = f"{tmp}/sum.json"; code, o, e = sh("merge", "--out", out, *files); done += 1
        if code != (1 if short else 0): bad.append(f"случай {n}: код {code} {e.strip()}"); continue
        got, want = read(out), c["sum"]
        for x in (got, want): [x.pop(k, None) for k in ("regions", "parts")]
        if d := differ(got, want): bad.append(f"случай {n}: {d}")
        if "left out" in e: bad.append(f"случай {n}: {e.strip()}")
    if done < 60: bad.append(f"сверено всего {done}")
    if bad: raise AssertionError(f"{len(bad)} из {done}\n     " + "\n     ".join(bad[:25]))
    print("   сошлось", done)

@check
def merge_knows_fields():
    """У каждого поля, достижимого из Summary, есть правило склейки: новое поле без правила в общую сводку не попало бы."""
    import re, glob
    src = os.path.join(HERE, "../../src"); rules = "".join(open(f"{src}/summary/{f}").read() for f in ("merge.blood", "merge_run.blood", "slices.blood"))
    structs = {n: body for f in glob.glob(f"{src}/**/*.blood", recursive=True) for n, body in re.findall(r"^pub struct (\w+) \{(.*?)(?:\}\n| \}$)", open(f).read(), re.S | re.M)}
    # Блоки, которые идут в итог целиком или строками, а не по полям.
    whole = {"RawTotals", "RawFile", "DetailTotals", "DetailPart", "EngineBuild", "OtlpCheck", "Reduced", "SummarySearch", "StageHold", "SummaryOutputLimit", "Exemplar", "IterationRow", "RoleResult", "PartMark", "TargetStop", "DroppedWorkflow", "DataSkew", "GeneratorStop", "CertFault", "ControlRow", "TimeShareRow"}
    # Складывает функция, уже разобранными: поле обязано встретиться в ней самой.
    typed = {n: "".join(re.findall(r"^(?:pub |priv )?fn (?:\w+\.)?(?:%s)\((?:[^\n]*\}$|.*?^\})" % by, "".join(open(f"{src}/summary/{f}").read() for f in ("slices.blood", "extra.blood", "collector.blood", "custom.blood")), re.S | re.M))
             for n, by in {"LabelSet": "merge_label_sets", "LabelRow": "merge_label_sets|label_sum", "LabelFolded": "merge_label_sets|label_folded", "HopRow": "merge_hop_rows|hop_sum", "ServerTimingRow": "merge_server_rows|server_time", "FailureText": "merged_texts",
                       "CustomRow": "merge_custom_rows", "CustomStage": "merge_custom_rows", "CustomCell": "sum_cells"}.items()}
    # Идут вместе со строкой, из которой взяты.
    kept = {"TransportFailure.sample", "TransportFailure.certificate", "ScenarioStop.reason"}
    lost, seen, todo = [], set(), ["Summary"]
    while todo:
        name = todo.pop()
        if name in seen or name in whole or name not in structs: continue
        seen.add(name); body = re.sub(r"///?.*", "", structs[name])
        for rename, f, kind in re.findall(r"(?:rename: \"(\w+)\"\) )?pub (\w+): ([^=,}\n]+(?:, \w+>)?)", body):
            if name in typed: known = re.search(rf"\b(?:{rename or f}|{f})\b", typed[name])
            else: known = f'"{rename or f}"' in rules
            if not known and f"{name}.{f}" not in kept: lost.append(f"{name}.{rename or f}")
            todo += re.findall(r"\b[A-Z]\w+", kind)
    if len(seen) < 40: raise AssertionError(f"просмотрено всего {len(seen)}: {sorted(seen)}")
    if lost: raise AssertionError("нет правила: " + ", ".join(lost))

def edge_sum(parts, ours=None):
    """Итог src/merge.ts из EDGE на тех же частях; `ours` — файл нашего итога, чтобы прочитать его той же схемой. Поле, которого схема сервиса не знает, роняет сверку: сервис его потерял бы молча."""
    if not os.path.isdir(f"{EDGE}/node_modules"): subprocess.run(["bun", "install", "--frozen-lockfile"], cwd=EDGE, check=True, capture_output=True)
    stub = write("stub.ts", 'import { mock } from "bun:test"; mock.module("cloudflare:workers", () => ({ env: {}, DurableObject: class {}, WorkerEntrypoint: class {}, WorkflowEntrypoint: class {} }))')
    code = """const [dir, input, ours] = process.argv.slice(1); const { mergeSummaries } = await import(dir + "/src/merge.ts"); const { Summary } = await import(dir + "/src/schema.ts")
const { Schema } = await import(Bun.resolveSync("effect", dir)); const read = Schema.decodeUnknownSync(Summary, { onExcessProperty: "error", errors: "all" })
const parts = (await Bun.file(input).json()).map((p) => ({ ...p, summary: read(p.summary) }))
console.log(JSON.stringify([mergeSummaries(parts), ours === "" ? null : read(await Bun.file(ours).json())]))"""
    r = subprocess.run(["bun", "--preload", stub, "-e", code, os.path.abspath(EDGE), write("edge-in.json", parts), ours or ""], cwd=EDGE, capture_output=True, text=True)
    if r.returncode: raise AssertionError("edge: " + (" · ".join(re.findall(r"(?:Unexpected key|Expected)[^\n]*\n\s*at [^\n]*", r.stderr)[:20]) or r.stderr[-600:]))
    return json.loads(r.stdout)

def rich(seed, base):
    """Сводка части, где есть все поля новых возможностей."""
    import random
    r = random.Random(seed); n = lambda most=90: r.randint(1, most)
    def hist(): return {"scale": r.choice([2, 3]), "offset": r.randint(60, 80), "counts": [n(9) for _ in range(r.randint(3, 12))]}
    def triple(): return dict(zip(("med", "p95", "p99"), sorted(float(n()) for _ in range(3))))
    def group(w, path): return {"workflow": w, "path": path, "runs": n(), "failed": n(), "refused": n(), "cut": n(), "duration_ms": triple(), "duration_hist": hist(), "response_ms": triple(), **({"response_hist": hist()} if r.random() < .7 else {})}
    def groups(): return [group("w", p) for p in ("a", "a/b", "c") if r.random() < .8] or [group("w", "a")]
    def row(v): return {"v": v, "requests": n(), "failed": n(5), "p50_ms": 1.5, "p95_ms": 9.0, "p99_ms": 11.0 + n(), "max_ms": 500.0, "hist": hist()}
    def labels(of): return {"of": of, "kind": "step", "names": ["city", "tier"], "limit": 64, "rows": [{**row([f"c{i}", "gold"]), **({"pinned": True} if i == 0 else {})} for i in r.sample(range(12), 8)]}
    s = read(base); s.pop("part", None); op = s["operations"][0]; stage = s["stages"][0]; flow_ = s["workflows"][0]
    s["scenario_stop"] = {"workflow": "w", "step": "a", "action": "stop", "mode": ["mark", "graceful", "now"][seed % 3], "verdict": ["inconclusive", "fail"][seed % 2], "reason": f"r{seed}", "count": n(), "at_s": 2.5}
    s["ports"] = {"in_use_max": n(), "limit": 28232 + seed}
    s["response_memory"] = {"limit": 1 << 20, "peak": n(), "paused_ms": n() / 4, "paused_reads": n()}
    op.update(aborted=n(), resent={"stale": n(), "refused": n(), "expect": n()}, network={"delay_ms": {"med": 1.0 * n(), "p95": 100.0 + n()}, "profiles": {"4g": n(), f"own{seed}": n()}})
    s["tls_connections"] = [{"version": "1.3", "cipher": c, "group": "X25519", "connections": n()} for c in (["TLS_AES_128_GCM_SHA256", "TLS_AES_256_GCM_SHA384"] if seed else ["TLS_AES_128_GCM_SHA256"])]
    s["tls_handshakes"] = {"full": n(), "resumed": n(), "full_ms": triple(), "resumed_ms": triple()}
    s["certificates"] = [{"host": h, "subject": f"CN={h}", "names": [h], "issuer": "CN=ca", "not_after": "2030-01-01T00:00:00Z", "days_left": n(), "chain_len": 2, "names_more": 3, "unverified": True} for h in ("a:443", f"b{seed}:443")]
    s["gathers"] = [{"workflow": "w", "step": x, "full": n(), "partial": n(), "size_min": n(), "size_max": n(), "wait_ms": triple(), "spread_ms": float(n())} for x in ("sale", *(["pay"] if seed else []))]
    s["request_rate"] = {"target": 500.0, "actual": float(n()), "retries": n()}
    s["proxies"] = [{"proxy": x, "requests": n(), "failed": n(5)} for x in ("p1:3128", "p2:3128")]
    s["target_addresses"] = [{"target": "shop", "url": x, "iterations": n(), "requests": n(), "failed": n(), "latency_ms": triple()} for x in ("https://a", "https://b")]
    s["iterations"] = [{"workflow": w, "stage": stage["id"], "at_ms": 10.0 * i + seed, "duration_ms": float(n(9000)), "outcome": ["completed", "failed"][i % 2], "trace_id": f"{seed}{i:031x}", "sampled": True, "spans": [{"step": "a", "kind": "request", "start_ms": 0.0, "duration_ms": 5.5, "status": 200, "phases": {"wait": 5.5}}, {"step": "a", "kind": "wait", "branch": 2, "start_ms": 6.0, "duration_ms": 1.0, "reason": "retry"}], **({"truncated": True} if i == 0 else {})} for w in ("w", "v", f"u{seed}") for i in range(6)]
    s["throttle"] = [{"scope": x, "waited": n(), "throttled": n(), "wait_ms": triple(), "queue_max": n()} for x in ("run", *(["host api"] if seed else []))]
    s["slo_warned"] = [f"line {i}" for i in range(seed, seed + 5)]
    s["groups"] = [{**x, "failed_duration_ms": triple()} for x in groups()]
    s["labels"] = [labels("a"), *([labels("b")] if seed != 1 else [])]
    s["data"] = [{"workflow": "w", "input": "users", "rows": 100, "used": n(60), "left": n(), "rounds": .5, "skipped": n(), **({"exhausted_at_s": 1.5 + seed} if seed else {})}]
    s["stores"] = [{"name": x, "kind": k, "put": n(), "seeded": n(), "taken": n(), "returned": n(), "dropped": n(), "left": n(), "max": n(), **({"hits": n(), "misses": n()} if k == "map" else {}), "waited_out": n(), "waiting": n(), "wait_ms": triple(), "wait_hist": hist()} for x, k in (("orders", "queue"), ("tokens", "map"))]
    s["preflights"] = {"sent": n(), "cached": n(), "refused": n()}
    s["deliveries"] = [{"name": x, "sent": n(), "delivered": n(), "lost": n(), "late": n(), "duplicates": n(), "evicted": n(), "duplicate_keys": n(), "pending": n(), "latency_ms": triple(), "latency_hist": hist()} for x in ("order", "mail")]
    s["helpers"] = [{"name": x, "requests": n(), "failed": n(3), "latency_ms": triple(), "latency_hist": hist(), "wait_ms": triple(), "wait_hist": hist(), "busy_share": .1 * seed} for x in ("signer", "mail")]
    s["samples"] = {"written": n(), "dropped": n(), "share": 0.5, **({"stopped": "disk_full"} if seed == 1 else {}), "files": [{"path": f"/data/{seed}.jsonl.zst", "bytes": n(), "sha256": f"{seed:064x}", "rows": n()}]}
    s["detail"] = {"path": f"/data/{seed}.gz", "bytes": n(), "sha256": f"{seed:064x}", "rows": n(), **({"skipped": 3} if seed == 1 else {}), "complete": seed != 1}
    s["captures"] = [{"name": "orders", "format": "csv", "rows": n(), "bytes": n(), "dropped": n(), **({"error": "not delivered: HTTP 503"} if seed == 1 else {})}]
    s["auxiliary"] = [{"purpose": p, "operation": o, "requests": n(), "failed": n(3), "bytes_in": n(), "duration": {"p50": 1.0 * n(), "p95": 100.0 + n(), "p99": 200.0 + n()}, "reasons": {"http_5xx": n(), f"x{seed}": 1}} for p in ("redirect", "auth") for o in [f"op{i}" for i in range(seed * 10, seed * 10 + 25)]]
    s["unmeasured_steps"] = [{"step": f"s{i}", "workflow": "w", "requests": n(), "failed": n(3), "reasons": {f"r{k}": n() for k in range(seed, seed + 4)}} for i in range(seed, seed + 3)]
    s["warnings"] = [{"code": c, "workflow": "w", "count": n()} for c in (["labels_folded", "header_ignored"] if seed else ["labels_folded", "no_iterations"])]
    # Адреса частей пересекаются не все: вместе их 24, лишние уходят в `other`.
    op["connection"] = {"tls": {"1.3 TLS_AES_128_GCM_SHA256 X25519": n(), f"1.2 C{seed}": n()}, "addresses": [{"address": f"10.0.0.{seed * 4 + i}", "requests": n(), "failed": n(5), "p95_ms": float(n())} for i in range(16)]}
    op.update(measure="full", redirects={"responses": n(), "hops": n()}, graphql={"errors": n(), "partial": n()}, mcp={**{k: n() for k in ("results", "tool_errors", "notifications", "json", "sse", "sessions", "sessions_lost", "resumed")}, "errors": {"-32602": n(), f"-3200{seed}": n()}, "first_notification_ms": {"med": 1.0 * n(), "p95": 100.0 + n()}}); flow_["users"] = {"mode": ["new", "persistent"][seed % 2], "keep": ["cookies"], "started": n(), "returned": n(), "state_bytes_max": n()}
    def grpc(): return {"codes": {"OK": n(), "UNAVAILABLE": n()}, "deadline_client": n(), "bytes": {k: n() for k in ("sent", "received", "received_unpacked")}, "reasons": {f"R{seed}_{k}": n() for k in range(8)}, "stream": {**{k: n() for k in ("sent", "received", "undecoded", "answer_skipped", "answer_unanswered")},
        **{f"{k}_ms": triple() for k in ("first_message", "message", "gap", "stream", "reply")}, **{f"{k}_hist": hist() for k in ("first_message", "message", "gap", "stream", "reply")}, "endings": {"done": n(), f"e{seed}": n()}, "tally": {"t": n()},
        "moves": {"m": {"step": "s", "sent": n(), "replies": n(), "unanswered": n(), "reply_ms": triple(), "reply_hist": hist()}}, **({"send_queue": {"max_bytes": n(), "avg_bytes": n(), "delayed": n()}} if seed else {})}}
    op["grpc"] = grpc(); stage["steps"][0]["grpc"] = grpc()
    stage.update(shape="spike", groups=groups(), burst={"size": 10, "count": n(), "spread_ms": n() / 4, "unsent_slot": n()}, causes=[{"code": c, "seconds": n(), "worst": float(n())} for c in ("cpu", f"net{seed}")])
    def limit(metric, stat, **x): return {"metric": metric, "stat": stat, "n": 1000 + n(), **x}
    stage["scopes"] = [{"condition": "order", "workflow": w, "operation": "a", "labels": {"tier": "gold"}, "requests": n(), "failed": n(5), **({"unsent_slot": n()} if seed else {}), "limits": [
        limit("latency", "p99.9", missed=n(5), value_hist=hist()), limit("body_in", "avg", sum=n() * 1000), limit("latency", "max", max=float(n())), limit("custom:m_gauge", "min", min=float(n())),
        limit("custom:m_gauge", "last", last=float(n()), last_at_s=float(n())), limit("errors", "count", sum=n(), so_far=n()), limit("iteration_active", "p95", left_out=n(), value_hist=hist())]} for w in (["w", "v"] if seed else ["w"])]
    stage["scopes"].append({"condition": "pay", "group": "checkout", "requests": n(), "failed": 0, "limits": [limit("requests", "rate", sum=n())]})
    # Отрезки частей пересекаются не все, у последней их меньше; хороших у первой меньше доли, у остальных хватает.
    cells = [[k, (60 if seed == 0 and k % 3 == 0 else 99), 100, 99, 100, 10.5 + (k * 7 + seed) % 11] for k in range(seed, 9 + seed)]
    stage["time_share"] = [{"condition": c, "slice_s": 5, "slices": 12 - seed, "good": 1, "few": 0, "excluded": 1, "part": {"targets": [.95, .9], "cells": cells, "excluded": [seed + 4]}} for c in ("steady", *(["late"] if seed else []))]
    if seed: s["generator_stop"] = {"reason": ["proxy", "generator_overloaded"][seed - 1], "cause": ["proxy_unreachable", "cpu"][seed - 1], "from_s": seed, "seconds": 15}
    s["workflows_dropped"] = [{"workflow": "w2", "reason": "setup failed"}]; s["data_skew"] = [{"workflow": "w", "input": "users", "rows": 100, "top10_share": .5}]
    op["wire"] = {**{k: n() for k in ("sent", "received", "bytes_out", "bytes_in", "opened")}, "codes": {f"c{seed}_{k}": n() for k in range(9)}, "counts": {"lost": n(), f"late{seed}": n()}, "commands": {c: {"med": n() / 4, "p95": 90.0 + n()} for c in ("GET", f"SET{seed}")}}
    s["variables"] = {"region": "eu"}; s["stop"] = {"by": "command", "grace_ms": 1000 * n(), "finished": n(), "cut": n()}; s["iteration_budget"] = {k: n() for k in ("planned", "started", "finished", "cut", "not_started")}
    s["failures"] = [{"operation": "a", "method": "GET", "path": "/a", "requests": 900, "failed": 500, "reasons": {"500": 500}, "texts": [{"reason": "500", "text": f"t{i}", "count": n()} for i in range(seed * 3, seed * 3 + 5)], **({"texts_other": n()} if seed == 1 else {})}]
    for x in (s, stage): x["judged_checks"] = [{"passed": n(), "failed": n()}, {"name": "price", "passed": n(), "failed": n()}, {"operation": f"op{seed % 2}", "name": "price", "passed": n(), "failed": n()}]
    if seed: s["parallel_run"] = True
    s["otlp"] = {"exported": {"points": n(), "spans": n(), "seconds": n()}, "dropped": {"points": n(), "spans": n(), "seconds": n()}, "temporality": "cumulative", **({"series_dropped": n(), "kept_traces": n(), "trace_buffer_dropped": n(), "last_error": f"otlp: {seed}", "check": {"metrics": "ok", "traces": "refused (HTTP 401)"}, "disabled_at_s": 3.5 + seed} if seed else {})}
    s["otlp_by_receiver"] = [{"name": k, **s["otlp"]} for k in ("prom", "tempo")]
    stage.update(users_start=10, users_end=20, users_avg=n() / 2)
    s["generator"]["thread_pct_max"] = float(n())
    s["pools"] = [{"target": t, "size": n(), "open_max": n(), "taken": n(), "waited": n(), "wait_ms": float(n()), "wait_timeouts": n()} for t in ("db", *(["cache"] if seed else []))]
    for x in s["timeline"][:1]: x["mqtt_open"] = n()
    def times(): return {**dict(zip(("med_ms", "p95_ms", "p99_ms"), sorted(float(n()) for _ in range(3)))), **({"hist": hist()} if r.random() < .8 else {})}
    if seed: s["stream"] = {"requests": n(), "events": n(), "output_tokens": 0, "tool_calls": 0, "first_event_ms": triple(), "first_text_ms": triple(), "duration_ms": {"avg": 2.0, "med": 1.0, "p95": 3.0}, "endings": {"done": n(), "broken": n()}, "named": {"opened": n(), "dropped_idle": n(), "forgotten": n(), "lookback_hits": n(), "lookback_evicted": n()}}
    s["server_timing"] = [{"step": "a", "name": x, "n": n(), **times()} for x in ("db", "cache", f"x{seed}")]; s["server_timing_invalid"] = n()
    s["hops"] = [{"step": "a", "hop": i, "requests": n(), "statuses": {"302": n()}, **times()} for i in range(1, 3 + seed)]
    def cell(kind):
        lo, hi = float(n()), 100.0 + n()
        if kind == "counter": return {"count": n(), "sum": n() / 4}
        if kind == "rate": return {"count": n(), "true": n(), "invalid": n()}
        if kind == "gauge": return {"count": n(), "min": lo, "max": hi, "last": lo + 1, "last_at_s": 1.0 + n()}
        return {"count": n(), "sum": n() / 2, "min": lo, "max": hi, "p50": lo + 1, "p95": lo + 2, "p99": lo + 3, "hist": hist()}
    s["custom"] = [{"name": f"m_{k}", "kind": k, "unit": "By", "value": cell(k), "stages": [{"stage": stage["id"], "value": cell(k)}]} for k in ("counter", "gauge", "rate", "histogram")]
    s["labels"].append({"of": "m_histogram", "kind": "metric", "names": ["city"], "limit": 64, "rows": [{"v": [f"c{i}"], "requests": n(), "failed": 0, "p50_ms": 0, "p95_ms": 0, "p99_ms": 0, "max_ms": 0, "value": cell("histogram")} for i in r.sample(range(9), 7)]})
    s["websocket"] = {"sessions": n(), "dropped": 0, "messages": n(), "connect_ms": triple(), "reply_ms": triple(), "session_ms": {"med": 1.0, "p95": 2.0, "avg": 1.5}, "endings": {}, "undecoded": 0, "answer_skipped": 0, **({"binary": n(), "repeats": {"rounds": n(), "late": n(), "unmet": n()}, "compression": {k: n() for k in ("negotiated", "refused", "sent_raw", "sent_wire", "received_wire", "received_raw")}, "reconnect": {**{k: n() for k in ("drops", "attempts", "restored", "gave_up")}, "connect_ms": triple(), "downtime_ms": triple(), "downtime_hist": hist()}, "send_queue": {"max_bytes": n(), "avg_bytes": n(), "delayed": n()}, "socketio": {k: n() for k in ("emitted", "events", "acks", "ack_missing")}, "named": {"opened": n(), "dropped_idle": n(), "forgotten": n(), "lookback_hits": n(), "lookback_evicted": n()}} if seed else {})}
    return s

@check
def merge_new_fields():
    """Все поля новых возможностей у трёх частей: итог команды и src/merge.ts один и тот же."""
    if "UNMEASURED_STEPS_MAX" not in open(f"{EDGE}/src/merge.ts").read(): print("   пропуск: закреплённый edge этих полей не знает, нужен EDGE"); return
    bases = [r[0] for r in run([cut(usual(), i) for i in range(3)])]; marks = [read(b)["part"] for b in bases]; parts = [rich(i, b) for i, b in enumerate(bases)]
    for folded in (False, True):
        if folded:
            # Свёрнутые наборы — настоящие: из склейки с меньшим пределом.
            for s in parts:
                for x in s["labels"]: x["limit"] = 5
            parts = [{**s, "labels": edge_sum([{"region": "x", "weight": 1, "summary": s}])[0]["labels"]} for s in parts]
            if not all(x.get("folded") for s in parts for x in s["labels"]): raise AssertionError("наборы не свернулись")
        files = [write(f"rich-{i}.json", {**s, "part": m}) for i, (s, m) in enumerate(zip(parts, marks))]
        out = f"{tmp}/rich.json"; code, o, e = sh("merge", "--out", out, *files)
        if code or "left out" in e: raise AssertionError((code, e))
        want, got = edge_sum([{"region": f"part-{i}", "weight": w, "summary": s} for i, (w, s) in enumerate(zip((2, 3, 5), parts))], out)
        for x in (got, want): [x.pop(k, None) for k in ("regions", "parts")]
        if d := differ(got, want): raise AssertionError(f"свёрнутые={folded}: {d}")
        # Счёт сверяется и сам по себе: вдруг обе склейки ошибаются одинаково.
        full = read(out); add = lambda key, **who: sum(r[key] for s in parts for r in s[who["of"]] if all(r[k] == v for k, v in who.items() if k != "of"))
        same("hops", [(r["hop"], r["requests"], r["statuses"]["302"]) for r in full["hops"]], [(h, add("requests", of="hops", hop=h), sum(r["statuses"]["302"] for s in parts for r in s["hops"] if r["hop"] == h)) for h in range(1, 5)])
        same("server_timing", sorted((r["name"], r["n"]) for r in full["server_timing"]), sorted((x, add("n", of="server_timing", name=x)) for x in ("db", "cache", "x0", "x1", "x2")))
        same("data_skew", full["data_skew"], parts[0]["data_skew"])
        if not got["failures"][0].get("texts_other"): raise AssertionError("прочие тексты потеряны")
        for key in ("wire", "connection"):
            if not got["operations"][0].get(key): raise AssertionError(f"в итоге нет operations[].{key}")
        same("send_queue", (got["websocket"]["send_queue"]["max_bytes"], got["websocket"]["send_queue"]["delayed"]), (max(s["websocket"]["send_queue"]["max_bytes"] for s in parts[1:]), sum(s["websocket"]["send_queue"]["delayed"] for s in parts[1:])))
        for key in ("workflows_dropped", "variables", "scenario_stop", "slo_warned", "groups", "labels", "custom", "server_timing", "hops", "data", "stores", "captures", "detail", "samples", "helpers", "preflights", "auxiliary", "unmeasured_steps", "otlp", "otlp_by_receiver"):
            if not got.get(key): raise AssertionError(f"в итоге нет {key}")
    for i, f in enumerate(files): write(f"rich-{i}.json", {**read(f), "captured": {"requests": 5, "dropped": i, "bytes": 100}})
    code, o, e = sh("merge", "--out", out, *files); same("образцы", (code, read(out)["captured"]), (0, {"requests": 15, "dropped": 3, "bytes": 300}))

def usual(**x):
    return plan([flow([ph("up", 0, 3, 100), ph("hold", 3, 5, 200)], [step(parameters=q(i="$inputs.i", every="10", ms="5")), step("b", parameters=q(ms="20"))], inputs={"i": {"kind": "iteration"}})], **x)
def counts(s): return {"requests": s["requests"], "statuses": s["statuses"], "failed": s["failures"][0]["failed"], "stages": [(x["id"], x["requests"], x["planned"], x["business_operations"]) for x in s["stages"]],
    "operations": [(x["operation"], x["requests"]) for x in s["operations"]], "hist": sum(s["latency_hist"]["counts"]) + s["latency_hist"].get("zero", 0), "timeline": sum(p["sent"] for p in s["timeline"])}

@check
def merge_three():
    """Один план одной машиной и тремя с долями 20, 30 и 50 %: общие счётчики одни и те же."""
    for threads in (1, 4):
        whole = read(run([usual()], threads)[0][0]); n = len(hits)
        if "part" in whole: raise AssertionError("у целого прогона есть блок part")
        parts = [r[0] for r in run([cut(usual(), i) for i in range(3)], threads)]
        same("блок part", read(parts[1])["part"], {"segment": "1/5:1/2", "sequence": "0,1/5,1/2,1", "plan_digest": "sha256:t", "run_id": "same"})
        out = f"{tmp}/sum.json"; code, o, e = sh("merge", "--out", out, *reversed(parts)); s = read(out)
        same("код и строка", (code, o), (0, f"merge: 3 parts, {n:,} requests\n".replace(",", " ", 2).replace("parts ", "parts,", 1)))
        same("запросов у цели", len(hits), n); same("счётчики", counts(s), counts(whole))
        same("таблица машин", [(p["part"], p["name"], p["share"], p["requests"]) for p in s["parts"]], [(i, f"part-{i}", x, read(parts[i])["requests"]) for i, x in enumerate((.2, .3, .5))])
        if "regions" in s or "part" in s: raise AssertionError("лишние блоки в общей сводке")

@check
def merge_refuses():
    """Чужая сводка — код 2 и имя файла; не хватает части — сводка есть, код 1."""
    parts = [r[0] for r in run([cut(usual(), i) for i in range(3)])]; out = f"{tmp}/none.json"
    def edited(name, **x): s = read(parts[1]); s["part"] = {**s["part"], **x.pop("part", {})}; return write(name, {**s, **x})
    for name, file in (("another plan", edited("plan-other.json", part={"plan_digest": "sha256:x"})), ("another run", edited("run-other.json", part={"run_id": "x"})), ("another engine", edited("engine-other.json", engine={"name": "blood", "version": "0"})),
                       ("the same share", edited("share-other.json", part={"segment": "0:1/5"})), ("whole run", write("whole.json", {k: v for k, v in read(parts[1]).items() if k != "part"})), ("not JSON", write("text.json", "x")), ("cannot read", f"{tmp}/absent.json")):
        code, o, e = sh("merge", "--out", out, parts[0], file)
        if code != 2 or name not in e or os.path.basename(file) not in e or os.path.exists(out): raise AssertionError(f"{name}: {code} {e}")
    same("без файлов", sh("merge", "--out", out)[0], 2); same("без --out", sh("merge", *parts)[0], 2)
    code, o, e = sh("merge", "--out", out, parts[0], parts[2])
    same("не хватает доли", (code, "30 % of the run is missing (0.2:0.5)" in e, read(out)["requests"]), (1, True, sum(read(parts[i])["requests"] for i in (0, 2))))

@check
def merge_limit():
    """Сумма тяжелее предела ужимается общим порядком и называет, что убрано."""
    files = []
    for i in range(3):
        r = run([cut(usual(), i)])[0][0]; s = read(r)
        s["operations"] = [{**s["operations"][0], "operation": f"op{n}", "path": f"/{i}/{n}", "latency_hist": {"scale": 7, "offset": i, "counts": [1 + (k * 7919 + n) % 9 for k in range(1500)]}} for n in range(300)]
        few = rich(i, r); s["labels"], s["groups"] = few["labels"], few["groups"]
        s["reduced"] = [{"what": "run_hist", "level": 6}, {"what": "exemplars", "level": 10, "was": 20}]
        files.append(write(f"big-{i}.json", s))
    out = f"{tmp}/big.json"; code, o, e = sh("merge", "--out", out, *files); text = open(out).read(); s = json.loads(text)
    names = {r["what"]: r["level"] for r in s["reduced"]}
    if names.get("labels_hist") != -1 or names.get("groups_hist") != -1 or any("hist" in x for g in s["labels"] for x in g["rows"]) or any("duration_hist" in g for g in s["groups"]): raise AssertionError(("метки и группы не ужаты", names))
    same("запросов в метках", sum(x["requests"] for g in s["labels"] for x in [*g["rows"], *([g["other"]] if "other" in g else [])]), sum(x["requests"] for f in files for g in read(f)["labels"] for x in g["rows"]))
    if code or len(text.encode()) > 524288 or not names.get("run_hist", 9) < 6 or names.get("exemplars") != 10: raise AssertionError((code, len(text), names, e))
    same("части целы", (len(s["parts"]), s["requests"]), (3, sum(read(f)["requests"] for f in files)))

@check
def coordinator_like_worker():
    """Каждый переход координатора из тестов edge: то же состояние и событие — те же команды, действия, сроки и новое состояние."""
    if not os.path.isdir(f"{EDGE}/node_modules"): subprocess.run(["bun", "install", "--frozen-lockfile"], cwd=EDGE, check=True, capture_output=True)
    cases = f"{tmp}/coordinator.jsonl"
    with open(cases, "w") as f: subprocess.run([f"{HERE}/coordinator-cases.sh", EDGE], stdout=f, check=True)
    code, o, e = sh("replay-coordinator", cases)
    n = int(o.rstrip().split("\n")[-1].split(" ")[1].rstrip(","))
    if code or n < 1000: raise AssertionError(o[:6000] + e)
    print("   сошлось", n)

class Fleet:
    """Координатор и машины одного прогона; `with` убивает оставшихся."""
    def __init__(self, p, parts, listen="127.0.0.1:0", env=None, wrap=(), **flags):
        self.dir = tempfile.mkdtemp(dir=tmp); self.parts = []; self.env = {**os.environ, **(env or {})}; self.code = f"{self.dir}/code"; self.summary = f"{self.dir}/summary.json"
        path = f"{self.dir}/plan.json"; json.dump(p, open(path, "w")); self.log = open(f"{self.dir}/coordinator.log", "w+")
        args = [x for k, v in flags.items() for x in ([f"--{k.replace('_', '-')}"] if v is True else [f"--{k.replace('_', '-')}={v}"])]
        self.main = subprocess.Popen([*wrap, B, "coordinate", "--plan", path, "--summary", self.summary, "--parts", str(parts), "--listen", listen, "--code-file", self.code, *args], stdout=-1, stderr=self.log, text=True, env=self.env)
        end = time.time() + 10
        while "listening on" not in self.said():
            if self.main.poll() is not None or time.time() > end: raise AssertionError(f"координатор не поднялся: {self.said()}")
            time.sleep(0.02)
        self.at = self.said().split("listening on ")[1].split(",")[0]
    def __enter__(self): return self
    def __exit__(self, *_):
        for p in [self.main, *(x[0] for x in self.parts)]:
            if p.poll() is None: p.kill(); p.wait()
    def said(self, i=None):
        f = self.log if i is None else self.parts[i][1]; return open(f.name).read()
    def join(self, name=None, threads=1, wrap=(), at=None, code=None, env=None, **flags):
        i = len(self.parts); log = open(f"{self.dir}/join-{i}.log", "w+"); out = f"{self.dir}/part-{i}.json"
        args = [x for k, v in flags.items() for x in ([f"--{k.replace('_', '-')}"] if v is True else [f"--{k.replace('_', '-')}={v}"])]
        p = subprocess.Popen([*wrap, B, "join", at or self.at, "--code-file", code or self.code, "--name", name or f"gen-{i}", "--summary", out, *args], stdout=-1, stderr=log, text=True, env={**self.env, "LOADGEN_THREADS": str(threads), **(env or {})})
        self.parts.append((p, log, out)); return i
    def join_all(self, n, **x):
        """Машины по очереди: номер части совпадает с номером машины."""
        for i in range(n): self.join(**x); self.until(f"joined as part {i + 1}")
    def wait(self, limit=60):
        self.out = self.main.communicate(timeout=limit)[0]
        for p, _, _ in self.parts: p.wait(timeout=limit)
        return self.main.returncode, [p.returncode for p, _, _ in self.parts]
    def until(self, text, i=None, limit=20):
        end = time.time() + limit
        while text not in self.said(i):
            if time.time() > end: raise AssertionError(f"не дождались {text!r}: {self.said(i)}")
            time.sleep(0.02)

def fleet_plan(rate=300, seconds=5, **x): return plan([flow([ph("s1", 0, seconds, rate)], [step(parameters=q(i="$inputs.i"))], inputs={"i": {"kind": "iteration"}}, maxInFlight=2000)], **x)

@check
def three_machines():
    """Одна команда на машину: запросов ровно по плану, сводка равна merge файлов частей, старты рядом."""
    for threads in (1, 4):
        hits.clear()
        with Fleet(fleet_plan(), 3, weights="1,2,3") as f:
            f.join_all(3, threads=threads)
            codes = f.wait(); s = read(f.summary)
            same(f"коды, потоков {threads}", codes, (0, [0, 0, 0])); same("итераций", (s["requests"], len(hits)), (1500, 1500))
            same("исход", json.loads(f.out.strip().split("\n")[-1])["outcome"], "completed")
            same("машины", [(p["name"], round(p["share"], 3)) for p in s["parts"]], [("gen-0", 0.167), ("gen-1", 0.333), ("gen-2", 0.5)])
            files = [p[2] for p in f.parts]; same("доли", [read(x)["requests"] for x in files], [250, 500, 750])
            out = f"{f.dir}/merged.json"; code, o, e = sh("merge", "--out", out, *files); same("merge", code, 0)
            # Машины стенда — одна машина: это скажет только координатор, `merge` о машинах не знает.
            same("соседи", s.pop("warnings"), [{"code": "machines_shared", "count": 3}])
            if d := differ(read(out), s): raise AssertionError(f"сводка координатора и merge: {d}")
            starts = [datetime.datetime.fromisoformat(read(x)["started_at"].replace("Z", "+00:00")).timestamp() for x in files]
            near("разброс стартов, с", max(starts) - min(starts), 0, 0.02)
            secret = open(f.code).read().strip()
            if any(secret.split(".")[2] in f.said(i) for i in (None, 0, 1, 2)): raise AssertionError("секрет в журнале")
            same("права кода", oct(os.stat(f.code).st_mode & 0o777), "0o600")

@check
def fifty_machines():
    """5.18: 50 движков, ступени ведёт поиск — запросов столько, сколько сказали машины, каждая секунда закрыта со всеми кадрами за 1 с, решения те же, что у одной машины."""
    p = lambda: plan([flow([ph("s1", 0, 40, 200)], [step(parameters=q(over="350"))], maxInFlight=2000)], search={"fromMilli": 200_000, "toMilli": 400_000, "precision": 0.5}, adaptiveHold={"minSeconds": 15}, stopConditions=p95_under(250))
    trail = []
    for parts, threads in ((1, 1), (50, 1), (50, 4)):
        hits.clear()
        with Fleet(p(), parts) as f:
            f.join_all(parts, threads=threads); codes = f.wait(120); s = read(f.summary); said = f.said()
        who = f"машин {parts}, потоков {threads}"; same(f"{who}: коды", codes, (0, [0] * parts)); same(f"{who}: запросы", s["requests"], len(hits))
        trail.append([(d["rps"], d["outcome"]) for d in s["search"]["decisions"]] + [s["search"]["end"]])
        if parts > 1: same(f"{who}: строк машин", len(s["parts"]), parts); print("  ", next((x for x in said.split("\n") if "came late" in x), f"{who}: опозданий и неполных секунд нет"))
    same("решения", trail, [[(200, "pass"), (400, "fail"), (300, "pass"), "precision"]] * 3); print("  ", trail[0])

@check
def odd_machine():
    """5.16: цель добавляет одной машине из трёх 100 мс — выброс именно она; у двух машин выброса нет. `$run.machine` у цели — номер части."""
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../metrics"); import stand
    slow = lambda n, **x: plan([flow([ph("s1", 0, 4, 300)], [step(parameters=q(m="$run.machine", slow=str(n)))], maxInFlight=2000)], **x)
    for threads, count, odd, named in ((1, 3, 2, False), (4, 3, 0, True), (1, 2, 1, True), (4, 2, 0, False)):
        tel, flags, metrics, _ = stand.otlp(); hits.clear(); tel = {**tel, **({"partAttribute": True} if named else {})}
        with Fleet(slow(odd, telemetry=tel, requires=["distributed.part-identity"]), count) as f:
            f.join_all(count, threads=threads, ca_cert=flags[1]); codes = f.wait(); s = read(f.summary)
        who = f"машин {count}, потоков {threads}"; same(f"{who}: коды", codes, (0, [0] * count)); same(f"{who}: $run.machine", collections.Counter(h[2]["m"] for h in hits), {str(i): 1200 // count for i in range(count)})
        same(f"{who}: выброс", [p.get("outlier") for p in s["parts"]], [["latency"] if count > 2 and i == odd else None for i in range(count)])
        if not all(p["cpu_peak_pct"] > 0 for p in s["parts"]): raise AssertionError(s["parts"])
        late = {x["part"] for x in s["exemplars"] if x["ms"] > 90}; same(f"{who}: примеры", late, {odd})
        seen = {stand.attrs(a.resource).get("capacitylab.part") for r in metrics for a in r.resource_metrics}; same(f"{who}: ряды", seen, set(range(count)) if named else {None})

@check
def fifty_rows():
    """5.16: 50 частей: сумма в пределе, таблица машин целиком, а когда места не хватает — только пропавшие и выбившиеся."""
    base = run([cut(usual(), 0)])[0][0]; s = read(base); s["requests"] = 500
    def total(name, heavy):
        files = []
        for i in range(50):
            x = {**s, "part": {**s["part"], "segment": f"{i}/50:{i + 1}/50", "sequence": ",".join(f"{k}/50" for k in range(51)), "name": f"gen-{i:02}-" + "n" * 50}, "latency_ms": {**s["latency_ms"], "p95": 400.0 if i == 7 else 12.0}}
            if heavy: x["stages"] = [{**s["stages"][0], "id": f"s{k}"} for k in range(260)]; x["operations"] = [{**s["operations"][0], "operation": f"op{i}-{k}", "path": f"/{i}/{k}/" + "p" * 250} for k in range(30)]
            files.append(write(f"{name}-{i}.json", x))
        out = f"{tmp}/{name}.json"; code, o, e = sh("merge", "--out", out, *files); same("код", (code, e), (0, "")); same("в пределе", os.path.getsize(out) <= 524288, True); return read(out)
    light = total("rows", False); same("строк", [p["part"] for p in light["parts"]], list(range(50))); same("выброс", [p["part"] for p in light["parts"] if "outlier" in p], [7])
    heavy = total("full", True); same("ступени целы", len(heavy["stages"]), 260); same("осталась", [p["part"] for p in heavy["parts"]], [7]); same("сказано", [r for r in heavy["reduced"] if r["what"] == "parts"], [{"what": "parts", "level": 1, "was": 50}])

@check
def control():
    """Команды на ходу через координатора: у обеих машин общий миг, сумма по секундам — у цели, повтор ничего не меняет, лишнее отвергнуто."""
    over = 30 if os.environ.get("FULL") else 6; end = over + 29
    for threads in (1, 4):
        hits.clear(); p = fleet_plan(rate=20, seconds=end - 5); p["workflows"][0]["phases"].append(ph("s2", end - 5, 5, 50)); sock = f"{tmp}/fleet{threads}.sock"
        def say(*words):
            code, o, e = sh("control", sock, *words); return code, o + e
        with Fleet(p, 2, weights="1,2", control=sock) as f:
            if "not started" not in say("pause")[1]: raise AssertionError("команда до начала принята")
            f.join_all(2, threads=threads)
            while not hits: time.sleep(0.01)
            t0 = min(h[0] for h in hits); time.sleep(2)
            same("выше пика", say("rate", "51")[0], 1); at = []
            for pause, words in ((0, ("rate", "50", "--over", f"{over}s")), (over + 6, ("pause",)), (6, ("resume",))):
                time.sleep(pause); code, said = say(*words); same(f"{words}: {said}", code, 0); at.append(json.loads(said)["applies_at_s"])
            codes = f.wait(); s = read(f.summary); same(f"коды, потоков {threads}", codes, (0, [0, 0])); r, z, b = at
            same("управление", [(x["at_s"], x["command"]) for x in s["control"]], [(r, "rate"), (z, "pause"), (b, "resume")]); same("части", [read(x[2])["control"] == s["control"] for x in f.parts], [True, True])
            t = sorted(h[0] - t0 for h in hits)
            for k in range(end):
                want = 20 if k < r else 20 + 30 / over * min(over, k + 0.5 - r) if k < z else 0 if k < b else 50
                near(f"потоков {threads}: секунда {k}", sum(k - 0.02 <= x < k + 0.98 for x in t), want, max(2, want * 0.05))
            same("ступени", [x["id"] for x in s["stages"]], ["s1", "manual-1-ramp", "manual-1", "manual-2", "manual-3"]); same("запросы ступеней", sum(x["requests"] for x in s["stages"]), len(hits))

@check
def full_load():
    """Приёмка целиком, только с FULL=1: 1500 it/s, 60 с, три машины; соединения — к координатору и цели, больше ни к кому."""
    if not os.environ.get("FULL"): print("   пропуск: долгая, нужен FULL=1"); return
    for threads in (1, 4):
        hits.clear()
        with Fleet(fleet_plan(rate=1500, seconds=60), 3) as f:
            f.join_all(3, threads=threads, wrap=("strace", "-f", "-qq", "-e", "trace=connect", "-o", f"{f.dir}/trace-{threads}") if shutil.which("strace") and threads == 1 else ())
            codes = f.wait(120); s = read(f.summary); lost = s["unsent_dispatch"] + s["unsent_slot"]
            same("код", codes, (0, [0, 0, 0])); same("итерации", (s["requests"] + lost, len(hits) + lost), (90000, 90000)); print(f"   потоков {threads}: запросов {s['requests']}, не ушло {lost}")
            starts = [datetime.datetime.fromisoformat(read(p[2])["started_at"].replace("Z", "+00:00")).timestamp() for p in f.parts]; near("разброс стартов, с", max(starts) - min(starts), 0, 0.02)
            if threads == 1 and shutil.which("strace"):
                import re
                ports = set(re.findall(r"htons\((\d+)\)", open(f"{f.dir}/trace-1").read())); same("куда соединялись", ports, {str(port), f.at.split(":")[1]})

@check
def not_enough_machines():
    """Пришли двое из трёх: ни одного запроса, код 2, названо кто пришёл."""
    hits.clear()
    with Fleet(fleet_plan(), 3, join_timeout="3s") as f:
        f.join("gen-b"); f.until("joined as part 1"); f.join("gen-c"); codes = f.wait()
        same("код", (codes, len(hits), os.path.exists(f.summary)), ((2, [1, 1]), 0, False))
        if "joined: gen-b, gen-c; 1 of 3 machines are missing" not in f.said(): raise AssertionError(f.said())

@check
def receiver_refused():
    """3.27: обязательный приёмник OTLP отказал: до сверки часов, ни одного запроса цели, код 1; годный — прогон идёт, проверка в сводке."""
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../metrics"); import stand
    for code in (401, 200):
        tel, flags, _, _ = stand.otlp(code=lambda _: code); hits.clear()
        with Fleet(fleet_plan(rate=100, seconds=4, telemetry={**tel, "required": True}, requires=["output.receiver-check", "robustness.export-failure"]), 2) as f:
            # Отказ первой отменяет прогон, не дожидаясь второй.
            [f.join(ca_cert=flags[1]) for _ in range(2)] if code == 401 else f.join_all(2, ca_cert=flags[1]); codes = f.wait()
            if code == 401:
                same("отказ", (codes[0], len(hits), os.path.exists(f.summary)), (1, 0, False))
                if "the run has not started, no request was sent: gen-" not in f.said() or "export_unavailable" not in f.said(): raise AssertionError(f.said())
            else: s = read(f.summary); same("прогон", (codes, s["requests"], s["otlp"]["check"]["metrics"]), ((0, [0, 0]), 400, "ok")); same("проверок", sum(x[2] == 0 for x in stand.asked), 6)

@check
def lost_machine():
    """kill -9 части: остальные встают, её цифр в итоге нет, строка с lost_at_s есть."""
    hits.clear()
    with Fleet(fleet_plan(seconds=60), 3) as f:
        f.join_all(3)
        f.until("start in"); time.sleep(3 + 6); f.parts[2][0].kill(); died = loop.time(); codes = f.wait(); s = read(f.summary)
        same("коды", codes, (1, [0, 0, -9])); same("причина", json.loads(f.out.strip().split("\n")[-1])["reason"], "part_lost")
        near("последний запрос после смерти, с", max(h[0] for h in hits) - died, 14, 5)
        rows = {p["name"]: p.get("lost_at_s") for p in s["parts"]}; same("кто жив", (rows["gen-0"], rows["gen-1"]), (None, None)); near("lost_at_s", rows["gen-2"], 5, 1.5)
        same("итог — сумма живых", s["requests"], sum(read(f.parts[i][2])["requests"] for i in (0, 1)))

@check
def lost_and_going_on():
    """onPartLost: continue: без одной из пяти остальные доводят план; закрытая ступень с вердиктом, следующая «не довёз»."""
    a, b = (60, 60) if os.environ.get("FULL") else (12, 24); hits.clear(); steps = [step(parameters=q(i="$inputs.i"))]; slo = {"windowSeconds": 5, "conditions": [{"label": "p95<900", "bounds": [{"metric": "latency", "percentile": 95, "maxMs": 900}]}]}
    p = plan([flow([ph("s1", 0, a, 100), ph("s2", a, b, 100)], steps, inputs={"i": {"kind": "iteration"}}, maxInFlight=2000)], onPartLost="continue", requires=["distributed.continue-without-part"], stopConditions=slo)
    with Fleet(p, 5, fail_on_slo=True) as f:
        f.join_all(5); f.until("start in"); time.sleep(3 + a + 3); f.parts[3][0].kill(); codes = f.wait(200); s = read(f.summary); one, two = s["stages"]
        same("коды", codes, (7, [0, 0, 0, -9, 0])); lost = next(x["lost_at_s"] for x in s["parts"] if x["name"] == "gen-3"); near("lost_at_s", lost, a + 3, 2)
        same("исход", json.loads(f.out.strip().split("\n")[-1])["verdict"], "not_delivered")
        same("ступени", (one["planned"], one.get("unsent_part_lost"), one["share"], two["planned"], two["share"]), (a * 80, None, .8, b * 80, .8)); near("недосланное", two["unsent_part_lost"], 20 * (a + b - lost), 1); same("итераций", s["requests"], (a + b) * 80)
        if "go on without its share" not in f.said(): raise AssertionError(f.said())
        print(f"   lost_at_s {lost}, unsent_part_lost {two['unsent_part_lost']}")
    for name, n, weights, dead in (("ведущая", 3, "3,1,1", (0,)), ("две из трёх", 3, "1,1,1", (1, 2))):
        with Fleet(fleet_plan(rate=60, seconds=60), n, weights=weights, on_part_lost="continue") as f:
            f.join_all(n); f.until("start in"); time.sleep(5); [f.parts[i][0].kill() for i in dead]; codes = f.wait(); same(name, (codes[0], json.loads(f.out.strip().split("\n")[-1])["reason"]), (1, "part_lost"))
    hunt = {**fleet_plan(rate=60, seconds=60), "search": {}}
    code, o, e = sh("coordinate", "--plan", write("hunt.json", hunt), "--summary", f"{tmp}/x.json", "--parts", "2", "--listen", "127.0.0.1:0", "--code-file", f"{tmp}/x.code", "--on-part-lost", "continue"); same("поиск", (code, "does not go with a search" in e), (2, True))

def crowd(users, seconds=20, cap=1_000_000, think=1000, ramp=0, ms="50", **x):
    a = {"kind": "closed", "maxRateMilli": cap, "rampUpSeconds": ramp, "holdSeconds": seconds - ramp, "thinkMinMs": think, "thinkMaxMs": think}
    return plan([flow([ph("s1", 0, seconds, min(users, cap / 1000))], [step(parameters=q(u="$inputs.u", ms=ms))], inputs={"u": {"kind": "user"}}, maxInFlight=users, arrivals=a)], **x)

@check
def closed_on_many():
    """Закрытая модель на 1, 2 и 5 машинах: те же пользователи, темп и потолок; без пользователя машину не пускаем."""
    users = lambda: sorted({int(q["u"]) for _, _, q in hits})
    def go(p, n, threads=1, **x):
        hits.clear()
        with Fleet(p, n, **x) as f: f.join_all(n, threads=threads); same("коды", f.wait(), (0, [0] * n)); return read(f.summary), [read(x[2]) for x in f.parts]
    for threads in (1, 2):
        s, each = go(crowd(10, 4), 2, threads, weights="1,2"); same("номера", users(), list(range(10))); print("   10 пользователей 1:2, запросов", [x["requests"] for x in each])
        if [round(x["requests"] / s["requests"], 1) for x in each] not in ([.3, .7], [.4, .6]): raise AssertionError([x["requests"] for x in each])
    done = {}
    for n in (1, 2, 5): done[n] = go(crowd(100, ramp=5), n)[0]["requests"]; same(f"номера, машин {n}", users(), list(range(100)))
    print("   итераций у 100 пользователей на 1, 2, 5 машинах", done)
    if max(done.values()) - min(done.values()) > .01 * done[1]: raise AssertionError(done)
    s, each = go(crowd(200, 10, cap=100_000, think=0, ms="5"), 2); near("потолок 100 ит/с, старты", s["requests"], 1000, 5); print("   потолок:", [x["requests"] for x in each])
    p = crowd(10, 30, think=10); p["workflows"][0]["arrivals"].update(iterations={"total": 101}, maxDurationSeconds=30); s, _ = go(p, 2, 2, weights="1,3"); same("бюджет", (s["requests"], s["iteration_budget"]["planned"], s["iteration_budget"]["started"]), (101, 101, 101))
    code, o, e = sh("coordinate", "--plan", write("few.json", crowd(3)), "--summary", f"{tmp}/x.json", "--parts", "5", "--listen", "127.0.0.1:0", "--code-file", f"{tmp}/x.code"); same("3 на 5", (code, "3 users do not reach all 5 machines" in e, "at most 3" in e), (2, True, True))
    few = [sh("run", "--plan", write("few1.json", {**crowd(3, 1), "executionSegment": seg, "executionSegmentSequence": "0,1/5,2/5,3/5,4/5,1"}), "--summary", f"{tmp}/x.json") for seg in ("0:1/5", "1/5:2/5", "2/5:3/5", "3/5:4/5", "4/5:1")]
    same("доли без пользователя", (sorted(c for c, _, _ in few), sum("gets no user" in e for _, _, e in few)), ([0, 0, 0, 2, 2], 2))

def squeezed(share):
    """Обёртка: команда в своей группе cgroup с долей ядра."""
    v2 = os.path.exists("/sys/fs/cgroup/cgroup.controllers"); d = f"/sys/fs/cgroup/{'' if v2 else 'cpu,cpuacct/'}dist-check"; os.makedirs(d, exist_ok=True)
    for name, value in ((("cpu.max", f"{int(share * 100000)} 100000"),) if v2 else (("cpu.cfs_period_us", "100000"), ("cpu.cfs_quota_us", str(int(share * 100000))))): open(f"{d}/{name}", "w").write(value)
    return ("sh", "-c", f'echo $$ > {d}/cgroup.procs; exec "$@"', "box")
def spin(rate, seconds, moves=9000):
    """Workflow без запросов, который ест процессор генератора: тысячи переходов за итерацию."""
    def wait(id, after, ok=()): return {"kind": "wait", "stepId": id, "seconds": 0, "outputs": {}, "successCriteria": [], "controls": {"maxVisits": 20000, "schedule": {"kind": "dependencies", "steps": after}, "repetition": {"kind": "once"}, "beforeSeconds": 0, "afterSeconds": 0, "onSuccess": list(ok), "onFailure": []}}
    f = flow([ph("s1", 0, seconds, rate)], [], id="spin", maxInFlight=500); again = {"kind": "goto", "name": "again", "target": {"kind": "step", "stepId": "w"}, "criteria": []}
    f["program"] = {"id": "spin", "name": "spin", "inputs": {}, "steps": [], "program": {"entry": "spin", "workflows": {"spin": {"inputs": {}, "inputSchema": {"type": "object", "properties": {}}, "steps": [wait("w", [], [again]), wait("never", ["w"])], "outputs": {}}},
        "limits": {"maxRequests": 1000, "maxTransitions": moves, "maxDepth": 16, "maxConcurrency": 8, "maxDurationSeconds": 30, "maxValueBytes": 65536, "maxDataBytes": 1048576}}}
    return f
def hot_plan(**x): p = fleet_plan(rate=100, seconds=25, requires=["robustness.overload-stop"], **x); return {**p, "workflows": [*p["workflows"], spin(300, 25)]}
@check
def overload_stop():
    """Генератору дали 20 % ядра: с `stop` прогон кончается сам с причиной cpu и кодом 7, с `warn` идёт до конца со строкой, на вольной машине правило молчит."""
    box = squeezed(.2); hot = lambda **x: {**hot_plan(**x), "stopConditions": {"windowSeconds": 5, "conditions": [{"label": "p95<5", "bounds": [{"metric": "latency", "percentile": 95, "maxMs": 60000}]}]}}
    def go(p, wrap=box, threads=1):
        out = f"{tmp}/over.json"; r = subprocess.run([*wrap, B, "run", "--plan", write("over.plan.json", p), "--summary", out, "--fail-on-slo"], capture_output=True, text=True, env={**os.environ, "LOADGEN_THREADS": str(threads)}); return r.returncode, read(out), r.stderr, json.loads(r.stdout.strip().split("\n")[-1])
    for threads in (1, 4):
        code, s, e, last = go(hot(overload={"afterSeconds": 6, "action": "stop"}), threads=threads); stop = s.get("generator_stop"); print("  ", threads, "пот.:", code, last.get("reason"), stop, "длился", s["duration_s"])
        if code != 7 or not stop or stop["cause"] not in ("cpu", "thread", "cpu_quota") or stop["seconds"] < 6 or s["duration_s"] > 20 or "target_stop" in s or "slo_stop" in s: raise AssertionError((code, stop, s["duration_s"], e[-500:]))
        same("исход", (last["outcome"], last.get("reason"), last["verdict"]), ("self_stop", "generator_overloaded", "not_delivered"))
    code, s, e, last = go(hot(overload={"afterSeconds": 6, "action": "warn"})); same("warn", ("generator_stop" in s, last["outcome"], e.count("the generator has been short of")), (False, "completed", 1))
    code, s, e, last = go(hot(overload={"afterSeconds": 5, "action": "stop"}, ) | {"workflows": fleet_plan(rate=100, seconds=8)["workflows"]}, wrap=()); same("вольная машина", (code, "generator_stop" in s, s["requests"]), (0, False, 800))
@check
def overload_search():
    """Поиск на зажатом генераторе: без ключа `overload` он кончается сам и отвечает «не меньше последней пройденной»."""
    # Короткие итерации: длинная сама по себе выбирает квоту и портит уже первую ступень.
    p = fleet_plan(rate=400); p["workflows"].append(spin(360, 60, 500))
    for w in p["workflows"]: w["phases"][0]["durationSeconds"] = 60
    p |= {"adaptiveHold": {"minSeconds": 20}, "search": {"fromMilli": 60000, "toMilli": 760000, "precision": 0.1}, "stopConditions": {"windowSeconds": 5, "conditions": [{"label": "p95<60000", "bounds": [{"metric": "latency", "percentile": 95, "maxMs": 60000}]}]}}
    out = f"{tmp}/hunt-out.json"; r = subprocess.run([*squeezed(.2), B, "run", "--plan", write("hunt.json", p), "--summary", out, "--fail-on-slo"], capture_output=True, text=True); s = read(out); x = s["search"]
    print("  ", r.returncode, s.get("generator_stop"), {k: x.get(k) for k in ("last_pass", "first_fail", "end")}, [(d["rps"], d["outcome"]) for d in x["decisions"]])
    if r.returncode != 7 or "generator_stop" not in s or x["end"] != "not_delivered" or not x.get("last_pass") or x.get("first_fail") or x["decisions"][-1]["outcome"] != "not_delivered": raise AssertionError((r.returncode, r.stdout[-300:], r.stderr[-800:]))
def pulse(core, after, on, off, until):
    """Чужая работа на том же ядре: восемь занятых процессов с наивысшим приоритетом, `on` секунд через `off`."""
    time.sleep(after)
    while time.time() < until:
        ps = [subprocess.Popen(["timeout", str(on), "nice", "-n", "-20", "taskset", "-c", str(core), "sh", "-c", "while :; do :; done"], stderr=-3) for _ in range(8)]
        for x in ps: x.wait()
        time.sleep(off)
# Один порог p95 четырьмя записями условия: на все запросы, `limits`, итерации сценария, два условия с разными порогами.
def p95_under(ms, form="bounds"):
    bound = {"metric": "latency", "percentile": 95, "maxMs": ms}
    rows = {"bounds": [{"bounds": [bound]}], "limits": [{"bounds": [], "limits": [{"metric": "latency", "stat": "p95", "op": "lt", "value": ms}]}], "workflow": [{"bounds": [bound], "workflows": ["w"]}], "operation": [{"bounds": [bound], "operations": ["ok"]}, {"bounds": [{**bound, "maxMs": 60000}]}]}[form]
    return {"windowSeconds": 5, "conditions": [{"label": f"p95<{ms} {i}", **x} for i, x in enumerate(rows)]}
@check
def overload_search_in_bursts():
    """Чужая нагрузка рывками короче терпения: ступень кончается сама, но сводка всё равно называет нехватку генератора и не выдаёт её за предел цели."""
    core = max(os.sched_getaffinity(0))
    for threads, limit, on, off, form in ((1, 300, 7, 2, "bounds"), (4, 300, 7, 2, "bounds"), (1, 300, 2, 4, "bounds"), (4, 300, 2, 4, "bounds"), (1, 60000, 7, 2, "bounds"), (1, 300, 7, 2, "limits"), (1, 300, 7, 2, "workflow"), (1, 300, 7, 2, "operation")):
        p = fleet_plan(rate=400) | {"adaptiveHold": {"minSeconds": 20}, "search": {"fromMilli": 60000, "toMilli": 760000, "precision": 0.1}, "stopConditions": p95_under(limit, form)}; p["workflows"][0]["phases"][0]["durationSeconds"] = 60
        noise = threading.Thread(target=pulse, args=(core, 24, on, off, time.time() + 40)); noise.start()
        out = f"{tmp}/bursts.json"; r = subprocess.run(["taskset", "-c", str(core), B, "run", "--plan", write("bursts.plan.json", p), "--summary", out, "--fail-on-slo"], capture_output=True, text=True, env={**os.environ, "LOADGEN_THREADS": str(threads)}); noise.join(); s = read(out); x = s["search"]; stop = s.get("generator_stop")
        print("  ", form, threads, "пот., p95 <", limit, f"мс, рывки {on} через {off} с:", r.returncode, stop, {k: x.get(k) for k in ("last_pass", "first_fail", "end")}, [(d["rps"], d["outcome"]) for d in x["decisions"]])
        if x["end"] != "not_delivered": print([{k: v for k, v in g.items() if k in ("duration_s", "lateness_ms", "invalid_seconds")} for g in s["stages"][1:2]], [(t["t_s"], t["sent"], t["p99_ms"], t.get("dispatch_delay_p99_ms"), t.get("invalid_seconds")) for t in s["timeline"] if 19 < t["t_s"] < 42], "")
        same("исход", (r.returncode, x["end"], x.get("first_fail"), x["last_pass"], x["decisions"][-1]["outcome"]), (7, "not_delivered", None, 60, "not_delivered"))
        if not stop or stop["reason"] != "generator_overloaded" or not stop["cause"] or not 1 <= stop["seconds"] <= 20 or stop["from_s"] < 20: raise AssertionError(f"причина не названа: {stop}")
@check
def slow_target_in_bursts():
    """Те же рывки, но цель и сама медленнее порога от 100 запросов/с: предел назван целью и тот же, что на вольном ядре.
    Между рывками есть годные секунды: без них (7 с через 2) вину цели доказать нечем, и ответ честно `not_delivered`."""
    core = max(os.sched_getaffinity(0))
    def go(threads, on=0, off=0, form="bounds"):
        p = plan([flow([ph("s1", 0, 60, 400)], [step(parameters=q(over="100"))], maxInFlight=2000)], adaptiveHold={"minSeconds": 20}, search={"fromMilli": 60000, "toMilli": 760000, "precision": 0.1}, stopConditions=p95_under(300, form)); pace.clear()
        noise = threading.Thread(target=pulse, args=(core, 24, on, off, time.time() + (36 if on else 0))); noise.start(); out = f"{tmp}/slow.json"
        r = subprocess.run(["taskset", "-c", str(core), B, "run", "--plan", write("slow.plan.json", p), "--summary", out, "--fail-on-slo"], capture_output=True, text=True, env={**os.environ, "LOADGEN_THREADS": str(threads)}); noise.join(); s = read(out); x = s["search"]
        row = s["stages"][1]; print("  ", form, threads, "пот.,", f"рывки {on} через {off} с:" if on else "тихо:", r.returncode, {k: x.get(k) for k in ("last_pass", "first_fail", "end")}, [(d["rps"], d["outcome"]) for d in x["decisions"]], "у 150/с:", row.get("lateness_ms"), row.get("causes"), row["latency_ms"]["med"])
        if on and not row.get("causes"): raise AssertionError("рывков не было, проверка пустая")
        return r.returncode, x["end"], x["last_pass"], x["first_fail"], [(d["rps"], d["outcome"]) for d in x["decisions"]], "generator_stop" in s
    calm = go(1); same("тихо", (calm[0], calm[1], calm[4][1], calm[5]), (0, "precision", (150, "fail"), False)); near("предел", calm[3], 100, 6)
    for threads, on, off in ((1, 7, 5), (4, 7, 5), (1, 2, 4), (4, 2, 4)): same(f"с рывками {on} через {off} с, потоков {threads}", go(threads, on, off), calm)
    for form in ("limits", "workflow", "operation"): same(f"условие {form}", go(1, 7, 5, form), go(1, form=form))
@check
def overload_two_parts():
    """Зажата одна из двух машин: останавливаются обе, сводка называет причину."""
    with Fleet(hot_plan(overload={"afterSeconds": 6, "action": "stop"}), 2, fail_on_slo=True) as f:
        f.join(); f.until("joined as part 1"); f.join(wrap=squeezed(.2)); f.until("joined as part 2"); codes = f.wait(); s = read(f.summary); print("  ", codes, s.get("generator_stop"), s["duration_s"])
        if codes != (7, [0, 0]) or s["generator_stop"]["cause"] not in ("cpu", "thread", "cpu_quota") or s["duration_s"] > 20: raise AssertionError((codes, f.said()[-600:], f.said(1)[-400:]))

def load_folder(name, model="{kind: open, nominalRate: 2}", extra="", readme="secrets: []\n", step_extra=""):
    """Папка LOAD/ с одним GET /ok; `extra` — строки блока `x-capacitylab-load` документа."""
    d = f"{tmp}/{name}"; os.makedirs(d, exist_ok=True)
    open(f"{d}/s.arazzo.yaml", "w").write(f"""arazzo: "1.1.0"
info: {{title: shop, version: "1"}}
sourceDescriptions:
  - {{name: shop, url: ./a.yaml, type: openapi}}
workflows:
  - workflowId: buy
    summary: buy
    steps:
      - {{stepId: cart, operationPath: "{{$sourceDescriptions.shop.url}}#/paths/~1ok/get", successCriteria: [{{condition: "$statusCode == 200"}}]{step_extra}}}
x-capacitylab-load:
  schema: capacitylab.workload-arazzo/1
  model: {model}
  mix: {{buy: 1}}
  objective: {{kind: none}}
  units: {{buy: {{one: order, many: orders}}}}
  correlation: {{loadRunIdHeader: x-capacitylab-load-run-id, profile: capacitylab_target_telemetry, traceContext: w3c}}
{extra}""")
    open(f"{d}/README.md", "w").write(f"---\ncapacitylab: \"load-folder/1\"\napplication: \"shop.example.com\"\narazzo: \"s.arazzo.yaml\"\nopenapi: {{kind: \"none\"}}\n{readme}---\nx\n"); return d
def cli(*args, entry="enterprise-cli.ts", **env):
    if not os.path.isdir(f"{EDGE}/node_modules"): subprocess.run(["bun", "install", "--frozen-lockfile"], cwd=EDGE, check=True, capture_output=True)
    return subprocess.Popen(["bun", f"{EDGE}/cli/{entry}", *args], stdout=-1, stderr=-1, text=True, env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, **env})
def free_port():
    with socket.socket() as x: x.bind(("127.0.0.1", 0)); return x.getsockname()[1]
def edge_knows(what):
    """Закреплённый edge новых возможностей не знает: такие случаи идут только с EDGE."""
    ok = what in open(f"{EDGE}/shared/blood-capabilities.json").read()
    if not ok: print(f"   пропуск: edge не знает {what}")
    return ok

@check
def load_folder_on_machines():
    """LOAD/ → `run --machines 2` → два `join` → сводка и отчёт; `check --engine`; потеря машины с `onPartLost: continue`."""
    if not edge_knows("distributed.closed-many"): return
    target = f"http://127.0.0.1:{port}"; closed = load_folder("closed", "{kind: closed, users: 10, maxRate: 1000, think: 500ms}"); going = load_folder("going", extra="  onPartLost: continue\n")
    def go(d, *args, kill=None):
        hits.clear(); at = f"127.0.0.1:{free_port()}"; code = f"{tmp}/cli.code"; out = f"{tmp}/cli.json"
        for x in (code, out):
            if os.path.exists(x): os.remove(x)
        main = cli("run", d, "--target", target, "--machines", "2", "--listen", at, "--code-file", code, "--summary", out, *args); end = time.time() + 30; joins = []
        while not os.path.exists(code):
            if main.poll() is not None or time.time() > end: main.kill(); raise AssertionError(main.communicate())
            time.sleep(.05)
        for i in range(2): joins.append(subprocess.Popen([B, "join", at, "--code-file", code, "--name", f"gen-{i}", "--allow-target", f"127.0.0.1:{port}"], stdout=-1, stderr=-1, text=True)); time.sleep(.4)
        if kill: time.sleep(kill); joins[1].kill()
        o, e = main.communicate(timeout=120); [p.communicate(timeout=30) for p in joins]; return main.returncode, o, e, read(out) if os.path.exists(out) else None
    code, o, e, s = go(closed, "--duration", "6s")
    if code or s is None: raise AssertionError((code, o[-600:], e[-900:]))
    same("пришло", s["requests"], len(hits)); same("машины", [p["name"] for p in s["parts"]], ["gen-0", "gen-1"])
    if "join" not in e or "gen-0" not in o + e: raise AssertionError((o[-900:], e[-900:]))
    c = cli("check", closed, "--engine", "--target", target, "--duration", "6s"); o, e = c.communicate(); same("check --engine", (c.returncode, "OK  engine: " in o), (0, True)); print("  ", o.strip().split("\n")[1])
    hot = load_folder("hot", extra="  overload: {after: 5s, action: stop}\n"); out = f"{tmp}/hot.json"
    if os.path.exists(out): os.remove(out)
    # Зажат один движок: команда и так ждёт его.
    box = squeezed(.02); slow = write_text("slow-engine", f"#!/bin/sh\n{box[2].replace(chr(34) + '$@' + chr(34), B + ' ' + chr(34) + '$@' + chr(34))}\n"); os.chmod(slow, 0o755)
    p = subprocess.run(["bun", f"{EDGE}/cli/enterprise-cli.ts", "run", hot, "--target", target, "--rps", "1500", "--duration", "40s", "--summary", out], capture_output=True, text=True, env={**os.environ, "CAPACITYLAB_ENGINE_BIN": slow})
    print("   LOAD/ overload: код", p.returncode, read(out).get("generator_stop")); same("код и строка", (p.returncode, "Stopped: the generator was short of" in p.stdout), (7, True))
    code, o, e, s = go(going, "--rps", "50", "--duration", "40s", kill=12); print("   код", code, "| недослано", [x.get("unsent_part_lost") for x in s["stages"]])
    if not s["stages"][-1].get("unsent_part_lost") or "A machine of the run was lost: " not in o: raise AssertionError((code, o[-1500:], e[-900:]))

@check
def hold_result():
    """`--hold-result`: сводка в журнале, файле и по `GET /result`; до конца прогона и без кода — отказ; соседи по машине названы."""
    def fetch(f, code=None, name="taken.json"): return sh("fetch-result", f.at, "--code-file", code or f.code, "--summary", f"{f.dir}/{name}")
    for threads in (1, 4):
        with Fleet(fleet_plan(rate=50, seconds=2), 2, hold_result="30s") as f:
            f.join_all(2, threads=threads); same("прогон идёт", fetch(f)[0], 3); f.until("the summary waits"); done = time.time()
            other = f"{f.dir}/other"; sh("coordinate-key", "--identity", f"{f.dir}/id", "--code-file", other); code, _, e = fetch(f, other); same("чужой код", (code, os.path.exists(f"{f.dir}/taken.json")), (1, False))
            c = http.client.HTTPSConnection(f.at, context=ssl._create_unverified_context()); c.request("GET", "/result", headers={"authorization": "Bearer guess"}); same("чужой токен", c.getresponse().status, 401); c.close()
            same("взяли", fetch(f)[0], 0); codes = f.wait(); same("коды", codes, (0, [0, 0])); near("ждал повтора 5 с", time.time() - done, 6, 2)
            lines = f.out.strip().split("\n"); s = read(f.summary); same("журнал, файл и выдача", (json.loads(lines[-2]), read(f"{f.dir}/taken.json")), (s, s)); same("последняя строка", json.loads(lines[-1])["outcome"], "completed"); same("запросы", s["requests"], 100)
            same("соседи", s["warnings"][0], {"code": "machines_shared", "count": 2})
    with Fleet(fleet_plan(rate=20, seconds=1), 1, hold_result="3s") as f: f.join(); f.until("the summary waits"); t = time.time(); same("никто не пришёл", f.wait(), (0, [0])); near("срок", time.time() - t, 3.3, 1)
    with Fleet(fleet_plan(rate=20, seconds=1), 1, hold_result="1h") as f: f.join(); f.until("the summary waits"); f.main.terminate(); same("сигнал", f.wait(), (0, [0]))

@check
def upload_local_run():
    """LOAD/ → движок → файл → `upload` в поддельный сервис: без `--yes` соединений нет, имён с `--no-source` нет, тело проходит схему сервиса."""
    if not os.path.exists(f"{EDGE}/shared/local-run.ts"): print("   пропуск: edge не знает upload"); return
    target = f"http://127.0.0.1:{port}"; load = load_folder("upload"); asked = []
    class Service(http.server.BaseHTTPRequestHandler):
        def answer(self):
            body = self.rfile.read(int(self.headers.get("content-length") or 0)); asked.append((self.command, self.path, body)); first = self.command == "POST"
            out = json.dumps({"id": "run_1", "upload_token": "once", "expires_at": "2026-12-26T00:00:00Z"} if first else {"id": "run_1", "status_url": "s", "report_url": None}).encode()
            self.send_response(201 if first else 200); self.send_header("content-type", "application/json"); self.send_header("content-length", str(len(out))); self.end_headers(); self.wfile.write(out)
        do_POST = do_PUT = answer
        def log_message(self, *_): pass
    service = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Service); threading.Thread(target=service.serve_forever, daemon=True).start()
    env = {"CAPACITYLAB_API_URL": f"http://127.0.0.1:{service.server_port}", "CAPACITYLAB_KEY": "cl_x"}
    def upload(*args): asked.clear(); p = cli("upload", out, *args, entry="cli.ts", **env); o, e = p.communicate(timeout=60); return p.returncode, o, e
    bodies = []
    for threads in ("1", "4"):
        out = f"{tmp}/upload-{threads}.json"; p = cli("run", load, "--target", target, "--rps", "20", "--duration", "5s", "--summary", out, LOADGEN_THREADS=threads); o, e = p.communicate(timeout=60)
        if p.returncode: raise AssertionError((p.returncode, o[-600:], e[-600:]))
        code, o, e = upload(); same("без --yes", (code, len(asked)), (2, 0))
        code, o, e = upload("--yes"); same("с --yes", (code, [x[:2] for x in asked]), (0, [("POST", "/local-runs"), ("PUT", "/local-runs/run_1")])); whole = asked[1][2]
        same("адрес назван", target in o and target.encode() in whole, True); same("запросы", json.loads(whole)["summary"]["requests"], read(out)["requests"])
        code, o, e = upload("--yes", "--no-source"); bare = asked[1][2]; same("имён нет", (code, [n for n in ("127.0.0.1", "/ok", "buy", "cart", "shop") if n.encode() in bare]), (0, [])); bodies += [whole, bare]
        print("  ", threads, "потока:", len(whole), "и", len(bare), "байт")
    names = [[x["operation"] for x in json.loads(b)["summary"]["operations"]] for b in (bodies[1], bodies[3])]; same("имена двух прогонов", names[0], names[1])
    for i, b in enumerate(bodies): open(f"{tmp}/body-{i}.json", "wb").write(b)
    p = subprocess.run(["bun", "-e", f'import {{Schema}} from "effect"; import {{LocalRun}} from "{EDGE}/shared/local-run.ts"; for (let i = 0; i < 4; i++) Schema.decodeUnknownSync(LocalRun)(await Bun.file("{tmp}/body-" + i + ".json").json(), {{onExcessProperty: "error"}})'], cwd=EDGE, capture_output=True, text=True); same("схема сервиса", (p.returncode, p.stderr[-400:]), (0, "")); service.shutdown()

# Пустой /tmp; папка стенда видна в нём и тогда, когда сама лежит в /tmp.
EMPTY_TMP = f"mount --bind {tmp} /mnt && mount -t tmpfs none /tmp && mkdir -p {tmp} && mount --bind /mnt {tmp}"
class SshNodes:
    """Узлы с настоящим `sshd`, у каждого свои процессы, имя, /root и /tmp; `ssh` на пути берёт отдельные настройки."""
    def __init__(self, n, threads=1):
        self.dir = tempfile.mkdtemp(dir=tmp); self.ps = []; d = self.dir
        def key(name): subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", f"{d}/{name}"], check=True); return open(f"{d}/{name}.pub").read()
        mine = key("me"); open(f"{d}/keys", "w").write(mine); conf, known = "", ""; os.makedirs("/run/sshd", exist_ok=True)
        for i in range(n):
            at = free_port(); known += f"gen-{i} {key(f'host-{i}')}"; conf += f"Host gen-{i}\n  HostName 127.0.0.1\n  Port {at}\n  HostKeyAlias gen-{i}\n"
            open(f"{d}/sshd-{i}", "w").write(f"ListenAddress 127.0.0.1:{at}\nHostKey {d}/host-{i}\nAuthorizedKeysFile {d}/keys\nStrictModes no\nPidFile none\nPasswordAuthentication no\nSetEnv LOADGEN_THREADS={threads}\n")
            self.ps.append(subprocess.Popen(["unshare", "--mount", "--pid", "--fork", "--kill-child", "--mount-proc", "--uts", "sh", "-c", f"mount -t tmpfs none /root; {EMPTY_TMP}; hostname gen-{i}; install -m 600 /dev/null /tmp/secrets.json; exec /usr/sbin/sshd -D -e -f {d}/sshd-{i}"], stderr=open(f"{d}/sshd-{i}.log", "w")))
        self.conf(conf + f"Host dead\n  HostName 127.0.0.1\n  Port {free_port()}\nHost *\n  User root\n  IdentityFile {d}/me\n  IdentitiesOnly yes\n  UserKnownHostsFile {d}/known\n  StrictHostKeyChecking yes\n"); self.known = known; open(f"{d}/known", "w").write(known)
        os.makedirs(f"{d}/bin"); open(f"{d}/bin/ssh", "w").write(f'#!/bin/sh\nexec /usr/bin/ssh -F {d}/conf "$@"\n'); os.chmod(f"{d}/bin/ssh", 0o755); self.path = f"{d}/bin:{os.environ['PATH']}"
        end = time.time() + 10
        while not all("listening" in open(f"{d}/sshd-{i}.log").read() for i in range(n)):
            if time.time() > end: raise AssertionError([open(f"{d}/sshd-{i}.log").read() for i in range(n)])
            time.sleep(.05)
    def conf(self, text): open(f"{self.dir}/conf", "w").write(text)
    def __enter__(self): return self
    def __exit__(self, *_): [(p.kill(), p.wait()) for p in self.ps]
    def slot(self, i, name): self.inside(i, f"echo '{{\"{name}\": \"hidden-{i}\"}}' > /tmp/secrets.json")
    def inside(self, i, command):
        pid = subprocess.run(["pgrep", "-P", str(self.ps[i].pid)], capture_output=True, text=True).stdout.split()[0]
        return subprocess.run(["nsenter", "-t", pid, "-m", "-p", "-u", "sh", "-c", command], capture_output=True, text=True).stdout.split("\n")[:-1]
    def hosts(self, *lines): path = f"{self.dir}/hosts"; open(path, "w").write("\n".join(lines) + "\n"); return path
    def run(self, d, *args): return cli("run", d, "--target", f"http://127.0.0.1:{port}", *args, PATH=self.path, LOADGEN_LOCK="")
    def leftovers(self, n): return [(self.inside(i, "ps -eo args | grep [c]apacitylab-engine"), self.inside(i, "find /root/.cache -type f 2>/dev/null | sed 's,/[0-9a-f]\\{64\\}/,/SUM/,'")) for i in range(n)]

@check
def ssh_hosts():
    """5.13: LOAD/ → `run --hosts` → три узла с настоящим sshd → сводка; код и секреты не видны в `ps`; оборванный ssh; отказы до старта; после прогона пусто."""
    if not os.path.exists(f"{EDGE}/cli/ssh-launcher.ts"): print("   пропуск: edge без ssh-launcher"); return
    d = load_folder("ssh", extra="  secrets: [PAY_TOKEN]\n  inputs: {buy: {token: {kind: secret, name: PAY_TOKEN}}}\n", readme="secrets: [PAY_TOKEN]\n", step_extra=', parameters: [{name: x-token, in: header, value: "$inputs.token"}]')
    text = open(f"{d}/s.arazzo.yaml").read(); write("ssh/s.arazzo.yaml", text.replace("summary: buy\n", "summary: buy\n    inputs: {type: object, properties: {token: {type: string}}}\n"))
    engine = ["/root/.cache/capacitylab/SUM/capacitylab-engine"]
    for threads in (1, 4):
        with SshNodes(3, threads) as n:
            out = f"{tmp}/ssh.json"; hosts = n.hosts("# вес, секреты", "gen-0 1 /tmp/secrets.json", "root@gen-1 1 /tmp/secrets.json", "gen-2  2  /tmp/secrets.json")
            p = n.run(d, "--rps", "40", "--duration", "5s", "--hosts", hosts, "--dry-run"); o, e = p.communicate(); same(f"--dry-run {e[-600:]}", (p.returncode, o.count("ssh -T -o BatchMode=yes")), (0, 12)); slot = e.split('needs "')[1].split('"')[0]
            for i in range(3): n.slot(i, slot)
            hits.clear(); heads.clear(); p = n.run(d, "--rps", "40", "--duration", "5s", "--hosts", hosts, "--summary", out, *(["--clean"] if threads == 4 else [])); shown = set()
            while p.poll() is None:
                for x in os.listdir("/proc"):
                    try: shown.add(open(f"/proc/{x}/cmdline").read().replace("\0", " "))
                    except (OSError, ValueError): pass
                time.sleep(.1)
            o, e = p.communicate(); same(f"код: {o[-500:]} {e[-1500:]}", p.returncode, 0); s = read(out)
            same("запросы", (s["requests"], len(hits)), (200, 200)); same("машины", [(x["name"], x["share"]) for x in s["parts"]], [("gen-0", .25), ("root@gen-1", .25), ("gen-2", .5)])
            same("секреты машин", {h.split("x-token: ")[1].split("\r")[0] for h in heads}, {"hidden-0", "hidden-1", "hidden-2"})
            joins = [x for x in shown if "capacitylab-engine join" in x]; same("join виден", len(joins) >= 3, True); same("в ps ни кода, ни секретов", [x for x in shown if "clp1." in x or "hidden-" in x or re.search(r"\bcl[a-z]?1\.[\w-]{20}", x)], [])
            same("файлы частей", sorted(os.listdir(f"{out}.parts")), sorted(f"{i + 1}-{h}.{k}" for i, h in enumerate(("gen-0", "root@gen-1", "gen-2")) for k in ("json", "log"))); same("сводка части", read(f"{out}.parts/3-gen-2.json")["requests"], 100)
            same("на узлах", n.leftovers(3), [([], [] if threads == 4 else engine)] * 3); print("   потоков", threads, "| запросов", s["requests"], "|", [x["name"] for x in s["parts"]])
            if threads == 4: continue
            # Оборванный ssh посреди прогона.
            hits.clear(); p = n.run(d, "--rps", "40", "--duration", "60s", "--hosts", hosts, "--summary", out)
            while not hits: time.sleep(.05)
            time.sleep(5); victim = next(x for x in os.listdir("/proc") if x.isdigit() and os.path.exists(f"/proc/{x}/exe") and os.path.realpath(f"/proc/{x}/exe") == "/usr/bin/ssh" and "-R" in open(f"/proc/{x}/cmdline").read().split("\0") and "gen-2" in open(f"/proc/{x}/cmdline").read().split("\0")); os.kill(int(victim), signal.SIGKILL); died = loop.time()
            o, e = p.communicate(timeout=120); s = read(out); print("   обрыв: тишина через", round(max(h[0] for h in hits) - died, 1), "с, код", p.returncode, "| потеряны", [x["name"] for x in s["parts"] if "lost_at_s" in x])
            same("обрыв", (max(h[0] for h in hits) - died <= 20, p.returncode != 0, [x["name"] for x in s["parts"] if "lost_at_s" in x]), (True, True, ["gen-2"])); same("после обрыва", n.leftovers(3), [([], engine)] * 3)
            # Отказы: все негодные сразу и без единого запроса.
            hits.clear(); open(f"{n.dir}/known", "w").write("".join(x + "\n" for x in n.known.split("\n") if x and not x.startswith("gen-1 ")))
            p = n.run(d, "--rps", "40", "--duration", "5s", "--hosts", n.hosts("gen-0", "gen-1", "dead")); o, e = p.communicate(); print("  ", e.strip().split("\n")[-3:])
            same("отказ", (p.returncode != 0, "gen-1: Host key verification failed" in e, "dead: " in e and "refused" in e, "gen-0: " in e, len(hits)), (True, True, True, False, 0))
            p = n.run(d, "--rps", "40", "--duration", "5s", "--hosts", n.hosts("gen-0")); o, e = p.communicate(); same("нет секретов", (p.returncode != 0, "gen-0" in e, "secrets_missing" in e, len(hits)), (True, True, True, 0)); same("после отказа", n.leftovers(3), [([], engine)] * 3)
            p = n.run(d, "--rps", "40", "--duration", "5s", "--hosts", n.hosts("-oProxyCommand=touch${IFS}/tmp/x")); o, e = p.communicate(); same("имя-флаг", (p.returncode, "is not a machine for ssh" in e), (2, True))

@check
def lost_coordinator():
    """kill -9 координатора: части встают сами и пишут файлы, merge их собирает. -STOP на 8 с прогон не губит."""
    with Fleet(fleet_plan(seconds=60), 2) as f:
        f.join_all(2)
        f.until("start in"); time.sleep(3 + 4); f.main.kill(); died = loop.time(); hits.clear()
        for p, _, _ in f.parts: same("код части", p.wait(timeout=60), 1)
        if hits and max(h[0] for h in hits) - died > 20: raise AssertionError("нагрузка идёт без координатора")
        code, o, e = sh("merge", "--out", f"{f.dir}/m.json", *(p[2] for p in f.parts)); same("merge", code, 0)
        if "collect the files of all parts" not in f.said(0): raise AssertionError(f.said(0))
    hits.clear()
    with Fleet(fleet_plan(seconds=15), 2) as f:
        f.join_all(2)
        f.until("start in"); time.sleep(3 + 2); f.main.send_signal(signal.SIGSTOP); time.sleep(8); f.main.send_signal(signal.SIGCONT)
        same("после паузы", (f.wait(), read(f.summary)["requests"], len(hits)), ((0, [0, 0]), 4500, 4500))

@check
def stopped_by_hand():
    """Ctrl-C на координаторе — общая осадка и сводка, код 130; на части — part_stopped у всех."""
    with Fleet(fleet_plan(seconds=60), 2) as f:
        f.join_all(2)
        f.until("start in"); time.sleep(3 + 2); f.main.send_signal(signal.SIGINT); at = time.time(); codes = f.wait()
        same("координатор", (codes, time.time() - at < 9, read(f.summary)["requests"] > 300), ((130, [0, 0]), True, True))
    with Fleet(fleet_plan(seconds=60), 2) as f:
        f.join_all(2)
        f.until("start in"); time.sleep(3 + 2); f.parts[0][0].send_signal(signal.SIGTERM); codes = f.wait()
        same("часть", (codes, json.loads(f.out.strip().split("\n")[-1])["reason"]), ((1, [1, 0]), "part_stopped"))

@check
def stopped_with_grace():
    """`--stop-grace` на двух машинах: начатые доработали и за прежними 25 с, с `0s` оборваны все; оборванные — не ошибки цели."""
    for threads, wait, ms in ((1, 15, 10000), (4, 15, 10000), (4, 60, 35000), (4, 0, 10000)):
        hits.clear(); p = fleet_plan(rate=10, seconds=90); p["workflows"][0]["program"]["steps"][0]["parameters"] = q(ms=str(ms)); p["workflows"][0]["drainSeconds"] = 60
        with Fleet(p, 2, stop_grace=f"{wait}s") as f:
            f.join_all(2, threads=threads); f.until("start in")
            while not hits: time.sleep(0.01)
            time.sleep(4); f.main.send_signal(signal.SIGINT); at = time.time(); codes = f.wait(120); took = time.time() - at; s = read(f.summary); x = s["stop"]; print("  ", threads, "пот.,", wait, "с:", x, f"ответ через {took:.1f} с")
            same("коды и ошибки", (codes, s["failed_rate"], x["grace_ms"]), ((130, [0, 0]), 0, wait * 1000)); same("все старты на счету", x["finished"] + x["cut"], len(hits))
            if wait: same("оборвано", x["cut"], 0)
            else: same("доработали", x["finished"], 0)
            # Сверх доработки — три обмена раз в секунду (осадка, teardown, сводка): те же 5 с, что у остановки без срока.
            if not (ms / 1000 - 1 if wait else 0) < took < (ms / 1000 if wait else 0) + 5: raise AssertionError(f"ответ через {took:.1f} с")

def post(f, path, body, token=None, method="POST"):
    ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
    c = http.client.HTTPSConnection(*f.at.split(":"), context=ctx, timeout=5)
    c.request(method, path, json.dumps(body) if body is not None else None, {"content-type": "application/json", **({"authorization": f"Bearer {token}"} if token else {})})
    r = c.getresponse(); text = r.read(); return r.status, json.loads(text) if text[:1] in (b"{", b"[") else {}

@check
def strangers():
    """Неверный код, чужая версия, лишняя машина и толпа пустых соединений не мешают прогону; клиент TLS — чужой."""
    hits.clear()
    with Fleet(fleet_plan(), 2) as f:
        ask = {"secret": open(f.code).read().strip().split(".")[2], "nonce": "n" * 16, "name": "x", "engine": "blood 0", "capabilities": []}
        status, r = post(f, "/join", {**ask, "secret": "nope"}); same("bad_code", (status, r["error"]["code"], "2" in r["error"]["message"]), (401, "bad_code", False))
        status, r = post(f, "/join", ask); same("engine_mismatch", (status, r["error"]["code"]), (409, "engine_mismatch"))
        same("чужой токен", post(f, "/part/0/job", None, "nope", "GET")[0], 401); same("нет пути", post(f, "/", None, None, "GET")[0], 404)
        f.join("gen-a"); f.until("joined as part 1"); wrong = f"{f.dir}/wrong"; pin = open(f.code).read().strip().split(".")
        open(wrong, "w").write(f"clj1.{pin[1]}.{'A' * 22}"); i = f.join("bad", code=wrong); f.parts[i][0].wait(10); same("join с чужим секретом", (f.parts[i][0].returncode, "bad_code" in f.said(i)), (2, True))
        socks = []
        for _ in range(200):
            s = socket.create_connection(f.at.split(":")); socks.append(s)
        f.join("gen-b"); f.until("start in", limit=40); i = f.join("late"); f.parts[i][0].wait(20); same("лишняя машина", (f.parts[i][0].returncode, "already_started" in f.said(i) or "full" in f.said(i)), (2, True))
        codes = f.wait(); same("прогон", (codes[0], codes[1][0], codes[1][2], len(hits)), (0, 0, 0, 1500))
        for s in socks: s.close()

@check
def wrong_certificate():
    """Сертификат не тот, что в коде: ни одного байта запроса."""
    key, cert = f"{tmp}/k.pem", f"{tmp}/c.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", key, "-out", cert, "-days", "2", "-subj", "/CN=x"], check=True, capture_output=True)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(cert, key); s = socket.create_server(("127.0.0.1", 0)); got = []
    def one():
        c, _ = s.accept()
        try: t = ctx.wrap_socket(c, server_side=True); got.append(t.recv(4096))
        except OSError: got.append(b"")
    threading.Thread(target=one, daemon=True).start()
    der = ssl.PEM_cert_to_DER_cert(open(cert).read()); pin = lambda b: base64.urlsafe_b64encode(hashlib.sha256(b).digest()).decode().rstrip("=")
    code, o, e = sh("join", f"127.0.0.1:{s.getsockname()[1]}", "--code-file", write("bad-code", f"clj1.{pin(b'x')}.secretsecret")); time.sleep(0.3)
    same("подмена", (code, "coordinator_key_mismatch" in e, "secretsecret" in e, got), (2, True, False, [b""]))
    # Верный отпечаток чужого сервера: запрос входа доходит целиком.
    got.clear(); threading.Thread(target=one, daemon=True).start()
    p = subprocess.Popen([B, "join", f"127.0.0.1:{s.getsockname()[1]}", "--code-file", write("good-code", f"clj1.{pin(der)}.secretsecret")], stderr=-1); time.sleep(1); p.kill()
    same("верный отпечаток", got[0].startswith(b"POST /join HTTP/1.1") and b"secretsecret" in got[0], True)

@check
def allowed_targets():
    """--allow-target на машине: чужая цель плана не получает ни одного соединения."""
    hits.clear()
    with Fleet(fleet_plan(rate=20, seconds=2), 1) as f:
        f.join(allow_target="10.0.0.0/8"); same("цель закрыта", (f.wait(), len(hits), "target_not_allowed" in f.said()), ((2, [2]), 0, True))
    with Fleet(fleet_plan(rate=20, seconds=2), 1) as f:
        f.join(allow_target=f"127.0.0.1:{port}"); f.wait(); same("цель открыта", len(hits), 40)

def owner_file(name="targets.json", mode=0o644, **x): path = write(name, x); os.chmod(path, mode); return path
def once(p, *args, **env):
    """run этого плана: код, stderr, сводка."""
    out = f"{tmp}/one.json"
    if os.path.exists(out): os.remove(out)
    code, o, e = sh("run", "--plan", write("one-plan.json", p), "--summary", out, *args, **env); return code, e, read(out) if os.path.exists(out) else None

@check
def owner_targets():
    """Файл владельца: отказ до первого запроса, частота и соединения, права, флаг только сужает, метаданные закрыты."""
    p = fleet_plan(rate=200, seconds=2)
    for name, x, args, text in (("чужая сеть", dict(allow=["10.20.0.0/16"]), (), "target_not_allowed"), ("пустой список", dict(allow=[]), (), "target_not_allowed"), ("частота", dict(allow=["127.0.0.1"], maxRps=199), (), "target_limit"),
                                ("флаг не расширит", dict(allow=["127.0.0.2"]), ("--allow-target", "127.0.0.1"), "target_not_allowed"), ("опечатка", dict(allow=["127.0.0.1"], maxRPS=1), (), "unknown key"), ("не адрес", dict(allow=["a b"]), (), "is not a host")):
        hits.clear(); code, e, s = once(p, "--targets", owner_file(**x), *args)
        if code != 2 or text not in e or hits or s: raise AssertionError((name, code, e, len(hits)))
    same("чужие права", (once(p, "--targets", owner_file(mode=0o666, allow=["127.0.0.1"]))[0]), 2); same("файла нет", once(p, "--targets", f"{tmp}/no.json")[0], 2)
    same("метаданные", once({**p, "targets": {"target": "http://169.254.169.254"}}, "--allow-target", "0.0.0.0/0")[0], 2)
    for threads in ("1", "4"):
        hits.clear(); code, e, s = once(p, "--targets", owner_file(allow=["127.0.0.0/8"], maxRps=200, maxConnections=8), LOADGEN_THREADS=threads); same("ровно предел", (code, len(hits), s["requests"], "generator_errors" in s), (0, 400, 400, False))
        slow = fleet_plan(rate=200, seconds=2); slow["workflows"][0]["program"]["steps"][0]["parameters"] += q(ms="500")
        hits.clear(); code, e, s = once(slow, "--targets", owner_file(allow=["127.0.0.0/8"], maxConnections=8), LOADGEN_THREADS=threads); g = {x["code"]: x["count"] for x in s["generator_errors"]}
        same("сверх предела", (code, len(hits) + g.get("target_limit", 0), s["requests"]), (0, 400, len(hits)));
        if not 24 <= len(hits) <= 48: raise AssertionError(f"соединений больше предела: ответов {len(hits)}")

@check
def moved_name():
    """Имя сменило адрес на запрещённый посреди прогона: дальше ни одного соединения с ним. Ответ DNS живёт 30 с, поэтому долго."""
    # Свой /etc/hosts — в отдельном пространстве файлов: чужие процессы его не видят.
    hosts = write("hosts", None); open(hosts, "w").write("127.0.0.1 shop.test\n"); p = fleet_plan(rate=10, seconds=40); p["targets"] = {"target": f"http://shop.test:{port}"}; p["workflows"][0]["connections"] = "per-iteration"
    hits.clear(); out = f"{tmp}/moved.json"; trace = f"{tmp}/moved.trace"
    r = subprocess.Popen(["unshare", "-m", "sh", "-c", f"mount --bind {hosts} /etc/hosts && exec strace -f -qq -e trace=connect -o {trace} {B} run --plan {write('moved-plan.json', p)} --summary {out} --allow-target 127.0.0.1"], stdout=-3, stderr=-1, text=True)
    time.sleep(5); open(hosts, "w").write("127.0.0.2 shop.test\n"); e = r.communicate(timeout=90)[1]; s = read(out); g = {x["code"]: x["count"] for x in s.get("generator_errors", [])}
    if "127.0.0.2" in open(trace).read(): raise AssertionError("соединение с запрещённым адресом")
    if not g.get("target_not_allowed"): raise AssertionError(("отказов нет", g, len(hits), e))
    same("все на счету", len(hits) + g["target_not_allowed"], 400)

@check
def part_refuses():
    """Машина, чей владелец не пускает план, останавливает прогон до старта: код 2 у обеих сторон, причина у координатора."""
    hits.clear()
    with Fleet(fleet_plan(rate=300, seconds=2), 2) as f:
        f.join(allow_target="127.0.0.1"); f.until("joined as part 1"); f.join(targets=owner_file(allow=["127.0.0.1"], maxRps=149)); codes = f.wait()
        same("коды", (codes[0], codes[1][1], len(hits)), (2, 2, 0))
        if "gen-1: target_limit" not in f.said(): raise AssertionError(f.said())

@check
def part_secrets():
    """Секреты у машин свои: нет — отказ до старта с именем машины; значений нет ни в выводе, ни в файлах, ни в канале."""
    mark = "s3cr3t-Mark-91"; p = fleet_plan(rate=20, seconds=2, requiredSecretEnv=["API_TOKEN"], secrets=[{"operationId": "ok", "name": "token", "env": "API_TOKEN", "placement": {"kind": "header", "name": "X-Key"}}]); mine = write("own.json", {"API_TOKEN": mark, "EXTRA": "x"}); os.chmod(mine, 0o600); folder = tempfile.mkdtemp(dir=tmp); open(f"{folder}/API_TOKEN", "w").write(mark + "\n")
    hits.clear()
    with Fleet(p, 3, join_timeout="3s") as f:
        f.join(secrets=mine, allow_target="127.0.0.1"); f.join(env={"API_TOKEN": mark}, allow_target="127.0.0.1"); f.join(allow_target="127.0.0.1"); codes = f.wait()
        same("нет секрета", (codes[0], codes[1][2], len(hits), "no secrets on gen-2: API_TOKEN" in f.said(), "secrets_missing" in f.said(2)), (2, 2, 0, True, True))
    heads.clear()
    with Fleet(p, 3, plaintext=True) as f:
        tap = subprocess.Popen(["tcpdump", "-i", "lo", "-U", "-w", f"{f.dir}/tap", "port", f.at.split(":")[1]], stderr=-2) if shutil.which("tcpdump") else None; time.sleep(1 if tap else 0)
        f.join(secrets=mine, allow_target="127.0.0.1", plaintext=True); f.join(env={"API_TOKEN": mark}, allow_target="127.0.0.1", plaintext=True); f.join(secrets_dir=folder, allow_target="127.0.0.1", plaintext=True)
        f.until("start in"); lines = [open(f"/proc/{x.pid}/cmdline").read() for x in [f.main, *(y[0] for y in f.parts)]]; codes = f.wait(); same("прогон", codes, (0, [0, 0, 0]))
        if tap: tap.terminate(); tap.wait()
        else: print("   tcpdump нет: канал не записан")
        same("секрет у цели", (len(heads), all(mark in h for h in heads)), (40, True))
        for root, _, names in os.walk(f.dir):
            for n in names:
                if mark.encode() in open(f"{root}/{n}", "rb").read(): raise AssertionError(f"секрет в {n}")
        if any(mark in x for x in [*lines, f.out]): raise AssertionError("секрет в командной строке или stdout")
        if "no use for the secret EXTRA" not in f.said(0): raise AssertionError(f.said(0))
    with Fleet(p, 1) as f:
        f.join(secrets=mine); f.parts[0][0].wait(10); same("без списка целей", (f.parts[0][0].returncode, "targets_required" in f.said(0)), (2, True))
        f.join(env={"API_TOKEN": mark}); f.parts[1][0].wait(10); same("окружение без списка", (f.parts[1][0].returncode, "targets_required" in f.said(1)), (2, True))
    heads.clear()
    with Fleet(p, 1, send_secrets=mine) as f: f.join(allow_target="127.0.0.1"); same("раздал координатор", (f.wait()[0], len(heads), mark in heads[0], "entrusts" in f.said()), (0, 40, True, True))
    with Fleet(p, 1, send_secrets=mine) as f: f.join(); same("раздал, а целей нет", (f.wait(), "targets_required" in f.said()), ((2, [2]), True))
    code, o, e = sh("coordinate", "--plan", write("sp.json", p), "--summary", f"{tmp}/x.json", "--parts", "1", "--listen", "127.0.0.1:0", "--code-file", f"{tmp}/x.code", "--send-secrets", mine, "--plaintext"); same("открытый канал", (code, "does not go with --plaintext" in e), (2, True))

LOCKED = {"LOADGEN_LOCK": ""}
def own_tmp(*args): return ["unshare", "-m", "sh", "-c", EMPTY_TMP + ' && exec "$@"', "sh", *args]

@check
def plan_check():
    """check --plan: годные планы сквозной сверки — 0, негодные — 2, как у run; ни одного соединения."""
    folder = f"{tmp}/plans"; subprocess.run([sys.executable, f"{HERE}/../e2e/plans.py", folder, str(port), "c"], check=True); names = sorted(os.listdir(folder)); trace = f"{tmp}/check.trace"
    for n in names:
        r = subprocess.run(["strace", "-f", "-qq", "-e", "trace=connect,sendto", "-o", trace, B, "check", "--plan", f"{folder}/{n}"], capture_output=True, text=True)
        if r.returncode or open(trace).read().strip(): raise AssertionError((n, r.returncode, r.stderr, open(trace).read()[:300]))
        if set(json.loads(r.stdout)) != {"machine", "plan", "warnings"}: raise AssertionError(r.stdout)
    print("   планов", len(names)); good = fleet_plan(rate=100, seconds=1); w = good["workflows"][0]
    bad = {"ключ": {**good, "workflows": [{**w, "speed": 1}]}, "операция": {**good, "workflows": [{**w, "program": {**w["program"], "steps": [step(operation="none")]}}]}, "выражение": {**good, "workflows": [{**w, "program": {**w["program"], "steps": [step(parameters=q(a="$inputs.none"))]}}]},
           "доля": {**good, "executionSegment": "0:2", "executionSegmentSequence": "0,1"}, "возможность": {**good, "requires": ["no.such"]}, "цель": {**good, "targets": {"target": "ftp://x"}}, "пусто": {}}
    for name, p in bad.items():
        path = write("bad.json", p); c, r = sh("check", "--plan", path), sh("run", "--plan", path, "--summary", f"{tmp}/bad-out.json"); print("  ", name, "—", c[2].strip()[:110])
        same(name, (c[0], r[0], c[2].split(": ", 1)[1]), (2, 2, r[2].split(": ", 1)[1]))
    code, o, e = sh("check", "--plan", write("needs.json", {**good, "requiredSecretEnv": ["K9"], "workflows": [{**w, "maxInFlight": 90000}]})); r = json.loads(o)
    same("секреты и соединения", (code, r["plan"]["secrets"], r["plan"]["connections"], r["plan"]["peakRps"], [x["id"] for x in r["plan"]["phases"]]), (0, ["K9"], 90000, 100, ["s1"]))
    r = subprocess.run(["sh", "-c", f"ulimit -n 1024; exec {B} check --plan {tmp}/needs.json"], capture_output=True, text=True); same("предупреждение о файлах", (r.returncode, any("files_limit" in x and "1024" in x for x in json.loads(r.stdout)["warnings"])), (0, True))

@check
def one_run():
    """Второй прогон на машине — код 2 с номером первого; убитый замка не держит; с --allow-parallel помечены оба; чужой и подменённый файл не мешают."""
    script = f"""
import json, os, signal, subprocess, sys, time
B, plan, long, out = {B!r}, {write('lock-short.json', fleet_plan(rate=20, seconds=2))!r}, {write('lock-long.json', fleet_plan(rate=20, seconds=6))!r}, {tmp!r}
def go(name, p, *a, **k): return subprocess.Popen([B, "run", "--plan", p, "--summary", f"{{out}}/lock-{{name}}.json", *a], stdout=-3, stderr=-1, text=True, **k)
def mark(name): return json.load(open(f"{{out}}/lock-{{name}}.json")).get("parallel_run")
def want(name, got, expected):
    if got != expected: sys.exit(f"{{name}}: {{got}} вместо {{expected}}")
os.chmod("/tmp", 0o1777)
a = go("a", long); time.sleep(1); b = go("b", plan); e = b.communicate()[1]; want("второй", (b.returncode, f"process {{a.pid}})" in e), (2, True))
c = subprocess.run([B, "check", "--plan", plan], capture_output=True); want("check без замка", c.returncode, 0)
j = subprocess.run([B, "join", "127.0.0.1:1", "--code-file", "/dev/null"], capture_output=True, text=True); want("join занят", (j.returncode, f"process {{a.pid}})" in j.stderr), (2, True))
a.kill(); a.wait(); b = go("b", plan); want("после kill -9", (b.wait(), mark("b")), (0, None))
a = go("a", long); time.sleep(1); b = go("b", plan, "--allow-parallel"); want("рядом", (b.wait(), a.wait(), mark("a"), mark("b")), (0, 0, True, True))
a = go("a", plan); time.sleep(.5); b = go("b", long, "--allow-parallel"); a.wait(); time.sleep(.3); d = go("d", plan); e = d.communicate()[1]; want("первый ушёл, второй работает", (d.returncode, f"process {{b.pid}})" in e), (2, True)); b.wait()
drop = lambda: os.setuid(65534)
os.chmod(out, 0o777); os.chmod(os.path.dirname(plan), 0o755); a = go("a", long); time.sleep(1); b = subprocess.Popen([B, "run", "--plan", plan, "--summary", "/tmp/x.json"], stdout=-3, stderr=-1, text=True, preexec_fn=drop); e = b.communicate()[1]; want("другой пользователь", (b.returncode, f"process {{a.pid}})" in e), (2, True)); a.kill(); a.wait()
os.remove("/tmp/capacitylab-engine.lock"); open("/tmp/bait", "w").close(); os.symlink("/tmp/bait", "/tmp/capacitylab-engine.lock"); a = go("a", plan); e = a.communicate()[1]; want("ссылка", (a.returncode, "warning: cannot tell" in e), (0, True))
"""
    r = subprocess.run(own_tmp(sys.executable, write_text("lock.py", script)), capture_output=True, text=True, env={**os.environ, **LOCKED})
    if r.returncode: raise AssertionError(r.stdout + r.stderr)

@check
def coordinate_refuses():
    """Негодный ввод — код 2 и причина до порта и кода."""
    good = write("fleet.json", fleet_plan()); base = lambda **x: [v for k, a in {"plan": good, "summary": f"{tmp}/x.json", "parts": "2", "listen": "127.0.0.1:0", "code-file": f"{tmp}/x.code", **{k.replace("_", "-"): a for k, a in x.items()}}.items() if a is not None for v in ([f"--{k}={a}"] if a is not True else [f"--{k}"])]
    play = step("play", "ws", websocket={"messages": [{"barrier": "seated", "timeoutMs": 10000}, {"holdMs": 500}]})
    rooms = {**plan([flow([ph("h", 0, 180, 1)], [step("seat"), play], id="game", room={"size": 2}, maxInFlight=32)]), "adaptiveHold": {"minSeconds": 60}, "search": {"fromMilli": 2000, "toMilli": 16000, "precision": 0.1, "unit": "rooms", "units": {"one": "game", "many": "games"}}, "stopConditions": {"windowSeconds": 10, "conditions": [{"label": "errors<5%", "bounds": [], "errorRatio": .05}]}}
    rooms["operations"].append({**rooms["operations"][0], "id": "ws", "path": "/ws", "expectedStatuses": [101]})
    chain = fleet_plan(); chain["workflows"].append({**chain["workflows"][0], "id": "next", "after": {"workflow": chain["workflows"][0]["id"], "maxWaitSeconds": 5}})
    for name, args, text in (("без адреса", base(listen=None), "--listen is required"), ("все адреса молча", base(listen=":7443"), "address and a port"), ("машин слишком много", base(parts="51"), "--parts must be"), ("веса", base(weights="1"), "--weights names 1"),
                             ("открытый канал", base(listen="0.0.0.0:0", plaintext=True), "trusted-network"), ("поиск комнат", base(plan=write("rooms.json", rooms)), "one machine only"), ("друг за другом", base(plan=write("chain.json", chain)), "one machine only"), ("код некуда", base(code_file=None), "--code-file is required")):
        code, o, e = sh("coordinate", *args)
        if code != 2 or text not in e or "listening" in e: raise AssertionError(f"{name}: {code} {e}")
    # Закрытую модель делит 5.8. Пауза длиннее прогона: каждый пользователь делает ровно один запрос, запросы части — её пользователи.
    hits.clear()
    with Fleet(crowd(9, 3, think=60_000), 2) as f:
        f.join_all(2); same("закрытая модель", f.wait(), (0, [0, 0])); same("пользователи частей", sorted(read(x[2])["requests"] for x in f.parts), [4, 5])
        same("пользователи вместе", (read(f.summary)["requests"], sorted(int(q["u"]) for _, _, q in hits)), (9, list(range(9))))
    hits.clear()
    with Fleet(fleet_plan(rate=20, seconds=2), 1, plaintext=True) as f:
        i = f.join(); f.parts[i][0].wait(10); same("части нужен тот же флаг", f.parts[i][0].returncode, 2)
        f.join(plaintext=True); same("открытый канал", (f.wait()[0], read(f.summary)["channel"], open(f.code).read()[:5], len(hits)), (0, "plaintext", "clp1.", 40))
    key, code = f"{tmp}/id.json", f"{tmp}/id.code"; same("coordinate-key", (sh("coordinate-key", "--identity", key, "--code-file", code)[0], oct(os.stat(key).st_mode & 0o777)), (0, "0o600"))
    with Fleet(fleet_plan(rate=20, seconds=2), 1, identity=key) as f: f.join(code=code); same("готовый ключ", f.wait(), (0, [0]))


@check
def many_machines_small():
    """Замер 3.51 на малой нагрузке: 1, 2 и 4 машины дают одни счётчики, цель считает то же; остановка, потеря и нехватка процессора названы."""
    if not shutil.which("go"): print("   пропуск: цель на Go, а go нет"); return
    target, out = f"{tmp}/target", f"{tmp}/many.json"; subprocess.run(["go", "build", "-o", target, "."], cwd=f"{HERE}/counter", check=True, env={**os.environ, "HOME": tmp, "GOFLAGS": ""})
    r = subprocess.run([sys.executable, f"{HERE}/many.py", "--bin", B, "--target-bin", target, "--levels", "300:1,300:2,300:4", "--hold", "5", "--repeat", "1", "--cores", "2", "--squeeze", ".01", "--only", "level,stop,lost,overload", "--counts-only", "--out", out], capture_output=True, text=True)
    print("   " + r.stdout.strip().replace("\n", "\n   ")); same("код", (r.returncode, r.stderr[-500:]), (0, "")); same("счётчики", {(x["facts"]["requests"], x["facts"]["target"], x["facts"]["unsent"]) for x in read(out)["rows"][:3]}, {(1500, 1500, 0)})


bad = 0
for name, f in checks.items():
    if only and name not in only: continue
    try: f(); print("прошла", name, flush=True)
    except Exception as e: bad += 1; print("УПАЛА ", name, type(e).__name__ if not isinstance(e, AssertionError) else "", e, flush=True)
shutil.rmtree(tmp, ignore_errors=True); print(f"проверок {len(only) or len(checks)}, упало {bad}")
sys.exit(bad > 0)

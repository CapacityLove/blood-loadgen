"""Путь LOAD/ → requires → движок → сводка для этапа 3: EDGE=/w/<edge> python3 oracle/metrics/load.py ./loadgen [имя…]"""
import json, os, subprocess, sys, tempfile
from stand import B, attrs, check, heads, hits, main, near, moments, otlp, points, port, same
EDGE = os.environ["EDGE"]

def request(id, query="", **load):
    return {"stepId": id, "operationPath": f"{{$sourceDescriptions.shop.url}}#/paths/~1{id}/get", "successCriteria": [{"condition": "$statusCode == 200"}],
        "parameters": [{"name": k, "in": "query", "value": v} for k, v in dict(x.split("=", 1) for x in query.split("&") if x).items()], **({"x-capacitylab-load": load} if load else {})}
def folder(steps, workflow={}, load={}, secrets=[], flow={}):
    d = tempfile.mkdtemp()
    open(d + "/README.md", "w").write(f'---\ncapacitylab: "load-folder/1"\napplication: "shop.example.com"\narazzo: "shop.arazzo.yaml"\nopenapi: {{kind: "none"}}\ndata: {{}}\nsecrets: {json.dumps(secrets)}\n---\nx\n')
    json.dump({"arazzo": "1.1.0", "info": {"title": "t", "version": "1"}, "sourceDescriptions": [{"name": "shop", "url": "./a.yaml", "type": "openapi"}],
        "workflows": [{"workflowId": "buy", "steps": steps, **({"x-capacitylab-load": workflow} if workflow else {}), **flow}], "x-capacitylab-load": {"schema": "capacitylab.workload-arazzo/1", "model": {"kind": "open", "nominalRate": 2}, "mix": {"buy": 1}, "objective": {"kind": "none"}, "units": {"buy": {"one": "order", "many": "orders"}},
        "correlation": {"loadRunIdHeader": "x-capacitylab-load-run-id", "profile": "capacitylab_target_telemetry", "traceContext": "w3c"}, **load}}, open(d + "/shop.arazzo.yaml", "w"))
    return d
def go(d, *flags, env={}):
    """Сводка, код возврата и весь вывод CLI."""
    out = tempfile.mkdtemp(); hits.clear()
    p = subprocess.run(["bun", EDGE + "/cli/enterprise-cli.ts", "run", d, "--target", f"http://127.0.0.1:{port}", *flags, *([] if "--summary" in flags else ["--summary", out + "/summary.json"])], env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, **env}, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=60)
    file = flags[flags.index("--summary") + 1] if "--summary" in flags else out + "/summary.json"
    if not os.path.exists(file): raise AssertionError(p.stdout[-1500:] + p.stderr[-1500:])
    return json.load(open(file)), p.returncode, p.stdout + p.stderr

@check
def levels():
    """3.3, 3.14, 3.15: `measure`, `serverTiming` и переходы, написанные в LOAD/."""
    s, _, _ = go(folder([request("home", "h.Server-Timing=db;dur=5"), request("poll", measure="off"), request("jump", "codes=302&to=/b", redirects={"max": 3})], load={"serverTiming": True}), "--rps", "20", "--duration", "2s")
    same("шаги в итогах", sorted(r["operation"] for r in s["operations"]), ["home", "jump"]); same("вне итогов", [r["step"] for r in s["unmeasured_steps"]], ["poll"])
    same("Server-Timing", [(r["step"], r["name"]) for r in s["server_timing"]], [("home", "db")]); same("переходы", [r["hop"] for r in s["hops"]], [1, 2])

@check
def spoken():
    """3.6–3.8: метки, свои метрики и метаданные, написанные в LOAD/, вместе с отчётом CLI."""
    d = folder([request("home", "echo=5", labels={"tier": "gold"}, record=[{"metric": "ok", "value": "$response.body#/ok == true"}, {"metric": "sum", "value": "$response.body#/id", "labels": {"code": "$statusCode"}}], metadata={"order": "$response.body#/echo"})],
        load={"labelValues": {"tier": ["gold", "free"]}, "metrics": {"ok": {"kind": "rate"}, "sum": {"kind": "counter", "unit": "By"}}})
    s, _, text = go(d, "--rps", "20", "--duration", "2s"); n = s["requests"]
    same("метка", [(r["v"], r["pinned"], r["requests"]) for l in s["labels"] if l["kind"] == "step" for r in l["rows"]], [(["gold"], True, n)])
    same("метрики", {r["name"]: (r["value"].get("true"), r["value"].get("sum")) for r in s["custom"]}, {"ok": (n, None), "sum": (None, 7 * n)})
    same("пример", s["exemplars"][0]["metadata"], {"order": "5"}); same("печать", ("ok: 100.0% true" in text, f"sum: sum {7 * n} By" in text), (True, True))

@check
def limits():
    """3.17–3.20: условия, написанные в LOAD/: штуки, своя метрика, итерация, группа и метка; вердикт печатает CLI."""
    steps = [request("home", "ms=5", record=[{"metric": "ok", "value": "$statusCode == 200"}]), {"stepId": "g", "x-capacitylab-load": {"group": "checkout", "steps": [request("pay", "ms=30", labels={"tier": "gold"})]}}]
    when = [{"name": "count", "errors_count": 0, "requests_rate": {"at_least": "10/s"}}, {"name": "own", "metric": "custom:ok", "stat": "share", "over": "50%"}, {"name": "order", "metric": "iteration", "time": "full", "stat": "avg", "at_most": "1s", "workflows": ["buy"]},
        {"name": "paying", "avg": "1s", "group": "checkout"}, {"name": "gold", "avg": "10ms", "labels": {"tier": "gold"}}]
    d = folder(steps, load={"metrics": {"ok": {"kind": "rate"}}, "stop": {"when": when}})
    out = tempfile.mkdtemp() + "/v.json"
    s, code, text = go(d, "--rps", "20", "--duration", "4s", "--verdict", out)
    rows = {r["condition"]: r for r in s["stages"][0]["scopes"]}; n = s["requests"]
    same("запросы строк", {k: rows[k]["requests"] for k in ("paying", "gold")}, {"paying": n // 2, "gold": n // 2})
    same("исходы", {c["name"]: c["outcome"] for c in json.load(open(out))["conditions"] if c["outcome"] != "pass"}, {"gold": "fail"})

@check
def steady():
    """3.22: `during` из LOAD/: отрезок выбран по частоте, вердикт и отказ `check` называют отрезок."""
    def d(**x): return folder([request("home", "ms=5")], load={"stop": {"when": [{"name": "steady", "p95": "800ms", "during": "90%", **x}]}})
    out = tempfile.mkdtemp() + "/v.json"
    s, _, _ = go(d(), "--rps", "20", "--duration", "10s", "--verdict", out)
    same("отрезок", [(r["slice_s"], r["slices"], r["good"]) for r in s["stages"][0]["time_share"]], [(5, 2, 2)])
    c = next(c for c in json.load(open(out))["conditions"] if c["name"] == "steady"); same("вердикт", (c["outcome"], c["reason"][:47]), ("pass", "2 of 2 slices of 5 s in target (100%, asked 90%"))
    p = subprocess.run(["bun", EDGE + "/cli/enterprise-cli.ts", "run", d(slice="1s"), "--target", f"http://127.0.0.1:{port}", "--rps", "2", "--duration", "1m"], env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B}, capture_output=True, text=True, stdin=subprocess.DEVNULL)
    same("отказ", (p.returncode != 0, "write slice: 37s or longer" in p.stdout + p.stderr), (True, True))

@check
def exported():
    """3.4, 3.25, 3.26: `telemetry`, написанная в LOAD/, и метка прогона `--tag` доходят до приёмника; CLI печатает итог."""
    tel, flags, got, _ = otlp()
    d = folder([request("home"), request("poll")], load={"telemetry": {"otlp": {"endpoint": tel["otlp"]["endpoint"], "temporality": "cumulative", "interval": "2s"}, "attributes": {"team": "checkout"}, "metrics": {"steps": {"exclude": ["poll"]}}, "traces": {"enabled": False}}})
    s, _, text = go(d, "--rps", "20", "--duration", "3s", "--tag", "branch=main", *flags)
    last = {a["capacitylab.step"]: x.count for _, _, a, x in points(got, "http.client.request.duration") if not x.flags}; same("запросы", last, {"home": s["requests"] // 2})
    r = attrs(got[0].resource_metrics[0].resource); same("ресурс", (r["team"], r["capacitylab.tag.branch"]), ("checkout", "main")); same("печать", "cumulative metrics every 2 s, no spans" in text, True)

@check
def must_export():
    """3.27: `required` и `maxLoss` из LOAD/: негодный приёмник — код 1 без запросов к цели, годный — проверка в сводке."""
    for code in (401, 200):
        tel, flags, _, _ = otlp(code=lambda _: code)
        d = folder([request("home")], load={"telemetry": {"required": True, "maxLoss": "30s", "otlp": {"endpoint": tel["otlp"]["endpoint"]}}})
        s, end, text = go(d, "--rps", "20", "--duration", "2s", *flags)
        want = "ok" if code == 200 else "refused (HTTP 401)"; same("проверка", s["otlp"]["check"], {"metrics": want, "traces": want, "logs": want})
        if code == 200: same("прогон", (s["requests"], end), (40, 0))
        else: same("отказ", (len(hits), end, "export_unavailable: OTLP receiver localhost" in text, "drop telemetry.required" in text), (0, 1, True, True))

@check
def own_receiver():
    """3.28: сертификаты приёмника из LOAD/ и из переменных OTEL_*: PEM едет секретами, итог один."""
    import ssl; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../export"); from center import Center
    c = Center(); parts = {"OTEL_CA": "ca.pem", "OTEL_CERT": "gen.pem", "OTEL_KEY": "gen.key"}
    for way in ("LOAD", "--otel"):
        tel, _, got, _ = otlp(ctx=c.context()); at = tel["otlp"]["endpoint"]
        if way == "LOAD":
            d = folder([request("home")], load={"telemetry": {"otlp": {"endpoint": at, "tls": {k[5:].lower(): {"secret": k} for k in parts}, "allowPrivateAddress": True}}}, secrets=list(parts)); env = {k: c.text(v) for k, v in parts.items()}; flags = ()
        else:
            d = folder([request("home")]); flags = ("--otel",); env = {"OTEL_EXPORTER_OTLP_ENDPOINT": at, "OTEL_SERVICE_NAME": "shop-load", **{f"OTEL_EXPORTER_OTLP_{n}": f"{c.dir}/{f}" for n, f in (("CERTIFICATE", "ca.pem"), ("CLIENT_CERTIFICATE", "gen.pem"), ("CLIENT_KEY", "gen.key"))}}
        s, end, text = go(d, "--rps", "20", "--duration", "2s", *flags, env=env); same(way, (end, s["otlp"]["check"]["metrics"], len(got) > 0, "PRIVATE KEY" in text), (0, "ok", True, False))
        if way == "--otel": same("имя", attrs(got[0].resource_metrics[0].resource)["service.name"], "shop-load")

@check
def list_of_two():
    """3.30: список приёмников из LOAD/: каждый получил своё, CLI печатает строку на каждый."""
    a, flags, got, _ = otlp(); b, more, alien, spans = otlp(); roots = tempfile.mkdtemp() + "/roots.pem"; open(roots, "w").write(open(flags[1]).read() + open(more[1]).read())
    d = folder([request("home")], load={"telemetry": [{"name": "prom", "otlp": {"endpoint": a["otlp"]["endpoint"], "temporality": "cumulative"}, "traces": {"enabled": False}}, {"name": "tempo", "otlp": {"endpoint": b["otlp"]["endpoint"]}, "metrics": {"enabled": False}, "traces": {"exportRatio": 1}}]})
    s, end, text = go(d, "--rps", "20", "--duration", "2s", "--ca-cert", roots); same("код", end, 0)
    same("поровну", (len(got) > 0, len(alien), sum(x.kind == 3 for x in spans), [r["name"] for r in s["otlp_by_receiver"]]), (True, 0, s["requests"], ["prom", "tempo"])); same("печать", ("OTLP export: prom: sent" in text, "OTLP export: tempo: sent" in text), (True, True))

@check
def events_off():
    """3.31: `events: false` и `events: off` в LOAD/ — одно; без поля события приходят, `maybe` — отказ."""
    for word, n in ((False, 0), ("off", 0), (None, 3)):
        tel, flags, _, _ = otlp(); d = folder([request("home")], load={"telemetry": {"otlp": {"endpoint": tel["otlp"]["endpoint"]}, **({} if word is None else {"events": word})}})
        s, end, _ = go(d, "--rps", "20", "--duration", "2s", *flags); same(f"{word}", (end, len(moments), "logs" in s["otlp"]["check"]), (0, n, n > 0))
    try: go(folder([request("home")], load={"telemetry": {"otlp": {"endpoint": tel["otlp"]["endpoint"]}, "events": "maybe"}}), "--rps", "2", "--duration", "1s")
    except AssertionError as e: same("maybe", "telemetry.events" in str(e), True)
    else: raise AssertionError("maybe принят")

@check
def slower_than():
    """3.32: `slowerThan` из LOAD/ доходит до движка: быстрые итерации не уходят, 0ms — отказ."""
    tel, flags, _, spans = otlp(); at = {"otlp": {"endpoint": tel["otlp"]["endpoint"]}}
    d = folder([request("home")], load={"telemetry": {**at, "traces": {"exportRatio": 0, "slowerThan": {"total": "5s"}}}}); s, end, _ = go(d, "--rps", "20", "--duration", "2s", *flags); same("быстрые", (end, s["otlp"]["kept_traces"]), (0, 0))
    try: go(folder([request("home")], load={"telemetry": {**at, "traces": {"slowerThan": {"total": "0ms"}}}}), "--rps", "2", "--duration", "1s")
    except AssertionError as e: same("0ms", "slowerThan.total" in str(e), True)
    else: raise AssertionError("0ms принят")

@check
def aws_receiver():
    """3.29: `otlp.auth` из LOAD/ доходит до движка: отправки подписаны; без ключа — отказ до нагрузки с именем секрета."""
    tel, flags, _, _ = otlp(); auth = {"type": "aws-sigv4", "region": "eu-central-1", "service": "xray", "accessKeyId": {"secret": "AWS_ID"}, "secretAccessKey": {"secret": "AWS_KEY"}}
    d = folder([request("home")], load={"telemetry": {"otlp": {"endpoint": tel["otlp"]["endpoint"], "auth": auth}}}); keys = {"AWS_ID": "AKIDEXAMPLE", "AWS_KEY": "not-shown-anywhere"}
    s, end, _ = go(d, "--rps", "20", "--duration", "2s", *flags, env=keys); same("подписаны", (end, len(heads) > 2, all("authorization: aws4-hmac-sha256 credential=akidexample/" in x for x in heads)), (0, True, True)); same("секрет", keys["AWS_KEY"] in json.dumps(s), False)
    n = len(heads)
    try: go(d, "--rps", "2", "--duration", "1s", *flags, env={"AWS_ID": "AKIDEXAMPLE"})
    except AssertionError as e: same("без ключа", ("AWS_KEY" in str(e), len(heads)), (True, n))
    else: raise AssertionError("прогон без ключа принят")

@check
def detail_file():
    """3.67: `detail: true` в LOAD/ и `--detail` доходят до движка; `report` читает файл и без сводки, неполный называет таким."""
    import gzip
    d = folder([request("home")], load={"detail": True}); s, end, _ = go(d, "--rps", "50", "--duration", "3s")
    path = s["detail"]["path"]; rows = [json.loads(x) for x in gzip.open(path, "rt")]; same("рядом со сводкой", (end, path.endswith("/summary.json.detail.jsonl.gz"), sum(r["n"] for r in rows[1:-1]), s["detail"]["complete"]), (0, True, s["requests"], True))
    where = tempfile.mkdtemp() + "/d.gz"; s, end, text = go(folder([request("home")]), "--rps", "50", "--duration", "16s", "--detail", where); same("флагом", (end, s["detail"]["path"], where in text), (0, where, True))
    def report(path): return subprocess.run(["bun", EDGE + "/cli/cli.ts", "report", path, "--html", path + ".html"], capture_output=True, text=True, timeout=60)
    whole = report(where); same("отчёт по файлу", (f"{s['requests']} reqs" in whole.stdout, "the summary has more" in whole.stderr), (True, True))
    # Первый блок — шапка и секунды до сброса: дальше обрыв.
    data = open(where, "rb").read(); import zlib; z = zlib.decompressobj(31); z.decompress(data); first = len(data) - len(z.unused_data); open(where, "wb").write(data[:first + 40])
    cut = report(where); same("неполный", ("incomplete and ends at second" in cut.stderr, "incomplete" in open(where + ".html").read()), (True, True))

@check
def raw_file():
    """3.34, 3.35: `samples` в LOAD/ и `--samples…` доходят до движка; оценка объёма — не больше чем вдвое мимо."""
    import re
    def body(path): return [json.loads(x) for x in subprocess.run(["zstd", "-dcq", path], capture_output=True, text=True).stdout.splitlines()]
    s, end, _ = go(folder([request("home")], load={"samples": {"share": 0.5}}), "--rps", "100", "--duration", "3s"); x = s["samples"]
    same("из папки", (end, x["share"], x["files"][0]["path"].endswith("/summary.json.samples.jsonl.zst")), (0, 0.5, True)); near("доля", x["written"], s["requests"] / 2, s["requests"] / 8)
    where = tempfile.mkdtemp() + "/out.jsonl.zst"; s, end, text = go(folder([request("home"), request("other")]), "--rps", "1500", "--duration", "10s", "--samples", where); rows = body(where)
    same("флагом", (end, len(rows) - 2, "Requests" in text and where in text), (0, s["requests"], True)); told = int(re.search(r"about (\d+) MiB|(under 1)", text)[1] or 1); real = os.path.getsize(where) / 2**20
    print("оценка", told, "МиБ, вышло", round(real, 2)); same("оценка", told / 2 <= max(real, .5) <= told * 2, True)
    where = tempfile.mkdtemp() + "/out.jsonl.zst"; s, end, _ = go(folder([request("home"), request("other")]), "--rps", "50", "--duration", "2s", "--samples", where, "--samples-steps", "home", "--samples-only", ">1ms"); rows = body(where)
    same("отбор", (rows[-1]["requests"], {r["step"] for r in rows[1:-1]} <= {"home"}, all(r["ms"] > 1 for r in rows[1:-1])), (s["requests"], True, True))
    try: go(folder([request("home")]), "--rps", "5", "--duration", "1s", "--samples", where); raise RuntimeError("файл затёрт")
    except AssertionError as e: same("файл есть", ("--overwrite" in str(e), len(hits)), (True, 0))

@check
def apdex_jtl():
    """8.19: доли и порог из LOAD/, другая граница в `report`, тела только по просьбе, JTL читает сам JMeter."""
    where = tempfile.mkdtemp(); raw = where + "/out.jsonl.zst"; summary = where + "/s.json"
    d = folder([request("home", "ms=20"), request("bad", "codes=500", capture={"on": "failure"})], load={"apdex": {"satisfied": "10ms", "tolerated": "1s", "at_least": 0.9}})
    s, end, text = go(d, "--rps", "50", "--duration", "4s", "--samples", raw, "--gate", "--gate-errors", "100%", "--summary", summary); print([l for l in text.splitlines() if "pdex" in l])
    same("доли", ("the run  0 % within 10 ms · 50 % within 1000 ms · 0 % slower · 50 % errors · Apdex 0.25" in text, "Apdex 0.25 against at least 0.9" in text, end != 0), (True, True, True))
    def cli(*a): p = subprocess.run(["bun", EDGE + "/cli/cli.ts", *a], capture_output=True, text=True, timeout=60); return p.returncode, p.stdout + p.stderr
    code, text = cli("report", summary, "--apdex", "1s", "--html", where + "/bare.html"); same("другая граница", (code, "50 % within 1000 ms · 0 % within 4000 ms" in text), (0, True))
    code, text = cli("report", summary, "--html", where + "/full.html", "--with-bodies"); same("тела", (code, ["with their bodies" in open(where + f).read() for f in ("/bare.html", "/full.html")]), (0, [False, True]))
    code, text = cli("samples", "convert", "--to", "jtl", raw, where + "/out.jtl"); print(text.strip()); same("JTL", (code, len(open(where + "/out.jtl").readlines()) - 1), (0, s["requests"]))
    j = os.environ.get("JMETER", "/w/import-tools/jmeter"); p = subprocess.run(["java", "-Xmx512m", "-jar", j + "/bin/ApacheJMeter.jar", "-g", where + "/out.jtl", "-o", where + "/report", "-j", where + "/j.log"], capture_output=True, text=True, timeout=120)
    if not os.path.exists(where + "/report/statistics.json"): raise AssertionError(p.stdout[-1500:] + p.stderr[-1500:])
    stat = json.load(open(where + "/report/statistics.json")); ops = {r["operation"]: r for r in s["operations"]}
    same("JMeter: строк", {k: v["sampleCount"] for k, v in stat.items()}, {"Total": s["requests"], **{k: r["requests"] for k, r in ops.items()}}); same("JMeter: ошибок", stat["Total"]["errorCount"], ops["bad"]["requests"])
    for k, r in ops.items(): near("JMeter: p95 " + k, stat[k]["pct2ResTime"], r["latency_ms"]["p95"], 1 + r["latency_ms"]["p95"] * .02)

main()

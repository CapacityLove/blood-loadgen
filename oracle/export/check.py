"""3.4, 3.25–3.28, 3.30…3.33: накопительные ряды, период и отбор экспорта OTLP. Настоящий Prometheus — PROMETHEUS=/путь/prometheus.

python3 oracle/export/check.py ./loadgen [имя…]"""
import collections, json, math, os, re, socket, ssl, subprocess, sys, tempfile, time, urllib.parse, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/../metrics")
from center import Center
from stand import asked, attrs, check, hits, flow, listen, main, moments, near, op, otlp, peers, ph, plan, points, port, q, run, same, step
DURATION = "http.client.request.duration"
PROMETHEUS = os.environ.get("PROMETHEUS", "/w/ext/prometheus/prometheus")

def telemetry(base, **x):
    """Блок `telemetry` стенда с полями сверх него: `otlp` дополняет, остальное заменяет."""
    return {**base, **x, "otlp": {**base["otlp"], **x.get("otlp", {})}}
def total(metrics, name=DURATION, last=False):
    """Счёт по рядам: у приращений — сумма точек, у накопительных — последняя точка со значением."""
    rows = {}
    for r in metrics:
        for a in r.resource_metrics:
            who = tuple(sorted(attrs(a.resource).items()))
            for x in points([r], name):
                if x[3].flags & 1: continue
                key = who, tuple(sorted(x[2].items())); n = x[3].count if x[0] == "exponential_histogram" else x[3].as_int
                rows[key] = n if last else rows.get(key, 0) + n
    return sum(rows.values()), len(rows)
def lost(s): return s["otlp"]["dropped"], s["otlp"].get("last_error")
NONE = ({"points": 0, "spans": 0, "seconds": 0}, None)

class Prometheus:
    """Сервер по TLS с приёмником OTLP: только ключ `--web.enable-otlp-receiver`."""
    def __enter__(p):
        p.dir = tempfile.mkdtemp()
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost", "-keyout", f"{p.dir}/key.pem", "-out", f"{p.dir}/cert.pem"], check=True, capture_output=True)
        open(f"{p.dir}/web.yml", "w").write("tls_server_config: {cert_file: cert.pem, key_file: key.pem}\n"); open(f"{p.dir}/prometheus.yml", "w").write("global: {}\n")
        import socket
        with socket.socket() as s: s.bind(("127.0.0.1", 0)); p.port = s.getsockname()[1]
        p.log = open(f"{p.dir}/log", "w")
        p.proc = subprocess.Popen([PROMETHEUS, f"--config.file={p.dir}/prometheus.yml", f"--storage.tsdb.path={p.dir}/data", f"--web.config.file={p.dir}/web.yml", f"--web.listen-address=127.0.0.1:{p.port}", "--web.enable-otlp-receiver"], stdout=p.log, stderr=p.log)
        p.ctx = ssl.create_default_context(cafile=f"{p.dir}/cert.pem")
        for _ in range(100):
            try: p.get("/-/ready"); return p
            except OSError: time.sleep(0.1)
        raise AssertionError("Prometheus не поднялся: " + open(f"{p.dir}/log").read()[-600:])
    def __exit__(p, *_): p.proc.terminate(); p.proc.wait()
    def get(p, path): return urllib.request.urlopen(f"https://localhost:{p.port}{path}", context=p.ctx, timeout=10).read()
    def ask(p, query, at=None):
        got = json.loads(p.get("/api/v1/query?" + urllib.parse.urlencode({"query": query, **({"time": at} if at else {})})))
        return [float(r["value"][1]) for r in got["data"]["result"]]
    def plan(p): return {"otlp": {"endpoint": f"https://localhost:{p.port}/api/v1/otlp", "headers": [], "temporality": "cumulative"}, "traces": {"exportRatio": 0, "propagateSampled": 1, "enabled": False}}
    @property
    def flags(p): return ("--ca-cert", f"{p.dir}/cert.pem")
NEED = ["output.otlp-cumulative", "output.otlp-filter"]

@check
def prometheus():
    """3.4: 10 000 ответов на 1 и 4 потоках: счёт и перцентиль Prometheus — как в сводке, сбросов нет, после прогона рядов нет."""
    for threads in (1, 4):
        with Prometheus() as prom:
            p = plan([flow([ph("s", 0, 10, 1000)], [step(parameters=q(ms="4"))])], telemetry=prom.plan(), requires=NEED)
            began = time.time(); s = run(p, threads=threads, args=prom.flags)[0][0]; ended = time.time()
            same(f"потоков {threads}: экспорт", lost(s), NONE); same("вид", s["otlp"]["temporality"], "cumulative")
            name = "http_client_request_duration_seconds"; window = math.ceil(ended - began) + 5
            # Последнее значение: `last_over_time` проходит мимо отметки о конце ряда.
            count = prom.ask(f"sum(histogram_count(last_over_time({name}[{window}s])))"); same(f"потоков {threads}: счёт", count, [s["requests"]])
            p90 = prom.ask(f"histogram_quantile(0.9, sum(last_over_time({name}[{window}s])))")[0] * 1000
            near(f"потоков {threads}: p90", p90, s["latency_ms"]["p90"], s["latency_ms"]["p90"] * 0.05)
            same(f"потоков {threads}: сбросы", set(prom.ask(f"resets({name}[{window}s])")), {0.0})
            same(f"потоков {threads}: рядов сейчас", prom.ask(f'count({{__name__=~"http_.*|capacitylab_.*"}})'), [])

@check
def machines():
    """3.4: две машины по четыре потока без FLY_MACHINE_ID: ряды различны, сумма равна сводкам."""
    with Prometheus() as prom:
        part = lambda at: plan([flow([ph("s", 0, 4, 400)], [step()])], telemetry=prom.plan(), requires=NEED, executionSegment=at, executionSegmentSequence="0,1/2,1")
        rows = run(part("0:1/2"), part("1/2:1"), threads=4, env={"FLY_MACHINE_ID": ""}, args=prom.flags); both = [r[0] for r in rows]
        if not all(both): raise AssertionError(rows[0][3][-500:] + rows[1][3][-500:])
        same("экспорт", [lost(s) for s in both], [NONE, NONE]); name = "http_client_request_duration_seconds"
        same("сумма", prom.ask(f"sum(histogram_count(last_over_time({name}[30s])))"), [sum(s["requests"] for s in both)]); same("сбросы", set(prom.ask(f"resets({name}[30s])")), {0.0})
        same("экземпляров", prom.ask(f"count(count by (instance) (last_over_time({name}[30s])))"), [8])

@check
def silence():
    """3.4: приёмник молчит с третьей секунды по пятую: приращения теряются, суммы — нет."""
    for kind in ("delta", "cumulative"):
        began = []
        tel, flags, got, _ = otlp(lambda: began and 3 <= time.monotonic() - began[0] < 5)
        p = plan([flow([ph("s", 0, 12, 200)], [step()])], telemetry=telemetry(tel, otlp={"temporality": kind}, traces={"exportRatio": 0, "propagateSampled": 1}), requires=["output.otlp-cumulative"])
        began.append(time.monotonic()); s = run(p, args=flags)[0][0]; n, _ = total(got, last=kind == "cumulative")
        same(f"{kind}: потеряно", s["otlp"]["dropped"]["seconds"] > 0, True)
        if kind == "delta": same("приращений меньше", n < s["requests"], True)
        else: same("сумма цела", n, s["requests"])

@check
def crowd():
    """3.4: 3 000 рядов: уходит 2 000, запросы остальных посчитаны, на четырёх потоках тоже."""
    codes = ",".join(str(x) for x in range(400, 600)); ids = [f"s{i}" for i in range(15)]
    for threads in (1, 4):
        tel, flags, got, _ = otlp()
        steps = [step(i, parameters=q(k=i, codes=codes)) for i in ids]
        p = plan([flow([ph("s", 0, 4, 50)], steps)], ops={i: {"expectedStatuses": list(range(400, 600))} for i in ids}, telemetry=telemetry(tel, otlp={"temporality": "cumulative"}, traces={"exportRatio": 0, "propagateSampled": 1}), requires=["output.otlp-cumulative"])
        s = run(p, threads=threads, args=flags)[0][0]; n, rows = total(got, last=True)
        same(f"потоков {threads}: запросов", s["requests"], 3000); same(f"потоков {threads}: рядов", (n, rows, s["otlp"]["series_dropped"]), (2000, 2000, 1000)); same("потерь", lost(s), NONE)

@check
def interval():
    """3.26: точки — на кратных периоду секундах unix у обеих машин, сумма равна запросам, секунды считаются секундами."""
    ends = []
    for wait in (0, 1.3):
        time.sleep(wait); tel, flags, got, _ = otlp()
        p = plan([flow([ph("s", 0, 7, 100)], [step()])], telemetry=telemetry(tel, otlp={"intervalSeconds": 3}), requires=["output.otlp-interval"])
        s = run(p, args=flags)[0][0]; same("сумма", total(got)[0], s["requests"]); same("потерь", lost(s), NONE)
        at = sorted({x[3].time_unix_nano for x in points(got, DURATION)}); near("граница", max(t / 1e9 % 3 for t in at[:-1]), 0, 0.3)
        near("секунд", s["otlp"]["exported"]["seconds"], 7, 1); ends.append(len(at))
    same("отправок", all(3 <= n <= 4 for n in ends), True)

@check
def selection():
    """3.25: `totals` держит рядов порядка числа кодов, исключённого шага нет, сводка та же; атрибуты и метки прогона на месте."""
    tel, flags, got, spans = otlp(); ids = [f"s{i}" for i in range(100)]
    steps = [step(i, record=[{"metric": "n", "value": "$response.body#/id"}]) for i in ids]
    p = plan([flow([ph(f"p{i}", i, 1, 2) for i in range(5)], steps)], metrics=[{"name": "n", "kind": "counter"}], requires=["metrics.custom", "output.otlp-attributes", "output.otlp-filter"],
        telemetry=telemetry(tel, serviceName="shop-load", attributes={"team": "checkout"}, tags=["branch=release:v1=x", "nightly"], metricPrefix="shop.", traces={"exportRatio": 1, "propagateSampled": 1, "enabled": False},
            metrics={"exclude": ["*.intended_duration", "dns.*"], "steps": {"exclude": ["s0"]}, "detail": "totals"}))
    s = run(p, args=flags)[0][0]; n, rows = total(got)
    same("рядов", rows, 1); same("запросов", (s["requests"], n), (1000, 990)); same("spans", len(spans), 0)
    same("лишнее", [points(got, x) for x in ("capacitylab.request.intended_duration", "dns.lookup.duration", "custom.n")], [[], [], []]); same("своя", sum(x[3].as_double for x in points(got, "shop.n")), 7 * 990)
    r = attrs(got[0].resource_metrics[0].resource); same("ресурс", [r.get(k) for k in ("service.name", "team", "capacitylab.tag.branch", "capacitylab.run.tags")], ["shop-load", "checkout", "release:v1=x", "nightly"])

@check
def wrong_key():
    """3.27: ключ не подошёл — одна пустая отправка каждого сигнала, предупреждение до нагрузки, прогон цел."""
    for threads in (1, 4):
        tel, flags, got, spans = otlp(code=lambda _: 401)
        s, code, _, err = run(plan([flow([ph("s", 0, 4, 400)], [step()])], telemetry=tel, requires=["output.receiver-check"]), threads=threads, args=flags)[0]
        same(f"потоков {threads}: отправки", sorted(x[1:] for x in asked), [("logs", 0), ("metrics", 0), ("traces", 0)]); same("до нагрузки", max(x[0] for x in asked) < hits[0][0], True)
        same("код и запросы", (code, s["requests"]), (0, 1600)); same("сводка", (s["otlp"]["check"], s["otlp"]["disabled_at_s"], s["otlp"]["dropped"]), ({k: "refused (HTTP 401)" for k in ("metrics", "traces", "logs")}, 0, NONE[0]))
        same("предупреждение", err.count("metrics refused (HTTP 401), traces refused (HTTP 401) — the run goes on without the export"), 1)

@check
def key_revoked():
    """3.27: ключ отозван по ходу: каждый поток узнаёт об этом один раз и больше не шлёт."""
    began = time.monotonic(); tel, flags, got, _ = otlp(code=lambda _: 200 if time.monotonic() - began < 3 else 403)
    s = run(plan([flow([ph("s", 0, 8, 400)], [step()])], telemetry=telemetry(tel, traces={"exportRatio": 0, "propagateSampled": 1})), args=flags)[0][0]
    late = [x for x in asked if x[0] - began >= 3]; kinds = [x[1] for x in late]; same("после отзыва", (len(kinds) == len(set(kinds)), 0 < len(kinds) <= 3), (True, True)); near("когда", s["otlp"]["disabled_at_s"], 3, 1.5); same("запросы", s["requests"], 3200)

@check
def required():
    """3.27: обязательный приёмник отказал — ноль запросов к цели, код 1; пропал по ходу — стоп через `maxLossSeconds`, а необязательный прогон идёт до конца."""
    NEEDS = ["output.receiver-check", "robustness.export-failure"]
    for threads in (1, 4):
        tel, flags, _, _ = otlp(code=lambda _: 401)
        s, code, out, err = run(plan([flow([ph("s", 0, 4, 100)], [step()])], telemetry=telemetry(tel, required=True), requires=NEEDS), threads=threads, args=flags)[0]
        same(f"потоков {threads}: отказ", (code, len(hits), s["requests"], s["otlp"]["check"]["metrics"]), (1, 0, 0, "refused (HTTP 401)")); same("причина", "export_unavailable: OTLP receiver localhost:" in out, True)
        for must in (True, False):
            began = []; tel, flags, _, _ = otlp(code=lambda _: 503 if began and time.monotonic() - began[0] > 4 else 200)
            t = telemetry(tel, **({"required": True, "maxLossSeconds": 5} if must else {}))
            began.append(time.monotonic()); s, code, out, err = run(plan([flow([ph("s", 0, 16, 200)], [step()])], telemetry=t, requires=NEEDS), threads=threads, args=flags)[0]
            if must: near("остановлен", s["duration_s"], 9, 2); same("причина", ("export_lost: " in out, code, s["requests"] > 1000), (True, 1, True))
            else: near("до конца", s["duration_s"], 16, 0.5); same("код", code, 0)

@check
def silent_receiver():
    """3.27: приёмник принял соединение и молчит: проверка стоит 5 с, а не вечность."""
    tel, flags, _, _ = otlp(mute=lambda: True); began = time.monotonic()
    s, code, _, err = run(plan([flow([ph("s", 0, 2, 50)], [step()])], telemetry=tel), args=flags)[0]
    near("старт", hits[0][0] - began, 5, 1); same("сводка", s["otlp"]["check"]["metrics"], "failed (timeout: no answer within 5 s)"); same("код и запросы", (code, s["requests"]), (0, 100))

@check
def metrics_only():
    """3.27: у Prometheus трассы не принимают: они выключены до нагрузки, потерь нет."""
    with Prometheus() as prom:
        tel = prom.plan(); tel["traces"] = {"exportRatio": 1, "propagateSampled": 1}
        s, code, _, err = run(plan([flow([ph("s", 0, 3, 200)], [step()])], telemetry=tel, requires=NEED), args=prom.flags)[0]
        same("проверка", s["otlp"]["check"], {"metrics": "ok", "traces": "refused (HTTP 404)", "logs": "refused (HTTP 404)"}); same("потерь", lost(s), NONE)
        same("предупреждение", "metrics ok, traces refused (HTTP 404) — the run goes on without traces" in err, True)

def private_load(c, tel, *names, threads=1, args=(), **x):
    """Прогон 2 с по 100/с: `names` — поля `tls`, их PEM едет секретами."""
    files = {"ca": "ca.pem", "cert": "gen.pem", "key": "gen.key"}; slots = {n: f"CAPACITYLAB_SECRET_{i}" for i, n in enumerate(names)}
    json.dump({slots[n]: c.text(files[n]) for n in names}, open(f"{c.dir}/secrets.json", "w"))
    p = plan([flow([ph("s", 0, 2, 100)], [step()])], telemetry=telemetry(tel, otlp={"tls": slots} if names else {}), **{"requires": ["output.otlp-tls"], "requiredSecretEnv": list(slots.values()), **x})
    s, code, out, err = run(p, threads=threads, args=("--secrets", f"{c.dir}/secrets.json", *args))[0]
    if "PRIVATE KEY" in out + err + json.dumps(s): raise AssertionError("ключ в выводе")
    return s, code, out + err
def names_of(peer): return dict(x[0] for x in peer["subject"])["commonName"] if peer else None

@check
def private_receiver():
    """3.28: приёмник своего центра с mTLS: своя пара — принят, без корня и с чужим именем — отказ с причиной."""
    c = Center()
    for threads in (1, 4):
        tel, _, got, _ = otlp(ctx=c.context()); s, code, text = private_load(c, tel, "ca", "cert", "key", threads=threads)
        if code: raise AssertionError(text[-600:])
        same(f"потоков {threads}: принят", (s["otlp"]["check"]["metrics"], lost(s), total(got)[0]), ("ok", NONE, s["requests"])); same("предъявлен", {names_of(x) for x in peers}, {"generator"})
    for who, names, why in (("server", ("cert", "key"), "TLS: unknown issuer"), ("other", ("ca", "cert", "key"), "TLS: name mismatch")):
        tel, _, got, _ = otlp(ctx=c.context(who)); s, code, text = private_load(c, tel, *names)
        same(f"{who} {names}", (s["otlp"]["check"]["metrics"], len(got), s["requests"]), (f"failed ({why})", 0, 200))

@check
def receiver_apart():
    """3.28: `insecure` и сертификат цели к приёмнику не относятся, свой корень заменяет `--ca-cert`, а приёмник без него — по `--ca-cert`."""
    c = Center(); pair = ("--client-cert", f"{c.dir}/target.pem", "--client-key", f"{c.dir}/target.key"); alien = Center("alien root")
    tel, _, _, _ = otlp(ctx=c.context(must=ssl.CERT_OPTIONAL)); s, _, _ = private_load(c, tel, "ca", args=(*pair, "--ca-cert", f"{alien.dir}/ca.pem"))
    same("свой корень", (s["otlp"]["check"]["metrics"], {names_of(x) for x in peers}), ("ok", {None}))
    tel, _, _, _ = otlp(ctx=c.context(must=ssl.CERT_OPTIONAL)); s, _, _ = private_load(c, tel, args=("--ca-cert", f"{c.dir}/ca.pem")); same("--ca-cert", s["otlp"]["check"]["metrics"], "ok")
    tel, _, _, _ = otlp(ctx=c.context(must=ssl.CERT_OPTIONAL)); s, _, _ = private_load(c, tel, "cert", "key", args=("--ca-cert", f"{alien.dir}/ca.pem"), insecureSkipTLSVerify=True); same("insecure", s["otlp"]["check"]["metrics"], "failed (TLS: unknown issuer)")

@check
def openssl_receiver():
    """3.28: пару проверяет OpenSSL `s_server -Verify`: со своей — принят, без неё — отказ рукопожатия."""
    import socket
    c = Center()
    for names, want in ((("ca", "cert", "key"), (True, True, False)), (("ca",), (False, False, True))):
        with socket.socket() as k: k.bind(("127.0.0.1", 0)); at = k.getsockname()[1]
        log = open(f"{c.dir}/log", "wb"); peer = subprocess.Popen(["openssl", "s_server", "-accept", str(at), "-cert", "server.pem", "-key", "server.key", "-CAfile", "ca.pem", "-Verify", "2", "-verify_return_error"], cwd=c.dir, stdin=subprocess.PIPE, stdout=log, stderr=log)
        try:
            time.sleep(0.5); s, _, _ = private_load(c, {"otlp": {"endpoint": f"https://localhost:{at}", "headers": []}, "traces": {"exportRatio": 0, "propagateSampled": 1}}, *names)
            seen = open(f"{c.dir}/log", "rb").read().decode("latin1"); same(f"OpenSSL {names}", ("CN = generator" in seen or "CN=generator" in seen, "POST /v1/metrics" in seen, "peer did not return a certificate" in seen), want)
            if want[2]: same("причина", s["otlp"]["check"]["metrics"], "failed (TLS: the receiver asks for a client certificate)")
        finally: peer.kill(); peer.wait()

@check
def receiver_address():
    """3.28: адрес метаданных закрыт и офлайн, частный — при `allowPrivateAddress: false`; пара без ключа и битый PEM — отказ до нагрузки без текста ключа."""
    c = Center(); tel = lambda host: {"otlp": {"endpoint": f"https://{host}", "headers": []}, "traces": {"exportRatio": 0, "propagateSampled": 1}}
    for host, private in (("169.254.169.254", True), ("127.0.0.1:9", False)):
        t = tel(host); t["otlp"]["allowPrivateAddress"] = private; s, _, _ = private_load(c, t); same(host, "address" in s["otlp"]["check"]["metrics"], True)
    _, code, text = private_load(c, tel("localhost:9"), "cert"); same("без ключа", (code != 0, "cert and key go together" in text), (True, True))
    open(f"{c.dir}/gen.key", "w").write("-----BEGIN SECRETISH-----"); _, code, text = private_load(c, tel("localhost:9"), "cert", "key"); same("битый ключ", (code != 0, "telemetry.otlp: " in text, "SECRETISH" in text), (True, True, False))

# Приёмник, который сверяет подпись сжатого тела чужой библиотекой: AWS SDK v3.
NODE_RECEIVER = """
const c = require("node:crypto"), fs = require("node:fs"), [sdk, dir, port, secret, token, flip, expires] = JSON.parse(process.argv[1])
const { SignatureV4 } = require(sdk + "/@smithy/signature-v4")
class Sha256 { constructor(key) { this.h = key === undefined ? c.createHash("sha256") : c.createHmac("sha256", key) } update(x) { this.h.update(x) } async digest() { return new Uint8Array(this.h.digest()) } }
const signer = new SignatureV4({ service: "xray", region: "eu-central-1", credentials: { accessKeyId: "AKIDEXAMPLE", secretAccessKey: secret, sessionToken: token }, sha256: Sha256, applyChecksum: false }), began = Date.now()
require("node:https").createServer({ key: fs.readFileSync(dir + "/key.pem"), cert: fs.readFileSync(dir + "/cert.pem") }, (q, a) => { const parts = []; q.on("data", (x) => parts.push(x)); q.on("end", async () => {
  const body = Buffer.concat(parts), got = q.headers.authorization ?? "", at = q.headers["x-amz-date"] ?? "20000101T000000Z", names = /SignedHeaders=([^,]+)/.exec(got)?.[1].split(";") ?? []
  if (flip) body[body.length - 1] ^= 1
  const must = Object.keys(q.headers).filter((x) => ["host", "content-type"].includes(x) || x.startsWith("x-amz-")).sort(), date = new Date(at.replace(/(....)(..)(..)T(..)(..)(..)Z/, "$1-$2-$3T$4:$5:$6Z"))
  const want = (await signer.sign({ method: q.method, protocol: "https:", hostname: "x", path: q.url, query: {}, headers: Object.fromEntries(names.map((x) => [x, q.headers[x]])), body }, { signingDate: date })).headers.authorization
  const late = expires > 0 && Date.now() - began > expires * 1000, ok = got === want && must.every((x) => names.includes(x)) && Math.abs(Date.now() - date) < 300e3 && !late
  fs.appendFileSync(dir + "/log", q.url + " " + (ok ? 200 : 403) + "\\n"); a.writeHead(ok ? 200 : 403, { "content-type": "application/x-protobuf" }); a.end(ok ? "" : "The security token included in the request is invalid") }) }).listen(port, "127.0.0.1", () => console.log("up"))"""

@check
def aws_sigv4():
    """3.29: подпись сжатого тела сошлась с AWS SDK на 1 и 4 потоках; испорченный байт, чужой ключ и истёкший токен — 403 словами, экспорт встаёт, прогон цел."""
    secret, token = "s3cr" + os.urandom(20).hex(), "tok+/" + os.urandom(20).hex() + "=="; slots = [f"CAPACITYLAB_SECRET_{i}" for i in range(3)]
    def go(threads=1, seconds=4, flip=False, expires=0, key=secret, headers=()):
        d = tempfile.mkdtemp()
        with socket.socket() as probe: probe.bind(("127.0.0.1", 0)); at = probe.getsockname()[1]
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost", "-keyout", f"{d}/key.pem", "-out", f"{d}/cert.pem"], check=True, capture_output=True)
        json.dump(dict(zip(slots, ("AKIDEXAMPLE", key, token))), open(f"{d}/secrets.json", "w"))
        node = subprocess.Popen(["node", "-e", NODE_RECEIVER, json.dumps(["/w/import-tools/artillery/node_modules", d, at, secret, token, flip, expires])], stdout=subprocess.PIPE)
        try:
            node.stdout.readline()
            tel = {"otlp": {"endpoint": f"https://localhost:{at}/v1x/otlp", "headers": list(headers), "auth": {"kind": "aws_sigv4", "region": "eu-central-1", "service": "xray", "accessKey": slots[0], "secretKey": slots[1], "sessionToken": slots[2]}}, "traces": {"exportRatio": 1, "propagateSampled": 1}}
            s, code, out, err = run(plan([flow([ph("s", 0, seconds, 200)], [step()])], telemetry=tel, requires=["output.aws-sigv4", "output.receiver-check"], requiredSecretEnv=slots), threads=threads, args=("--ca-cert", f"{d}/cert.pem", "--secrets", f"{d}/secrets.json"))[0]
        finally: node.kill(); node.wait()
        text = out + err + json.dumps(s)
        if any(x in text for x in (secret, token)): raise AssertionError("секрет в выводе")
        return s, code, text, [x.split() for x in open(f"{d}/log")] if os.path.exists(f"{d}/log") else []
    for threads in (1, 4):
        s, code, text, log = go(threads); same(f"потоков {threads}", (code, s["requests"], lost(s), {c for _, c in log}, len(log) > 6), (0, 800, NONE, {"200"}, True))
        same("сигналы", {p.rsplit("/", 1)[1] for p, _ in log}, {"metrics", "traces", "logs"})
    WHY = "refused (HTTP 403: AWS signature or token refused)"
    for x in ({"flip": True}, {"key": "other"}):
        s, code, text, log = go(**x); same(f"{x}", (code, s["requests"], s["otlp"]["check"]["metrics"], len(log)), (0, 800, WHY, 3))
    s, code, text, log = go(seconds=8, expires=4); near("истёк", s["otlp"]["disabled_at_s"], 4, 1.5); same("прогон цел", (code, s["requests"], "AWS signature or token refused" in s["otlp"]["last_error"]), (0, 1600, True))
    s, code, text, log = go(headers=[{"name": "Authorization", "env": slots[0]}]); same("два authorization", (code != 0, "authorization" in text, log), (True, True, []))

@check
def several():
    """3.30: второй приёмник молчит, первому это не мешает; счёт по именам верен на 1 и 4 потоках, у каждого свой отбор; четвёртый — отказ."""
    for threads in (1, 4):
        first, flags, got, spans = otlp(); second, more_flags, alien, _ = otlp(mute=lambda: True)
        # Корни обоих приёмников — в одном файле.
        roots = f"{tempfile.mkdtemp()}/roots.pem"; open(roots, "w").write(open(flags[1]).read() + open(more_flags[1]).read())
        a = telemetry(first, name="prom", traces={"exportRatio": 0, "propagateSampled": 1, "enabled": False}); b = telemetry(second, name="tempo")
        s = run(plan([flow([ph("s", 0, 6, 400)], [step()])], telemetry=a, telemetryMore=[b], requires=["output.multiple", "output.otlp-filter"]), threads=threads, args=("--ca-cert", roots))[0][0]
        rows = {r["name"]: r for r in s["otlp_by_receiver"]}
        same(f"потоков {threads}: первый", (rows["prom"]["dropped"], total(got)[0], len(spans), "last_error" in rows["prom"]), (NONE[0], s["requests"], 0, False))
        same("otlp — первый", s["otlp"], {k: v for k, v in rows["prom"].items() if k != "name"})
        same("второй", (rows["tempo"]["exported"], rows["tempo"]["dropped"]["points"] > 0, rows["tempo"]["dropped"]["spans"] > 0, rows["tempo"]["check"]["traces"]), (NONE[0], True, True, "failed (timeout: no answer within 5 s)"))
    p = plan([flow([ph("s", 0, 1, 1)], [step()])], telemetry=telemetry(first, name="a"), telemetryMore=[telemetry(first, name=n, otlp={"endpoint": f"https://{n}"}) for n in "bcd"])
    s, code, out, err = run(p)[0]; same("четвёртый", (code != 0, "telemetryMore: 1 to 2 receivers" in out + err), (True, True))

@check
def price():
    """3.30: цена приёмника: секунды CPU генератора без экспорта, с одним и с двумя (печатаются, не сравниваются)."""
    import resource
    took = []
    for n in (0, 1, 2):
        first, flags, _, _ = otlp(); second, more, _, _ = otlp(); roots = f"{tempfile.mkdtemp()}/roots.pem"; open(roots, "w").write(open(flags[1]).read() + open(more[1]).read())
        tel = [telemetry(x, name=k, traces={"exportRatio": 0.05, "propagateSampled": 1}) for x, k in ((first, "a"), (second, "b"))][:n]
        before = resource.getrusage(resource.RUSAGE_CHILDREN); s = run(plan([flow([ph("s", 0, 8, 2000)], [step()])], **({"telemetry": tel[0]} if n else {}), **({"telemetryMore": tel[1:]} if n > 1 else {})), args=("--ca-cert", roots))[0][0]
        after = resource.getrusage(resource.RUSAGE_CHILDREN); took.append(round(after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime, 2)); same("запросы", s["requests"], 16000)
    print("CPU, с на 16000 запросов: без экспорта, один, два:", took, flush=True)

@check
def shares():
    """3.30: доли трасс вложены: всё, что ушло по меньшей, ушло и по большей; итерация — одним деревом у обоих."""
    first, flags, _, spans = otlp(); keep = spans; second, more_flags, _, other = otlp(); roots = f"{tempfile.mkdtemp()}/roots.pem"; open(roots, "w").write(open(flags[1]).read() + open(more_flags[1]).read())
    tel = lambda x, name, share: telemetry(x, name=name, traces={"exportRatio": share, "propagateSampled": 1})
    s = run(plan([flow([ph("s", 0, 4, 300)], [step(), step("b")])], telemetry=tel(first, "small", 0.05), telemetryMore=[tel(second, "big", 0.5)], trace={"iterations": True}, requires=["output.multiple"]), threads=4, args=("--ca-cert", roots))[0][0]
    # Медленные сверх p99 уходят и вне доли: их дерево неполное.
    def trees(list, share): return {x.trace_id: sum(y.trace_id == x.trace_id for y in list) for x in list if x.name == "iteration w" and int.from_bytes(x.trace_id[:8], "big") < share * 2**64}
    a, b = trees(keep, 0.05), trees(other, 0.5); near("большая", len(b) / 1200, 0.5, 0.06); near("меньшая", len(a) / 1200, 0.05, 0.03); same("вложена", set(a) <= set(b), True); same("дерево", set(a.values()) | set(b.values()), {3})

def told():
    """Записи журнала по порядку прихода: (имя, уровень, ступень) — и все не позже 2 с после события."""
    late = [(x.event_name, round(at - x.time_unix_nano / 1e9, 3)) for at, x in moments if not -.01 <= at - x.time_unix_nano / 1e9 < 2]; same("вовремя", late, [])
    return [(x.event_name.removeprefix("capacitylab."), x.severity_text, attrs(x).get("capacitylab.stage")) for _, x in moments]

@check
def events():
    """3.31: три ступени и остановка по порогу — шесть записей по порядку, на 1 и 4 потоках; две машины их не удваивают; `off` — ни одной."""
    # Первые 125 запросов быстрые: порог нарушает третья ступень.
    stop = {"windowSeconds": 5, "conditions": [{"label": "p95<100ms", "bounds": [{"metric": "latency", "percentile": 95, "maxMs": 100}]}]}
    def p(**x): return plan([flow([ph("s1", 0, 2, 20), ph("s2", 2, 2, 40), ph("s3", 4, 30, 60)], [step("a", parameters=[*q(ms="300"), {"in": "query", "name": "from", "value": "125"}])])], **x)
    for threads in (1, 4):
        tel, flags, _, _ = otlp(); s, code, out, err = run(p(telemetry=telemetry(tel, tags=["branch=main"]), stopConditions=stop), threads=threads, args=flags)[0]
        same(f"потоков {threads}", told(), [("run_started", "INFO", None), ("stage_started", "INFO", "s1"), ("stage_started", "INFO", "s2"), ("stage_started", "INFO", "s3"), ("slo_breached", "WARN", "s3"), ("run_finished", "WARN", None)])
        first, last = attrs(moments[0][1]), attrs(moments[-1][1]); same("атрибуты", (first["capacitylab.run.id"], first["server.address"], first["capacitylab.tag.branch"], last["capacitylab.outcome"], s["otlp"]["check"]["logs"]), ("same", "127.0.0.1", "main", "self_stop", "ok")); same("потерь", lost(s), NONE)
    tel, flags, _, _ = otlp(); part = lambda at: plan([flow([ph("s", 0, 2, 40)], [step()])], telemetry=tel, executionSegment=at, executionSegmentSequence="0,1/2,1")
    run(part("0:1/2"), part("1/2:1"), args=flags); same("две машины", [x[0] for x in told()], ["run_started", "stage_started", "run_finished"])
    tel, flags, _, _ = otlp(); s = run(plan([flow([ph("s", 0, 1, 40)], [step()])], telemetry=telemetry(tel, events="off")), args=flags)[0][0]; same("off", (told(), {x[1] for x in asked}, "logs" in s["otlp"]["check"]), ([], {"metrics", "traces"}, False))
    s, code, out, err = run(plan([flow([ph("s", 0, 1, 40)], [step()])], telemetry=telemetry(tel, events="maybe")))[0]; same("maybe", (code != 0, "telemetry.events" in out + err), (True, True))

@check
def events_refused():
    """3.31: приёмник без журналов: по умолчанию молча, с `events: otlp` — одна строка; метрики целы. Временный отказ — запись доходит позже."""
    for asked_for in (False, True):
        tel, flags, got, _ = otlp(code=lambda signal: 404 if signal == "logs" else 200)
        s, _, _, err = run(plan([flow([ph("s", 0, 2, 40)], [step()])], telemetry=telemetry(tel, **({"events": "otlp"} if asked_for else {}))), args=flags)[0]
        same("сводка", (s["otlp"]["check"], lost(s), total(got)[0]), ({"metrics": "ok", "traces": "ok", "logs": "refused (HTTP 404)"}, NONE, 80)); same("строк", err.count("logs refused (HTTP 404)"), int(asked_for))
    began = []; tel, flags, _, _ = otlp(code=lambda signal: 503 if signal == "logs" and time.monotonic() - began[0] < 2 else 200); began.append(time.monotonic())
    s = run(plan([flow([ph("s", 0, 5, 40)], [step()])], telemetry=tel), args=flags)[0][0]; same("после 503", [x.event_name.split(".")[1] for _, x in moments], ["run_started", "stage_started", "run_finished"]); same("потерь", lost(s), NONE)

@check
def grafana():
    """3.31: отметка в Grafana: точка в начале, отрезок в конце, один повтор; чужой ответ прогон не трогает. Сервер — стенд с её API, не сама Grafana."""
    import asyncio
    c = Center(); notes = []
    def serve(codes):
        async def take(r, w):
            try:
                while True:
                    head = (await r.readuntil(b"\r\n\r\n")).decode(); body = await r.readexactly(int(head.lower().split("content-length:")[1].split("\r")[0]))
                    method, path, _ = head.split("\r")[0].split(" "); notes.append((method, path, json.loads(body), "Bearer grafana-secret" in head)); code = codes.pop(0) if codes else 200; answer = b'{"id": 42, "message": "ok"}' if code == 200 else b"{}"
                    w.write(b"HTTP/1.1 %d X\r\ncontent-type: application/json\r\ncontent-length: %d\r\n\r\n" % (code, len(answer)) + answer)
            except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
            finally: w.close()
        return listen(take, ssl=c.context(must=ssl.CERT_NONE))
    json.dump({"CAPACITYLAB_SECRET_0": "grafana-secret"}, open(f"{c.dir}/g.json", "w"))
    for codes, want, state in (([], ["POST", "PATCH"], "Grafana ok"), ([500], ["POST", "POST", "PATCH"], "Grafana ok"), ([500, 500], ["POST", "POST"], "Grafana refused (HTTP 500)")):
        notes.clear(); at = serve(list(codes)); tel, flags, _, _ = otlp(); roots = f"{c.dir}/roots.pem"; open(roots, "w").write(open(flags[1]).read() + c.text("ca.pem"))
        p = plan([flow([ph("s", 0, 2, 40)], [step()])], telemetry=telemetry(tel, tags=["nightly"], events={"grafana": {"url": f"https://localhost:{at}/g/", "token": "CAPACITYLAB_SECRET_0"}}), requiredSecretEnv=["CAPACITYLAB_SECRET_0"], requires=["output.run-events"])
        s, code, out, err = run(p, args=("--ca-cert", roots, "--secrets", f"{c.dir}/g.json"))[0]
        same(f"{codes}", ([x[0] for x in notes], s["otlp"]["check"]["logs"], code, s["requests"], {x[3] for x in notes}, told()), (want, state, 0, 80, {True}, []))
        start = notes[0]; same("начало", (start[1], start[2]["tags"], "timeEnd" in start[2], "grafana-secret" in err), ("/g/api/annotations", ["capacitylab", "run:same", "nightly"], False, False))
        if want[-1] == "PATCH": same("конец", (notes[-1][1], 1900 <= notes[-1][2]["timeEnd"] - start[2]["time"] <= 3500, "80 requests" in notes[-1][2]["text"]), ("/g/api/annotations/42", True, True))

def by_trace(spans):
    out = collections.defaultdict(list)
    for x in spans:
        if not x.name.startswith(("stage ", "capacitylab run")): out[x.trace_id].append(x)
    return out
def limits(tel, ratio=0, **x): return telemetry(tel, traces={"exportRatio": ratio, "propagateSampled": 1, **({"slowerThanMs": x} if x else {})})

@check
def slow_traces():
    """3.32: пять шагов, третий 2,5 с в 1 % итераций, доля 0 — уходит ровно 1 % итераций по 5 span; у второго приёмника свои пороги."""
    steps = [step("abcde"[k]) for k in range(5)]; steps[2] = step("c", parameters=q(ms="2500", every="100", k="c"))
    def p(tel, **x): return plan([flow([ph("s", 0, 5, 200)], steps)], telemetry=tel, requires=["output.trace-thresholds"], **x)
    for threads in (1, 4):
        tel, flags, _, spans = otlp(); s, code, _, _ = run(p(limits(tel, total=2000, ttfb=60000)), threads=threads, args=flags)[0]; got = by_trace(spans)
        same(f"потоков {threads}", (code, s["requests"], len(got), {tuple(sorted(x.name for x in v)) for v in got.values()}), (0, 5000, 10, {("GET /a", "GET /b", "GET /c", "GET /d", "GET /e")}))
        same("сводка", (s["otlp"]["kept_traces"], s["otlp"]["trace_buffer_dropped"], lost(s)), (10, 0, NONE))
    tel, flags, _, spans = otlp(); one, two = {**limits(tel, total=2000), "name": "one"}, {**limits(tel, ttfb=60000), "name": "two"}
    two["otlp"] = {**two["otlp"], "endpoint": two["otlp"]["endpoint"] + "/two"}; s = run(p(one, telemetryMore=[two]), args=flags)[0][0]; same("два приёмника", (len(by_trace(spans)), [x["kept_traces"] for x in s["otlp_by_receiver"]]), (10, [10, 0]))

@check
def failed_traces():
    """3.32: упавший шаг уводит всю итерацию — и сделанное до него, и после; доля берёт свои целиком; остановка не теряет медленную; без порогов всё прежнее."""
    steps = [step("a"), step("b", parameters=q(codes=",".join(["200"] * 49 + ["500"]), k="b"))]
    tel, flags, _, spans = otlp(); s = run(plan([flow([ph("s", 0, 5, 200)], steps)], telemetry=limits(tel, total=5000)), args=flags)[0][0]
    same("упавшие", (len(by_trace(spans)), {len(v) for v in by_trace(spans).values()}, s["otlp"]["kept_traces"]), (20, {2}, 20))
    tel, flags, _, spans = otlp(); s = run(plan([flow([ph("s", 0, 5, 400)], [step("a"), step("b"), step("c")])], telemetry=limits(tel, .1, total=5000)), args=flags)[0][0]
    near("доля", len(by_trace(spans)), 200, 45); same("целые", ({len(v) for v in by_trace(spans).values()}, s["otlp"]["kept_traces"]), ({3}, 0))
    tel, flags, _, spans = otlp(); s = run(plan([flow([ph("s", 0, 30, 10)], [step("a", parameters=q(ms="300")), step("b", parameters=q(ms="20000"))])], telemetry=limits(tel, total=200)), args=flags, stop=3)[0][0]
    if not len(by_trace(spans)) >= 15: raise AssertionError(f"оборванные: {len(by_trace(spans))}")
    tel, flags, _, spans = otlp(); s = run(plan([flow([ph("s", 0, 2, 100)], [step("a"), step("b")])], telemetry=limits(tel, 1)), args=flags)[0][0]
    same("без порогов", (len(by_trace(spans)), "kept_traces" in s["otlp"], "trace_buffer_dropped" in s["otlp"]), (200, False, False))
    s, code, out, err = run(plan([flow([ph("s", 0, 1, 10)], [step()])], telemetry=telemetry(tel, traces={"exportRatio": 0, "propagateSampled": 1, "slowerThanMs": {}})))[0]; same("пусто", (code != 0, "slowerThanMs" in out + err), (True, True))

@check
def crowded_traces():
    """3.32: 6 000 итераций в полёте переполняют буфер: память прибавила не больше 8 МБ, есть счёт непоместившегося, нагрузка та же. 20 000 стенд не держит и без экспорта."""
    import resource; resource.setrlimit(resource.RLIMIT_NOFILE, (60000, 60000))
    metrics = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "metrics"); d = tempfile.mkdtemp(); rss = {}
    subprocess.run(["go", "build", "-o", f"{d}/slow", f"{metrics}/slow.go"], check=True, env={**os.environ, "GO111MODULE": "off"})
    tel, flags, _, _ = otlp(); target = subprocess.Popen([f"{d}/slow", "serve", flags[1], flags[1].replace("cert.pem", "key.pem")], stdout=subprocess.PIPE, text=True); at = target.stdout.readline().split()[0]
    try:
        for threads in (1, 4):
            for on in (False, True):
                tel, flags, _, _ = otlp(); steps = [step(k) for k in "abcd"] + [step("e", client={"pause": {"afterMinMs": 20000, "afterMaxMs": 20000}})]
                p = plan([flow([ph("s", 0, 22, 300)], steps, maxInFlight=9000, drainSeconds=30)], telemetry=limits(tel, **({"total": 60000} if on else {}))); p["targets"] = {"target": f"http://127.0.0.1:{at}"}
                s = run(p, threads=threads, args=flags)[0][0]; same("нагрузка", (s["requests"], s["failed_rate"]), (33000, 0)); rss[on] = s["generator"]["rss_max_mb"]; last = s["otlp"]
                if on and not s["otlp"]["trace_buffer_dropped"] > 0: raise AssertionError(s["otlp"])
            print(f"потоков {threads}: память, МБ {rss}, не поместилось {last['trace_buffer_dropped']}", flush=True)
            if rss[True] - rss[False] > 8: raise AssertionError(rss)
    finally: target.kill()

BOARD = os.environ.get("EDGE", "") + "/landing/site/docs/otel"
def board_queries(board):
    """Запросы доски, как их пошлёт Grafana: переменные — «всё», шаг ставки — 10 с."""
    def fill(q): return re.sub(r"\$(run|stage|step|tag)\b", ".*", q.replace("$__rate_interval", "10s"))
    return [(f"{x['title']} / {t['refId']}", fill(t["expr"])) for x in board["panels"] for t in x["targets"]] + [(x["name"], fill(x["expr"])) for x in board["annotations"]["list"]]
def busy(tel, **x):
    """Две ступени, ошибки, ожидание места, новые соединения."""
    steps = [step("a", parameters=q(ms="150")), step("b", parameters=q(codes="200,200,500", k="b"))]
    return plan([flow([ph("warm", 0, 6, 30), ph("hold", 6, 8, 60)], steps, maxInFlight=4)], telemetry=telemetry(tel, tags=["nightly", "branch=main"], events="off"), **x)
def empty_queries(prom, board, began, ended):
    out = []
    for title, query in board_queries(board):
        got = json.loads(prom.get("/api/v1/query_range?" + urllib.parse.urlencode({"query": query, "start": began, "end": ended, "step": 2})))["data"]["result"]
        if not any(math.isfinite(float(v)) for r in got for _, v in r["values"]): out.append(title)
    for v in board["templating"]["list"]:
        if v["type"] != "query": continue
        metric, label = re.fullmatch(r"label_values\((\w+), (\w+)\)", v["definition"]).groups()
        if not json.loads(prom.get(f"/api/v1/label/{label}/values?" + urllib.parse.urlencode({"match[]": metric, "start": began, "end": ended})))["data"]: out.append(v["name"])
    return out

@check
def board():
    """3.33: движок → Prometheus: каждый запрос доски непуст на прогоне с ошибками и двумя ступенями; переименованная метрика роняет проверку."""
    dash = json.load(open(f"{BOARD}/grafana.json"))
    with Prometheus() as prom:
        began = time.time(); s = run(busy(prom.plan(), requires=NEED), threads=4, args=prom.flags)[0][0]; ended = time.time(); same("экспорт", lost(s), NONE)
        same("пустые", empty_queries(prom, dash, began, ended), [])
        only = json.loads(json.dumps(dash).replace("$run", "другой")); same("чужой прогон", len(empty_queries(prom, only, began, ended)), len(board_queries(dash)))
        old = json.loads(json.dumps(dash).replace("capacitylab_in_flight", "capacitylab_inflight")); same("переименование", empty_queries(prom, old, began, ended), ["Iterations in flight / A"])

@check
def board_opens():
    """3.33: настоящая Grafana (`GRAFANA` — её папка, `CHROMIUM` — браузер): доска ввозится, все панели нарисованы без «No data» и ошибок, отметки ступеней стоят. Снимок — в `SHOT`."""
    home = os.environ.get("GRAFANA")
    if not home: print("board_opens пропущен: нет GRAFANA"); return
    dash = json.load(open(f"{BOARD}/grafana.json")); import socket
    with Prometheus() as prom:
        began = time.time(); s = run(busy(prom.plan(), requires=NEED), threads=4, args=prom.flags)[0][0]; ended = time.time(); same("экспорт", lost(s), NONE)
        with socket.socket() as x: x.bind(("127.0.0.1", 0)); port = x.getsockname()[1]
        work = tempfile.mkdtemp(); os.makedirs(f"{work}/provisioning/datasources")
        json.dump({"apiVersion": 1, "datasources": [{"name": "Prometheus", "uid": "prom", "type": "prometheus", "access": "proxy", "isDefault": True, "url": f"https://localhost:{prom.port}", "jsonData": {"tlsAuthWithCACert": True, "timeInterval": "1s"}, "secureJsonData": {"tlsCACert": open(f"{prom.dir}/cert.pem").read()}}]}, open(f"{work}/provisioning/datasources/a.yaml", "w"))
        env = {**os.environ, "GF_SERVER_HTTP_ADDR": "127.0.0.1", "GF_SERVER_HTTP_PORT": str(port), "GF_PATHS_DATA": f"{work}/data", "GF_PATHS_LOGS": f"{work}/logs", "GF_PATHS_PLUGINS": f"{work}/plugins", "GF_PATHS_PROVISIONING": f"{work}/provisioning", "GF_AUTH_ANONYMOUS_ENABLED": "true", "GF_AUTH_ANONYMOUS_ORG_ROLE": "Admin", "GF_ANALYTICS_REPORTING_ENABLED": "false", "GF_ANALYTICS_CHECK_FOR_UPDATES": "false", "GF_PLUGINS_PREINSTALL_DISABLED": "true"}
        server = subprocess.Popen([f"{home}/bin/grafana", "server", "--homepath", home], env=env, stdout=open(f"{work}/log", "w"), stderr=subprocess.STDOUT)
        def api(path, body=None): return json.loads(urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode() if body else None, {"content-type": "application/json"}), timeout=20).read())
        try:
            for _ in range(600):
                try: api("/api/health"); break
                except OSError: time.sleep(0.1)
            made = api("/api/dashboards/import", {"dashboard": {**dash, "id": None}, "overwrite": True, "inputs": [], "folderUid": ""}); kept = api(f"/api/dashboards/uid/{made['uid']}")["dashboard"]
            same("ввезена", (made["imported"], len(kept["panels"])), (True, len(dash["panels"])))
            url = f"http://127.0.0.1:{port}/d/{made['uid']}?kiosk&from={int(began * 1000) - 2000}&to={int(ended * 1000) + 2000}&timezone=utc"; shot = os.environ.get("SHOT", f"{work}/board.png")
            def look(*args): return subprocess.run([os.environ.get("CHROMIUM", "chromium"), "--headless=new", "--no-sandbox", "--disable-gpu", f"--user-data-dir={work}/browser", "--window-size=1600,2600", "--virtual-time-budget=30000", *args, url], capture_output=True, text=True, timeout=240).stdout
            page = look("--dump-dom"); look(f"--screenshot={shot}")
            same("панели", [p["title"] for p in dash["panels"] if p["title"] not in page], [])
            same("пустых и с ошибкой", (page.count("No data"), page.count("Panel status error"), os.path.getsize(shot) > 50_000), (0, 0, True))
        finally: server.terminate(); server.wait()

@check
def names():
    """3.33: имена, единицы, виды и атрибуты в `otel-names.json` — ровно те, что движок шлёт."""
    want = json.load(open(f"{BOARD}/otel-names.json")); tel, flags, got, _ = otlp(); s = run(busy(tel), threads=4, args=flags)[0][0]
    sent, resource = {}, set()
    for r in got:
        for x in r.resource_metrics:
            resource |= set(attrs(x.resource))
            for m in (m for y in x.scope_metrics for m in y.metrics):
                kind = m.WhichOneof("data"); name, seen_attrs = {"exponential_histogram": "histogram"}.get(kind, kind), sent.setdefault(m.name, [None, None, set()])
                sent[m.name] = [name, m.unit, seen_attrs[2] | {k for p in getattr(m, kind).data_points for k in attrs(p)}]
    rows = {m["name"]: [m["kind"], m["unit"], set(m["attributes"])] for m in want["metrics"]}
    # Группы сверяет oracle/flow/check.py, имён узлов у цели стенда нет.
    for name in ("capacitylab.group.duration", "capacitylab.group.response", "dns.lookup.duration"): rows.pop(name) if name not in sent else None
    same("метрики", sent, rows); same("ресурс", {x for x in resource if not x.startswith("capacitylab.tag.")}, set(want["resource"]))

main()

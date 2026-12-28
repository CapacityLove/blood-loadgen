"""Готовность и описание сервера gRPC (4.9): ready.py ./loadgen [случаи]; окружение — как у check.py. Сервер — grpc-go, образец набора — protoc."""
import json, os, subprocess, sys, time, urllib.request
os.environ.setdefault("EDGE_DIR", os.environ.get("EDGE", ""))
import check as c
from check import B, EDGE, authored, check, load, peek, same, tmp, true
from google.protobuf import descriptor_pb2
TOKEN = "Bearer CANARY-49-secret"

def ask(path, body=b""): return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{c.ports['h1c']}{path}", data=body, method="POST"), timeout=10).read().decode()
def protoc():
    """Набор с импортами: свои файлы и google/type, как их пишет protoc."""
    import google.type
    common = os.path.dirname(list(google.type.__path__)[0]) + "/.."; root = f"{tmp}/ready"; os.makedirs(f"{root}/shop/v1", exist_ok=True)
    open(f"{root}/shop/v1/cart.proto", "w").write(c.SHOP + '\nservice Cart { rpc AddItem(Add) returns (Reply); rpc GetCart(Item) returns (stream Reply); rpc Talk(stream Item) returns (stream Reply); }')
    open(f"{root}/shop/v1/other.proto", "w").write('syntax = "proto3"; package shop.v1; import "shop/v1/cart.proto"; message Only { Item item = 1; } service Other { rpc Put(stream Only) returns (Item); }')
    subprocess.run([sys.executable, "-m", "grpc_tools.protoc", f"-I{root}", f"-I{common}", "--include_imports", f"--descriptor_set_out={root}/set.binpb", "shop/v1/other.proto"], check=True)
    return open(f"{root}/set.binpb", "rb").read()
def content(raw):
    s = descriptor_pb2.FileDescriptorSet.FromString(raw); placed = set()
    for f in s.file: true(f"{f.name}: зависимости раньше", set(f.dependency) <= placed); placed.add(f.name)
    return {f.name: (sorted(m.name for m in f.message_type), f.SerializeToString(deterministic=True)) for f in s.file}
def describe(url, *flags, token=None, code=0):
    r = subprocess.run(["bun", f"{EDGE}/cli/cli.ts", "grpc", "describe", url, *flags], capture_output=True, text=True, env={**os.environ, **({"TOKEN": token} if token else {})}, timeout=60)
    same(f"{flags}: код", (r.returncode, r.stderr[-300:] if r.returncode != code else ""), (code, "")); true("секрет не виден", "CANARY" not in r.stdout + r.stderr, r.stderr); return r

@check
def load_reflection():
    """v1 и одна v1alpha: файл равен набору protoc; одна служба — без лишних файлов; отказы словами."""
    want = protoc(); out = f"{tmp}/api.binpb"
    for version in ("v1", "v1alpha"):
        port = ask(f"/describe?version={version}", want); r = describe(f"http://127.0.0.1:{port}", "--out", out)
        same(f"{version}: набор", content(open(out, "rb").read()), content(want))
        same(f"{version}: печать", r.stdout.splitlines(), ["shop.v1.Cart: AddItem, GetCart (server stream), Talk (bidirectional stream)", "shop.v1.Other: Put (client stream)"])
        describe(f"http://127.0.0.1:{port}", "shop.v1.Cart", "--out", out); same(f"{version}: одна служба", set(content(open(out, "rb").read())), set(content(want)) - {"shop/v1/other.proto"})
        true("нет такой", "no service shop.v1.No" in describe(f"http://127.0.0.1:{port}", "shop.v1.No", code=1).stderr)
    from urllib.parse import quote
    port = ask(f"/describe?version=v1&token={quote(TOKEN)}", want)
    describe(f"http://127.0.0.1:{port}", "--metadata", "authorization=@TOKEN", token=TOKEN)
    for flags, token in ((["--metadata", "authorization=@TOKEN"], TOKEN + "x"), ([], None)):
        true("подсказка", "--metadata authorization=@TOKEN" in describe(f"http://127.0.0.1:{port}", *flags, token=token, code=1).stderr)
    true("выключена", "data/proto" in describe(f"http://127.0.0.1:{c.ports['grpc']}", code=1).stderr)
    describe("http://127.0.0.1:1", code=6)

def ran(port, service, timeout, threads=1, judged=True, **more):
    peek()
    step = authored("/grpc.health.v1.Health/Watch", "post", requestBody={"contentType": "application/grpc", "payload": {"service": "never"}}, **{"x-capacitylab-load": {"grpc": {"schema": "grpc.health.v1", "until": {"pointer": "/status", "equals": "NOT_SERVING"}}}}); step["successCriteria"] = []
    p = load(f"http://127.0.0.1:{port}", [step], workload={"ready": [{"grpc": {"source": "target", "service": service}, "timeout": timeout}]}, **more); true("requires", "rpc.grpc-health" in p["requires"], p["requires"])
    names = [f"{tmp}/ready.{x}" for x in ("json", "sum")]; json.dump(p, open(names[0], "w")); os.path.exists(names[1]) and os.remove(names[1]); at = time.time()
    r = subprocess.run([B, "run", "--plan", names[0], "--summary", names[1], "--run-id", "same", *(["--fail-on-slo"] if judged else [])], capture_output=True, text=True, env={**os.environ, "LOADGEN_LOCK": "off", "LOADGEN_THREADS": str(threads)}, timeout=120)
    return json.load(open(names[1])), r, time.time() - at

@check
def load_ready_rises():
    """Служба поднимается через 5 с: нагрузка начинается через 5–6 с, ошибок нет; проба — вспомогательный запрос."""
    for threads in (1, 4):
        for service in ("shop.v1.Cart", ""):
            port = ask("/health?after=5s"); at = time.time(); s, r, _ = ran(port, service, "30s", threads, False); took = time.time() - at
            true(f"{threads} {service!r}: ошибок нет", s.get("failures") is None and s["requests"] >= 10 and r.returncode == 0, (s.get("failures"), r.returncode, r.stderr[-600:]))
            true(f"{threads} {service!r}: пауза", 6.7 <= took < 9.5, took); rows = [a for a in s["auxiliary"] if a["purpose"] == "warmup"]
            true(f"{threads} {service!r}: пробы", 4 <= sum(a["requests"] for a in rows) <= 8, s["auxiliary"])

@check
def load_ready_never():
    """Не поднялась — `target_not_ready` через срок, без единого запроса нагрузки; нет службы или проверки — отказ сразу."""
    for threads in (1, 4):
        port = ask("/health?after=1ms"); time.sleep(0.1); s, r, took = ran(port, "never", "30s", threads)
        same(f"{threads}: итог", (r.returncode, s["target_stop"]["reason"], s["requests"]), (6, "not_ready", 0)); true(f"{threads}: срок", 28 <= took < 32, took)
        true(f"{threads}: причина", "target_not_ready" in r.stderr and "NOT_SERVING" in r.stderr, r.stderr[-600:]); got = peek(); true(f"{threads}: у сервера только пробы", got["calls"] == 0 and 28 <= got["checks"] <= 31, got)
        for port, service, why in ((port, "no.Such", "NOT_FOUND"), (c.ports["grpc"], "", "UNIMPLEMENTED")):
            s, r, took = ran(port, service, "30s", threads); same(f"{threads} {why}", (r.returncode, s["requests"]), (6, 0)); true(f"{threads} {why}: сразу", took < 2 and why in r.stderr, (took, r.stderr[-400:]))
    s, r, took = ran(1, "", "3s"); same("нет сервера", (r.returncode, s["requests"]), (6, 0)); true("ждали", 2 <= took < 4.5 and "UNAVAILABLE" in r.stderr, (took, r.stderr[-400:]))

if __name__ == "__main__":
    import letters
    letters.main("__main__")

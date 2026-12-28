"""gRPC без схемы (8.22): raw.py ./loadgen [случаи]; окружение — как у check.py. Сервер — grpc-go со своими кодеками, JSON и «байты как есть»."""
import base64, os, urllib.request
os.environ.setdefault("EDGE_DIR", os.environ.get("EDGE", ""))
import check as c
from check import authored, check, load, reasons, same, stat, threads

def server(): return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{c.ports['h1c']}/raw", data=b""), timeout=10).read().decode()
def raw(method, kind, body, payload, more=(), outputs={}, **grpc):
    return {**authored(f"/raw.Echo/{method}", "post", requestBody={"payload": payload}), "outputs": outputs, "successCriteria": [{"condition": x} for x in more], "x-capacitylab-load": {"grpc": {"codec": {"contentType": f"application/grpc+{kind}", "body": body}, **grpc}}}
FAST = ("--rps", "500", "--duration", "2s")

@check
def load_raw_json():
    """Тысяча вызовов с JSON: девять десятых удачны, прочие — `UNAVAILABLE` по имени."""
    step = raw("Json", "json", "json", {"Id": "$inputs.n"}, ["$response.body#/ok == true"])
    p = load(f"http://127.0.0.1:{server()}", [step], flags=FAST, workload={"inputs": {"w": {"n": {"kind": "counter", "start": 1}}}}, inputs={"n": {"type": "string"}})
    for _, s, *_ in threads(p): same("вызовов, коды, причины", (s["requests"], stat(s)["codes"], reasons(s)), (1000, {"OK": 900, "UNAVAILABLE": 100}, [{"grpc_unavailable": 100}]))

@check
def load_raw_bytes():
    """Байты с нулями возвращаются без изменений, и сжатые тоже; текст читается текстом."""
    want = base64.b64encode(bytes(range(256)) + b"\0\0").decode(); url = f"http://127.0.0.1:{server()}"
    for more in ({}, {"compression": "gzip"}):
        for _, s, *_ in threads(load(url, [raw("Bytes", "raw", "bytes", {"base64": want}, [f"$response.body#/base64 == '{want}'"], **more)], flags=("--rps", "20", "--duration", "1s"))): same(f"байты {more}", (s["requests"], reasons(s)), (20, []))
    for _, s, *_ in threads(load(url, [raw("Bytes", "raw", "text", "привет", ["$response.body == 'привет'"])], flags=("--rps", "5", "--duration", "1s"))): same("текст", (s["requests"], reasons(s)), (5, []))

@check
def load_raw_broken():
    """OK, но не JSON: `grpc_decode`, статус 0 его не прячет."""
    for _, s, *_ in threads(as_json(load(f"http://127.0.0.1:{server()}", [raw("Bytes", "raw", "text", "{not json", ["$response.body == 'x'"])], flags=("--rps", "5", "--duration", "1s")))): same("причина", (reasons(s), stat(s)["codes"]), ([{"grpc_decode": 5}], {"OK": 5}))
@check
def load_raw_unread():
    """Ответ никто не читает — ни условий, ни выходов: обещанный кодеком JSON всё равно проверен."""
    for said, want in (("{not json", [{"grpc_decode": 5}]), ('{"a":1}', [])):
        for _, s, *_ in threads(as_json(load(f"http://127.0.0.1:{server()}", [raw("Bytes", "raw", "text", said)], flags=("--rps", "5", "--duration", "1s")))): same(said, (s["requests"], reasons(s)), (5, want))
def as_json(p): p["workflows"][0]["program"]["steps"][0]["grpc"]["codec"] = "json"; return p

if __name__ == "__main__":
    import letters
    letters.main("__main__")

"""Путь LOAD/ → CLI → движок → цель: folder.py EDGE LOADGEN [accounts|files|iterations|external…]. Цель и сверка — здесь, на 1 и 4 потоках."""
import collections, hashlib, http.server, json, os, re, shutil, subprocess, sys, tempfile, threading
EDGE, ENGINE = map(os.path.abspath, sys.argv[1:3]); only = sys.argv[3:]; here = os.path.dirname(os.path.abspath(__file__)); tmp = tempfile.mkdtemp(); hits = []
class Target(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_POST(s):
        body = s.rfile.read(int(s.headers["content-length"])); hits.append((s.headers["content-type"], body)); text = json.dumps({"ok": True, "echo": body[:200].decode("latin-1")}).encode()
        s.send_response(200); s.send_header("content-type", "application/json"); s.send_header("content-length", str(len(text))); s.end_headers(); s.wfile.write(text)
    def log_message(s, *_): pass
class Server(http.server.ThreadingHTTPServer): request_queue_size = 512; daemon_threads = True
server = Server(("127.0.0.1", 0), Target); threading.Thread(target=server.serve_forever, daemon=True).start()
def run(folder, threads, *flags):
    hits.clear(); out = f"{tmp}/summary.json"; os.path.exists(out) and os.remove(out)
    done = subprocess.run(["bun", f"{EDGE}/cli/enterprise-cli.ts", "run", folder, "--target", f"http://127.0.0.1:{server.server_address[1]}", "--summary", out, *flags], cwd=tmp, capture_output=True, text=True, env={**os.environ, "CAPACITYLAB_ENGINE_BIN": ENGINE, "LOADGEN_THREADS": str(threads)})
    return done.returncode, done.stdout + done.stderr, open(out).read() if os.path.exists(out) else ""
def same(what, got, want):
    if got != want: raise AssertionError(f"{what}: {got!r}, а нужно {want!r}")
def ok(ran):
    if not ran[2]: raise AssertionError(f"код {ran[0]}: {ran[1][-600:]}")
    return ran

def accounts(n):
    """Пароли из файла: каждый логин один раз со своим паролем, паролей нет ни в выводе, ни в сводке; без файла — код 2."""
    rows = {f"user-{i:03}": f"pw-{hashlib.md5(str(i).encode()).hexdigest()[:10]}" for i in range(400)}; path = f"{tmp}/accounts.csv"
    with open(path, "w") as f: f.write("password,login\n" + "".join(f"{p},{u}\n" for u, p in rows.items()))
    os.chmod(path, 0o600); folder = f"{here}/load/accounts"
    code, out, summary = ok(run(folder, n, "--rps", "50", "--duration", "6s", "--secret-data", f"accounts={path}"))
    sent = [json.loads(b) for _, b in hits]; same("разных логинов", len({x["login"] for x in sent}), len(sent)); same("чужие пароли", [x for x in sent if rows[x["login"]] != x["password"]], [])
    if len(sent) < 280: raise AssertionError(f"входов мало: {len(sent)}")
    same("утечки", [p for p in rows.values() if p in out + summary], [])
    code, out, _ = run(folder, n, "--rps", "5", "--duration", "2s"); same("без файла", (code, "--secret-data accounts=" in out, len(hits)), (2, True, 0))

def write(name, readme, steps, inputs="", more=""):
    folder = f"{tmp}/{name}"; shutil.rmtree(folder, ignore_errors=True); os.makedirs(folder + "/data/photos")
    open(folder + "/README.md", "w").write(f'---\ncapacitylab: "load-folder/1"\napplication: "shop.example.com"\narazzo: "shop.arazzo.yaml"\nopenapi: {{kind: "none"}}\nsecrets: []\n{readme}---\nx\n')
    open(folder + "/shop.arazzo.yaml", "w").write(f'''arazzo: "1.1.0"
info: {{title: shop, version: "1"}}
sourceDescriptions: [{{name: shop, url: ./a.yaml, type: openapi}}]
workflows:
  - workflowId: buy
    summary: buy
    inputs: {{type: object, properties: {{{"photo: {}" if inputs else ""}}}}}
    steps:
      - stepId: send
        operationPath: "{{$sourceDescriptions.shop.url}}#/paths/~1send/post"
        successCriteria: [{{condition: "$statusCode == 200"}}]
{steps}
x-capacitylab-load:
  schema: capacitylab.workload-arazzo/1
  model: {more or "{kind: open, nominalRate: 2}"}
  mix: {{buy: 1}}
  objective: {{kind: none}}
  units: {{buy: {{one: order, many: orders}}}}
  correlation: {{loadRunIdHeader: x-capacitylab-load-run-id, profile: capacitylab_target_telemetry, traceContext: w3c}}
{inputs}''')
    return folder

def files(n):
    """100 файлов по маске: у цели каждый ровно три раза, байт в байт и со своим именем."""
    folder = write("files", 'data: {photos: {files: "data/photos/*.jpg"}}\n', '''        requestBody:
          contentType: multipart/form-data
          payload: [{name: photo, file: photos-1}, {name: title, value: x}]
          replacements: [{target: "/0/file", value: "$inputs.photo#/content"}]''', "  inputs: {buy: {photo: {kind: row, data: photos, order: sequential}}}\n")
    want = {}
    for i in range(100):
        data = os.urandom(1000 + i * 97); want[f"p{i:03}.jpg"] = hashlib.sha256(data).hexdigest(); open(f"{folder}/data/photos/p{i:03}.jpg", "wb").write(data)
    ok(run(folder, n, "--iterations", "300", "--rps", "100"))
    seen = collections.Counter()
    for kind, body in hits:
        edge = b"--" + re.search(r'boundary="?([^";]+)', kind)[1].encode(); head, _, data = body.split(edge)[1].partition(b"\r\n\r\n")
        seen[(re.search(rb'filename="([^"]+)"', head)[1].decode(), hashlib.sha256(data[:-2]).hexdigest())] += 1
    same("файлов", len(seen), 100); same("чужие байты", [k for k in seen if want[k[0]] != k[1]], []); same("по сколько раз", set(seen.values()), {3})

def iterations(n):
    """`--iterations`: начато ровно столько в открытой и закрытой модели."""
    body = '        requestBody: {contentType: application/json, payload: {v: 1}}'
    ok(run(write("open", "", body), n, "--iterations", "350", "--rps", "100")); same("открытая", len(hits), 350)
    ok(run(write("closed", "", body, more="{kind: closed, users: 10, maxRate: 200, rampUp: 1s}"), n, "--iterations", "150", "--duration", "10s")); same("закрытая", len(hits), 150)

def external(n):
    """Таблица вне плана: сама собой по размеру и сжатая — каждая строка один раз, значения и типы те же."""
    import gzip
    text = "id,name\n" + "".join(f'{i},"имя, {i}"\n' for i in range(100_500)); body = '        requestBody: {contentType: application/json, payload: {id: "$inputs.photo#/id", name: "$inputs.photo#/name"}}'
    for path, data in (("data/users.csv", text.encode()), ("data/users.csv.gz", gzip.compress(text.encode()))):
        folder = write("external", f"data: {{users: {{path: {path}, columns: {{id: integer}}}}}}\n", body, "  inputs: {buy: {photo: {kind: row, data: users, order: once}}}\n"); open(f"{folder}/{path}", "wb").write(data)
        ok(run(folder, n, "--iterations", "500", "--rps", "250")); sent = [json.loads(b) for _, b in hits]
        same("строк", len({x["id"] for x in sent}), 500); same("чужие", [x for x in sent if x["name"] != f"имя, {x['id']}"], [])

bad = 0
for case in (accounts, files, iterations, external):
    if only and case.__name__ not in only: continue
    for n in (1, 4):
        try: case(n); print(f"ok   {case.__name__} потоков {n}")
        except AssertionError as e: bad += 1; print(f"FAIL {case.__name__} потоков {n}: {e}")
shutil.rmtree(tmp); sys.exit(1 if bad else 0)

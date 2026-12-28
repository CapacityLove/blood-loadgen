"""Общее для стендов «папка LOAD/ → движок → сводка»: EDGE — рабочая копия сервиса, первый аргумент — движок."""
import json, os, subprocess, sys, tempfile
B, EDGE = os.path.abspath(sys.argv[1]), os.environ.get("EDGE", "/w/edge")
bad = 0
def same(what, got, want):
    global bad
    ok = got == want; bad += not ok; print("ok    " if ok else "ПРОВАЛ", what, "" if ok else f"\n  вышло {got}\n  ждали {want}", flush=True)
def done(): sys.exit(bad > 0)
def step(id, path=None, method="get", load=None, **x):
    path = path or "/" + id
    return {"stepId": id, "operationPath": "{$sourceDescriptions.shop.url}#/paths/" + path.replace("~", "~0").replace("/", "~1") + "/" + method, "successCriteria": [{"condition": "$statusCode == 200"}], **({"x-capacitylab-load": load} if load else {}), **x}
def types(inputs): return {k: {"type": "object"} if v.get("kind") in ("row", "pkce") else {"type": "integer"} if v.get("kind") == "random" else {"type": "string"} for k, v in inputs.items()}
def folder(steps, data={}, inputs={}, block={}, secrets=(), files={}, front={}, workflows=None):
    """Папка с одним сценарием `buy`; block — ключи `x-capacitylab-load` документа, files — ещё файлы."""
    d = tempfile.mkdtemp()
    head = {"capacitylab": "load-folder/1", "application": "shop.example.com", "arazzo": "shop.arazzo.yaml", "openapi": {"kind": "none"}, "data": data, "secrets": list(secrets), **front}
    open(d + "/README.md", "w").write("---\n" + json.dumps(head, ensure_ascii=False) + "\n---\nx\n")
    for name, text in files.items():
        os.makedirs(os.path.dirname(f"{d}/{name}"), exist_ok=True); open(f"{d}/{name}", "wb").write(text if isinstance(text, bytes) else text.encode())
    flows = workflows or [{"workflowId": "buy", **({"inputs": {"type": "object", "properties": types(inputs)}} if inputs else {}), "steps": steps}]
    ids = [w["workflowId"] for w in flows]
    load = {"schema": "capacitylab.workload-arazzo/1", "model": {"kind": "open", "nominalRate": 2}, "mix": {i: 1 for i in ids}, "objective": {"kind": "none"}, "units": {i: {"one": "order", "many": "orders"} for i in ids},
        **({"inputs": {"buy": inputs}} if inputs else {}), "correlation": {"loadRunIdHeader": "x-capacitylab-load-run-id", "profile": "capacitylab_target_telemetry", "traceContext": "w3c"}, **block}
    json.dump({"arazzo": "1.1.0", "info": {"title": "t", "version": "1"}, "sourceDescriptions": [{"name": "shop", "url": "./a.yaml", "type": "openapi"}], "workflows": flows, "x-capacitylab-load": load}, open(d + "/shop.arazzo.yaml", "w"), ensure_ascii=False)
    return d
def cli(*args, threads=1, env={}, public=False, timeout=240):
    return subprocess.run(["bun", f"{EDGE}/cli/{'cli' if public else 'enterprise-cli'}.ts", *args], env={**os.environ, "CAPACITYLAB_ENGINE_BIN": B, "LOADGEN_THREADS": str(threads), **env}, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=timeout)
def run(d, target, threads=1, *flags, env={}, timeout=240):
    """Сводка и весь вывод CLI. Своего вывода без сводки не прячет."""
    out = tempfile.mkdtemp() + "/s.json"
    p = cli("run", d, "--target", target, *flags, "--summary", out, threads=threads, env=env, timeout=timeout)
    if not os.path.exists(out): raise SystemExit((p.stdout[-3000:] + p.stderr[-3000:]) or f"код {p.returncode}")
    return json.load(open(out)), p.stdout + p.stderr
def check(d, *flags, env={}):
    p = cli("check", d, "--engine", "blood", *flags, public=True, env=env); return p.returncode, p.stdout + p.stderr

"""Общее для сверок протоколов не по HTTP: планы, запуск настоящих серверов, TCP-посредник с ошибками."""
import os, random, shutil, signal, socket, subprocess, sys, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../http"))
from stand import *

servers = []
def free():
    """Порт ниже временных: его не займёт чужое исходящее соединение."""
    while True:
        port = random.randrange(10000, 32000)
        with socket.socket() as s:
            try: s.bind(("127.0.0.1", port)); return port
            except OSError: pass
def up(cmd, port, name=None, user=None, env=None, cwd=None, wait=30):
    """Запускает сервер и ждёт порт. `user` — не от root (PostgreSQL)."""
    log = open(f"{tmp}/{name or os.path.basename(cmd[0])}.log", "ab")
    p = subprocess.Popen(cmd, stdout=log, stderr=log, stdin=subprocess.DEVNULL, start_new_session=True, user=user, group=user, extra_groups=[] if user else None, env={**os.environ, **(env or {})}, cwd=cwd or tmp)
    p.log = log.name; servers.append(p); ready(port, p, wait); return p
def ready(port, p=None, wait=30):
    end = time.time() + wait
    while time.time() < end:
        if p and p.poll() is not None: raise AssertionError(f"сервер не поднялся: {p.args[0]} код {p.returncode}: {open(p.log, errors='replace').read()[-400:]}")
        try: socket.create_connection(("127.0.0.1", port), 1).close(); return
        except OSError: time.sleep(.05)
    raise AssertionError(f"порт {port} не открылся")
def down(p):
    if p.poll() is None:
        os.killpg(p.pid, signal.SIGTERM)
        try: p.wait(10)
        except subprocess.TimeoutExpired: os.killpg(p.pid, signal.SIGKILL); p.wait()
def down_all():
    while servers: down(servers.pop())
def tidy(f):
    """Случай уносит за собой и серверы, и файлы: база данных на диске — десятки мегабайт."""
    def one():
        before = set(os.listdir(tmp))
        try: f()
        finally:
            down_all()
            for x in set(os.listdir(tmp)) - before:
                at = os.path.join(tmp, x); shutil.rmtree(at, ignore_errors=True) if os.path.isdir(at) else os.path.lexists(at) and os.remove(at)
    one.__name__, one.__doc__ = f.__name__, f.__doc__; return one
def alone():
    """Каталог прогона живёт столько же, сколько процесс; брошенные убитыми прогонами убирает следующий."""
    open(f"{tmp}/pid", "w").write(str(os.getpid())); home = os.path.dirname(tmp)
    for x in os.listdir(home) if os.environ.get("WORK") else []:
        try: pid = int(open(f"{home}/{x}/pid").read())
        except (OSError, ValueError): continue
        if not os.path.exists(f"/proc/{pid}"): shutil.rmtree(f"{home}/{x}", ignore_errors=True)
    for s in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT): signal.signal(s, lambda *_: sys.exit(1))
def leave(): down_all(); shutil.rmtree(tmp, ignore_errors=True)

def wop(id, protocol, value, method="CONNECT", **x):
    """Операция протокола: `value` — вычисляемые значения шага. Подпись строки не разбирается: ни глагол, ни скобки в ней ничего не значат."""
    return op(id=id, path=f"{id}/{{$inputs.n}}", method=method, protocol=protocol, body={"kind": "json", "value": value}, deploymentId=x.pop("target", "target"), **x)
def wstep(id, kind, wire=None, **x): return step(id=id, operation=id, wire={"kind": kind, **(wire or {})}, **x)
def wplan(kind, url, steps, endpoint=None, rate=10, dur=1, caps=(), flow_=None, extra_ops=(), extra_steps=(), **x):
    """`steps` — (имя, постоянная часть, значения, поля шага)."""
    ops = [wop(s[0], kind, s[2]) for s in steps]
    made = [wstep(s[0], kind, s[1], **(s[3] if len(s) > 3 else {})) for s in steps]
    return plan([flow([*made, *extra_steps], [ph(dur=dur, rate=rate)], **(flow_ or {}))], ops=[*ops, *extra_ops], target=url, endpoints={"target": {"protocol": kind, **(endpoint or {})}}, **({"requires": list(caps)} if caps else {}), **x)
def wire(s, id=None): return next(o for o in s["operations"] if id is None or o["operation"] == id)["wire"]
def oprow(s, id): return next(o for o in s["operations"] if o["operation"] == id)
def good(s, n):
    if (s.get("requests"), s.get("failed_rate")) != (n, 0): raise AssertionError(f"запросов {s.get('requests')} из {n}, доля провалов {s.get('failed_rate')}: {reasons(s)} {s.get('generator_errors')} {s.get('error')}")
def locked(p, names):
    """План, которому нужны секреты `names`."""
    return {**p, "requiredSecretEnv": list(names)}
def clean(p, *words, secrets, **x):
    """Прогон с секретами: ни одного из `words` в сводке и выводе."""
    keys = f"{tmp}/keys.json"; json.dump(secrets, open(keys, "w")); x["args"] = ("--secrets", keys, *x.get("args", ())); p = locked(p, secrets)
    s, code, out, err = runs(p, **x)[0]
    text = json.dumps(s) + out + err
    for w in words:
        if w in text: raise AssertionError("секрет попал в вывод")
    return s

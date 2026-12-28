"""`capacitylab-load-enterprise k8s` против настоящих etcd, apiserver, контроллеров и планировщика: check.py ДВИЖОК [случай…].
K8S — папка от oracle/k8s/get.sh, EDGE — рабочая копия edge; без них стенд пропускается. Узлы и kubelet — здешние: под исполняется
тем же движком в корне только для чтения, под 65532, с томами из объектов кластера. Сети кластера нет: NetworkPolicy, DNS и
`kubectl port-forward` этим стендом не проверены."""
import base64, os, shutil, signal, ssl, subprocess, sys, threading, time, urllib.error, urllib.request
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.join(HERE, "../http"))
from stand import *
K8S, EDGE = os.environ.get("K8S"), os.environ.get("EDGE")
if not K8S or not EDGE or not os.path.exists(f"{EDGE}/cli/k8s.ts"): print("пропуск: нужны K8S (oracle/k8s/get.sh) и EDGE"); sys.exit(0)
import yaml
versions = open(f"{K8S}/versions").read().split(); NEW = f"{K8S}/{versions[0]}"; API, NS = 16443, "perf"; os.chmod(tmp, 0o755); fakes = f"{tmp}/bin"; os.makedirs(fakes)
IMAGE = "registry.corp/loadgen:0.1.0"; ROOT = f"{tmp}/root"
if b"/ld-linux" in open(B, "rb").read(4096): subprocess.run(["bash", f"{HERE}/../../image/root.sh", B, ROOT], check=True); os.link(f"{ROOT}/usr/bin/capacitylab-engine", f"{ROOT}/loadgen")
else: os.makedirs(f"{ROOT}/proc"); os.makedirs(f"{ROOT}/etc"); shutil.copy(B, f"{ROOT}/loadgen")
for d in ("config", "key", "secrets", "tmp"): os.makedirs(f"{ROOT}/{d}", exist_ok=True)
os.chmod(f"{ROOT}/loadgen", 0o755); open(f"{ROOT}/etc/hosts", "w").close()

def api(method, path, body=None, kind="application/json"):
    r = urllib.request.Request(f"https://127.0.0.1:{API}{path}", method=method, data=None if body is None else json.dumps(body).encode(), headers={"authorization": "Bearer t", "content-type": kind})
    with urllib.request.urlopen(r, context=ssl._create_unverified_context(), timeout=20) as a: return json.load(a)
patch = lambda path, body: api("PATCH", path, body, "application/strategic-merge-patch+json")
pods = lambda: api("GET", f"/api/v1/namespaces/{NS}/pods")["items"]
def kubectl(*args, stdin=None): r = subprocess.run([f"{NEW}/kubectl", "--kubeconfig", f"{tmp}/kubeconfig", *args], input=stdin, capture_output=True, text=True, timeout=60); return r.returncode, r.stdout, r.stderr
def until(what, f, limit=60):
    end = time.time() + limit
    while not (x := f()):
        if time.time() > end: raise AssertionError(f"не дождались: {what}: {[(p['metadata']['name'], p['status'].get('phase'), p['spec'].get('nodeName')) for p in pods()]}")
        time.sleep(.1)
    return x

class Cluster:
    def __init__(self, version, nodes=0):
        self.dir = tempfile.mkdtemp(dir=tmp); self.run, self.box, self.over, self.pull, self.bound = [], {}, False, 0, {}; d = self.dir
        subprocess.run(["openssl", "genrsa", "-out", f"{d}/sa.key", "2048"], check=True, capture_output=True); open(f"{d}/tokens", "w").write('t,admin,1,"system:masters"\n')
        json.dump({"apiVersion": "v1", "kind": "Config", "current-context": "x", "clusters": [{"name": "x", "cluster": {"server": f"https://127.0.0.1:{API}", "insecure-skip-tls-verify": True}}], "users": [{"name": "x", "user": {"token": "t"}}], "contexts": [{"name": "x", "context": {"cluster": "x", "user": "x"}}]}, open(f"{tmp}/kubeconfig", "w"))
        self.start(f"{K8S}/etcd", "--data-dir", f"{d}/etcd", "--listen-client-urls=http://127.0.0.1:12379", "--advertise-client-urls=http://127.0.0.1:12379", "--listen-peer-urls=http://127.0.0.1:12380", "--initial-advertise-peer-urls=http://127.0.0.1:12380", "--initial-cluster=default=http://127.0.0.1:12380")
        self.start(f"{K8S}/{version}/kube-apiserver", "--etcd-servers=http://127.0.0.1:12379", f"--secure-port={API}", "--bind-address=127.0.0.1", "--advertise-address=10.99.0.1", "--endpoint-reconciler-type=none", f"--cert-dir={d}/certs", f"--token-auth-file={d}/tokens", "--authorization-mode=RBAC", f"--service-account-key-file={d}/sa.key", f"--service-account-signing-key-file={d}/sa.key", "--service-account-issuer=https://k", "--service-cluster-ip-range=10.96.0.0/16")
        def ready():
            try: return api("GET", "/api/v1/namespaces/default")
            except (OSError, urllib.error.URLError): return None
        self.wait(ready)
        # Самый строгий уровень проверки подов: разбор прав движка — тоже приёмка.
        api("POST", "/api/v1/namespaces", {"metadata": {"name": NS, "labels": {"pod-security.kubernetes.io/enforce": "restricted"}}})
        if not nodes: return
        conf = f"--kubeconfig={tmp}/kubeconfig"; self.start(f"{NEW}/kube-controller-manager", conf, "--leader-elect=false", "--controllers=*,-node-lifecycle-controller", f"--service-account-private-key-file={d}/sa.key"); self.start(f"{NEW}/kube-scheduler", conf, "--leader-elect=false")
        for i in range(nodes):
            n = f"node-{i}"; api("POST", "/api/v1/nodes", {"metadata": {"name": n, "labels": {"kubernetes.io/hostname": n}}}); size = {"cpu": "4", "memory": "8Gi", "pods": "20", "ephemeral-storage": "20Gi"}
            patch(f"/api/v1/nodes/{n}/status", {"status": {"capacity": size, "allocatable": size, "conditions": [{"type": "Ready", "status": "True", "reason": "k", "lastHeartbeatTime": "2026-01-01T00:00:00Z", "lastTransitionTime": "2026-01-01T00:00:00Z"}]}}); api("PATCH", f"/api/v1/nodes/{n}", {"spec": {"taints": None}}, "application/merge-patch+json")
        self.kubelet = threading.Thread(target=self.serve, daemon=True); self.kubelet.start()
    def start(self, *args): log = open(f"{self.dir}/{os.path.basename(args[0])}.log", "w"); self.run.append(subprocess.Popen(args, stdout=log, stderr=log, cwd=self.dir))
    def wait(self, f, limit=90):
        end = time.time() + limit
        while not f():
            if time.time() > end or any(p.poll() is not None for p in self.run): self.__exit__(); raise AssertionError("кластер не поднялся: " + "".join(open(f"{self.dir}/{n}").read()[-600:] for n in os.listdir(self.dir) if n.endswith(".log")))
            time.sleep(.2)
    def __enter__(self): return self
    def __exit__(self, *_):
        self.over = True
        for p, _ in self.box.values():
            if p.poll() is None: p.kill(); p.wait()
        for p in reversed(self.run): p.terminate(); p.wait(30)
        shutil.rmtree(f"{self.dir}/etcd", ignore_errors=True)
    # --- kubelet
    def serve(self):
        while not self.over:
            try:
                for pod in pods(): self.tend(pod)
            except (OSError, urllib.error.URLError) as e:
                if not self.over: print("   kubelet:", e, getattr(e, "read", lambda: b"")()[:300])
            time.sleep(.2)
    def state(self, pod, phase, **state): patch(f"/api/v1/namespaces/{NS}/pods/{pod['metadata']['name']}/status", {"status": {"phase": phase, "podIP": "127.0.0.1", "podIPs": [{"ip": "127.0.0.1"}], "containerStatuses": [{"name": "loadgen", "image": IMAGE, "imageID": "", "ready": phase == "Running", "restartCount": 0, "state": state}]}})
    def tend(self, pod):
        m = pod["metadata"]; uid = m["uid"]
        if "nodeName" not in pod["spec"]: return
        if uid not in self.box:
            if "deletionTimestamp" in m or pod["status"].get("phase") != "Pending": return
            if time.time() < self.bound.setdefault(uid, time.time()) + self.pull: return
            log = open(f"{self.dir}/{m['name']}.log", "w"); self.box[uid] = (self.launch(pod, log), log.name); self.state(pod, "Running", running={"startedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}); return
        p = self.box[uid][0]; code = p.poll()
        if code is None:
            if "deletionTimestamp" in m: p.kill()
            return
        if pod["status"]["phase"] == "Running": self.state(pod, "Succeeded" if code == 0 else "Failed", terminated={"exitCode": code & 255, "reason": "Completed" if code == 0 else "Error"})
        elif "deletionTimestamp" in m: api("DELETE", f"/api/v1/namespaces/{NS}/pods/{m['name']}", {"gracePeriodSeconds": 0})
    def launch(self, pod, log):
        spec = pod["spec"]; box = spec["containers"][0]; at = tempfile.mkdtemp(dir=self.dir); os.chmod(self.dir, 0o755); os.chmod(at, 0o755); binds = []
        for v in spec["volumes"]:
            d = f"{at}/{v['name']}"; os.makedirs(d)
            if "emptyDir" in v: os.chown(d, 65532, 65532); continue
            if "persistentVolumeClaim" in v: os.rmdir(d); shutil.copytree(self.volume, d); continue
            from_config = "configMap" in v; is_ = v["configMap"] if from_config else v["secret"]; o = api("GET", f"/api/v1/namespaces/{NS}/{'configmaps' if from_config else 'secrets'}/{is_['name'] if from_config else is_['secretName']}")
            texts = {k: x.encode() for k, x in o.get("data", {}).items()} if from_config else {}; coded = o.get("binaryData" if from_config else "data", {})
            for x in is_["items"]:
                # Как kubelet: файл — ссылка в служебную папку.
                real = f"{d}/..data/{x['path']}"; os.makedirs(os.path.dirname(real), exist_ok=True); open(real, "wb").write(texts[x["key"]] if x["key"] in texts else base64.b64decode(coded[x["key"]]))
                if not from_config: os.chown(real, 0, 65532); os.chmod(real, is_["defaultMode"])
                top = x["path"].split("/")[0]
                if not os.path.lexists(f"{d}/{top}"): os.symlink(f"..data/{top}", f"{d}/{top}")
        for x in box["volumeMounts"]: binds.append(f"mount --bind {at}/{x['name']}/{x.get('subPath', '')} {ROOT}{x['mountPath']}" + (f" && mount -o remount,bind,ro {ROOT}{x['mountPath']}" if x.get("readOnly") else ""))
        names = " ".join(s["metadata"]["name"] for s in api("GET", f"/api/v1/namespaces/{NS}/services")["items"] if s["metadata"]["name"].startswith("loadgen-")); open(f"{at}/hosts", "w").write(f"127.0.0.1 localhost {names}\n")
        run = f"hostname {pod['metadata']['name']} && mount --bind {ROOT} {ROOT} && {' && '.join(binds)} && mount --bind {at}/hosts {ROOT}/etc/hosts && mount -t proc proc {ROOT}/proc && mount -o remount,bind,ro {ROOT} && exec chroot --userspec=65532:65532 --groups=65532 {ROOT} /loadgen \"$@\""
        return subprocess.Popen(["unshare", "-m", "-u", "sh", "-c", run, "sh", *box["args"]], stdout=log, stderr=log, env={"PATH": os.environ["PATH"], "LOADGEN_THREADS": "1"})
    def log(self, end): return next((open(f"{self.dir}/{n}").read() for n in os.listdir(self.dir) if n.endswith(f"{end}.log")), "")

def cli(*args, **env):
    r = subprocess.run(["bun", f"{EDGE}/cli/enterprise-cli.ts", *args], cwd=tmp, capture_output=True, text=True, timeout=120, env={"PATH": f"{fakes}:{os.environ['PATH']}", "HOME": tmp, "CAPACITYLAB_ENGINE_BIN": os.path.abspath(B), **env}); return r.returncode, r.stdout, r.stderr
def folder(name, secret=False, table=0):
    f = f"{tmp}/{name}"
    if os.path.exists(f): return f
    code, o, e = cli("init", f, "--app", "corp"); same("init", code, 0); readme = open(f"{f}/README.md").read()
    if secret: readme = readme.replace("secrets: []", "secrets: [API_TOKEN]")
    if table:
        os.makedirs(f"{f}/data"); open(f"{f}/data/users.csv", "w").write("id,name\n" + "".join(f"{i},{'x' * 50}\n" for i in range(table))); readme = readme.replace("\n---\n", "\ndata: {users: {path: data/users.csv, external: true}}\n---\n", 1)
    open(f"{f}/README.md", "w").write(readme); return f
def printed(load, parts, *more, rate=60, seconds=6):
    code, o, e = cli("k8s", load, "--target", f"http://127.0.0.1:{port}", "--rps", str(rate), "--duration", f"{seconds}s", "--image", IMAGE, "--parts", str(parts), "--namespace", NS, *more)
    if code: raise AssertionError((code, e[-600:]))
    first = next(yaml.safe_load_all(o)); return o, first.get("runId") or first["metadata"]["name"].removeprefix("loadgen-"), e

@check
def dry_run():
    """`kubectl apply --dry-run=server` на трёх последних версиях, чарт — те же объекты, значения секрета в тексте нет."""
    plain, _, _ = printed(folder("LOAD"), 5); wide, _, said = printed(folder("SECRET", True), 3, "--secret", "shop", "--allow-same-node", "--keep-sidecar", "--node-selector", "pool=load"); big = folder("BIG", table=8000)
    middle, _, said = printed(big, 2); same("больше 250 КиБ", "--server-side" in said, True)
    code, o, e = cli("k8s", folder("HUGE", table=40000), "--target", "http://127.0.0.1:1", "--image", IMAGE, "--parts", "2"); same("2 МиБ без тома", (code, o, "--plan-volume" in e), (2, "", True))
    volume, _, _ = printed(folder("HUGE"), 2, "--plan-volume", "plans")
    for args in ((folder("LOAD"), 5), (folder("SECRET"), 3, "--secret", "shop", "--allow-same-node", "--keep-sidecar", "--node-selector", "pool=load"), (big, 2), (folder("HUGE"), 2, "--plan-volume", "plans")):
        values, _, _ = printed(*args, "--values"); open(f"{tmp}/values.yaml", "w").write(values); mine = list(yaml.safe_load_all(printed_from(yaml.safe_load(values))))
        r = subprocess.run([f"{K8S}/helm", "template", "x", f"{EDGE}/enterprise/chart", "-f", f"{tmp}/values.yaml"], capture_output=True, text=True); same("чарт", r.returncode, 0) if not r.returncode else print("  ", r.stderr[-500:])
        order = lambda rows: sorted(rows, key=lambda o: (o["kind"], o["metadata"]["name"])); same("чарт и команда", order([x for x in yaml.safe_load_all(r.stdout) if x]), order(mine))
    for v in versions:
        with Cluster(v):
            for name, text in (("обычный", plain), ("с секретом", wide), ("том", volume)): code, o, e = kubectl("apply", "--dry-run=server", "-f", "-", stdin=text); same(f"{v} {name}", (code, e), (0, "")); print("  ", v, name, len(o.splitlines()), "объектов")
            same(f"{v} большой", kubectl("apply", "--server-side", "--dry-run=server", "-f", "-", stdin=middle)[0], 0); same(f"{v} большой без --server-side", kubectl("apply", "--dry-run=server", "-f", "-", stdin=middle)[0], 1)
def printed_from(values):
    code = "import { k8sYaml } from './cli/k8s.ts'; process.stdout.write(k8sYaml(JSON.parse(await Bun.stdin.text())))"
    return subprocess.run(["bun", "-e", code], cwd=EDGE, input=json.dumps(values), capture_output=True, text=True, check=True).stdout

def result(cluster, id, *more, cut=False):
    """`k8s-result`; доставка к поду — подмена, `get` — настоящий. Пока под не запущен, port-forward молчит; cut — второе соединение ведёт в никуда."""
    open(f"{fakes}/kubectl", "w").write(f"""#!/bin/bash
k="{NEW}/kubectl --kubeconfig {tmp}/kubeconfig"
case " $* " in *" port-forward "*)
  while [ "$($k -n {NS} get pods -l capacitylab.dev/run={id},capacitylab.dev/role=coordinator -o 'jsonpath={{.items[0].status.phase}}')" = Pending ]; do sleep .5; done
  echo x >> {tmp}/{id}.forwards; [ {int(cut)} = 1 ] && [ $(wc -l < {tmp}/{id}.forwards) = 2 ] && {{ echo "Forwarding from 127.0.0.1:1 -> 7443"; exec sleep 60; }}
  echo "Forwarding from 127.0.0.1:7443 -> 7443"; exec sleep 60 ;; *" logs "*) exec cat {cluster.dir}/loadgen-{id}-coordinator-*.log ;; esac
exec {NEW}/kubectl --kubeconfig {tmp}/kubeconfig "$@"
"""); os.chmod(f"{fakes}/kubectl", 0o755); return cli("k8s-result", id, "--namespace", NS, *more)
@check
def three_nodes():
    """Три узла: 3 части → сводка (с секретом и таблицей), 4 → «3 of 4» и отказ, удалённый под — part_lost без нового пода."""
    parts = lambda id: [p for p in pods() if p["metadata"]["labels"].get("capacitylab.dev/run") == id and p["metadata"]["labels"]["capacitylab.dev/role"] == "part"]
    with Cluster(versions[0], nodes=3) as c:
        api("POST", f"/api/v1/namespaces/{NS}/secrets", {"metadata": {"name": "shop"}, "stringData": {"API_TOKEN": "s3cr3t-value", "OTHER": "not-for-us"}})
        for load, more in ((folder("SECRET", True), ["--secret", "shop"]), (folder("BIG"), [])):
            text, id, _ = printed(load, 3, *more); same("значения нет", "s3cr3t" in text, False); reqs.clear(); code, o, e = kubectl("apply", "--server-side", "-f", "-", stdin=text); same("apply", (code, e), (0, ""))
            code, o, e = result(c, id, "--summary", f"{tmp}/{id}.json"); s = json.load(open(f"{tmp}/{id}.json")) if code == 0 else print(o, e, c.log("part-0")); same("k8s-result", code, 0)
            same("запросы", (s["requests"], len([r for r in reqs])), (360, 360)); same("узлы разные", len({p["spec"]["nodeName"] for p in parts(id)}), 3); same("из журнала", json.loads(next(l for l in c.log("coordinator-" + next(p["metadata"]["name"] for p in pods() if p["metadata"]["labels"].get("capacitylab.dev/run") == id and "coordinator" in p["metadata"]["name"]).split("-")[-1]).splitlines() if "capacitylab.summary/2" in l)), s)
            until("Job частей", lambda: api("GET", f"/apis/batch/v1/namespaces/{NS}/jobs/loadgen-{id}-part")["status"].get("succeeded") == 3); until("Job координатора", lambda: api("GET", f"/apis/batch/v1/namespaces/{NS}/jobs/loadgen-{id}-coordinator")["status"].get("succeeded") == 1)
            kubectl("-n", NS, "delete", "job,service,configmap,secret,networkpolicy", "-l", f"capacitylab.dev/run={id}"); until("убрано", lambda: not pods())
        text, id, _ = printed(folder("LOAD"), 4, "--join-timeout", "15s"); reqs.clear(); kubectl("apply", "-f", "-", stdin=text); code, o, e = result(c, id); print("  ", e.strip()[-160:]); same("не хватило узла", (code != 0, "3 of 4" in e, len(reqs)), (True, True, 0))
        # Узел освободился — четвёртый под поднимается, никого не застаёт и уходит без нагрузки.
        until("части ушли", lambda: all(p["status"]["phase"] == "Failed" for p in parts(id)) and len(parts(id)) == 4, 60); same("нагрузки не было", len(reqs), 0); kubectl("-n", NS, "delete", "job", "-l", f"capacitylab.dev/run={id}"); until("убрано", lambda: not pods())
        text, id, _ = printed(folder("LOAD"), 4, "--allow-same-node", seconds=3); kubectl("apply", "-f", "-", stdin=text); code, o, e = result(c, id, "--summary", f"{tmp}/{id}.json"); same("на одном узле", (code, json.load(open(f"{tmp}/{id}.json"))["warnings"][0]["code"]), (0, "machines_shared")); same("названо", "machines_shared" in o, True); kubectl("-n", NS, "delete", "job", "-l", f"capacitylab.dev/run={id}"); until("убрано", lambda: not pods())
        text, id, _ = printed(folder("LOAD"), 3, seconds=20); reqs.clear(); kubectl("apply", "-f", "-", stdin=text); until("нагрузка", lambda: len(reqs) > 100); victim = parts(id)[1]["metadata"]["name"]; kubectl("-n", NS, "delete", "pod", victim, "--wait=false"); code, o, e = result(c, id, "--summary", f"{tmp}/{id}.json"); s = json.load(open(f"{tmp}/{id}.json"))
        same("part_lost", (code != 0, s["generator_abort"], len([p for p in s["parts"] if "lost_at_s" in p])), (True, {"exit_code": 1, "reason": "part_lost"}, 1)); print("   код", code, "|", o.strip().splitlines()[0]); time.sleep(3); left = {p["metadata"]["name"]: p["status"]["phase"] for p in parts(id)}; print("  ", left); same("нового пода нет", (len(left) <= 3, "Pending" in left.values() or "Running" in left.values()), (True, False))
@check
def slow_image():
    """Образ едет на узлы 40 с, посреди прогона соединение один раз рвётся: `k8s-result` ждёт, пока Job координатора не кончился, и отдаёт сводку."""
    with Cluster(versions[0], nodes=2) as c:
        c.pull = 40; text, id, _ = printed(folder("LOAD"), 2, seconds=20); reqs.clear(); kubectl("apply", "-f", "-", stdin=text); began = time.time()
        code, o, e = result(c, id, "--summary", f"{tmp}/{id}.json", cut=True); print("  ", round(time.time() - began), "с", e.strip()[:600])
        same("k8s-result", (code, "left no summary" in e, "its Job is not over" in e), (0, False, True)); same("запросы", (json.load(open(f"{tmp}/{id}.json"))["requests"], len(reqs)), (1200, 1200)); same("дольше 60 с", time.time() - began > 60, True)
        same("обрыв был", len(open(f"{tmp}/{id}.forwards").readlines()) >= 3, True)
main(sys.argv[2:])

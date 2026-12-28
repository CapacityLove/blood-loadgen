#!/bin/bash
# Много звонков сразу, движки по очереди (ENGINES="go bl"): load.sh BLOOD GO СТЕНД ЗВОНКОВ… Генератору ядра 0-3, стенду остальные.
B=$1; G=$2; STAND=$3; shift 3; HERE=$(cd "$(dirname "$0")" && pwd); D=/tmp/calls; P=19500; C=${CORES:-0-3}
[ -f $D/cert.pem ] || { echo "сначала run.sh"; exit 1; }; ulimit -n 200000
LISTEN_ADDR=127.0.0.1:$((P + 1)) TLS_CERT_FILE=$D/cert.pem TLS_KEY_FILE=$D/cert.key taskset -c 4-15 $STAND 2> $D/load-stand.log & T=$!; trap 'kill $T' EXIT; sleep 1
python3 "$HERE/plans.py" $D/load $P 127.0.0.1
for n in "$@"; do for e in ${ENGINES:-go bl}; do
  bin=$([ $e = go ] && echo $G || echo $B)
  SSL_CERT_FILE=$D/ca.pem GOMAXPROCS=4 LOADGEN_THREADS=4 taskset -c $C timeout -k 1 50 python3 - $bin run --plan $D/load/load-$n.json --summary $D/load/$n.$e.sum --ca-cert $D/ca.pem <<'Y'
import json, resource, subprocess, sys
r = subprocess.run(sys.argv[1:], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
u = resource.getrusage(resource.RUSAGE_CHILDREN)
f = sys.argv[sys.argv.index("--summary") + 1]
try: s = json.load(open(f))
except Exception as e: sys.exit(f"{f}: {e} {r.stderr[-300:]}")
m, v = s["media"], s["voice"]
secs = m["participants"] * 10.1
print(f"{f.split('/')[-1]:12} код {r.returncode} звонков {m['participants']} готово {v['completed']} провалы {v.get('failed') or 0} реплика {v['turn_ms']['med']:.0f}/{v['turn_ms']['p95']:.0f}/{v['turn_ms'].get('p99', 0):.0f} мс "
      f"соединение {m['connect_ms']['med']:.0f}/{m['connect_ms']['p95']:.0f} потери {m['loss']} джиттер {m['jitter_ms']} CPU {u.ru_utime + u.ru_stime:.1f} с = {(u.ru_utime + u.ru_stime) / secs * 100:.2f}% ядра на звонок, память {u.ru_maxrss // 1024} МБ")
Y
done; done

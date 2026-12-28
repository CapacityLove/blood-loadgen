#!/bin/bash
# The CLI plays a new scenario with this engine: tools/smoke.sh LOADGEN "COMMAND OF THE CLI"
set -euo pipefail
export CAPACITYLAB_ENGINE_BIN=$1; cli=$2; cd "$(mktemp -d)"
$cli echo --port 8099 > /dev/null 2>&1 & trap 'kill $!' EXIT
for _ in $(seq 20); do curl -fs http://127.0.0.1:8099/ > /dev/null && break; sleep 1; done
$cli init LOAD > /dev/null
$cli local run LOAD --target http://127.0.0.1:8099 --smoke --debug
$cli local run LOAD --target http://127.0.0.1:8099 --rps 20 --duration 10s --report report.html 2>&1 | tee out || true
grep -q 'Done: 200 reqs.* errors=0.00%' out && test -s report.html

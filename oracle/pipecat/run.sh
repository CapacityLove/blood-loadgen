#!/bin/bash
# Звонки живому Pipecat: run.sh BLOOD GO SFU PYTHON [план…]. PYTHON — из окружения с `pip install "pipecat-ai[webrtc]" fastapi uvicorn websockets`.
B=$1; G=$2; SFU=$3; PY=$4; shift 4; HERE=$(cd "$(dirname "$0")" && pwd)
export CALLS_DIR=${CALLS_DIR:-/tmp/calls-pc} CALLS_PORT=${CALLS_PORT:-27000}; D=$CALLS_DIR; mkdir -p $D
# Агент ждёт сертификат, который выпускает calls/run.sh.
(until [ -f $D/cert.pem ]; do sleep .1; done; sleep .2; exec env LOGURU_LEVEL=${LOG:-WARNING} $PY "$HERE/agent.py" $((CALLS_PORT + 6)) $D/cert.pem $D/cert.key $SPEECH $RECORDS) > $D/pipecat.log 2>&1 & A=$!
trap 'curl -sk https://localhost:$((CALLS_PORT + 6))/stats; echo; pkill -9 -P $A; kill -9 $A 2>/dev/null' EXIT
[ -f $D/cert.pem ] || (bash "$HERE/../calls/run.sh" $B $G $SFU /bin/false none >/dev/null 2>&1)
for i in $(seq 60); do curl -sk -o /dev/null https://localhost:$((CALLS_PORT + 6))/stats && break; sleep .5; done
bash "$HERE/../calls/run.sh" $B $G $SFU /bin/false ${@:-pc-call pc-turns pc-greet pc-bye pc-barge pc-mute pc-relay pc-relay-tls}

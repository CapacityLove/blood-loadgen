#!/bin/bash
# Звонки через настоящий livekit-server: livekit.sh BLOOD GO SFU АГЕНТ LIVEKIT [план…]. SFU здесь только фасад с TLS и токенами,
# АГЕНТ — `go build` в capacitylab-edge/stand/ws. TCP=true — как stand/livekit: звук только по TCP. Тогда агент начинает слышать
# через ~1 с и короткую первую реплику может пропустить у обоих движков: load-lk против load-lk-late. Каждому прогону свой CALLS_PORT.
B=$1; G=$2; SFU=$3; AGENT=$4; LK=$5; shift 5; HERE=$(cd "$(dirname "$0")" && pwd)
export CALLS_DIR=${CALLS_DIR:-/tmp/calls-lk} CALLS_PORT=${CALLS_PORT:-29000}; D=$CALLS_DIR; P=$CALLS_PORT; mkdir -p $D
export LIVEKIT_API_KEY=stand LIVEKIT_API_SECRET=$(openssl rand -hex 24) LIVEKIT_ADDR=127.0.0.1:$((P + 40)) AGENT_STAND=http://127.0.0.1:$((P + 41))
IP=${CALLS_IP:-$(hostname -I | tr " " "\n" | grep -m1 "\.")}
(umask 077; cat > $D/lk.yaml <<C
port: $((P + 40))
bind_addresses: [127.0.0.1]
rtc: {node_ip: $IP, use_external_ip: false, force_tcp: ${TCP:-false}, tcp_port: $((P + 42)), port_range_start: 20000, port_range_end: 24000}
keys: {$LIVEKIT_API_KEY: $LIVEKIT_API_SECRET}
logging: {level: info}
C
)
$LK --config $D/lk.yaml > $D/livekit.log 2>&1 & A=$!
SSL_CERT_FILE=$D/ca.pem LISTEN_ADDR=127.0.0.1:$((P + 41)) LIVEKIT_URL=wss://localhost:$P $AGENT > $D/agent.log 2>&1 & A="$A $!"
trap 'kill $A' EXIT; sleep 1.5
# KILL_AFTER=СЕКУНД — сервер умирает посреди звонков.
[ -n "$KILL_AFTER" ] && (sleep $KILL_AFTER; kill -9 ${A% *}) &
bash "$HERE/run.sh" $B $G $SFU /bin/false ${@:-lk-call lk-turns lk-early lk-short lk-denied lk-host room-speech room-tone room-camera room-server room-none room-refresh}

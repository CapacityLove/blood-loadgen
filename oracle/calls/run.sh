#!/bin/bash
# Сверка звонков с движком Go: run.sh BLOOD GO SFU СТЕНД [план…]. SFU собирается из этой папки внутри модуля движка Go,
# СТЕНД — capacitylab-edge/stand/voice. Оба движка звонят одним целям одновременно, сводки сравнивает compare.py.
B=$1; G=$2; SFU=$3; STAND=$4; shift 4; HERE=$(cd "$(dirname "$0")" && pwd)
D=${CALLS_DIR:-/tmp/calls}; P=${CALLS_PORT:-19300}; mkdir -p "$D"; find "$D" -maxdepth 1 -type f \( -name '*.json' -o -name '*.out' -o -name '*.code' -o -name '*.err' \) -delete
if [ ! -f $D/cert.pem ]; then
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout $D/ca.key -out $D/ca.pem -days 30 -subj /CN=calls-ca 2>/dev/null
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout $D/cert.key -out $D/cert.csr -subj /CN=localhost 2>/dev/null
  openssl x509 -req -in $D/cert.csr -CA $D/ca.pem -CAkey $D/ca.key -CAcreateserial -days 30 -out $D/cert.pem -extfile <(printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth') 2>/dev/null
fi
# TURN — на внешнем адресе машины: с петли ответ пришёл бы с другого адреса.
IP=${CALLS_IP:-$(hostname -I | tr " " "\n" | grep -m1 "\.")}
export SPEECH=${SPEECH:-$HERE/../../../src/stand/voice/clips/speech.ogg}
$SFU $P $D/cert.pem $D/cert.key 2> $D/sfu.log & PIDS=$!
$SFU turn $IP $((P + 9)) $((P + 10)) $D/cert.pem $D/cert.key 2> $D/turn.log & PIDS="$PIDS $!"
stand() { local at=$1; shift; env LISTEN_ADDR=127.0.0.1:$((P + at)) TLS_CERT_FILE=$D/cert.pem TLS_KEY_FILE=$D/cert.key "$@" $STAND 2> $D/stand$at.log & PIDS="$PIDS $!"; }
stand 1; stand 2 TURN_URLS="turn:$IP:$((P + 9))?transport=udp" TURN_USERNAME=u TURN_CREDENTIAL=p; stand 3; stand 4
$SFU hop $((P + 5)) $((P + 2)) $D/cert.pem $D/cert.key 2> $D/hop.log & PIDS="$PIDS $!"
trap 'kill $PIDS' EXIT; sleep 1
profile() { curl -s --cacert $D/ca.pem -X PUT https://localhost:$((P + $1))/__control -d "$2" >/dev/null; }
profile 3 '{"response_delay_ms":80,"speech_ms":600,"no_audio":true}'; profile 4 '{"response_delay_ms":80,"speech_ms":600,"close_after_ms":2500}'
python3 "$HERE/plans.py" $D/plans $P $IP
# Сигналинг в Go идёт через системные корни: --ca-cert до него не доходит.
one() { SSL_CERT_FILE=$D/ca.pem timeout -k 1 ${LIMIT:-60} "$1" run --plan $D/plans/$3.json --summary $D/$3.$2.json --ca-cert $D/ca.pem > $D/$3.$2.out 2> $D/$3.$2.err; echo $? > $D/$3.$2.code; }
export -f one; export D LIMIT
NAMES=${@:-$(cd $D/plans && ls *.json | grep -vE '^(load|pc)-' | sed 's/.json//')}
all() { printf '%s\n' $NAMES | xargs -P ${CALLS_JOBS:-50} -I{} bash -c 'one "$0" "$1" "$2"' "$1" $2 {}; }
all "$G" go & A=$!; all "$B" bl & wait $A $!
python3 "$HERE/compare.py" $D

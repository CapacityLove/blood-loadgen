#!/bin/bash
# Сквозная сверка с движком Go: run.sh BLOOD GO [план…]. Планы независимы и идут одновременно, у каждого движка своя цель.
# Несколько стендов на одной машине разводят E2E_DIR (папка и приставка файлов) и E2E_PORT (цели на нём и на следующем,
# TLS + 100, + 200 и + 300); E2E_ENGINE — исходники движка Go, E2E_JOBS — сколько планов сразу.
B=$1; G=$2; shift 2; export LOADGEN_THREADS=${LOADGEN_THREADS:-1}; HERE=$(cd "$(dirname "$0")" && pwd)
D=${E2E_DIR:-/tmp/e2e}; PORT=${E2E_PORT:-19001}; ENGINE=${E2E_ENGINE:?нужен путь к generator/engine}
mkdir -p "$D"; find "$D" -type f \( -name '*.json' -o -name '*.out' -o -name '*.code' -o -name '*.err' \) -delete
if [ ! -x $D-target ] || [ "$HERE/target.go" -nt $D-target ]; then
  mkdir -p $ENGINE/cmd/e2etarget-$PORT && cp "$HERE/target.go" $ENGINE/cmd/e2etarget-$PORT/main.go && (cd $ENGINE && go build -o $D-target ./cmd/e2etarget-$PORT) || exit 1
fi
C=$D-cert
if [ ! -f $C.pem ]; then
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout $D-ca.key -out $D-ca.pem -days 30 -subj /CN=e2e-ca 2>/dev/null
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout $C.key -out $C.csr -subj /CN=localhost 2>/dev/null
  openssl x509 -req -in $C.csr -CA $D-ca.pem -CAkey $D-ca.key -CAcreateserial -days 30 -out $C.pem -extfile <(printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth,clientAuth') 2>/dev/null
fi
[ -f $D-self.pem ] || openssl req -x509 -newkey rsa:2048 -nodes -keyout $D-self.key -out $D-self.pem -days 30 -subj /CN=elsewhere.test 2>/dev/null
echo '{"OTLP_KEY":"k1"}' > $D-secrets; chmod 600 $D-secrets
PB=$((PORT + 1))
$D-target $PORT $C.pem $D-self.pem 2>/dev/null & T1=$!; $D-target $PB $C.pem $D-self.pem 2>/dev/null & T2=$!; trap 'kill $T1 $T2' EXIT
up() { local i; for i in $(seq 40); do curl -s -m 1 -o /dev/null "localhost:$1/ok" && return; sleep .1; done; echo "СБОЙ стенда: цель на $1 не отвечает (порт занят?)"; exit 1; }
up $PORT; up $PB; kill -0 $T1 $T2 || { echo "СБОЙ стенда: порты $PORT или $PB заняты"; exit 1; }
python3 "$HERE/plans.py" $D/go $PORT g; python3 "$HERE/plans.py" $D/bl $PB b; sleep .5
one() { timeout -k 1 ${LIMIT:-150} "$1" run --plan $D/$2/$3.json --summary $D/$3.$2.json --ca-cert $D-ca.pem --client-cert $D-cert.pem --client-key $D-cert.key --secrets $D-secrets > $D/$3.$2.out 2> $D/$3.$2.err; echo $? > $D/$3.$2.code; }
export -f one; export D LIMIT
NAMES=${@:-$(cd $D/go && ls *.json | sed 's/.json//')}
all() { printf '%s\n' $NAMES | xargs -P ${E2E_JOBS:-100} -I{} bash -c 'one "$0" "$1" "$2"' "$1" $2 {}; }
all "$G" go & P1=$!
sleep 1.5 # старт десятков процессов разом сам даёт задержку в первые 50 мс
all "$B" bl & wait $P1 $!
curl -s localhost:$PORT/otlp/report > $D/report.go; curl -s localhost:$PB/otlp/report > $D/report.bl; kill -0 $T1 $T2 || { echo "СБОЙ стенда: цель умерла"; exit 1; }
THREADS=$LOADGEN_THREADS python3 "$HERE/compare.py" $D

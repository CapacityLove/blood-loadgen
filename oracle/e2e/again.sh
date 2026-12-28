#!/bin/bash
# Один план много раз подряд и рядом: again.sh BLOOD ПЛАН СКОЛЬКО ПОТОКОВ — ловит редкие зависания.
D=$(mktemp -d); for i in $(seq $3); do ( LOADGEN_THREADS=$4 timeout -s ABRT ${LIMIT:-40} $1 run --plan $2 --summary $D/$i.json --ca-cert /tmp/e2e-ca.pem 2>$D/$i.err | tail -1 > $D/$i.out; echo "код ${PIPESTATUS[0]} $(cut -c60-140 $D/$i.out) $(tail -c 200 $D/$i.err)" ) & done; wait

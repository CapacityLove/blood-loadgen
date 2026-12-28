#!/bin/bash
# Go против Blood на одном и на нескольких потоках, всё одновременно: threads3.sh BLOOD GO ПОТОКОВ [план…]. Цель и сертификаты — от run.sh (E2E_BASE = его E2E_DIR).
B=$1; G=$2; N=$3; shift 3; HERE=$(cd "$(dirname "$0")" && pwd); D=${E2E_DIR:-/tmp/e2e3}; P0=${E2E_PORT:-19011}; R=${E2E_BASE:-/tmp/e2e}; C=$R-cert.pem
mkdir -p $D; rm -rf ${D:?}/*; echo '{"OTLP_KEY":"k1"}' > $D/secrets; chmod 600 $D/secrets; T=""
i=0; for who in go one many; do
  $R-target $((P0+i)) $C $R-self.pem 2>/dev/null & T="$T $!"
  python3 "$HERE/plans.py" $D/$who.plans $((P0+i)) $who; i=$((i+1)); done
trap 'kill $T' EXIT; sleep .5
one() { timeout -k 1 ${LIMIT:-150} env LOADGEN_THREADS=$5 "$1" run --plan $D/$2.plans/$3.json --summary $D/$3.$2.json --ca-cert $R-ca.pem --client-cert $R-cert.pem --client-key $R-cert.key --secrets $D/secrets > $D/$3.$2.out 2> $D/$3.$2.err; echo $? > $D/$3.$2.code; }
L=${@:-$(cd $D/go.plans && ls *.json | sed 's/.json//')}; P=""
for n in $L; do one "$G" go $n - 0 & P="$P $!"; one "$B" one $n - 1 & P="$P $!"; one "$B" many $n - $N & P="$P $!"; sleep .05; done
wait $P
i=0; for who in go one many; do curl -s localhost:$((P0+i))/otlp/report > $D/report.$who; i=$((i+1)); done
for who in one many; do mkdir -p $D/$who; for f in $D/*.$who.* $D/report.$who; do b=$(basename $f); cp $f $D/$who/${b/$who/bl}; done; cp $D/*.go.* $D/report.go $D/$who/; done
echo "=== один поток"; python3 "$HERE/compare.py" $D/one; X=$?; echo "=== $N потоков"; THREADS=$N python3 "$HERE/compare.py" $D/many && exit $X

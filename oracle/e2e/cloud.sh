#!/bin/bash
# Сверка облачного входа: cloud.sh BLOOD GO [сценарий…]. PORT — базовый порт целей, D — папка стенда, ENGINE — исходники Go.
B=$1; G=$2; shift 2; HERE=$(cd "$(dirname "$0")" && pwd); D=${D:-/tmp/e2e-cloud}; PORT=${PORT:-19000}; ENGINE=${ENGINE:?нужен путь к generator/engine}
mkdir -p "$D"
if [ ! -x "$D/target" ] || [ "$HERE/target.go" -nt "$D/target" ]; then
  mkdir -p "$ENGINE/cmd/e2etarget" && cp "$HERE/target.go" "$ENGINE/cmd/e2etarget/main.go" && (cd "$ENGINE" && go build -o "$D/target" ./cmd/e2etarget) || exit 1
fi
ip addr add 203.0.113.5/32 dev lo 2>/dev/null
"$D/target" $((PORT + 1)) 2>/dev/null & T1=$!; "$D/target" $((PORT + 2)) 2>/dev/null & T2=$!; trap 'kill $T1 $T2' EXIT
python3 "$HERE/plans.py" "$D/go" $((PORT + 1)) g; python3 "$HERE/plans.py" "$D/bl" $((PORT + 2)) b; sleep .5
curl -s -m 2 -o /dev/null "http://203.0.113.5:$((PORT + 1))/ok" || { echo "цель 203.0.113.5 недоступна"; exit 1; }
python3 "$HERE/cloud.py" "$B" "$G" "$D" "$PORT" "$@"

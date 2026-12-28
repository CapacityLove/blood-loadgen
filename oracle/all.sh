#!/bin/bash
# Все сверки одной командой: oracle/all.sh [--external] [сверка…]. На каждую — строка «прошла / упала / пропущена, причина».
# CAPACITYLAB_EDGE — git-репозиторий capacitylab-edge или файл `git archive` закреплённого коммита (oracle/pin.sh).
# LOADGEN — готовый файл движка (без неё собирается ./loadgen), WORK — рабочая папка (.oracle).
# EDGE_CAPABILITIES — shared/blood-capabilities.json рабочей копии edge: список для сверки capabilities и сама копия для стендов
# от папки LOAD/ (или EDGE — папка копии); без неё список — из CAPACITYLAB_EDGE, а такие стенды пропущены.
# --external добавляет звонки через настоящие LiveKit (LIVEKIT=путь к livekit-server) и Pipecat (PIPECAT_PYTHON, SPEECH).
# План, который разошёлся в толпе, повторяется в группе не больше шести, до двух раз: старт десятков процессов сам даёт задержки. Кто
# разошёлся все три раза и не назван в known.txt, роняет сверку.
set -u
root=$(cd "$(dirname "$0")/.." && pwd); cd "$root"; . oracle/pin.sh
external=; only=()
for a in "$@"; do case $a in --external) external=1 ;; -*) echo "незнакомый ключ $a" >&2; exit 2 ;; *) only+=("$a") ;; esac; done
[ -x .toolchain/bin/blood ] && export PATH="$root/.toolchain/bin:$PATH"

missing=()
for t in blood:tools/setup.sh go:'Go ≥ 1.26' openssl:OpenSSL python3:'Python 3' curl:curl rsync:rsync ip:iproute2 flock:util-linux git:git bun:Bun node:Node.js; do
  command -v "${t%%:*}" > /dev/null || missing+=("${t%%:*} (${t#*:})")
done
[ -n "${CAPACITYLAB_EDGE:-}" ] || missing+=("переменная CAPACITYLAB_EDGE (репозиторий capacitylab-edge или его git archive)")
[ "$(uname -s)" = Linux ] || missing+=("Linux")
[ "$(id -u)" = 0 ] || [ -n "$(ip addr show lo 2>/dev/null | grep 203.0.113.5)" ] || missing+=("root или адрес 203.0.113.5 на lo (sudo ip addr add 203.0.113.5/32 dev lo)")
if [ ${#missing[@]} -gt 0 ]; then echo "oracle: не хватает:"; printf '  %s\n' "${missing[@]}"; exit 2; fi

W=${WORK:-$root/.oracle}; mkdir -p "$W/out" "$W/bin"; W=$(cd "$W" && pwd)
edge_unpack "$W/edge" || exit 2
engine=$W/edge/generator/engine; out=$W/out; export LOADGEN_TESTDATA=$engine/testdata
ulimit -n 65535 2>/dev/null || ulimit -n "$(ulimit -Hn)"
[ -n "${LOADGEN:-}" ] || { blood build --release > "$out/build.txt" 2>&1 || { tail -20 "$out/build.txt"; echo "упала      build"; exit 1; }; LOADGEN=$root/loadgen; }
export LOADGEN LOADGEN_LOCK=off; B=$(realpath "$LOADGEN"); G=$W/bin/go-engine
if [ ! -x "$W/bin/stand" ] || [ oracle/calls/main.go -nt "$W/bin/sfu" ] || [ oracle/tls/main.go -nt "$W/bin/tls-go" ] || [ -n "$(find oracle/wire -newer "$W/bin/wire" 2>/dev/null || echo новый)" ]; then
  rsync -a --delete "$engine/" "$W/tools/"; mkdir -p "$W/tools/cmd/calls" "$W/tools/cmd/tlsx"; rsync -a oracle/wire/ "$W/tools/cmd/wire/"
  cp oracle/calls/main.go "$W/tools/cmd/calls/"; cp oracle/tls/main.go "$W/tools/cmd/tlsx/"
  (cd "$W/tools" && go build -o "$G" ./cmd/capacitylab-engine && go build -mod=mod -o "$W/bin/sfu" ./cmd/calls && go build -mod=mod -o "$W/bin/tls-go" ./cmd/tlsx && go build -mod=mod -o "$W/bin/wire" ./cmd/wire \
    && cd "$W/edge/stand/ws" && go build -o "$W/bin/agent" . && cd ../voice && go build -o "$W/bin/stand" .) > "$out/go.txt" 2>&1 || { tail -20 "$out/go.txt"; echo "упала      сборка эталонов на Go"; exit 1; }
fi

# Порты у стендов постоянные. Под root каждая сверка идёт в своей сети (петля и один адрес), и несколько копий друг другу не мешают;
# без root вторая копия ждёт первую.
if [ "$(id -u)" = 0 ] && unshare -n true 2>/dev/null; then
  ns() { unshare -n bash -c 'ip link set lo up; ip link add ext0 type dummy; ip addr add 10.99.0.1/24 dev ext0; ip link set ext0 up; exec "$@"' ns "$@"; }
else
  exec 9> /tmp/loadgen-oracle.lock; flock 9; ns() { "$@"; }
fi
failed=0
say() { printf '%-10s %-8s %s\n' "$1" "$2" "$3"; [ "$1" = упала ] && failed=1; return 0; }
wanted() { [ ${#only[@]} -eq 0 ] && return 0; local x; for x in "${only[@]}"; do [ "$x" = "$1" ] && return 0; done; return 1; }
plain() { # имя команда…
  local n=$1; shift; wanted "$n" || return 0
  if "$@" > "$out/$n.txt" 2>&1; then say прошла "$n" "$(tail -1 "$out/$n.txt" | cut -c1-110)"; else say упала "$n" "код $?, $(tail -1 "$out/$n.txt" | cut -c1-110) — $out/$n.txt"; fi
}
again() { # имя команда… — в конец команды дописываются имена разошедшихся планов
  local n=$1 try left was known bad; shift; wanted "$n" || return 0
  "$@" > "$out/$n.txt" 2>&1; local total=$(grep -cE '^(same|DIFF) ' "$out/$n.txt"); left=$(sed -n 's/^DIFF \([^ ]*\).*/\1/p' "$out/$n.txt" | sort -u)
  if [ "$total" = 0 ] || grep -q '^СБОЙ' "$out/$n.txt"; then say упала "$n" "стенд не отработал — $out/$n.txt"; return; fi
  for try in 2 3; do
    left=$(echo "$left" | grep -vx "otlp-report"); [ -n "$left" ] || break
    # Группами: полсотни планов сразу — снова толпа, а не повтор. План без строки same (стенд группы не поднялся) не сошёлся.
    was=$left; while [ -n "$left" ]; do "$@" $(echo "$left" | head -6); left=$(echo "$left" | tail -n +7); done > "$out/$n.$try.txt" 2>&1
    left=$(echo "$was" | grep -vxFf <(sed -n 's/^same \([^ ]*\).*/\1/p' "$out/$n.$try.txt" | grep -vxFf <(sed -n 's/^DIFF \([^ ]*\).*/\1/p' "$out/$n.$try.txt"; echo .)); true)
  done
  known=$(sed -n "s/^$n \([^ ]*\) .*/\1/p" oracle/known.txt); bad=$(echo "$left" | grep -vxF "${known:-нет}" | grep .)
  if [ -n "$bad" ]; then say упала "$n" "разошлись трижды: $(echo $bad) — $out/$n*.txt"; else say прошла "$n" "$total строк; известные расхождения: $(echo ${left:-нет})"; fi
}
net() { flock /tmp/loadgen-net.lock oracle/net.sh "$B" 2>/dev/null | python3 oracle/net-norm.py > "$out/net.got"; diff oracle/net.expected "$out/net.got" && echo "сценариев $(grep -c '^---' oracle/net.expected)"; }
sim() { oracle/check.sh "$engine" && echo "планов $(ls plans/*.json | wc -l)"; }

plain check timeout 300 blood check
plain unit timeout 900 blood test
plain sim sim
caps=${EDGE_CAPABILITIES:-$W/edge/shared/blood-capabilities.json}
if [ -f "$caps" ]; then plain capabilities oracle/capabilities.sh "$B" "$caps"
elif [ -n "${EDGE_CAPABILITIES:-}" ]; then say упала capabilities "нет файла $caps"
elif wanted capabilities; then say пропущена capabilities "в закреплённом edge списка ещё нет, нужен EDGE_CAPABILITIES"; fi
# Рабочая копия edge рядом со списком возможностей: через неё стенды идут от папки LOAD/.
if [ -z "${EDGE:-}" ] && [ -n "${EDGE_CAPABILITIES:-}" ]; then EDGE=$(cd "$(dirname "$EDGE_CAPABILITIES")/.." && pwd); fi
if [ -n "${EDGE:-}" ]; then export EDGE EDGE_DIR=${EDGE_DIR:-$EDGE}; fi
# Модули Go стенд протоколов берёт из сети: внутри `ns` её уже нет. Чего не хватает, скажет сама сверка.
if wanted proto; then mkdir -p "$W/proto"; WORK="$W/proto" python3 oracle/proto/check.py prepare > /dev/null 2>&1; fi
if wanted trace; then (cd oracle/trace && go mod download) > /dev/null 2>&1; fi
# Свои проверки возможностей, которых нет у Go: oracle/ИМЯ/check.py ДВИЖОК, код возврата не ноль — упала.
stand() { local n=$1; shift; mkdir -p "$W/$n"; plain "$n" ns env WORK="$W/$n" python3 "$@"; } # имя файл.py доводы…
for f in oracle/*/check.py; do n=$(basename "$(dirname "$f")"); [ "$n" = live ] || stand "$n" "$f" "$B"; done
stand limits oracle/metrics/limits.py "$B"
stand users oracle/load/users.py "$B"
# Только по имени: большие числа приёмки данных (data-acceptance, около 17 минут) и 10 000 соединений MQTT (mqtt-crowd).
if [ ${#only[@]} -gt 0 ]; then
  stand data-acceptance oracle/data/acceptance.py "$B"
  stand mqtt-crowd oracle/broker/check.py "$B" mqtt_crowd
fi
# Путь от папки LOAD/ через CLI: нужна рабочая копия edge.
if [ -n "${EDGE:-}" ]; then
  stand live oracle/live/check.py "$B"
  stand metrics-load oracle/metrics/load.py "$B"
  stand data-load oracle/data/folder.py "$EDGE" "$B"
else for n in live metrics-load data-load; do wanted "$n" && say пропущена "$n" "нет рабочей копии edge: EDGE или EDGE_CAPABILITIES"; done; fi
plain net net
plain summary oracle/summary/check.sh "$engine" "$W/summary-go"
plain tls ns oracle/tls/run.sh "$B" "$W/bin/tls-go"
plain tls-go ns "$W/bin/tls-go" "$B"
plain wire ns "$W/bin/wire" "$B"
export E2E_ENGINE=$W/tools E2E_BASE=$W/e2e
again e2e ns env E2E_DIR=$W/e2e oracle/e2e/run.sh "$B" "$G"
[ -x "$W/e2e-target" ] || ns env E2E_DIR=$W/e2e oracle/e2e/run.sh "$B" "$G" once > /dev/null 2>&1
again threads ns env E2E_DIR=$W/e2e3 oracle/e2e/threads3.sh "$B" "$G" 4
again cloud ns env ENGINE=$W/tools D=$W/cloud oracle/e2e/cloud.sh "$B" "$G"
again calls ns env CALLS_DIR=$W/calls SPEECH=$W/edge/stand/voice/clips/speech.ogg oracle/calls/run.sh "$B" "$G" "$W/bin/sfu" "$W/bin/stand"
if [ -n "$external" ]; then
  if [ -x "${LIVEKIT:-}" ]; then again livekit ns env CALLS_DIR=$W/livekit SPEECH=$W/edge/stand/voice/clips/speech.ogg oracle/calls/livekit.sh "$B" "$G" "$W/bin/sfu" "$W/bin/agent" "$LIVEKIT"; else say пропущена livekit "нет LIVEKIT=путь к livekit-server"; fi
  if [ -x "${PIPECAT_PYTHON:-}" ] && [ -f "${SPEECH:-}" ]; then again pipecat ns env CALLS_DIR=$W/pipecat oracle/pipecat/run.sh "$B" "$G" "$W/bin/sfu" "$PIPECAT_PYTHON"; else say пропущена pipecat "нет PIPECAT_PYTHON и SPEECH"; fi
elif [ ${#only[@]} -eq 0 ]; then say пропущена livekit "внешний сервер, нужен --external"; say пропущена pipecat "внешний сервер, нужен --external"; fi
exit $failed

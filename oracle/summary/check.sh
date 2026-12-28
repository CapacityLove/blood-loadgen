#!/bin/sh
# Сверка Collector с Go на больших сценариях. Движок копируется рядом: сам он не меняется.
# Использование: oracle/summary/check.sh ПУТЬ/generator/engine РАБОЧАЯ_ПАПКА
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
engine=${1:?нужен путь к generator/engine}
work=${2:?нужна рабочая папка}
mkdir -p "$work/diff"
rsync -a --delete --exclude /diff "$engine/" "$work/"
cp "$root/oracle/summary/diff_test.go" "$work/internal/summary/"
export SUMMARY_DIFF="$work/diff" LOADGEN_TESTDATA="$engine/testdata"
(cd "$work" && go test -count=1 -run '^TestDiff' ./internal/summary)
cd "$root" && timeout 1200 blood test --release --timeout 600 -k "summary:" -k "verdict:"

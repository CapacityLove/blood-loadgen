#!/bin/sh
# Собирает стенд с пакетами движка: bench/build.sh КУДА ПУТЬ/generator/engine
set -eu
root=$(cd "$(dirname "$0")/.." && pwd); out=$1; engine=${2:?нужен путь к generator/engine}
tmp=$(mktemp -d); trap 'rm -r "$tmp"' EXIT
printf 'module capacitylab.dev/engine\n\ngo 1.26.0\n' > "$tmp/go.mod"
for p in dispatch schedule histogram httpc; do
  mkdir -p "$tmp/internal/$p"
  for f in "$engine/internal/$p"/*.go; do case $f in *_test.go) ;; *) cp "$f" "$tmp/internal/$p/";; esac; done
done
mkdir "$tmp/bench"; cp "$root/bench/main.go" "$tmp/bench/"
cd "$tmp" && CGO_ENABLED=0 go build -o "$out" ./bench

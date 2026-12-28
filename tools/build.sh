#!/bin/bash
# Сборка выпуска: коммит попадает в `version` и в сводку. tools/build.sh [КОММИТ] — без аргумента берётся из git. TARGET и OUT — цель и файл (image/build.sh).
# Редкие ветки уносит из горячего кода профиль tools/release.profdata (tools/profile.sh); PGO=off — собрать без него.
set -e; cd "$(dirname "$0")/.."
c=${1:-$(git rev-parse --short=12 HEAD)}; [ -n "$1" ] || [ -z "$(git status --porcelain)" ] || c=$c-dirty
[[ $c =~ ^[0-9a-f]{7,40}(-dirty)?$ ]] || { echo "не коммит: $c" >&2; exit 2; }
keep=$(mktemp); cp src/version.blood "$keep"; trap 'cp "$keep" src/version.blood; rm -f "$keep"' EXIT
sed "s/^pub const ENGINE_COMMIT: str = .*/pub const ENGINE_COMMIT: str = \"$c\"/" "$keep" > src/version.blood
[ "$PGO" = off ] || pgo="--pgo use=tools/release.profdata"
blood build --release $pgo ${TARGET:+--target "$TARGET"} ${OUT:+-o "$OUT"}

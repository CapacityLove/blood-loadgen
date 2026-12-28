#!/bin/bash
# Ставит закреплённый Blood в .toolchain/ и скачивает пакеты из package.lock. Повторный запуск ничего не меняет.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd); cd "$root"
version=0.0.22
case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) os=linux-x86_64 sum=f2189452575967f00d754e8a9c67dc6a915f9d8e8110b65514dcf52547e20b7b ;;
  Linux-aarch64) os=linux-arm64 sum=2a40114ff137097ea3910351f8859762712af567d5d4387ccf92ed15071da468 ;;
  Darwin-arm64) os=macos-arm64 sum=c25990eff1787df0a1be04a66173f5f46c32d0c9c90766ec3b28a70d6f17d5c4 ;;
  *) echo "setup: для $(uname -sm) сборки Blood нет" >&2; exit 1 ;;
esac
into=.toolchain/blood-$version
if [ ! -x "$into/blood" ]; then
  mkdir -p .toolchain; tmp=$(mktemp -d .toolchain/new.XXXXXX); trap 'rm -rf "$tmp"' EXIT
  file=blood-$version-$os.tar.gz
  if [ -n "${BLOOD_TARBALL:-}" ]; then cp "$BLOOD_TARBALL" "$tmp/$file"
  else curl -fsSL -o "$tmp/$file" "https://github.com/anomalyco/blood/releases/download/v$version/$file"; fi
  got=$( (sha256sum "$tmp/$file" 2>/dev/null || shasum -a 256 "$tmp/$file") | cut -d' ' -f1)
  [ "$got" = "$sum" ] || { echo "setup: контрольная сумма $file не сошлась: ждали $sum, вышло $got. Ничего не установлено." >&2; exit 1; }
  mkdir "$tmp/out"; tar -xzf "$tmp/$file" -C "$tmp/out"; mv "$tmp/out" "$into"
fi
mkdir -p .toolchain/bin
for b in blood blood-dev; do ln -sfn "../blood-$version/$b" ".toolchain/bin/$b"; done
.toolchain/bin/blood pkg fetch
echo "готово: $(.toolchain/bin/blood --version). Дальше: export PATH=\"$root/.toolchain/bin:\$PATH\"; blood build --release"

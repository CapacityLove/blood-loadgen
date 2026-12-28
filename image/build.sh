#!/bin/bash
# Статические файлы и образы движка: image/build.sh ПАПКА [amd64|arm64…].
# Нужны Blood (tools/setup.sh), musl нужной архитектуры (Debian: musl-dev; arm64 — musl-dev:arm64), корневые сертификаты и buildah.
# NO_IMAGE=1 — только файлы, без buildah.
set -euo pipefail; root=$(cd "$(dirname "$0")/.." && pwd); cd "$root"
out=$(realpath -m "${1:?нужна папка}"); shift; [ $# -gt 0 ] || set -- amd64 arm64
version=$(sed -n 's/^pub const ENGINE_VERSION: str = "\(.*\)"/\1/p' src/version.blood); commit=${COMMIT:-$(git rev-parse --short=12 HEAD 2>/dev/null || true)}
[ -z "$(git status --porcelain 2>/dev/null)" ] || commit=${commit%-dirty}-dirty
roots=${CA_CERTIFICATES:-/etc/ssl/certs/ca-certificates.crt}; mkdir -p "$out"
sums=loadgen-$version.SHA256SUMS; names=()
for arch in "$@"; do
  case $arch in amd64) cpu=x86_64 elf=62 ;; arm64) cpu=aarch64 elf=183 ;; *) echo "незнакомая архитектура $arch" >&2; exit 2 ;; esac
  name=loadgen-$version-linux-$arch; box=$(mktemp -d); trap 'rm -rf "$box"' EXIT
  BLOOD_CPU=generic TARGET=$cpu-unknown-linux-musl OUT=$box/loadgen tools/build.sh $commit
  python3 image/elf.py "$box/loadgen" $elf
  cp "$box/loadgen" "$out/$name"; chmod 0755 "$out/$name"; names+=("$name")
  python3 image/sbom.py "$out/$name" "$version" "$commit" "$roots" > "$out/$name.spdx.json"; names+=("$name.spdx.json")
  if [ -z "${NO_IMAGE:-}" ]; then
    cp "$roots" "$box/ca-certificates.crt"
    # Свой склад: образ в один слой, слоёв ядра не нужно, и после сборки ничего не остаётся.
    b="buildah --storage-driver vfs --root $box/store --runroot $box/run"
    $b build -q --network none --platform linux/$arch --timestamp "${SOURCE_DATE_EPOCH:-0}" --build-arg VERSION=$version --build-arg COMMIT=$commit \
      --ignorefile <(echo store; echo run) -f image/Dockerfile.static -t localhost/loadgen:$version-$arch "$box" > /dev/null
    rm -f "$out/$name.oci.tar"; $b push -q localhost/loadgen:$version-$arch "oci-archive:$out/$name.oci.tar:loadgen:$version"; names+=("$name.oci.tar")
  fi
  rm -rf "$box"
done
(cd "$out" && sha256sum "${names[@]}" > "$sums" && ls -l "${names[@]}" "$sums")

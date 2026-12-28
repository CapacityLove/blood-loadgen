#!/bin/bash
# Кладёт в vendor библиотеки TLS и звонков из закреплённого коммита blood-rtc: refresh.sh ПАПКА_BLOOD_RTC.
# Копия без тестов, проверок и ручных программ. Править там, здесь менять только коммит; свои правки — *.patch, пока их нет в blood-rtc.
set -euo pipefail
commit=aae69f6f1c0e54b8350743e010da30780a8ee319 # v0.5.0
src=$(cd "$1" && pwd); cd "$(dirname "$0")"
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
git -C "$src" archive "$commit" LICENSE vtls ice dtls rtp opus | tar -x -C "$tmp"
cp "$tmp/LICENSE" LICENSE
rsync -a --delete --delete-excluded --filter 'P jws.blood' --filter 'P pbes2.blood' --exclude '*_tests.blood' --exclude '*.md' --exclude check.sh --exclude interop "$tmp/vtls/" vtls/
(cd .. && patch -p1 < vendor/vtls.patch)
for part in ice dtls rtp opus; do
  rsync -a --delete --delete-excluded --include /package.blood --include /COPYING --include /src/ --exclude '*_tests.blood' --include '/src/**' --exclude '*' "$tmp/$part/" "$part/"
done
patch -p2 --no-backup-if-mismatch < peer-cert.patch
patch -p2 --no-backup-if-mismatch < vtls-offer.patch
patch -p2 --no-backup-if-mismatch < vtls-sni.patch
patch -p2 --no-backup-if-mismatch < vtls-refused.patch
patch -p2 --no-backup-if-mismatch < ice-deadline.patch

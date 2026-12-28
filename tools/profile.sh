#!/bin/bash
# Снимает профиль для сборки выпуска: tools/profile.sh → tools/release.profdata. Повторять, когда заметно изменился путь запроса.
# Нужны clang с его библиотекой профиля (Debian: libclang-rt-19-dev), llvm-profdata той же версии и цель стенда e2e: E2E_DIR, как у oracle/e2e/heavy.py; ядра — GEN_CORES и TARGET_CORES.
# Без профиля редкие ветки лежат вперемешку с горячими: на 200 запросах в секунду это половина тактов, на 6000 — шестая часть.
set -e; cd "$(dirname "$0")/.."; box=$(mktemp -d); trap 'rm -rf "$box"' EXIT
blood build --release --pgo "generate=$box/raw" -o "$box/loadgen"
export LOADGEN_LOCK=off
for threads in 1 4; do for case in keep:3000 fresh:1000 tls:300 body:200; do
  LOADGEN_THREADS=$threads python3 oracle/e2e/heavy.py "$box/loadgen" "$box/loadgen" "$case" | tail -1 | cut -c1-110
done; done
"${LLVM_PROFDATA:-llvm-profdata}" merge -sparse -o tools/release.profdata "$box"/raw/*.profraw
ls -l tools/release.profdata

#!/bin/sh
# Ёмкость машины для таблицы сервиса (`distributed.capacity-table`): сама ничего не создаёт и не оплачивает. Запускать на
# пяти РАЗНЫХ машинах каждого размера (performance, 1, 2, 4, 8 ядер), цель — на своей более крупной машине:
#   TARGET=https://10.0.0.2:18443 MACHINE=$FLY_MACHINE_ID REGION=fra sh capacity.sh >> blood-<версия>.jsonl
# Файл положить в generator/capacity/ сервиса и собрать таблицу: bun scripts/capacity-table.ts --write
set -e
ulimit -n 65535 2>/dev/null || true
: "${TARGET:?адрес цели}" "${MACHINE:?имя машины}" "${REGION:?регион}"
exec python3 "$(dirname "$0")/capacity.py" "${LOADGEN:-/loadgen}" "$TARGET" "$MACHINE" "$REGION"

#!/bin/sh
# Списки возможностей и функций `$fn` движка против копий компилятора LOAD/: capabilities.sh ./loadgen ПУТЬ/shared/blood-capabilities.json
set -eu
own=$("$1" capabilities)
functions=$("$1" functions)
python3 -I - "$own" "$2" "$functions" "$(dirname "$2")/blood-functions.json" <<'P'
import json, sys
own, edge = json.loads(sys.argv[1])["capabilities"], json.load(open(sys.argv[2]))
for name in sorted(set(own) - set(edge)): print("нет в edge:", name)
for name in sorted(set(edge) - set(own)): print("нет в движке:", name)
if own != edge: sys.exit("списки разошлись")
if json.loads(sys.argv[3]) != json.load(open(sys.argv[4])): sys.exit("таблицы функций разошлись: shared/blood-functions.json — вывод `loadgen functions`")
print("возможностей", len(own))
P

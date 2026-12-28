#!/bin/bash
# Проверка клиента против net/http: каждая строка — один сценарий и его исход.
set -e
B=${1:-target/loadgen}
(cd oracle/origin && GO111MODULE=off go build -o /tmp/target .)
/tmp/target & T=$!; trap 'kill $T' EXIT; sleep 1
H=http://127.0.0.1:18080; S=https://localhost:18443; CA=/tmp/target-ca.pem
O=$(mktemp -d); N=10
# Сценарии независимы: идут одновременно, печатаются по порядку.
t() { N=$((N + 1)); { echo "--- $1"; shift; timeout 20 "$B" probe "$@" 2>&1 || echo "exit $?"; } >"$O/$N" & P="$P $!"; }
t "h1 keep-alive" shared - 2 $H/echo "$H/size?n=200000"
t "h1 fresh" fresh - 2 $H/echo
t "h1 post chunks 204 close hints" shared - 1 "POST $H/echo" $H/chunks $H/empty $H/close $H/early "HEAD $H/size?n=5"
t "h1 cut" shared - 1 $H/cut
t "h1 timeout" shared - 1 $H/slow
t "h2" shared $CA 2 $S/echo "POST $S/echo" "$S/size?n=20000000" $S/chunks $S/empty $S/cut
t "tls http1" http1 $CA 2 $S/echo
t "multi" multi $CA 1 $S/echo $S/echo $S/echo $S/slow
t "stream" stream $CA 1 $S/chunks
t "foreign ca" shared - 1 $S/echo
t "refused" shared - 1 http://127.0.0.1:1/
t "no dns" shared - 1 http://nope.invalid/
t "public" shared - 1 https://example.com/
wait $P; cat "$O"/*

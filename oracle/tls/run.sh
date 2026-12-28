#!/bin/bash
# TLS против OpenSSL: run.sh LOADGEN СВЕРКА_GO (main.go, собранный внутри модуля движка: от его версии Go зависит, что разрешено). Каждый случай — свой сервер, клиент делает 3 запроса
# `loadgen probe`, рядом тот же запрос делает клиент Go: исход обязан совпасть и с ним.
# Ждём: ok — ответ 200 через ожидаемую версию, no — отказ. TLS_PORT — с какого порта занимать.
set -u
BIN=$(realpath "$1"); GO=$(realpath "$2"); W=$(mktemp -d); trap 'kill $(jobs -p) 2>/dev/null; rm -rf "$W"' EXIT; cd "$W"
q() { openssl "$@" 2>/dev/null; }
q req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout ca.key -out ca.pem -subj /CN=loadgen-ca -days 30
leaf() { # имя, ключ…
  local n=$1; shift
  q req -newkey "$@" -nodes -keyout $n.key -out $n.csr -subj /CN=localhost
  printf 'subjectAltName=DNS:localhost\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\n' > ext
  q x509 -req -in $n.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out $n.pem -days 20 -extfile ext
}
leaf rsa rsa:2048; leaf p256 ec -pkeyopt ec_paramgen_curve:P-256; leaf p384 ec -pkeyopt ec_paramgen_curve:P-384; leaf ed ed25519
q req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout alien.key -out alien.pem -subj /CN=localhost -days 30
cat > noems.cnf <<'C'
openssl_conf=a
[a]
ssl_conf=b
[b]
system_default=c
[c]
Options=-ExtendedMasterSecret
C
port=${TLS_PORT:-21000}; good=0; bad=0
# имя | ждём | сертификат клиента или - | доп. окружение сервера | ключи s_server
try() {
  local name=$1 want=$2 client=$3 env=$4; shift 4
  port=$((port+1)); local p=$port
  ( env $env timeout 20 openssl s_server -accept $p -www "$@" > s$p.log 2>&1 & )
  for i in $(seq 40); do (exec 3<>/dev/tcp/127.0.0.1/$p) 2>/dev/null && break; sleep 0.05; done
  local e=(); [ $client != - ] && e=(PROBE_CERT=$client.pem PROBE_KEY=$client.key)
  env "${e[@]}" timeout 10 "$BIN" probe fresh ${CA:-ca.pem} 3 https://localhost:$p/ > c$p.log 2>&1
  local n=$(grep -c '^200' c$p.log) got=no; [ "$n" = 3 ] && got=ok
  local go=$(env "${e[@]}" timeout 10 "$GO" dial ${CA:-ca.pem} https://localhost:$p/ 2>&1); [ "${go:0:2}" = ${GO_WANT:-$got} ] || want="$want, а у Go ${go:0:160}"
  [ -z "${FACT:-}" ] || grep -q -- "$FACT" c$p.log || want="$want и «$FACT», а вышло $(grep '^tls=' c$p.log | tr '\n' ';')"
  if [ $got = "$want" ]; then good=$((good+1)); else bad=$((bad+1)); echo "FAIL $name: ждали $want, вышло $n/3: $(grep -o 'err=.\{0,140\}' c$p.log | head -1) | $(grep -i error s$p.log | head -1)"; fi
}
r="-cert rsa.pem -key rsa.key" e="-cert p256.pem -key p256.key" E="-cert p384.pem -key p384.key" d="-cert ed.pem -key ed.key"
low='@SECLEVEL=0'
for c in ECDHE-RSA-AES128-GCM-SHA256 ECDHE-RSA-AES256-GCM-SHA384 ECDHE-RSA-CHACHA20-POLY1305 ECDHE-RSA-AES128-SHA ECDHE-RSA-AES256-SHA; do
  try "1.2 $c" ok - A=1 -tls1_2 -cipher $c:$low $r; try "1.2 $c без EMS" ok - OPENSSL_CONF=noems.cnf -tls1_2 -cipher $c:$low $r; done
for c in ECDHE-ECDSA-AES128-GCM-SHA256 ECDHE-ECDSA-AES256-GCM-SHA384 ECDHE-ECDSA-CHACHA20-POLY1305 ECDHE-ECDSA-AES128-SHA ECDHE-ECDSA-AES256-SHA; do
  try "1.2 $c P-256" ok - A=1 -tls1_2 -cipher $c:$low $e; try "1.2 $c P-384" ok - A=1 -tls1_2 -cipher $c:$low $E; done
try "1.2 Ed25519" ok - A=1 -tls1_2 $d
for g in X25519 P-256 P-384 P-521; do for v in -tls1_2 -tls1_3; do try "$v группа $g" ok - A=1 $v -groups $g $r; done; done
# Известное расхождение с Go: X25519MLKEM768 по умолчанию не предлагаем (+34 % CPU на соединение, README), сервер только с ней недоступен.
GO_WANT=ok try "-tls1_3 группа X25519MLKEM768 по умолчанию" no - A=1 -tls1_3 -groups X25519MLKEM768 $r
# PROBE_TLS — `tls` плана; FACT — что обязано быть в счёте соединений. Go здесь только проверяет, что сервер живой.
GO_WANT=ok PROBE_TLS=groups:X25519MLKEM768+X25519 FACT="X25519MLKEM768 3" try "-tls1_3 группа X25519MLKEM768 включена" ok - A=1 -tls1_3 -groups X25519MLKEM768 $r
GO_WANT=ok PROBE_TLS=groups:X25519MLKEM768 FACT="X25519MLKEM768 3" try "-tls1_3 только X25519MLKEM768 с обеих сторон" ok - A=1 -tls1_3 -groups X25519MLKEM768 $r
GO_WANT=ok PROBE_TLS=groups:X25519MLKEM768+X25519+P-256+P-384 FACT="X25519 3" try "-tls1_3 группы браузера, сервер без ML-KEM" ok - A=1 -tls1_3 -groups X25519 $r
for v in 1.2 1.3; do for g in X25519 P-256 P-384 P-521; do
  GO_WANT=ok PROBE_TLS=groups:$g FACT="$g 3" try "$v одна группа $g у клиента" ok - A=1 -tls${v/./_} $r; done; done
GO_WANT=ok PROBE_TLS=groups:P-256 try "нет общей группы" no - A=1 -tls1_3 -groups P-521 $r
GO_WANT=ok PROBE_TLS=min:1.3 FACT="none of the offered versions (1.3)" try "min 1.3 против 1.2" no - A=1 -tls1_2 $r
GO_WANT=ok PROBE_TLS=max:1.2 FACT="none of the offered versions (1.2)" try "max 1.2 против 1.3" no - A=1 -tls1_3 $r
GO_WANT=ok PROBE_TLS=max:1.2 FACT="tls=1.2 .* 3" try "max 1.2, сервер умеет обе" ok - A=1 $r
for c in TLS_AES_128_GCM_SHA256 TLS_AES_256_GCM_SHA384 TLS_CHACHA20_POLY1305_SHA256; do
  GO_WANT=ok PROBE_TLS=min:1.3,ciphers:$c FACT="tls=1.3 $c X25519 3" try "1.3 один $c" ok - A=1 -tls1_3 $r; done
for c in AES_128_GCM_SHA256 AES_256_GCM_SHA384 CHACHA20_POLY1305_SHA256 AES_128_CBC_SHA AES_256_CBC_SHA; do
  GO_WANT=ok PROBE_TLS=max:1.2,ciphers:TLS_ECDHE_RSA_WITH_$c FACT="tls=1.2 TLS_ECDHE_RSA_WITH_$c X25519 3" try "1.2 один RSA $c" ok - A=1 -cipher ALL:$low $r
  GO_WANT=ok PROBE_TLS=max:1.2,ciphers:TLS_ECDHE_ECDSA_WITH_$c FACT="tls=1.2 TLS_ECDHE_ECDSA_WITH_$c X25519 3" try "1.2 один ECDSA $c" ok - A=1 -cipher ALL:$low $e; done
GO_WANT=ok PROBE_TLS=max:1.2,ciphers:TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 FACT="none of the offered ciphers" try "нет общего шифра" no - A=1 -tls1_2 -cipher ECDHE-RSA-AES256-GCM-SHA384 $r
try "-tls1_2 группа X25519MLKEM768" no - A=1 -tls1_2 -groups X25519MLKEM768 $r
for s in RSA+SHA256 RSA+SHA512 RSA-PSS+SHA384; do try "1.2 подпись $s" ok - A=1 -tls1_2 -sigalgs $s $r; done
for v in -tls1_2 -tls1_3; do for c in rsa p256 p384 ed; do
  try "$v mTLS $c" ok $c A=1 $v -Verify 2 -verify_return_error -CAfile ca.pem $r; done
  try "$v mTLS без сертификата" no - A=1 $v -Verify 2 -verify_return_error -CAfile ca.pem $r
  try "$v mTLS необязательный" ok - A=1 $v -verify 2 -CAfile ca.pem $r
  try "$v mTLS чужой сертификат" no alien A=1 $v -Verify 2 -verify_return_error -CAfile ca.pem $r; done
try "1.2 mTLS RSA PKCS1" ok rsa A=1 -tls1_2 -Verify 2 -client_sigalgs RSA+SHA256 -verify_return_error -CAfile ca.pem $r
try "обе версии" ok - A=1 $r
# Возобновление: три соединения подряд, со второго — по билету.
for v in -tls1_2 -tls1_3; do
  GO_WANT=ok PROBE_TLS=resume:on FACT="full=1 resumed=2" try "$v возобновление" ok - A=1 $v $r
  GO_WANT=ok PROBE_TLS=resume:on FACT="full=1 resumed=2" try "$v возобновление, SHA-384" ok - A=1 $v -cipher ECDHE-RSA-AES256-GCM-SHA384 -ciphersuites TLS_AES_256_GCM_SHA384 $r
  GO_WANT=ok PROBE_TLS=resume:on FACT="full=1 resumed=2" try "$v возобновление с mTLS" ok rsa A=1 $v -Verify 2 -verify_return_error -CAfile ca.pem -no_cache $r
  try "$v без возобновления" ok - A=1 $v $r; done
GO_WANT=ok PROBE_TLS=resume:on FACT="full=1 resumed=2" try "1.2 возобновление CBC без EMS" ok - OPENSSL_CONF=noems.cnf -tls1_2 -cipher ECDHE-RSA-AES128-SHA:$low $r
GO_WANT=ok PROBE_TLS=resume:on FACT="full=3 resumed=0" try "1.2 сервер без билетов" ok - A=1 -tls1_2 -no_ticket $r
GO_WANT=ok PROBE_TLS=resume:on,groups:P-256+X25519 FACT="full=1 resumed=2" try "1.3 возобновление через HelloRetryRequest" ok - A=1 -tls1_3 -groups X25519 $r
try "1.1" no - A=1 -tls1_1 -cipher ALL:$low $r
try "1.2 чужой сертификат сервера" no - A=1 -tls1_2 -cert alien.pem -key alien.key
try "1.2 без ECDHE" no - A=1 -tls1_2 -cipher AES128-SHA:$low $r
# Сертификаты, которые встречаются у клиентов: самоподписанный он же корень, слабый ключ, лишние права, срок и имя.
self() { local n=$1; shift; q req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout $n.key -out $n.pem -subj /CN=localhost "$@"; }
self pin -days 30 -addext subjectAltName=DNS:localhost; self old -days 30 -not_before 20200101000000Z -not_after 20200201000000Z -addext subjectAltName=DNS:localhost
self other -days 30 -addext subjectAltName=DNS:elsewhere.test; self client -days 30 -addext subjectAltName=DNS:localhost -addext extendedKeyUsage=clientAuth
self noname -days 30; self any -days 30 -addext subjectAltName=DNS:localhost -addext extendedKeyUsage=anyExtendedKeyUsage
self sign -days 30 -addext subjectAltName=DNS:localhost -addext keyUsage=critical,keyCertSign
leaf weak rsa:1024
for v in -tls1_2 -tls1_3; do
  for n in pin any; do CA=$n.pem try "$v сам себе корень $n" ok - A=1 $v -cert $n.pem -key $n.key; done
  for n in old other client noname; do CA=$n.pem try "$v сам себе корень $n" no - A=1 $v -cert $n.pem -key $n.key; done
  # Без digitalSignature сервер OpenSSL сам не может подписать обмен 1.2.
  CA=sign.pem try "$v сам себе корень sign" $([ $v = -tls1_3 ] && echo ok || echo no) - A=1 $v -cert sign.pem -key sign.key
  try "$v самоподписанный без доверия" no - A=1 $v -cert pin.pem -key pin.key
  try "$v RSA 1024" ok - A=1 $v -cipher ALL:$low -cert weak.pem -key weak.key
done
echo "TLS: сошлось $good, нет $bad"; [ $bad = 0 ]

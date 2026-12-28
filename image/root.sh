#!/bin/bash
# Пустой корень с тем, что image/Dockerfile кладёт в Alpine: root.sh LOADGEN ПАПКА. Дальше chroot ПАПКА /usr/bin/capacitylab-engine.
set -e
L=/lib/x86_64-linux-gnu; R=$2; mkdir -p $R/{lib64,$L,usr/bin,etc/ssl/certs,tmp,proc}
cp -L /lib64/ld-linux-x86-64.so.2 $R/lib64/; cp -L $L/libc.so.6 $L/libm.so.6 $R$L/; cp "$1" $R/usr/bin/capacitylab-engine
cp -L /etc/ssl/certs/ca-certificates.crt $R/etc/ssl/certs/; cp -L /etc/resolv.conf /etc/hosts $R/etc/

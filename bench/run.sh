#!/bin/sh
# Точка входа образа: сервер на ядрах 4-7, клиенты — на ядрах из matrix.txt.
ulimit -n 65535
echo "1024 65535" > /proc/sys/net/ipv4/ip_local_port_range
echo "18080,18443" > /proc/sys/net/ipv4/ip_local_reserved_ports
echo "BENCH host $(grep -m1 'model name' /proc/cpuinfo) siblings0=$(cat /sys/devices/system/cpu/cpu0/topology/thread_siblings_list)"
mkdir -p /w; taskset -c 4-7 /bench serve /w 2>/w/srv.log &
sleep 2
/bench measure /w /loadgen "$(cat /matrix.txt)" 2>&1 | sed 's/^/BENCH /'
echo "BENCH server log lines: $(wc -l < /w/srv.log)"; tail -2 /w/srv.log
echo "BENCH DONE"; sleep 900

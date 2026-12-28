#!/bin/bash
# Программы Kubernetes для oracle/k8s: get.sh ПАПКА [ВЕРСИЯ…] — три последние ветки, если не названы. Суммы сверяются.
# У первой версии берётся весь набор, у остальных — только apiserver.
set -euo pipefail; out=${1:?нужна папка}; shift; mkdir -p "$out"; cd "$out"
get() { [ -e "$1" ] && return; curl -fsSL -o "$1.part" "$2"; echo "$3  $1.part" | sha256sum -c --quiet; mv "$1.part" "$1"; }
if [ $# -eq 0 ]; then
  last=$(curl -fsSL https://dl.k8s.io/release/stable.txt); n=${last#v1.}; n=${n%%.*}
  set -- "$last" $(for i in 1 2; do curl -fsSL "https://dl.k8s.io/release/stable-1.$((n - i)).txt"; echo; done)
fi
first=$1
for v in "$@"; do
  mkdir -p "$v"; tools=kube-apiserver; [ "$v" = "$first" ] && tools="kube-apiserver kube-controller-manager kube-scheduler kubectl"
  for t in $tools; do u=https://dl.k8s.io/release/$v/bin/linux/amd64/$t; get "$v/$t" "$u" "$(curl -fsSL "$u.sha256")"; chmod +x "$v/$t"; done
done
E=v3.6.6; u=https://github.com/etcd-io/etcd/releases/download/$E; f=etcd-$E-linux-amd64.tar.gz
[ -e etcd ] || { get "$f" "$u/$f" "$(curl -fsSL "$u/SHA256SUMS" | awk -v f="$f" '$2 == f { print $1 }')"; tar -xzf "$f" --strip-components=1 "etcd-$E-linux-amd64/etcd"; rm "$f"; }
H=v3.19.4; f=helm-$H-linux-amd64.tar.gz
[ -e helm ] || { get "$f" "https://get.helm.sh/$f" "$(curl -fsSL "https://get.helm.sh/$f.sha256sum" | cut -d' ' -f1)"; tar -xzf "$f" --strip-components=1 linux-amd64/helm; rm "$f"; }
echo "$*" > versions

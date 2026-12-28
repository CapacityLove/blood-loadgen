#!/usr/bin/env python3
"""Подорожал ли запрос: cpu_growth.py БЫЛО СТАЛО — два вывода bench/run.sh. Дороже чем на 5 % — предупреждение: таблица ёмкости устарела."""
import re, sys
def cost(path):
    """Мс CPU на запрос у blood по строкам замера."""
    rows = re.findall(r"^(?:BENCH )?(\S+ +\S+ +\d+) blood +(\S+) +\|[^|]*\| +([\d.]+)", open(path).read(), re.M)
    return {" ".join(what.split()) + f" @{cores}": float(ms) for what, cores, ms in rows}
old, new = cost(sys.argv[1]), cost(sys.argv[2]); both = [k for k in new if k in old and old[k] > 0]
if not both: sys.exit("нет общих строк blood: сравнивать нечего")
worse = [k for k in both if new[k] > old[k] * 1.05]
for k in worse: print(f"warning: capacity_stale: {k}: {old[k]} → {new[k]} мс CPU на запрос (+{(new[k] / old[k] - 1) * 100:.0f} %): замерь ёмкость заново, bench/capacity.sh")
if not worse: print(f"ok: {len(both)} строк, запрос не подорожал")

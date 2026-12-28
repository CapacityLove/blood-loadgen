#!/usr/bin/env python3
"""Брокеры, базы и свои протоколы на живом движке: check.py LOADGEN [случай…]. Цели — настоящие серверы, каждый случай — на 1 и 4 потоках."""
import os; os.environ["LOADGEN_LOCK"] = "off"  # случай держит свой сервер рядом, прогоны других стендов не мешают
import glob, importlib, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wires
for f in sorted(glob.glob(os.path.join(os.path.dirname(os.path.abspath(__file__)), "case_*.py"))): importlib.import_module(os.path.basename(f)[:-3])
wires.alone()
for name, f in wires.checks.items(): wires.checks[name] = wires.tidy(f)
try: wires.main(sys.argv[2:])
finally: wires.leave()

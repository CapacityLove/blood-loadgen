#!/usr/bin/env python3
"""Отбирает из JSON-Schema-Test-Suite (2020-12) примеры со словами, которые движок проверяет:
oracle/schema/suite.py ПАПКА_НАБОРА > testdata/golden/json-schema-suite.json"""
import glob, json, os, subprocess, sys

ROOT = sys.argv[1]
WORDS = set("""$ref $defs definitions type const enum minimum maximum exclusiveMinimum exclusiveMaximum multipleOf minLength maxLength pattern items
 prefixItems minItems maxItems uniqueItems required properties additionalProperties patternProperties minProperties maxProperties allOf anyOf oneOf not
 $schema $comment title description format default example examples deprecated readOnly writeOnly contentEncoding contentMediaType""".split())
MAPS, LISTS, ONE = {"$defs", "definitions", "properties", "patternProperties"}, {"allOf", "anyOf", "oneOf", "prefixItems"}, {"items", "additionalProperties", "not"}

def unsupported(s):
    if isinstance(s, bool): return None
    for k, v in s.items():
        if k not in WORDS: return k
        if k == "$schema" and not v.startswith("https://json-schema.org/"): return "own vocabulary"
        if k == "$ref" and not v.startswith("#"): return "remote $ref"
        if k == "$ref" and v != "#" and not v.startswith("#/"): return "$anchor"
        for sub in v.values() if k in MAPS else v if k in LISTS else [v] if k in ONE else []:
            why = unsupported(sub)
            if why: return why
    return None

def fits(text):
    """Подходит ли пример 2020-12: алгоритм из README набора."""
    ok = True
    for term in filter(None, text.split(",")):
        sign = "<=" if term.startswith("<=") else "=" if term.startswith("=") else ""
        version = int(term[len(sign):])
        ok = 2020 <= version if sign == "<=" else 2020 == version if sign == "=" else 2020 >= version
        if 2020 <= version: break
    return ok

out, left, tests = [], {}, 0
for path in sorted(glob.glob(os.path.join(ROOT, "validation/tests/*.json"))):
    for group in json.load(open(path))["tests"]:
        if not fits(group.get("compatibility", "")): continue
        tags = [t for t in group.get("tags", []) if t != "format-annotation"]
        why = "tag " + tags[0] if tags else unsupported(group["schema"])
        if why: left[why] = left.get(why, 0) + 1; continue
        own = [t for t in group["tests"] if fits(t.get("compatibility", "")) and not t.get("tags")]
        tests += len(own)
        out.append({"file": os.path.basename(path), "description": group["description"], "schema": group["schema"],
            "tests": [{"description": t["description"], "data": t["data"], "valid": t["valid"]} for t in own]})
commit = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
sys.stderr.write("взято схем %d, примеров %d; не взято: %s\n" % (len(out), tests, dict(sorted(left.items()))))
json.dump({"source": "https://github.com/json-schema-org/JSON-Schema-Test-Suite " + commit, "license": open(os.path.join(ROOT, "LICENSE")).read(), "cases": out},
    sys.stdout, ensure_ascii=True, separators=(",", ":"))

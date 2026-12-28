#!/bin/bash
# coordinator-cases.sh EDGE — построчно — каждый переход step() из тестов координатора edge: {state, event, now, effects, after, due}
# и каждая выдача команд {state, part, commands}. От состояния остаётся то, что решает переходы: ход и счёт — дело Worker.
set -eu
edge=$(realpath "$1"); t=$(mktemp -d); trap 'rm -r "$t"' EXIT
for d in "$edge"/* "$edge"/.[a-z]*; do case $d in */src|*/.wrangler|*/.git) ;; *) ln -s "$d" "$t/$(basename "$d")" ;; esac; done; rm "$t/test"; cp -r "$edge/src" "$edge/test" "$t"
python3 - "$t/src/coordinator" <<'X'
import re, sys; d = sys.argv[1]
s = open(f"{d}/step.ts").read()
s = s.replace("export function step(", "function stepReal(", 1) + '''
const pick = (row: any, keys: string[]) => Object.fromEntries(keys.flatMap((k) => (row?.[k] === undefined ? [] : [[k, row[k]]])))
const META = ["status", "createdAt", "t0Ms", "startingAt", "drainReason", "drainDeadline", "submitDeadline", "sealedK", "stoppedAt", "stopGraceMs", "setupStartedAt", "setupOutputs", "setupDone", "leaderPart", "teardownDone", "teardownDeadline", "pendingDrain", "closing", "controls", "steps", "planEndMs", "keepGoing"]
const small = (e: any) => (e?.summary === undefined ? e : { ...e, summary: { requests: e.summary.requests ?? 0 } })
export const essence = (s: any) => structuredClone({
  meta: { ...pick(s.meta, META), ...(s.meta.closing === undefined ? {} : { closing: { ...s.meta.closing, effect: small(s.meta.closing.effect) } }) },
  parts: Object.entries(s.parts).map(([key, p]: any) => ({ part: Number(key), ...pick(p, ["status", "label", "weight", "watermark", "ackSeq", "lastSeen", "syncCount", "commands"]) })),
  open: Object.values(s.open).map((b: any) => pick(b, ["k", "parts", "evidence"])),
  evidence: s.evidence,
})
const event = (e: any) => {
  if (e.type === "started") return { type: e.type, t0: e.t0, spec: pick(e.spec, ["duration_s", "drain_s"]) }
  if (e.type !== "part") return e
  const m = e.message
  if (m.type !== "frame") return { ...e, message: small(m) }
  const f = m.frame
  return { ...e, message: { type: "frame", frame: { ...pick(f, ["schema", "part", "seq", "watermark", "judged", "order", "health"]), buckets: f.buckets.map((b: any) => pick(b, ["k", "stage_id", "sent", "failed", "evidence"])) } } }
}
export function step(stored: Stored, e: CoordinatorEvent, now: number) {
  const state = essence(stored)
  const out = stepReal(stored, e, now)
  console.log("CASE " + JSON.stringify({ state, event: event(e), now, effects: out.effects.map(small), after: essence(out.state), due: nextAlarm(out.state) ?? null }))
  return out
}
'''
open(f"{d}/step.ts", "w").write(s)
s = open(f"{d}/stages.ts").read()
s = s.replace("export function takeCommands(", "function takeReal(", 1) + '''
import { essence } from "./step"
export function takeCommands(state: Stored, part: number): CoordinatorCommand[] {
  const before = essence(state)
  const commands = takeReal(state, part)
  if (commands.length > 0) console.log("CASE " + JSON.stringify({ state: before, take: part, commands }))
  return commands
}
'''
open(f"{d}/stages.ts", "w").write(s)
X
cd "$t"; bunx vitest run test/coordinator-step.test.ts test/coordinator-search.test.ts test/coordinator.test.ts > out.txt 2>&1 || true
grep -aE "Tests |FAIL" out.txt | head -5 >&2
python3 - out.txt <<'X'
import json, sys
seen, rows = set(), []
def cut(v):  # длинные замеры — не дело корпуса
    if isinstance(v, str) and len(v) > 200: return v[:8]
    if isinstance(v, list): return [cut(x) for x in v]
    return {k: cut(x) for k, x in v.items()} if isinstance(v, dict) else v
for line in open(sys.argv[1], errors="replace"):
    at = line.find("CASE {")
    if at < 0: continue
    text = json.dumps(cut(json.loads(line[at + 5:])), separators=(",", ":"), ensure_ascii=False)
    if text not in seen: seen.add(text); rows.append(text)
print("\n".join(rows))
X

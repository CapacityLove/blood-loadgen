#!/bin/bash
# merge-cases.sh EDGE КУДА — все вызовы mergeSummaries из тестов edge: по строке {parts, sum} на вызов.
set -eu
edge=$(realpath "$1"); to=$(realpath -m "$2"); t=$(mktemp -d); trap 'rm -r "$t"' EXIT
for d in "$edge"/*; do ln -s "$d" "$t/$(basename "$d")"; done; rm "$t/src" "$t/test"; cp -r "$edge/src" "$edge/test" "$t"
cat >> "$t/src/merge.ts" <<'X'

import { appendFileSync } from "node:fs"
export function mergeSummaries(parts: ReadonlyArray<RunPartResult>): Summary | undefined {
  const sum = mergeSummariesReal(parts)
  if (sum !== undefined) appendFileSync(process.env.MERGE_CASES!, JSON.stringify({ parts, sum }) + "\n")
  return sum
}
X
sed -i 's/^export function mergeSummaries(\(.*\)$/function mergeSummariesReal(\1/;t' "$t/src/merge.ts"
# Дописанную обёртку переименовал и sed: вернуть ей имя.
python3 - "$t/src/merge.ts" <<'X'
import sys; p = sys.argv[1]; s = open(p).read(); i = s.rindex("function mergeSummariesReal("); open(p, "w").write(s[:i] + "export function mergeSummaries(" + s[i + len("function mergeSummariesReal("):])
X
: > "$to"; cd "$t"
echo 'import { mock } from "bun:test"; mock.module("cloudflare:workers", () => ({ env: {}, DurableObject: class {}, WorkerEntrypoint: class {}, WorkflowEntrypoint: class {} })); mock.module("cloudflare:test", () => ({ env: {}, SELF: {} }))' > "$t/stub.ts"
MERGE_CASES=$to bun test --preload ./stub.ts ./test/merge.test.ts ./test/merge-engine.test.ts ./test/summary-v2.test.ts ./test/post-merge.test.ts > "$to.log" 2>&1 || { tail -5 "$to.log"; }
wc -l < "$to"

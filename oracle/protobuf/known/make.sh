#!/bin/bash
# Собирает testdata/protobuf/known.{codec.json,jsonl}: types — компилятор edge (EDGE_DIR), кадры и JSON — Go protojson.
set -e; cd "$(dirname "$0")"; OUT=$(realpath ../../../testdata/protobuf); T=$(mktemp -d)
python3 -m grpc_tools.protoc -I"$OUT" --include_imports --descriptor_set_out="$T/known.binpb" known.proto
GOFLAGS=-mod=mod go run . "$T/known.binpb" < cases.jsonl > "$OUT/known.jsonl"
cat > "$EDGE_DIR/cli/known-tmp.ts" <<X
import { readFileSync } from "node:fs"
import { Result } from "effect"
import { protobufTypes, readProtoSchema } from "./protobuf-schema.js"
const { root } = Result.getOrThrow(readProtoSchema("data/known.binpb", () => readFileSync("$T/known.binpb")))
console.log(JSON.stringify({ send: "known.M", receive: "known.M", ...Result.getOrThrow(protobufTypes(root, ["known.M"])) }))
X
bun "$EDGE_DIR/cli/known-tmp.ts" > "$OUT/known.codec.json"; rm -r "$EDGE_DIR/cli/known-tmp.ts" "$T"

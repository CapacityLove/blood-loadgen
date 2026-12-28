"""Случаи границ protobuf: кадры годных значений даёт `protoc --encode`. Печатает testdata/protobuf/ranges.json."""
import json, subprocess, tempfile, pathlib

KINDS = [("i32", 1, "int32"), ("i64", 2, "int64"), ("u32", 3, "uint32"), ("u64", 4, "uint64"), ("s32", 5, "sint32"), ("s64", 6, "sint64"),
         ("f32", 7, "fixed32"), ("f64", 8, "fixed64"), ("sf32", 9, "sfixed32"), ("sf64", 10, "sfixed64")]
work = pathlib.Path(tempfile.mkdtemp())
(work / "m.proto").write_text('syntax = "proto3";\nenum E { ZERO = 0; }\nmessage M {\n' + "".join(f"  {k} {n} = {i};\n" for n, i, k in KINDS)
                              + "  double d = 11;\n  float f = 12;\n  E e = 16;\n}\n")

def frame(field, text):
    r = subprocess.run(["protoc", "--encode=M", "m.proto"], cwd=work, input=f"{field}: {text}".encode(), capture_output=True)
    return r.stdout.hex() if r.returncode == 0 else None

out = []
def case(field, kind, value, text=None):
    row = {"field": field, "kind": kind, "value": value}
    got = frame(field, text or value.strip('"'))
    if got is not None: row["frame"] = got
    out.append(row)

for field, _, kind in KINDS:
    bits = 64 if "64" in kind else 32
    unsigned = kind[0] in "uf"
    low, high = (0, 2**bits - 1) if unsigned else (-2**(bits - 1), 2**(bits - 1) - 1)
    for n in [low - 1, low, low + 1, high - 1, high, high + 1]:
        # Числом JSON точно пишутся только 53 бита, шире — строкой.
        case(field, kind, str(n) if abs(n) < 2**53 else f'"{n}"')
    if bits == 64: case(field, kind, "1e30", str(10**30))
for n in [-2**31 - 1, -2**31, 2**31 - 1, 2**31]: case("e", "enum", str(n))
for v, t in [("1.5", None), ("3.4028234663852886e38", None), ('"Infinity"', "inf"), ('"-Infinity"', "-inf"), ('"NaN"', "nan")]: case("f", "float", v, t)
out.append({"field": "f", "kind": "float", "value": "1e300"})  # protoc молча пишет бесконечность
case("d", "double", "1e300")
print("[\n" + ",\n".join(" " + json.dumps(x) for x in out) + "\n]")

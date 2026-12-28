"""Вывод oracle/net.sh без времён, портов и порядка строк внутри сценария: что обязано совпасть всегда."""
import re, sys
part, out = [], []
def flush():
    if part: out.extend([part[0], *sorted(part[1:])]); part.clear()
for line in sys.stdin.read().splitlines():
    if line.startswith("--- "): flush()
    # Отказ сертификату — своей строкой: код, чей он и кем выдан; у прочих ошибок сертификата нет.
    if m := re.search(r", certificate: Option\.(?:None|Some \{ value: CertFault \{ code: (.*?), subject: (.*?), issuer: (.*?), not_after: (.*?) \} \})", line):
        line = line[:m.start()] + line[m.end():]
        if m[1]: part.append(f"certificate {m[1]}, {m[2]}, от {m[3]}, до {'даты' if re.fullmatch(r'20[0-9-]{8}T[0-9:]{8}Z', m[4]) else m[4]}")
    line = re.sub(r"NetTiming \{.*?reused: (\w+), got_conn: (\w+), .*?version: (\d), shape: .*?, detour: \d+ \}", r"reused=\1 conn=\2 http=\3", line)
    line = re.sub(r", code: FaultCode\.(\w+), phase: FaultPhase\.(\w+), place: \S*", r", \1/\2", line)
    line = re.sub(r"127\.0\.0\.1:\d+", "АДРЕС", line)
    if part and part[0] == "--- public" and not line.startswith("dials"): line = line.split(" ")[0]  # чужая страница меняется
    part.append(line.rstrip()[:150])
flush()
print("\n".join(out))

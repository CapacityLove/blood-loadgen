"""Статический ли это файл и той ли архитектуры: elf.py ФАЙЛ МАШИНА. Предел 15 МБ — на то, что скачивают (gzip, как слой образа)."""
import gzip, struct, sys
b = open(sys.argv[1], "rb").read(); machine = int(sys.argv[2])
if b[:6] != b"\x7fELF\x02\x01": sys.exit("не ELF64")
if struct.unpack_from("<H", b, 18)[0] != machine: sys.exit(f"архитектура {struct.unpack_from('<H', b, 18)[0]}, а нужна {machine}")
at, (size, n) = struct.unpack_from("<Q", b, 32)[0], struct.unpack_from("<HH", b, 54)
# PT_INTERP: файлу нужен загрузчик, в пустом образе его нет.
if any(struct.unpack_from("<I", b, at + i * size)[0] == 3 for i in range(n)): sys.exit("файл не статический")
if (n := len(gzip.compress(b, 6))) > 15_000_000: sys.exit(f"в сжатом виде {n} байт, предел 15000000")
print(f"статический, {len(b)} байт, сжатый {n}")

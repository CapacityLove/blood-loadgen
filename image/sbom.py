"""Состав файла в SPDX 2.3: sbom.py ФАЙЛ ВЕРСИЯ КОММИТ КОРНИ. Пакеты — из package.lock и vendor/, сертификаты — по сумме."""
import hashlib, json, os, re, sys
path, version, commit, roots = sys.argv[1:5]; root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
def digest(p): return hashlib.sha256(open(p, "rb").read()).hexdigest()
def package(name, version, where="NOASSERTION", **more): return {"SPDXID": "SPDXRef-" + re.sub(r"[^A-Za-z0-9.-]", "-", name), "name": name, "versionInfo": version, "downloadLocation": where, "filesAnalyzed": False, "licenseConcluded": "NOASSERTION", "licenseDeclared": "NOASSERTION", "copyrightText": "NOASSERTION", **more}
def tree(d):
    h = hashlib.sha256()
    for at, dirs, files in os.walk(d):
        dirs.sort()
        for f in sorted(files): h.update(f"{os.path.relpath(os.path.join(at, f), d)}\0{digest(os.path.join(at, f))}\n".encode())
    return h.hexdigest()
name = os.path.basename(path)
own = package(name, version, comment="The TLS library has not been audited by a third party.", checksums=[{"algorithm": "SHA256", "checksumValue": digest(path)}], **({"sourceInfo": f"commit {commit}"} if commit else {}))
deps = [package("blood:" + n, v, f"git+{url}@{c}") for n, url, v, c in re.findall(r'name: "([^"]+)"\s+url: "([^"]+)"\s+version: "([^"]+)"(?:\s+ref: "[^"]+")?\s+commit: "([0-9a-f]+)"', open(f"{root}/package.lock").read())]
if not deps: sys.exit("в package.lock нет ни одного пакета")
vendor = [package("vendor:" + d, "patched", checksums=[{"algorithm": "SHA256", "checksumValue": tree(f"{root}/vendor/{d}")}], comment="The sum is over the names and sums of its files.") for d in sorted(os.listdir(f"{root}/vendor")) if os.path.isdir(f"{root}/vendor/{d}")]
others = [package("musl", "see the build host"), package("ca-certificates.crt", digest(roots)[:16], checksums=[{"algorithm": "SHA256", "checksumValue": digest(roots)}], comment="Only in the image.")]
print(json.dumps({"spdxVersion": "SPDX-2.3", "dataLicense": "CC0-1.0", "SPDXID": "SPDXRef-DOCUMENT", "name": name, "documentNamespace": f"https://capacitylab.dev/spdx/{name}-{digest(path)[:16]}",
    "creationInfo": {"created": "1970-01-01T00:00:00Z", "creators": ["Tool: image/sbom.py"]}, "documentDescribes": [own["SPDXID"]], "packages": [own, *deps, *vendor, *others],
    "relationships": [{"spdxElementId": "SPDXRef-DOCUMENT", "relationshipType": "DESCRIBES", "relatedSpdxElement": own["SPDXID"]}, *({"spdxElementId": own["SPDXID"], "relationshipType": "DEPENDS_ON", "relatedSpdxElement": x["SPDXID"]} for x in [*deps, *vendor, *others])]}, indent=1))

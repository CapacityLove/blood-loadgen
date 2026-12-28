"""Свой центр сертификации стенда приёмника OTLP."""
import ssl, subprocess, tempfile

class Center:
    """Свой центр сертификации: сертификаты приёмника и генератора выпускает OpenSSL."""
    def __init__(c, name="corp root"):
        c.dir = tempfile.mkdtemp(); c.openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", f"/CN={name}", "-keyout", "ca.key", "-out", "ca.pem")
        for who, name in (("server", "localhost"), ("other", "otel.other"), ("gen", "generator"), ("target", "for-target")):
            open(f"{c.dir}/{who}.ext", "w").write(f"subjectAltName=DNS:{name}\n")
            c.openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}", "-keyout", f"{who}.key", "-out", f"{who}.csr")
            c.openssl("x509", "-req", "-in", f"{who}.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-days", "2", "-extfile", f"{who}.ext", "-out", f"{who}.pem")
    def openssl(c, *args): subprocess.run(["openssl", *args], cwd=c.dir, check=True, capture_output=True)
    def text(c, name): return open(f"{c.dir}/{name}").read()
    def context(c, who="server", must=ssl.CERT_REQUIRED):
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(f"{c.dir}/{who}.pem", f"{c.dir}/{who}.key"); ctx.load_verify_locations(f"{c.dir}/ca.pem"); ctx.verify_mode = must; return ctx

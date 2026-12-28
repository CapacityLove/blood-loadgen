"""nginx для сверок: настоящий сервер TLS и HTTP/2 с журналом соединений."""
import shutil, socket, subprocess, sys, time
from stand import *

if not shutil.which("nginx"): sys.exit("СБОЙ: нужен nginx")
def free():
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); return s.getsockname()[1]
def up(port):
    for _ in range(200):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0: return
        time.sleep(.02)
    raise AssertionError(f"порт {port} не открылся")
class Nginx:
    """nginx с TLS; `rows` — строки журнала: возобновлён ли сеанс, версия, шифр, группа, номер сертификата клиента."""
    def __init__(self, conf="", http2="off", protocols="TLSv1.2 TLSv1.3"):
        self.dir = tempfile.mkdtemp(dir=tmp); self.port = free(); os.chmod(tmp, 0o755); os.chmod(self.dir, 0o755); self.key()
        open(f"{self.dir}/nginx.conf", "w").write(f"""worker_processes 2; pid {self.dir}/pid; error_log {self.dir}/error.log; events {{ worker_connections 4096; }}
http {{ access_log off; log_format t '$connection_requests $ssl_session_reused $ssl_protocol $ssl_cipher $ssl_curve $ssl_client_serial $request_uri';
  server {{ listen 127.0.0.1:{self.port} ssl reuseport backlog=4096; http2 {http2}; ssl_certificate {tmp}/server.pem; ssl_certificate_key {tmp}/server.key; ssl_protocols {protocols};
    ssl_session_cache off; ssl_session_ticket_key {self.dir}/ticket; access_log {self.dir}/log t; keepalive_requests 100000; {conf}
    location / {{ return 200 ok; }} }} }}""")
        subprocess.run(["nginx", "-c", f"{self.dir}/nginx.conf", "-e", f"{self.dir}/error.log"], check=True); up(self.port)
        self.url = f"https://localhost:{self.port}"
    def key(self): open(f"{self.dir}/ticket", "wb").write(os.urandom(80))
    def rotate(self): self.key(); subprocess.run(["nginx", "-c", f"{self.dir}/nginx.conf", "-s", "reload"], check=True, capture_output=True)
    def reload(self, change):
        """Меняет настройку на ходу."""
        path = f"{self.dir}/nginx.conf"; text = change(open(path).read()); open(path, "w").write(text)
        subprocess.run(["nginx", "-c", path, "-s", "reload"], check=True, capture_output=True)
    def rows(self): time.sleep(.1); out = [x.split(" ") for x in open(f"{self.dir}/log")]; open(f"{self.dir}/log", "w").close(); return out
    def fresh(self): return [x for x in self.rows() if x[0] == "1"]
    def stop(self): subprocess.run(["nginx", "-c", f"{self.dir}/nginx.conf", "-s", "stop"], capture_output=True)
class serving_with:
    def __init__(self, **x): self.x = x
    def __enter__(self): self.n = Nginx(**self.x); return self.n
    def __exit__(self, *_): self.n.stop()

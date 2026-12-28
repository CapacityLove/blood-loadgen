"""Приёмка 4.22: папка LOAD/ → движок → живой агент Pipecat с Silero. clips.py LOADGEN питоном из окружения pipecat (см. run.sh) и webrtcvad.
Агент записывает услышанное; запись судят те же Silero и WebRTC VAD, что и при нарезке (`cut.py`)."""
import atexit, glob, json, os, shutil, socket, subprocess, sys, tempfile, time, urllib.request, ssl, wave
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.dirname(os.path.dirname(os.path.abspath(__file__)))]
from cut import decode, score
from loadfolder import check, done, folder, run, same, step
import numpy as np
here, d = os.path.dirname(os.path.abspath(__file__)), tempfile.mkdtemp()
sh = lambda *a: subprocess.run(a, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
sh("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", d + "/ca.key", "-out", d + "/ca.pem", "-days", "3", "-subj", "/CN=clips-ca")
sh("openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", d + "/key", "-out", d + "/csr", "-subj", "/CN=localhost")
open(d + "/ext", "w").write("subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth")
sh("openssl", "x509", "-req", "-in", d + "/csr", "-CA", d + "/ca.pem", "-CAkey", d + "/ca.key", "-CAcreateserial", "-days", "3", "-out", d + "/crt", "-extfile", d + "/ext")
# Чем агент отвечает: любая речь; берём собственный клип движка.
said = os.environ.get("ANSWER") or sys.exit("ANSWER — ogg, которым отвечает агент")
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
records = d + "/records"; os.mkdir(records)
agent = subprocess.Popen([sys.executable, here + "/agent.py", str(port), d + "/crt", d + "/key", said, records], env={**os.environ, "LOGURU_LEVEL": "WARNING"}, stdout=open(d + "/agent.log", "w"), stderr=subprocess.STDOUT); atexit.register(agent.kill)
trust = ssl._create_unverified_context()  # Python 3.13 строже проверяет учебный CA; настоящую проверку делает движок
for _ in range(240):
    try: urllib.request.urlopen(f"https://localhost:{port}/stats", context=trust); break
    except Exception: time.sleep(.5)
else: sys.exit(open(d + "/agent.log").read()[-2000:])
def wav(rate, channels, pcm):
    p = d + "/x.wav"
    with wave.open(p, "wb") as w: w.setnchannels(channels); w.setsampwidth(2); w.setframerate(rate); w.writeframes((np.repeat(pcm, channels) * 32767).astype("<i2").tobytes())
    return open(p, "rb").read()
def call(clip, files={}, data={}):
    voice = {"smallwebrtc": {"signaling": f"wss://localhost:{port}/api/v1/ws/public/signaling/{{$response.body#/session_token}}", "host": f"localhost:{port}"}, "turns": [{"say": clip}, {"listen": {"timeout": "8s", "silence": "500ms"}}]}
    return folder([step("call", "/api/v1/public/embed/init", "post", requestBody={"contentType": "application/json", "payload": {}}, **{"x-capacitylab-voice": voice})], data, files=files)
said16 = decode(said, 16000)
own = {"greeting": {"path": "data/greeting.wav", "contentType": "audio/wav"}}
stereo = {"data/greeting.wav": wav(48000, 2, decode(said, 48000)[:48000 * 3])}
for threads in (1, 4):
    for clip in ("speech", "speech-en-2", "speech-ru", "speech-es", "speech-de", "greeting"):
        for f in glob.glob(records + "/*"): os.unlink(f)
        s, out = run(call(clip, stereo if clip == "greeting" else {}, own if clip == "greeting" else {}), f"https://localhost:{port}", threads, "--iterations", "3", "--ca-cert", d + "/ca.pem")
        v = s.get("voice", {})
        same(f"{threads}: {clip}: агент ответил на каждый", (v.get("turns"), v.get("completed"), v.get("clip_set"), v.get("no_audio")), (3, 3, 2, 0))
        time.sleep(1); heard = [score(decode(f, 16000)) for f in glob.glob(records + "/*.wav")]
        good = [h for h in heard if h[0] >= .8 and h[1] >= .8]
        same(f"{threads}: {clip}: услышанное — речь для Silero и WebRTC {[(round(a, 2), round(b, 2)) for a, b, _ in heard]}", len(good), 3)
for name, bytes_, kind, want in (("44,1 кГц", wav(44100, 1, said16[:16000]), "audio/wav", "44100 Hz"), ("mp3", b"ID3\x04", "audio/mpeg", "audio/mpeg"), ("тишина", wav(16000, 1, np.zeros(16000)), "audio/wav", "silent")):
    code, out = check(call("greeting", {"data/greeting.wav": bytes_}, {"greeting": {"path": "data/greeting.wav", "contentType": kind}}))
    same(f"{name}: отказ с командой ffmpeg", (code, want in out, "ffmpeg -i" in out), (2, True, True))
done()

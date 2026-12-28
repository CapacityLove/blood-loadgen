"""Клипы 4.22 из записей LibriVox (общественное достояние): cut.py ПАПКА-MP3 КУДА. Нужны av, numpy, onnxruntime, webrtcvad и модель Silero из pipecat-ai.
Берёт из каждой записи одну фразу между паузами, внутри которой нет тишины дольше 150 мс: агент с порогом 0,2 с не должен ответить посреди клипа."""
import io, os, sys, urllib.request
import av, numpy as np, onnxruntime, pipecat, webrtcvad
SOURCES = {  # имя: (запись archive.org, файл, длина клипа или None)
    "speech": ("tom_sawyer_librivox", "TSawyer_03-04_twain.mp3", 4.02),  # длина прежнего клипа: сценарии и сверка с Go не сдвигаются
    "speech-en-2": ("moby_dick_librivox", "mobydick_003_melville.mp3", None),
    "speech-ru": ("childhood_russian_librivox", "Leo-Tolstoy-Detstvo-RUSSIAN-02-Maman.mp3", None),
    "speech-es": ("novelas_cortas_krs_librivox", "novelascortas_03_alarcon.mp3", None),
    "speech-de": ("grimm_maerchen_1_librivox", "grimm_122_kornaehre.mp3", None),
}
model = os.path.join(os.path.dirname(pipecat.__file__), "audio/vad/data/silero_vad.onnx")
options = onnxruntime.SessionOptions(); options.intra_op_num_threads = 1; options.log_severity_level = 3
session = onnxruntime.InferenceSession(model, options, providers=["CPUExecutionProvider"])
def silero(pcm16k):
    """Уверенность на каждое окно в 32 мс."""
    state, context, out = np.zeros((2, 1, 128), np.float32), np.zeros((1, 64), np.float32), []
    for i in range(0, len(pcm16k) - 511, 512):
        x = np.concatenate([context, pcm16k[None, i:i + 512]], 1).astype(np.float32); context = x[:, -64:]
        p, state = session.run(None, {"input": x, "state": state, "sr": np.array(16000, np.int64)}); out.append(float(p.reshape(-1)[0]))
    return np.array(out)
def webrtc(pcm16k):
    vad, x = webrtcvad.Vad(3), (np.clip(pcm16k, -1, 1) * 32767).astype("<i2")
    return np.array([vad.is_speech(x[i:i + 480].tobytes(), 16000) for i in range(0, len(x) - 479, 480)])
def decode(source, rate, seconds=None):
    r, out = av.AudioResampler(format="flt", layout="mono", rate=rate), []
    with av.open(source) as f:
        for frame in f.decode(audio=0):
            out += [x.to_ndarray().reshape(-1) for x in r.resample(frame)]
            if seconds and frame.time and frame.time > seconds: break
    return np.concatenate(out)
def ogg(pcm48k, path):
    """Ровно len/960 пакетов по 20 мс."""
    raw = io.BytesIO()
    with av.open(raw, "w", format="ogg") as f:
        s = f.add_stream("libopus", rate=48000, layout="mono"); s.bit_rate = 32000; s.options = {"application": "voip", "frame_duration": "20", "vbr": "on"}
        r = av.AudioResampler(format="s16", layout="mono", rate=48000, frame_size=960)
        x = av.AudioFrame.from_ndarray((np.clip(pcm48k[:len(pcm48k) - 312], -1, 1) * 32767).astype("<i2")[None], format="s16", layout="mono"); x.sample_rate = 48000
        for y in r.resample(x) + r.resample(None):
            for p in s.encode(y): f.mux(p)
        for p in s.encode(None): f.mux(p)
    open(path, "wb").write(raw.getvalue())
def score(pcm16k):
    s, w = silero(pcm16k), webrtc(pcm16k); loud = np.where(s >= .3)[0]
    if len(loud) == 0: return 0, 0, 0
    inside = s[loud[0]:loud[-1] + 1]; quiet = run = 0
    for ok in inside >= .5: run = 0 if ok else run + 1; quiet = max(quiet, run)
    a, b = int(loud[0] * 512 / 480), int(loud[-1] * 512 / 480) + 1
    return float((inside >= .7).mean()), float(w[a:b].mean()), quiet * 32
if __name__ == "__main__":
    src, dst = sys.argv[1:3]; os.makedirs(dst, exist_ok=True)
    for name, (item, file, exact) in SOURCES.items():
        mp3 = f"{src}/{file}"
        if not os.path.exists(mp3): urllib.request.urlretrieve(f"https://archive.org/download/{item}/{file}", mp3)
        x48, x16 = decode(mp3, 48000, 420), decode(mp3, 16000, 420); s = silero(x16); best = None
        spans, start, gap = [], None, 0
        for i, p in enumerate(s):
            if p >= .5: start = i if start is None else start; gap = 0
            elif start is not None:
                gap += 1
                if gap == 5: spans.append((start, i - gap + 1)); start = None
        for a, b in spans:
            sec = (b - a) * .032
            if a * .032 < 60 or not ((3.4 if exact else 2.4) <= sec <= (exact - .16 if exact else 4.2)): continue
            total = exact or np.ceil((sec + .16) / .02) * .02; end = b * .032 + .08; begin = end - total; lead = b * .032 - sec - .08
            y = x48[round(begin * 48000):round(begin * 48000) + round(total * 48000)].copy(); y[:max(0, round((lead - begin) * 48000))] = 0
            fade = np.linspace(0, 1, 960); k = max(0, round((lead - begin) * 48000)); y[k:k + 960] *= fade; y[-960:] *= fade[::-1]
            y *= min(.1 / np.sqrt((y ** 2).mean()), .9 / np.abs(y).max())
            ogg(y, "/tmp/try.ogg"); good, rtc, quiet = score(decode("/tmp/try.ogg", 16000))
            if quiet <= 96 and (best is None or good + rtc > best[0] + best[1]): best = (good, rtc, quiet, begin, total, y)
        good, rtc, quiet, begin, total, y = best; ogg(y, f"{dst}/{name}.ogg")
        print(f"{name}: {item}/{file} с {begin:.2f} с, {total:.2f} с, Silero {good:.2f}, WebRTC {rtc:.2f}, тишина внутри {quiet} мс, {os.path.getsize(f'{dst}/{name}.ogg')} Б", flush=True)

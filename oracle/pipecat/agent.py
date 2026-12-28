"""Живой агент Pipecat для сверки звонков: agent.py ПОРТ CERT KEY SPEECH [ПАПКА-ЗАПИСЕЙ].
Сигналинг повторяет Dograh (api/routes/webrtc_signaling.py), дальше всё настоящее: SmallWebRTCConnection, SmallWebRTCTransport, Silero VAD.
Моделей нет: договорил собеседник — агент отвечает записанной фразой. Режим — приставка сессии: call, greet, bye, long, mute, own."""
import asyncio, os, sys, time, uuid, wave
import av, uvicorn
from aiortc.sdp import candidate_from_sdp
from fastapi import FastAPI, Request, Response, WebSocket, WebSocketDisconnect
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.frames.frames import EndFrame, InputAudioRawFrame, TTSAudioRawFrame, VADUserStartedSpeakingFrame, VADUserStoppedSpeakingFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.audio.vad_processor import VADProcessor
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.transports.base_transport import TransportParams
from pipecat.transports.smallwebrtc.connection import SmallWebRTCConnection
from pipecat.transports.smallwebrtc.transport import SmallWebRTCTransport
from pipecat.workers.runner import WorkerRunner

port, cert, key, speech = int(sys.argv[1]), *sys.argv[2:5]
records = sys.argv[5] if len(sys.argv) > 5 else None
RATE = 24000


def phrase():
    out, r = b"", av.AudioResampler(format="s16", layout="mono", rate=RATE)
    with av.open(speech) as f:
        for frame in f.decode(audio=0):
            for x in r.resample(frame): out += x.to_ndarray().tobytes()
    return out


CLIP = phrase()
print("фраза, с:", len(CLIP) / 2 / RATE, flush=True)
stats = {"calls": 0, "live": 0, "heard": 0, "said": 0, "closed": 0, "errors": 0}


class Brain(FrameProcessor):
    def __init__(self, mode, name):
        super().__init__()
        self.mode, self.name_, self.pcm, self.rate = mode, name, b"", 16000

    async def say(self, times=1):
        stats["said"] += 1
        step = RATE // 50 * 2 * 5
        audio = CLIP * times
        for i in range(0, len(audio), step):
            await self.push_frame(TTSAudioRawFrame(audio=audio[i : i + step], sample_rate=RATE, num_channels=1))

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if isinstance(frame, InputAudioRawFrame) and records:
            self.pcm += frame.audio; self.rate = frame.sample_rate
        if isinstance(frame, VADUserStartedSpeakingFrame): await self.broadcast_interruption()
        if isinstance(frame, VADUserStoppedSpeakingFrame):
            stats["heard"] += 1
            if self.mode != "mute": await self.say(5 if self.mode == "long" else 1)
            if self.mode == "long": self.mode = "call"
            if self.mode == "bye": await self.push_frame(EndFrame())
        await self.push_frame(frame, direction)

    def save(self):
        if not records or not self.pcm: return
        with wave.open(f"{records}/{self.name_}.wav", "wb") as w:
            w.setnchannels(1); w.setsampwidth(2); w.setframerate(self.rate); w.writeframes(self.pcm)


async def talk(pc, mode, name):
    transport = SmallWebRTCTransport(webrtc_connection=pc, params=TransportParams(audio_in_enabled=True, audio_out_enabled=True,
        audio_in_sample_rate=16000, audio_out_sample_rate=RATE))
    brain = Brain(mode, name)
    vad = VADProcessor(vad_analyzer=SileroVADAnalyzer(params=VADParams(stop_secs=0.2)))
    worker = PipelineWorker(Pipeline([transport.input(), vad, brain, transport.output()]),
        params=PipelineParams(audio_in_sample_rate=16000, audio_out_sample_rate=RATE), enable_rtvi=False)

    @transport.event_handler("on_client_connected")
    async def connected(_t, _c):
        if mode == "greet": await brain.say()

    @transport.event_handler("on_client_disconnected")
    async def gone(_t, _c): await worker.cancel()

    stats["live"] += 1
    try:
        runner = WorkerRunner(handle_sigint=False)
        await runner.add_workers(worker)
        await runner.run()
    except Exception as e:
        stats["errors"] += 1; print("pipeline", repr(e), flush=True)
    finally:
        stats["live"] -= 1; brain.save()


app = FastAPI()
tasks = set()


@app.post("/api/v1/public/embed/init")
async def init(request: Request): return {"session_token": f"{request.query_params.get('mode', 'call')}-{uuid.uuid4().hex}"}


@app.get("/api/v1/public/embed/turn-credentials/{token}")
async def turn(token): return Response(status_code=503)


@app.get("/stats")
async def show(): return stats


@app.websocket("/api/v1/ws/public/signaling/{token}")
async def signaling(ws: WebSocket, token: str):
    await ws.accept()
    pcs = {}
    try:
        while True:
            m = await ws.receive_json(); p = m.get("payload") or {}; pc_id = p.get("pc_id")
            if m.get("type") == "offer":
                stats["calls"] += 1
                pc = SmallWebRTCConnection(ice_servers=[], connection_timeout_secs=60)
                pc._pc_id = pc_id
                await pc.initialize(sdp=p["sdp"], type=p["type"])
                pcs[pc_id] = pc

                @pc.event_handler("closed")
                async def closed(c):
                    stats["closed"] += 1
                    if pcs.pop(c.pc_id, None):
                        try:
                            await ws.send_json({"type": "call-ended", "payload": {"workflow_run_id": 1, "pc_id": c.pc_id, "reason": "peer_connection_closed"}})
                            await ws.close(code=1000, reason="call ended")
                        except Exception: pass

                t = asyncio.create_task(talk(pc, token.split("-")[0], token)); tasks.add(t); t.add_done_callback(tasks.discard)
                a = pc.get_answer()
                await ws.send_json({"type": "answer", "payload": {"sdp": a["sdp"], "type": a["type"], "pc_id": a["pc_id"]}})
            elif m.get("type") == "ice-candidate" and pc_id in pcs and p.get("candidate"):
                try:
                    c = candidate_from_sdp(p["candidate"].get("candidate", ""))
                    c.sdpMid, c.sdpMLineIndex = p["candidate"].get("sdpMid"), p["candidate"].get("sdpMLineIndex")
                    await pcs[pc_id].add_ice_candidate(c)
                except Exception as e:
                    stats["errors"] += 1; print("candidate", repr(e), p["candidate"], flush=True)
    except (WebSocketDisconnect, RuntimeError): pass
    finally:
        for pc in list(pcs.values()): await pc.disconnect()


uvicorn.run(app, host="127.0.0.1", port=port, ssl_certfile=cert, ssl_keyfile=key, log_level="warning")

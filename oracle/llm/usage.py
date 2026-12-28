"""Приёмка 4.21: папка LOAD/ → движок → ответы четырёх провайдеров и сервера без полей. usage.py LOADGEN на 1 и 4 потоках."""
import http.server, json, os, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from loadfolder import done, folder, run, same, step
# Вход 1000, из них 900 из кеша; выход 50, из них 10 рассуждений — каждый провайдер говорит об этом по-своему.
SAID = {
    "anthropic": [{"type": "message_start", "message": {"usage": {"input_tokens": 100, "cache_read_input_tokens": 900, "cache_creation_input_tokens": 0, "output_tokens": 1}}},
        {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hi"}},
        {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"input_tokens": 100, "cache_read_input_tokens": 900, "cache_creation_input_tokens": 0, "output_tokens": 50, "output_tokens_details": {"thinking_tokens": 10}}}],
    "chat": [{"choices": [{"delta": {"content": "Hi"}}]}, {"choices": [], "usage": {"prompt_tokens": 1000, "completion_tokens": 50, "prompt_tokens_details": {"cached_tokens": 900}, "completion_tokens_details": {"reasoning_tokens": 10}}}],
    "responses": [{"type": "response.output_text.delta", "delta": "Hi"}, {"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 1000, "input_tokens_details": {"cached_tokens": 900}, "output_tokens": 50, "output_tokens_details": {"reasoning_tokens": 10}}}}],
    "gemini": [{"candidates": [{"content": {"parts": [{"text": "Hi"}]}}], "usageMetadata": {"promptTokenCount": 1000, "cachedContentTokenCount": 900, "candidatesTokenCount": 40, "thoughtsTokenCount": 10}}],
    "silent": [{"choices": [{"delta": {"content": "Hi"}}]}, {"choices": [], "usage": {"prompt_tokens": 1000, "completion_tokens": 50}}],
    # Промах: кеш назван, но пуст; первый токен позже.
    "miss": [{"choices": [{"delta": {"content": "Hi"}}]}, {"choices": [], "usage": {"prompt_tokens": 1000, "completion_tokens": 50, "prompt_tokens_details": {"cached_tokens": 0}}}],
}
heard = []
class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *_): pass
    def do_GET(self):
        name, _, query = self.path[1:].partition("?")
        if name == "told": heard.append(query); self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers(); return
        body = "".join(f"data: {json.dumps(x)}\n\n" for x in SAID[name]).encode()
        self.send_response(200); self.send_header("Content-Type", "text/event-stream"); self.send_header("Content-Length", str(len(body))); self.end_headers()
        if name == "miss": time.sleep(.3)
        self.wfile.write(body)
class S(http.server.ThreadingHTTPServer): daemon_threads = True; request_queue_size = 64
server = S(("127.0.0.1", 0), H); threading.Thread(target=server.serve_forever, daemon=True).start(); target = f"http://127.0.0.1:{server.server_port}"
PRICE = {"input_per_mtok": 3, "output_per_mtok": 15, "cache_read_per_mtok": 0.3, "cache_write_per_mtok": 3.75, "reasoning_per_mtok": 20}
def ask(name, price=PRICE, **x): return {**step(name, "/" + name), "x-capacitylab-stream": {"format": "sse", "pricing": price}, **x}
N = 8
for threads in (1, 4):
    heard.clear()
    steps = [ask("anthropic", outputs={"read": "$stream.usage.cache_read_tokens", "thought": "$stream.usage.reasoning_tokens"}), step("told", parameters=[{"name": "read", "in": "query", "value": "$steps.anthropic.outputs.read"}, {"name": "thought", "in": "query", "value": "$steps.anthropic.outputs.thought"}]),
        ask("chat"), ask("responses"), ask("gemini"), ask("silent"), ask("miss")]
    s, out = run(folder(steps), target, threads, "--iterations", str(N))
    if s["failed_rate"]: print(json.dumps(s.get("failures"))[:800], out[-1500:])
    by = {o["operation"]: o["stream"] for o in s["operations"] if "stream" in o}
    for name in ("anthropic", "chat", "responses", "gemini"):
        u = by[name]["usage"]
        same(f"{threads}: {name}: вход 1000, кеш 0,9, рассуждения 0,2", (u["cache_input"] / N, u["cache_read"] / u["cache_input"], u["cache_known"], u["cache_hits"], u["reasoning"] / u["reasoning_output"], u["reasoning_known"]), (1000, .9, N, N, .2, N))
        # 100*3 + 900*0,3 + 40*15 + 10*20 = 1370 микродолларов.
        same(f"{threads}: {name}: цена до микродоллара", (by[name]["cost_micros"], by[name]["priced_streams"], by[name]["no_cost"]), (1370 * N, N, 0))
        same(f"{threads}: {name}: длина входа и выхода", (round(u["input_len"]["med"]), round(u["output_len"]["med"])), (1000, 50))
    same(f"{threads}: прежние счётчики — слова провайдера", [(by[n]["input_tokens"] / N, by[n]["output_tokens"] / N) for n in ("anthropic", "gemini")], [(100, 50), (1000, 40)])
    u = by["silent"]["usage"]; same(f"{threads}: сервер без полей: неизвестно, а не 0; цена по общей", (u.get("cache_read"), u.get("reasoning"), u["cache_known"], u["reasoning_known"], by["silent"]["cost_micros"]), (None, None, 0, 0, 3750 * N))
    u = by["miss"]["usage"]; same(f"{threads}: промах", (u["cache_read"], u["cache_hits"], u["cache_known"], "first_event_hit_ms" in u), (0, 0, N, False))
    u = s["stream"]["usage"]; same(f"{threads}: первый токен попадания и промаха врозь", (u["first_event_hit_ms"]["med"] < 200 < u["first_event_miss_ms"]["med"], u["cache_known"], u["cache_hits"]), (True, 5 * N, 4 * N))
    same(f"{threads}: выходы шага", heard, ["read=900&thought=10"] * N)
    same(f"{threads}: в выводе прогона", ("prompt cache" in out, "cache hit" in out), (True, True))
done()

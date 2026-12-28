"""Сервер MCP на официальном SDK (обе версии протокола) и рядом заглушка с тем, чего SDK сам не сделает. server.py PORT LOG"""
import asyncio, contextlib, json, sys
import mcp_types as types, uvicorn
from mcp.server.lowlevel.server import Server
from mcp.server.streamable_http import EventStore
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.shared.exceptions import MCPError
log = open(sys.argv[2], "a", buffering=1)
def note(**x): log.write(json.dumps(x, ensure_ascii=False) + "\n")
text = {"type": "string"}
TOOLS = [types.Tool(name="search_docs", description="d", inputSchema={"type": "object", "required": ["query"], "additionalProperties": False, "properties": {"query": {**text, "x-mcp-header": "Query"}, "where": {"type": "object", "properties": {"region": {**text, "x-mcp-header": "Region"}, "limit": {"type": "integer", "x-mcp-header": "Limit"}}}}})] + [
    types.Tool(name=n, description="d", inputSchema={"type": "object", "properties": {"query": text, "a": {}, "b": {}}}) for n in ("slow", "broken", "refused", "ask", "report", "drop")]
class Events(EventStore):
    def __init__(self): self.all = []
    async def store_event(self, stream_id, message): self.all.append((stream_id, message)); return str(len(self.all))
    async def replay_events_after(self, last, send):
        from mcp.server.streamable_http import EventMessage
        stream = self.all[int(last) - 1][0]
        for i, (s, m) in enumerate(self.all[int(last):], int(last) + 1):
            if s == stream and m is not None: await send(EventMessage(m, str(i)))
        return stream
def make(name, **x):
    async def tools(ctx, params):
        at = int((params and params.cursor) or 0); page = TOOLS[at:at + 3]
        return types.ListToolsResult(tools=page, nextCursor=str(at + 3) if at + 3 < len(TOOLS) else None)
    async def call(ctx, p):
        note(tool=p.name, args=p.arguments, server=name)
        if p.name in ("slow", "drop"):
            for i in range(3):
                await asyncio.sleep(0.03); await ctx.session.send_progress_notification("t", float(i), related_request_id=ctx.request_id)
            if p.name == "drop": await ctx.close_sse_stream(); await asyncio.sleep(0.5)
        if p.name == "refused": raise MCPError(-32602, "no such customer 7")
        if p.name == "ask": return types.InputRequiredResult(inputRequests={"x": types.ElicitRequest(params=types.ElicitRequestFormParams(message="sure?", requestedSchema={"type": "object", "properties": {}}))}, requestState="s")
        return types.CallToolResult(content=[types.TextContent(type="text", text="привет")], isError=p.name == "broken")
    async def read(ctx, p): return types.ReadResourceResult(contents=[types.TextResourceContents(uri=p.uri, text="r")])
    async def prompt(ctx, p): return types.GetPromptResult(messages=[types.PromptMessage(role="user", content=types.TextContent(type="text", text=str(p.arguments)))])
    return StreamableHTTPSessionManager(Server(name, on_list_tools=tools, on_call_tool=call, on_read_resource=read, on_get_prompt=prompt, get_tool_input_schema=lambda n: next((t.input_schema for t in TOOLS if t.name == n), None)), **x)
managers = {"/mcp": make("mcp"), "/json": make("json", json_response=True), "/forget": make("forget", json_response=True), "/resume": make("resume", event_store=Events(), retry_interval=100)}
forgotten = set()
async def stub(path, body, headers, send):
    async def answer(status, kind, data, more=False, **x):
        await send({"type": "http.response.start", "status": status, "headers": [(b"content-type", kind.encode())]}); await send({"type": "http.response.body", "body": data.encode(), "more_body": more})
    rpc = json.loads(body or b"{}"); ok = lambda r: json.dumps({"jsonrpc": "2.0", "id": rpc.get("id"), "result": r}); sse = lambda t, i="": f"{i}event: message\ndata: {t}\n\n"
    if path == "/old" and headers.get("mcp-protocol-version") == "2026-07-28": return await answer(400, "application/json", json.dumps({"jsonrpc": "2.0", "id": "server-error", "error": {"code": -32600, "message": "Bad Request: Missing session ID"}}))
    if path == "/next": return await answer(400, "application/json", json.dumps({"jsonrpc": "2.0", "id": rpc.get("id"), "error": {"code": -32022, "message": "Unsupported protocol version", "data": {"supported": ["2027-01-01"], "requested": "2026-07-28"}}}))
    if path == "/html": return await answer(502, "text/html", "<h1>bad gateway</h1>")
    if path == "/loop": return await answer(200, "application/json", ok({"tools": [], "nextCursor": "same"}))
    if rpc.get("method") == "initialize": return await answer(200, "application/json", ok({"protocolVersion": "1999-01-01" if path == "/odd" else rpc["params"]["protocolVersion"], "capabilities": {}, "serverInfo": {"name": "s", "version": "1"}}))
    if rpc.get("method") == "notifications/initialized" or "method" not in rpc: return await answer(202, "text/plain", "")
    if rpc.get("method") == "tools/list": return await answer(200, "application/json", ok({"tools": [{"name": "one", "inputSchema": {"type": "object"}}]}))
    if path == "/ping":
        side = lambda id, m: json.dumps({"jsonrpc": "2.0", "id": id, "method": m})
        await answer(200, "text/event-stream", sse(side("p1", "ping")) + sse(side(1, "roots/list")) + sse(json.dumps({"jsonrpc": "2.0", "id": 77, "result": {"wrong": True}})), more=True); await asyncio.sleep(0.3)
        return await send({"type": "http.response.body", "body": sse(ok({"content": [{"type": "text", "text": "right"}]})).encode()})
    if path in ("/bigjson", "/bigsse"):
        text = ok({"content": [{"type": "text", "text": "x" * (2 << 20)}]})
        return await (answer(200, "application/json", text) if path == "/bigjson" else answer(200, "text/event-stream", sse(text)))
    if path == "/hang":
        await answer(200, "text/event-stream", sse(ok({"content": []})), more=True); return await asyncio.sleep(20)
    if path == "/cut": return await answer(200, "text/event-stream", sse(json.dumps({"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info", "data": 1}})))
async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        async with contextlib.AsyncExitStack() as stack:
            await receive()
            for m in managers.values(): await stack.enter_async_context(m.run())
            await send({"type": "lifespan.startup.complete"}); await receive()
        return await send({"type": "lifespan.shutdown.complete"})
    path, headers = scope["path"], {k.decode(): v.decode("latin-1") for k, v in scope["headers"]}
    body = b""
    while scope["method"] == "POST":
        part = await receive(); body += part.get("body", b"")
        if not part.get("more_body"): break
    rpc = json.loads(body) if body else {}; sid = headers.get("mcp-session-id")
    row = {"path": path, "http": scope["method"], "method": rpc.get("method"), "rpc": rpc, "headers": headers}
    if path not in managers:
        note(**row); return await stub(path, body, headers, send)
    if path == "/forget" and rpc.get("method") == "tools/call" and (q := rpc["params"]["arguments"]["query"]) not in forgotten:
        forgotten.add(q); await managers[path]._server_instances.pop(sid).terminate()
    sent = [False]
    async def again():
        if sent[0]: return await receive()
        sent[0] = True; return {"type": "http.request", "body": body, "more_body": False}
    async def out(m):
        if m["type"] == "http.response.start": row["status"] = m["status"]; row["type"] = dict(m["headers"]).get(b"content-type", b"").decode(); note(**row)
        await send(m)
    await managers[path].handle_request(scope, again, out)
uvicorn.run(app, host="127.0.0.1", port=int(sys.argv[1]), log_level="error", timeout_keep_alive=60)

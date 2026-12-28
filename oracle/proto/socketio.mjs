// Настоящие серверы Socket.IO: PORT — версия 4, PORT+1 — версия 2, PORT+2 — замолкает после входа.
// npm install --prefix /w/b-data/.oracle/socketio socket.io@4 socket.io2@npm:socket.io@2 ws
import { createServer } from "node:http"
import { createRequire } from "node:module"
const require = createRequire("/w/b-data/.oracle/socketio/x.js")
const { Server } = require("socket.io"); const { WebSocketServer } = require("ws")
const port = Number(process.argv[2])
const after = (ms, act) => setTimeout(act, ms)
const http = createServer((_, res) => res.writeHead(404).end())
// Переход с polling без cookie рукопожатия — отказ: так ведёт себя балансировщик с липкими сессиями.
http.on("upgrade", (req, socket) => { if (req.url.includes("sid=") && !(req.headers.cookie ?? "").includes("io=")) socket.destroy() })
const io = new Server(http, { cookie: { name: "io" }, pingInterval: 200, pingTimeout: 400, transports: ["polling", "websocket"] })
const serve = (socket) => {
  socket.on("join", (room, ack) => after(20, () => ack({ ok: room.room === 7 })))
  socket.on("tick", (n, ack) => ack(n))
  socket.on("ask", () => { socket.emit("a", 1); socket.emit("b", 2) })
  socket.on("slow", (_, ack) => after(60, () => ack("slow")))
  socket.on("fast", (_, ack) => after(10, () => ack("fast")))
  socket.on("talk", () => { socket.emit("noise", {}); socket.emit("message", { text: "say hello", id: "m-1" }) })
  socket.on("blob", () => socket.emit("blob", { data: Buffer.from("abc") }))
  socket.on("kick", () => socket.disconnect())
  socket.on("cut", () => socket.conn.close())
}
io.on("connection", serve)
io.of("/chat").use((socket, next) => socket.handshake.auth.token === "secret" ? next() : next(new Error("bad token"))).on("connection", serve)
const http2 = createServer((_, res) => res.writeHead(404).end())
require("socket.io2")(http2)
const quiet = new WebSocketServer({ port: port + 2, host: "127.0.0.1" })
quiet.on("connection", (socket) => { socket.send('0{"sid":"a","upgrades":[],"pingInterval":300,"pingTimeout":200}'); socket.on("message", (data) => { if (String(data).startsWith("40")) socket.send('40{"sid":"s"}') }) })
http2.listen(port + 1, "127.0.0.1", () => http.listen(port, "127.0.0.1", () => console.log("ready")))

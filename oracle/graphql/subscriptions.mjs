// Подписки GraphQL настоящими серверами: `/new` — graphql-ws, `/old` — subscriptions-transport-ws. `/silent` молчит на
// connection_init, `/plain` подпротокол не выбирает. npm install --prefix /w/b-data/.oracle/graphql graphql ws graphql-ws subscriptions-transport-ws
import { createServer } from "node:http"
import { createRequire } from "node:module"
const require = createRequire("/w/b-data/.oracle/graphql/x.js")
const graphql = require("graphql"); const { WebSocketServer } = require("ws")
const { useServer } = await import(require.resolve("graphql-ws/use/ws").replace(/\.cjs$/, ".js"))
const { SubscriptionServer } = require("subscriptions-transport-ws")
const pause = (ms) => new Promise((go) => setTimeout(go, ms))
const schema = graphql.buildSchema(`type Order { status: String n: Int bad: String } type Query { a: Int }
  type Subscription { orderChanged(id: ID!, count: Int = 3, first: Int = 40, gap: Int = 15): Order }`)
// Второе поле ряда `bad` падает у id "half"; id "boom" кончается ошибкой подписки, "short" — раньше срока.
async function* orderChanged({ id, count, first, gap }, context) {
  if (id === "boom") throw new graphql.GraphQLError("boom")
  await pause(first)
  for (let n = 1; n <= (id === "short" ? 1 : count); n++) {
    if (n > 1) await pause(gap)
    yield { orderChanged: { status: context?.token ?? "PAID", n, bad: () => { if (id === "half") throw new graphql.GraphQLError("half") } } }
  }
}
const server = createServer((_, res) => res.writeHead(404).end())
const doors = {
  "/new": new WebSocketServer({ noServer: true }),
  "/silent": new WebSocketServer({ noServer: true, handleProtocols: (asked) => [...asked][0] }),
  "/plain": new WebSocketServer({ noServer: true, handleProtocols: () => false }),
}
useServer({ schema, roots: { subscription: { orderChanged } }, context: ({ connectionParams }) => connectionParams ?? {}, onConnect: ({ connectionParams }) => connectionParams?.token !== "wrong" }, doors["/new"])
const old = new WebSocketServer({ noServer: true, handleProtocols: (asked) => asked.has("graphql-ws") && "graphql-ws" })
doors["/old"] = old
SubscriptionServer.create({ schema, execute: graphql.execute, subscribe: (...a) => graphql.subscribe(...a), rootValue: { orderChanged }, onConnect: (params) => params, keepAlive: 20 }, old)
server.on("upgrade", (req, socket, head) => {
  const door = doors[req.url] ?? doors["/plain"]
  door.handleUpgrade(req, socket, head, (ws) => door.emit("connection", ws, req))
})
server.listen(Number(process.argv[2]), "127.0.0.1", () => console.log("ready"))

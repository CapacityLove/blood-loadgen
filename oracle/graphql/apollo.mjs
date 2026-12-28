// Apollo Server 4 за счётчиком: `/apq`, `/off` (хранение запросов выключено); `npm install --prefix /w/ext/apollo @apollo/server@4 graphql`.
import { createServer } from "node:http"
import { createRequire } from "node:module"
const { ApolloServer, HeaderMap } = createRequire("/w/ext/apollo/x.js")("@apollo/server")
const typeDefs = "type Query { me(name: String): String } type Mutation { add: String }"
const resolvers = { Query: { me: (_, { name }) => name ?? "me" }, Mutation: { add: () => "a" } }
const servers = { "/apq": new ApolloServer({ typeDefs, resolvers }), "/off": new ApolloServer({ typeDefs, resolvers, persistedQueries: false }) }
for (const one of Object.values(servers)) await one.start()
const seen = []
createServer(async (req, res) => {
  let text = ""
  for await (const part of req) text += part
  const url = new URL(req.url, "http://x")
  if (url.pathname === "/seen") return res.end(JSON.stringify(seen.splice(0)))
  const headers = new HeaderMap()
  for (const [key, value] of Object.entries(req.headers)) headers.set(key, String(value))
  if (url.pathname === "/bare") headers.delete("apollo-require-preflight")
  const body = text === "" ? {} : JSON.parse(text)
  const answer = await (servers[url.pathname] ?? servers["/apq"]).executeHTTPGraphQLRequest({ httpGraphQLRequest: { method: req.method, headers, search: url.search, body }, context: async () => ({}) })
  const query = req.method === "GET" ? url.searchParams.get("query") : body.query
  seen.push({ path: url.pathname, method: req.method, text: query != null, type: req.headers["content-type"] ?? "", status: answer.status ?? 200, answer: answer.body.string })
  for (const [key, value] of answer.headers) res.setHeader(key, value)
  res.writeHead(answer.status ?? 200).end(answer.body.string)
}).listen(Number(process.argv[2]), "127.0.0.1", () => console.log("ready"))

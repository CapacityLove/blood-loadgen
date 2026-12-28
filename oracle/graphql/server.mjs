// Сервер GraphQL на graphql-js: ответы — настоящие, кроме `/fixed/<вид>`, где важна форма.
import { createServer } from "node:http"
import { createRequire } from "node:module"
const { buildSchema, graphql, GraphQLError } = createRequire(process.env.EDGE + "/package.json")("graphql")
const schema = buildSchema(`type Item { sku: String } type Cart { id: ID! items(first: Int): [Item] broken: String }
  type Query { cart(id: ID!): Cart code(n: Int!): Cart me: String } type Mutation { add(id: ID!): Cart }`)
const cart = ({ id }) => {
  if (id === "none") throw new GraphQLError("no cart user-7", { extensions: { code: "NOT_FOUND" } })
  return { id, items: ({ first }) => Array.from({ length: first ?? 1 }, (_, n) => ({ sku: "s" + n })), broken: () => { throw new GraphQLError("half", { extensions: { code: "HALF" } }) } }
}
const rootValue = { cart, add: cart, me: () => "me", code: ({ n }) => { throw new GraphQLError("m", { extensions: { code: "C" + n } }) } }
const seen = []
createServer(async (req, res) => {
  let text = ""
  for await (const part of req) text += part
  const send = (body, type = "application/json") => res.writeHead(200, { "content-type": type }).end(body)
  if (req.url === "/seen") return send(JSON.stringify(seen.splice(0)))
  const body = JSON.parse(text)
  seen.push({ type: req.headers["content-type"], body })
  if (req.url === "/html") return send("<html>login</html>", "text/html")
  const answer = await graphql({ schema, source: body.query, rootValue, variableValues: body.variables, operationName: body.operationName })
  send(JSON.stringify(req.url === "/empty" ? { errors: [], ...answer } : answer))
}).listen(Number(process.argv[2]), "127.0.0.1", () => console.log("ready"))

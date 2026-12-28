// Эталон отношений CSS (8.1) от cheerio: `node relations.mjs ПАПКА_С_cheerio ../../testdata/golden/css.json >
// ../../testdata/golden/css-relations.json`. У каждого селектора — номера найденных элементов страницы.
import { createRequire } from "node:module"
import { readFileSync } from "node:fs"
import { join, resolve } from "node:path"
const from = createRequire(join(resolve(process.argv[2]), "x.js"))
const { load } = from("cheerio")
const selectors = [
  "h1 > a", "h2 + p", "h2 ~ p", "h2 ~ h2", "ul > li > a", "ol > li + li", "li ~ li", "p + p", "tr:nth-child(3) a", "tr:nth-child(3) > td",
  "tr > td:first-child", "tr > td:last-child", "td:nth-child(2n+1)", "th + th", "table tr:first-child > *", "a:first-child", "a:last-child", "p:nth-child(-n+3)", "li:nth-child(even) > *", "code:only-child",
  "[href^=http]", "[href$='/']", "[href*='-']", "[class~=menu]", "[id^=a]", "a[href^='#']", "a:not([href^='#'])", "a:not(nav a)", "p:not(section p, li p)", "li:not(:first-child):not(:last-child)",
  "*:not(div) > a", ":not(ul) > li", "a:not(h2 > a, li > a)", ":is(h1, h2, h3) + p", ":is(ul, ol) > li:first-child", "li:is(ul > li)", ":is(table tr, ul li) a", "p:is(h2 + p, h3 + p)", ":is(h1 ~ p, h2 ~ ul)", "a:is([href*=k6], [href*=jmeter])",
  "h2:has(a)", "h2:has(> a)", "h2:has(+ p)", "h2:has(~ table)", "h2:has(+ p + p)", "li:has(> a:first-child)", "li:has(a > code)", "section:has(> h2 + p)", "div:has(> div > div)", "p:has(code + code)",
  "tr:has(td:nth-child(2) a)", "ul:has(> li:nth-child(4))", "p:not(:has(*))", "li:not(:has(a, code))", "h2:not(:has(+ p))", ":has(> table)", "div:has(p:is(h2 + p))", "nav:has(a) a[href$='.html']", "h2:has(~ h2):not(:first-of-type)", "p:nth-last-of-type(1)",
]
const pages = JSON.parse(readFileSync(process.argv[3], "utf8")).pages
const cases = Object.entries(pages).flatMap(([page, text]) => {
  const $ = load(text)
  const all = new Map($("*").toArray().map((element, index) => [element, index]))
  return selectors.map((selector) => ({ page, selector, want: $(selector).toArray().map((element) => all.get(element)) }))
})
console.log(JSON.stringify({ source: `cheerio ${from("cheerio/package.json").version}`, cases }))

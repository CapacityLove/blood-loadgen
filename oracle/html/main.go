// Эталон дерева HTML и CSS (1.65) от goquery: `go run . golden СТРАНИЦЫ... > testdata/golden/css.json` и
// `go run . trees ФАЙЛ.dat...` — деревья наборов html5lib из x/net/html; `wellformed` — страницы для xpath.py.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/PuerkitoBio/goquery"
	"golang.org/x/net/html"
)

type want struct {
	Page     string   `json:"page"`
	Selector string   `json:"selector"`
	Take     string   `json:"take"`
	Want     []string `json:"want"`
}

// selectors — наш селектор и, если cascadia его не знает, равный ему.
var selectors = [][3]string{
	{"title", "", "text"}, {"h1", "", "text"}, {"h1, h2, h3", "", "text"}, {"a", "", "attribute:href"}, {"a[href]", "", "text"},
	{"article h1", "", "text"}, {"main p", "", "text"}, {"ul > li", "", "text"}, {"ol > li", "", "text"}, {"li", "", "text"},
	{"li:first-child", "", "text"}, {"li:last-child", "", "text"}, {"li:only-child", "", "text"}, {"li:nth-child(2)", "", "text"}, {"li:nth-child(odd)", "", "text"},
	{"li:nth-child(2n)", "", "text"}, {"li:nth-child(-n+2)", "", "text"}, {"li:nth-child( 3n + 1 )", "li:nth-child(3n+1)", "text"}, {"p:nth-of-type(2)", "", "text"}, {"p:first-of-type", "", "text"},
	{"h2 + p", "", "text"}, {"h2 ~ p", "", "text"}, {"h2 ~ *", "", "text"}, {"* > * > a", "", "text"}, {"body > *", "", "html"},
	{"table tr td", "", "text"}, {"table > tbody > tr", "", "text"}, {"tr:nth-of-type(odd) > td:last-of-type", "", "text"}, {"th", "", "text"}, {"td:empty", "", "text"},
	{"input", "", "attribute:name"}, {"input[name=csrf]", "", "attribute:value"}, {"input[type=\"hidden\"]", "", "attribute:value"}, {"input:checked", "", "attribute:value"}, {"input[checked]", "", "attribute:name"},
	{"option:checked", "", "text"}, {"select option", "", "attribute:value"}, {"input:disabled", "input[disabled], fieldset[disabled] > input", "attribute:name"}, {"form input:not([type=hidden])", "", "attribute:name"}, {"form#login input", "", "attribute:name"},
	{"[class~=price]", "", "text"}, {".price", "", "text"}, {"p.price.big", "", "text"}, {"[lang|=en]", "", "text"}, {"a[href^='/']", "", "attribute:href"},
	{"a[href$='.html']", "", "attribute:href"}, {"a[href*=doc]", "", "attribute:href"}, {"[data-id='A7' i]", "", "text"}, {"a:not(.menu)", "", "text"}, {"li:not(:first-child, .x)", "li:not(:first-child):not(.x)", "text"},
	{":is(h1, h2) > a", "h1 > a, h2 > a", "text"}, {"div:has(p)", "", "attribute:class"}, {"li:has(a[href])", "", "text"}, {"section:has(h2, h3)", "section:has(h2), section:has(h3)", "attribute:id"}, {"div div div", "", "attribute:class"},
	{"script", "", "text"}, {"style", "", "text"}, {"textarea", "", "text"}, {"code", "", "text"}, {"pre", "", "html"},
	{"#main", "", "html"}, {"nav a:first-child", "", "text"}, {"span", "", "html"}, {"*", "", "attribute:id"}, {"p", "", "html"},
}

func escape(s string, attr bool) string {
	s = strings.NewReplacer("&", "&amp;", "\u00a0", "&nbsp;").Replace(s)
	if attr {
		return strings.ReplaceAll(s, `"`, "&quot;")
	}
	return strings.NewReplacer("<", "&lt;", ">", "&gt;").Replace(s)
}

var void = map[string]bool{"area": true, "base": true, "br": true, "col": true, "embed": true, "hr": true, "img": true, "input": true, "keygen": true, "link": true, "meta": true, "param": true, "source": true, "track": true, "wbr": true, "basefont": true, "bgsound": true, "frame": true}
var raw = map[string]bool{"script": true, "style": true, "iframe": true, "noembed": true, "noframes": true, "noscript": true, "xmp": true, "plaintext": true}

// inner — содержимое узла по правилам innerHTML; пробелы между head и body не считаются.
func inner(n *html.Node, out *strings.Builder) {
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		switch c.Type {
		case html.TextNode:
			if n.Data == "html" && n.Namespace == "" && strings.TrimSpace(c.Data) == "" {
				continue
			}
			if raw[n.Data] && n.Namespace == "" {
				out.WriteString(c.Data)
			} else {
				out.WriteString(escape(c.Data, false))
			}
		case html.ElementNode:
			name := strings.ToLower(c.Data)
			out.WriteString("<" + name)
			for _, a := range c.Attr {
				key := strings.ToLower(a.Key)
				if a.Namespace != "" {
					key = a.Namespace + ":" + key
				}
				out.WriteString(" " + key + `="` + escape(a.Val, true) + `"`)
			}
			out.WriteString(">")
			if void[name] && c.Namespace == "" {
				continue
			}
			inner(c, out)
			out.WriteString("</" + name + ">")
		}
	}
}

func squeeze(s string) string {
	return strings.Join(strings.FieldsFunc(s, func(r rune) bool { return strings.ContainsRune(" \t\n\r\f", r) }), " ")
}

func take(s *goquery.Selection, how string) (string, bool) {
	switch {
	case how == "text":
		return squeeze(s.Text()), true
	case how == "html":
		var b strings.Builder
		inner(s.Nodes[0], &b)
		return b.String(), true
	default:
		return s.Attr(strings.TrimPrefix(how, "attribute:"))
	}
}

func golden(files []string) {
	pages := map[string]string{}
	var cases []want
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			panic(err)
		}
		name := filepath.Base(file)
		pages[name] = string(data)
		doc, err := goquery.NewDocumentFromReader(strings.NewReader(string(data)))
		if err != nil {
			panic(err)
		}
		for _, s := range selectors {
			theirs := s[1]
			if theirs == "" {
				theirs = s[0]
			}
			found := []string{}
			doc.Find(theirs).Each(func(_ int, one *goquery.Selection) {
				if v, ok := take(one, s[2]); ok {
					found = append(found, v)
				}
			})
			cases = append(cases, want{name, s[0], s[2], found})
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.Encode(map[string]any{"source": "goquery v1.9.2, golang.org/x/net/html v0.43.0", "pages": pages, "cases": cases})
}

func trees(files []string) {
	type tree struct {
		File string `json:"file"`
		HTML string `json:"html"`
		Want string `json:"want"`
	}
	var out []tree
	for _, file := range files {
		data, _ := os.ReadFile(file)
		for _, part := range strings.Split("\n"+string(data), "\n#data\n")[1:] {
			if strings.Contains(part, "\n#document-fragment\n") || strings.Contains(part, "\n#script-off\n") {
				continue
			}
			text, _, ok := strings.Cut("\n"+part, "\n#errors\n")
			if !ok {
				continue
			}
			text = strings.TrimPrefix(text, "\n")
			doc, err := html.Parse(strings.NewReader(text))
			if err != nil {
				continue
			}
			for c := doc.FirstChild; c != nil; c = c.NextSibling {
				if c.Type == html.ElementNode {
					var b strings.Builder
					inner(c, &b)
					out = append(out, tree{filepath.Base(file), text, b.String()})
				}
			}
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.Encode(out)
}

var nameOf = regexp.MustCompile(`^[a-zA-Z_][-a-zA-Z0-9_.]*$`)

// wellFormed — дерево x/net/html как XML, чтобы его прочёл libxml2.
func wellFormed(n *html.Node, out *strings.Builder) {
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		switch c.Type {
		case html.TextNode:
			if n.Type == html.DocumentNode || (n.Data == "html" && strings.TrimSpace(c.Data) == "") {
				continue
			}
			out.WriteString(strings.ReplaceAll(escapeXML(c.Data), "\r", "&#13;"))
		case html.ElementNode:
			if !nameOf.MatchString(c.Data) {
				panic("name " + c.Data)
			}
			out.WriteString("<" + c.Data)
			for _, a := range c.Attr {
				if a.Namespace != "" || !nameOf.MatchString(a.Key) {
					fmt.Fprintln(os.Stderr, "attribute left out:", a.Key)
					continue
				}
				out.WriteString(" " + a.Key + `="` + strings.NewReplacer("\n", "&#10;", "\t", "&#9;", "\r", "&#13;").Replace(escapeXML(a.Val)) + `"`)
			}
			out.WriteString(">")
			wellFormed(c, out)
			out.WriteString("</" + c.Data + ">")
		case html.CommentNode:
			out.WriteString("<!---->")
		}
	}
}

func escapeXML(s string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;").Replace(s)
}

func wellFormedPages(files []string) {
	out := map[string]string{}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			panic(err)
		}
		doc, err := html.Parse(strings.NewReader(string(data)))
		if err != nil {
			panic(err)
		}
		var b strings.Builder
		wellFormed(doc, &b)
		out[filepath.Base(file)] = b.String()
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.Encode(out)
}

func main() {
	switch os.Args[1] {
	case "golden":
		golden(os.Args[2:])
	case "wellformed":
		wellFormedPages(os.Args[2:])
	case "trees":
		trees(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, "golden|wellformed|trees")
		os.Exit(2)
	}
}

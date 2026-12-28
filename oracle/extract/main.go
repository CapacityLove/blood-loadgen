// Эталон селектора regex: go run oracle/extract/main.go > testdata/golden/extract-regex.json
// Каждому шаблону — все тексты; ответ — группа первого совпадения по regexp.FindSubmatch.
package main

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"regexp"
)

type pattern struct {
	Pattern string `json:"pattern"`
	Flags   string `json:"flags"`
	Group   int    `json:"group"`
}
type answer struct {
	pattern
	Input string  `json:"input"`
	Value *string `json:"value"`
	// Группа каждого совпадения по FindAllSubmatch; совпадения без неё пропущены.
	All   []string `json:"all"`
	Count int      `json:"count"`
}

func main() {
	patterns := []pattern{
		{`csrfToken = "([^"]+)"`, "", 1}, {`promo-(?P<id>\d+)`, "i", 1}, {`(a)|(b)`, "", 2}, {`(a)|(b)`, "", 1}, {`x*`, "", 0},
		{`^(\w+)\r?$`, "m", 1}, {`^(.+)$`, "", 1}, {`<b>(.*?)</b>`, "s", 1}, {`<b>(.*)</b>`, "s", 1}, {`<b>(.*?)</b>`, "", 1},
		{`"price":\s*([0-9.]+)`, "", 1}, {`(\d{2,4})-(\d{2})`, "", 2}, {`\bи(\S*)`, "", 1}, {`\s(\S+)$`, "", 1}, {`([А-Яа-я]+)`, "", 1},
		{`(?:x|y)(z)?`, "", 1}, {`(a+)(a*)`, "", 2}, {`(\p{Lu})\p{Ll}`, "", 1}, {`[^\x00-\x7f]+`, "", 0}, {`(?i)TOKEN=(\w*)`, "", 1},
		{`(.)\n(.)`, "", 2}, {`([^;]*);`, "", 1},
	}
	texts := []string{
		`{"csrfToken = \"":1} csrfToken = "abc-123"`, "PROMO-17 promo-18", "a", "b", "", "y", "one\r\ntwo\r\nthree\r\n",
		"<b>жирный</b>\n<b>второй\nтекст</b>", `{"price": 19.90, "date":"2026-12-25"}`, "Привет, как и имя мира", "xz yz x\nq",
		"aaaa", "k=v; token=; Token=qwe9", "\xff\xfe a b\xffpromo-5 Zz",
	}
	out := []answer{}
	for _, p := range patterns {
		text := p.Pattern
		if p.Flags != "" {
			text = "(?" + p.Flags + ")" + text
		}
		re := regexp.MustCompile(text)
		for _, t := range texts {
			a := answer{pattern: p, Input: base64.StdEncoding.EncodeToString([]byte(t)), All: []string{}}
			for _, m := range re.FindAllSubmatch([]byte(t), -1) {
				a.Count++
				if m[p.Group] != nil {
					a.All = append(a.All, string(m[p.Group]))
				}
			}
			if m := re.FindSubmatch([]byte(t)); m != nil && m[p.Group] != nil {
				v := string(m[p.Group])
				a.Value = &v
			}
			out = append(out, a)
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}

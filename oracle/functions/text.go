// Эталон строк, списков и времени языка $fn: go run oracle/functions/text.go > testdata/golden/fn-text.json
// Ответы считают strings, time, regexp и sort из Go; правила границ записаны руками из ТЗ 2.62.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

type row map[string]any

var good, bad, refused []row

func value(text string, v any) { good = append(good, row{"text": text, "value": v}) }
func fails(text, kind string)  { bad = append(bad, row{"text": text, "error": kind}) }
func refuse(text string)       { refused = append(refused, row{"text": text, "refused": true}) }
func lit(s string) string      { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
func ms(t time.Time) int64     { return t.UnixMilli() }
func list(items ...string) string {
	b, _ := json.Marshal(items)
	return "$fn.parse_json(" + lit(string(b)) + ")"
}

const R = "$response.body#"

func main() {
	texts := []string{"", "a", "Привет, мир", "  пробелы\t", "😀 emoji 👩‍🚀", "straße", "ÀÉ îô", "a,b,,c", "it's", "ǆ ĳ", "\u00a0x\ufeff", "ΑΣ"}
	for _, s := range texts {
		r := []rune(s)
		value(fmt.Sprintf("$fn.len(%s)", lit(s)), len(r))
		value(fmt.Sprintf("$fn.trim(%s)", lit(s)), strings.TrimFunc(s, func(c rune) bool { return unicode.IsSpace(c) || c == 0xfeff }))
		value(fmt.Sprintf("$fn.concat(%s, 1, true)", lit(s)), s+"1true")
		value(fmt.Sprintf("$fn.contains(%s, ',')", lit(s)), strings.Contains(s, ","))
		value(fmt.Sprintf("$fn.starts_with(%s, 'a')", lit(s)), strings.HasPrefix(s, "a"))
		value(fmt.Sprintf("$fn.ends_with(%s, 'c')", lit(s)), strings.HasSuffix(s, "c"))
		value(fmt.Sprintf("$fn.replace(%s, ',', '::')", lit(s)), strings.ReplaceAll(s, ",", "::"))
		value(fmt.Sprintf("$fn.split(%s, ',')", lit(s)), strings.Split(s, ","))
		value(fmt.Sprintf("$fn.upper(%s)", lit(s)), strings.ToUpper(s))
		value(fmt.Sprintf("$fn.lower(%s)", lit(s)), strings.ToLower(s))
		if len(r) >= 4 {
			value(fmt.Sprintf("$fn.substr(%s, 1, 2)", lit(s)), string(r[1:3]))
			value(fmt.Sprintf("$fn.substr(%s, -3)", lit(s)), string(r[len(r)-3:]))
		}
		value(fmt.Sprintf("$fn.pad(%s, 12, '0', 'left')", lit(s)), strings.Repeat("0", max(0, 12-utf8.RuneCountInString(s)))+s)
		value(fmt.Sprintf("$fn.pad(%s, 12, 'я', 'right')", lit(s)), s+strings.Repeat("я", max(0, 12-utf8.RuneCountInString(s))))
	}
	value("$fn.capitalize('привет Мир')", "Привет Мир")
	value("$fn.capitalize('')", "")
	value("$fn.split('a😀', '')", []string{"a", "😀"})
	value("$fn.join("+list("a", "b", "")+", '-')", "a-b-")
	value("$fn.join("+R+"/list, ',')", "3,1,2")
	value("$fn.char(128512)", "😀")
	value(`$fn.unescape('a\n\u0416\ud83d\ude00\\\/')`, "a\n\u0416😀\\/")
	value("$fn.substr('abc', 1, 0)", "")
	value("$fn.substr('abc', 1, 99)", "bc")
	value("$fn.default($fn.substr('abc', 3), 'none')", "none")
	value("$fn.default($fn.substr('abc', -4), 'none')", "none")

	expressions := []struct{ re, in, to, golang string }{
		{`(\d+)-(\d+)`, "a 10-20 b 3-4", "$2:$1", "${2}:${1}"}, {`\s+`, "a  b\tc", "_", "_"}, {`^`, "ab", ">", ">"},
		{`(?P<k>\w)=`, "x=1&y=2", "${k}:", "${k}:"}, {`😀+`, "1😀😀2", "", ""}, {`[а-я]+`, "Привет мир", "*", "*"}, {`z`, "abc", "-", "-"},
	}
	for _, e := range expressions {
		re := regexp.MustCompile(e.re)
		value(fmt.Sprintf("$fn.replace_regex(%s, %s, %s)", lit(e.in), lit(e.re), lit(e.to)), re.ReplaceAllString(e.in, e.golang))
		if m := re.FindStringSubmatch(e.in); m != nil {
			value(fmt.Sprintf("$fn.match(%s, %s, 0)", lit(e.in), lit(e.re)), m[0])
			value(fmt.Sprintf("$fn.match(%s, %s)", lit(e.in), lit(e.re)), m[min(1, len(m)-1)])
		} else {
			value(fmt.Sprintf("$fn.exists($fn.match(%s, %s))", lit(e.in), lit(e.re)), false)
		}
	}
	value("$fn.match('x=1', '(?P<k>\\w)=', 'k')", "x")

	value("$fn.at("+R+"/list, -1)", 2)
	value("$fn.at("+R+"/list, 0)", 3)
	value("$fn.default($fn.at("+R+"/empty, 0), 7)", 7)
	value("$fn.first("+R+"/list)", 3)
	value("$fn.last("+R+"/list)", 2)
	value("$fn.default($fn.last("+R+"/empty), 'x')", "x")
	value("$fn.size("+R+"/list)", 3)
	value("$fn.size("+R+"/o)", 1)
	value("$fn.keys("+R+"/o)", []string{"a, b"})
	value("$fn.sum("+R+"/list)", 6)
	value("$fn.sum("+R+"/empty)", 0)
	value("$fn.sort("+R+"/list)", []int{1, 2, 3})
	words := []string{"я", "б", "Z", "a", "", "😀", "￿"}
	sorted := append([]string{}, words...)
	sort.Strings(sorted)
	value("$fn.sort("+list(words...)+")", sorted)
	value("$fn.slice("+R+"/list, 1)", []int{1, 2})
	value("$fn.slice("+R+"/list, -2, -1)", []int{1})
	value("$fn.slice("+R+"/list, 2, 1)", []int{})
	value(`$fn.map($fn.parse_json('[{"a":{"b":1}},{"a":2},{"a":{"b":null}}]'), '/a/b')`, []any{1, nil, nil})
	value("$fn.size($fn.shuffle("+R+"/list))", 3)
	value("$fn.sum($fn.shuffle("+R+"/list))", 6)

	zones := []struct {
		name string
		off  int
	}{{"UTC", 0}, {"+03:00", 10800}, {"-05:30", -19800}, {"+14:00", 50400}}
	layouts := [][2]string{{"rfc3339", "2006-01-02T15:04:05Z07:00"}, {"date", "2006-01-02"}, {"YYYY/MM/DD HH:mm:ss.SSS", "2006/01/02 15:04:05.000"}, {"DD.MM.YYYY", "02.01.2006"}, {"HHч mm", "15ч 04"}}
	moments := []time.Time{time.UnixMilli(0), time.UnixMilli(-1), time.UnixMilli(951782399999), time.UnixMilli(951782400000), time.UnixMilli(1735689599000), time.UnixMilli(4107542400123), time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC), time.Date(9999, 12, 30, 0, 0, 0, 0, time.UTC)}
	for i, t := range moments {
		for j, z := range zones {
			l := layouts[(i+j)%len(layouts)]
			at := t.In(time.FixedZone(z.name, z.off))
			value(fmt.Sprintf("$fn.format_time(%d, '%s', '%s')", ms(t), l[0], z.name), at.Format(l[1]))
		}
		value(fmt.Sprintf("$fn.format_time(%d, 'http')", ms(t)), t.UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT"))
		value(fmt.Sprintf("$fn.epoch(%d)", ms(t)), t.Unix())
		value(fmt.Sprintf("$fn.epoch_ms(%d)", ms(t)), ms(t))
		value(fmt.Sprintf("$fn.parse_time('%s', 'rfc3339')", t.UTC().Format("2006-01-02T15:04:05.999Z07:00")), ms(t))
	}
	for _, s := range []string{"2024-02-29T12:00:00+03:00", "2000-01-01T00:00:00.5Z", "1999-12-31T23:59:59.123456-01:30"} {
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			panic(err)
		}
		value(fmt.Sprintf("$fn.parse_time('%s', 'rfc3339')", s), ms(t))
	}
	value("$fn.parse_time('29.02.2024', 'DD.MM.YYYY', '+03:00')", ms(time.Date(2024, 2, 29, 0, 0, 0, 0, time.FixedZone("", 10800))))
	value("$fn.parse_time('Thu, 29 Feb 2024 10:00:00 GMT', 'http')", ms(time.Date(2024, 2, 29, 10, 0, 0, 0, time.UTC)))
	value("$fn.parse_time('1700000000', 'unix')", 1700000000000)
	value("$fn.format_time(0)", "1970-01-01T00:00:00Z")
	value("$fn.parse_time('1970-01-01T00:00:01Z')", 1000)
	base := time.Date(2024, 1, 31, 10, 0, 0, 0, time.UTC)
	for s, d := range map[string]time.Duration{"-90m": -90 * time.Minute, "1d": 24 * time.Hour, "2w": 336 * time.Hour, "+5s": 5 * time.Second, "250ms": 250 * time.Millisecond} {
		value(fmt.Sprintf("$fn.add_time(%d, '%s')", ms(base), s), ms(base.Add(d)))
	}
	value(fmt.Sprintf("$fn.add_time(%d, '1mo')", ms(base)), ms(time.Date(2024, 2, 29, 10, 0, 0, 0, time.UTC)))
	value(fmt.Sprintf("$fn.add_time(%d, '3mo')", ms(base)), ms(time.Date(2024, 4, 30, 10, 0, 0, 0, time.UTC)))
	value(fmt.Sprintf("$fn.add_time(%d, '-11mo')", ms(base)), ms(time.Date(2023, 2, 28, 10, 0, 0, 0, time.UTC)))
	value("$fn.if($fn.now() > 1700000000000, 'a', 'b')", "a")
	value("$fn.len($fn.now('date'))", 10)
	value("$fn.if($fn.epoch() == $fn.floor($fn.epoch_ms() / 1000), 'a', 'b')", "a")

	fails("x {$fn.at("+R+"/empty, 0)}", "absent")
	fails("x {$fn.first("+R+"/empty)}", "absent")
	fails("$fn.trim($fn.match('abc', 'z'))", "absent")
	fails("$fn.sum($fn.parse_json('[1,\"2\"]'))", "type")
	fails("$fn.sort($fn.parse_json('[1,\"2\"]'))", "type")
	fails("$fn.keys("+R+"/list)", "type")
	fails("$fn.char(55296)", "range")
	fails("$fn.replace('a', '', 'b')", "range")
	fails("$fn.pad('a', 3, 'xy', 'left')", "range")
	fails("$fn.unescape('\\q')", "decode")
	fails("$fn.parse_time('2023-02-29', 'date')", "decode")
	fails("$fn.parse_time('2023-02-28x', 'date')", "decode")
	fails("$fn.format_time(1e300, 'date')", "range")
	fails("$fn.format_time(0, 'date', "+R+"/s)", "decode")
	fails("$fn.at("+R+"/list, 1.5)", "range")

	refuse("$fn.match('a', '(')")
	refuse("$fn.match('a', " + R + "/s)")
	refuse("$fn.match('a', '(a)', 2)")
	refuse("$fn.replace_regex('a', 'a', '$1')")
	refuse("$fn.format_time(0, 'date', 'Europe/Moscow')")
	refuse("$fn.add_time(0, '1 day')")
	refuse("$fn.upper(1)")
	refuse("$fn.now('date', 'UTC', 1)")
	refuse("$fn.sum(1)")

	body := map[string]any{"list": []int{3, 1, 2}, "empty": []int{}, "s": "Привет", "o": map[string]int{"a, b": 7}}
	out := json.NewEncoder(os.Stdout)
	out.SetEscapeHTML(false)
	out.Encode(map[string]any{"body": body, "cases": append(append(good, bad...), refused...)})
}

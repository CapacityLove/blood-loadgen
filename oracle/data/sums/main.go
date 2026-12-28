// Контрольные суммы номеров по их правилам, отдельно от движка: строки `вид<TAB>номер` на входе, код 1 — есть неверный.
package main

import (
	"bufio"
	"fmt"
	"math/big"
	"os"
	"strings"
)

func digits(s string) ([]int, bool) {
	out := make([]int, 0, len(s))
	for _, c := range s {
		if c < '0' || c > '9' {
			return nil, false
		}
		out = append(out, int(c-'0'))
	}
	return out, len(out) > 0
}

func weighed(d, w []int) int {
	sum := 0
	for i, x := range w {
		sum += d[i] * x
	}
	return sum
}

func card(s string) bool {
	d, ok := digits(s)
	if !ok || len(d) < 12 || len(d) > 19 {
		return false
	}
	sum := 0
	for i := range d {
		x := d[len(d)-1-i]
		if i%2 == 1 {
			if x *= 2; x > 9 {
				x -= 9
			}
		}
		sum += x
	}
	return sum%10 == 0
}

func inn(s string) bool {
	d, ok := digits(s)
	if !ok {
		return false
	}
	w := []int{3, 7, 2, 4, 10, 3, 5, 9, 4, 6, 8}
	switch len(d) {
	case 10:
		return weighed(d, w[2:])%11%10 == d[9]
	case 12:
		return weighed(d, w[1:])%11%10 == d[10] && weighed(d, w)%11%10 == d[11]
	}
	return false
}

func ogrn(s string) bool {
	d, ok := digits(s)
	if !ok || (len(d) != 13 && len(d) != 15) {
		return false
	}
	n, _ := new(big.Int).SetString(s[:len(s)-1], 10)
	rest := new(big.Int).Mod(n, big.NewInt(int64(len(d)-2))).Int64()
	return int(rest%10) == d[len(d)-1]
}

func snils(s string) bool {
	d, ok := digits(strings.NewReplacer("-", "", " ", "").Replace(s))
	if !ok || len(d) != 11 {
		return false
	}
	sum := weighed(d, []int{9, 8, 7, 6, 5, 4, 3, 2, 1}) % 101 % 100
	return sum == d[9]*10+d[10]
}

func iban(s string) bool {
	s = strings.ReplaceAll(s, " ", "")
	if len(s) < 15 || len(s) > 34 {
		return false
	}
	var out strings.Builder
	for _, c := range s[4:] + s[:4] {
		switch {
		case c >= '0' && c <= '9':
			out.WriteRune(c)
		case c >= 'A' && c <= 'Z':
			fmt.Fprint(&out, c-'A'+10)
		default:
			return false
		}
	}
	n, ok := new(big.Int).SetString(out.String(), 10)
	return ok && new(big.Int).Mod(n, big.NewInt(97)).Int64() == 1
}

func main() {
	rules := map[string]func(string) bool{"card": card, "inn": inn, "ogrn": ogrn, "snils": snils, "iban": iban}
	in := bufio.NewScanner(os.Stdin)
	good, bad := 0, 0
	for in.Scan() {
		kind, value, _ := strings.Cut(in.Text(), "\t")
		if rule := rules[kind]; rule != nil && rule(value) {
			good++
			continue
		}
		if bad++; bad < 4 {
			fmt.Println("неверный", kind, value)
		}
	}
	if bad > 0 {
		os.Exit(1)
	}
	fmt.Println(good, "верных")
}

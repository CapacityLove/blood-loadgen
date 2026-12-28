package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// farm — серверы на одном порту разных адресов петли; с `?cut` соединение рвётся на втором запросе.
func farm(ips ...string) (port int, hits map[string]*atomic.Int64, stop func()) {
	hits = map[string]*atomic.Int64{}
	open := []net.Listener{}
	for _, ip := range ips {
		l := must(net.Listen("tcp", fmt.Sprintf("%s:%d", ip, port)))
		port = l.Addr().(*net.TCPAddr).Port
		n := &atomic.Int64{}
		hits[ip] = n
		open = append(open, l)
		var seen sync.Map
		go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n.Add(1)
			if r.URL.Query().Get("cut") != "" {
				if _, again := seen.LoadOrStore(r.RemoteAddr, true); again {
					panic(http.ErrAbortHandler)
				}
			}
			io.WriteString(w, "ok")
		}))
	}
	return port, hits, func() {
		for _, l := range open {
			l.Close()
		}
	}
}

// dnsSpread: нагрузка расходится по адресам имени, а новый ответ резолвера никого не задерживает.
func dnsSpread(t *t) {
	if os.Geteuid() != 0 {
		t.say("нужен root: случай пропущен")
		return
	}
	a, b, c := "127.0.1.1", "127.0.1.2", "127.0.1.3"
	fresh := obj{"connections": "per-iteration"}
	get := list{op("a", "GET", "/", nil)}
	steps := list{step("a", "a", nil)}
	pick := func(select_ string) obj {
		return obj{"requires": list{"tls-net.dns-spread"}, "dns": obj{"select": select_}}
	}
	// total — сумма по таблице сводки; у каждого адреса она сходится с тем, что насчитал сервер.
	total := func(name string, s obj, hits map[string]*atomic.Int64) (sum float64) {
		rows, _ := s["addresses"].([]any)
		for _, x := range rows {
			ip, _ := at(x, "address").(string)
			n := num(at(x, "requests"))
			sum += n
			t.want(at(x, "host") == "farm.test" && hits[ip] != nil && float64(hits[ip].Load()) == n, "%s: строка %v", name, x)
		}
		return sum
	}
	// sent — сколько тиков плана генератор начал: на занятой машине часть он не успевает и честно пишет в unsent_*.
	// Потеряться молча не должен ни один: план = начатые + не начатые.
	sent := func(name string, s obj, plan float64) float64 {
		late := num(s["unsent_dispatch"]) + num(s["unsent_slot"])
		t.want(num(s["planned"]) == plan && num(s["requests"]) == plan-late, "%s: план %v, запросов %v, не начато %v", name, s["planned"], s["requests"], late)
		if late > 0 {
			t.say("%s: генератор не начал %v из %v", name, late, plan)
		}
		return plan - late
	}
	resolv := resolver("127.0.0.55")

	stop, _ := names("127.0.0.55", map[string][]string{"farm.test": {a, b, c}})
	for _, v := range []struct{ rule, threads string }{{"", "1"}, {"random", "4"}, {"roundRobin", "1"}, {"roundRobin", "4"}, {"first", "1"}} {
		name := v.rule + " на " + v.threads
		port, hits, close := farm(a, b, c)
		top := obj{}
		if v.rule != "" {
			top = pick(v.rule)
		}
		r := t.run(plan(fmt.Sprintf("http://farm.test:%d", port), get, steps, 1500, 2, fresh, top), resolv, "LOADGEN_THREADS="+v.threads)
		n := []int64{hits[a].Load(), hits[b].Load(), hits[c].Load()}
		all := sent(name, r.Summary, 3000)
		low, high := min(n[0], n[1], n[2]), max(n[0], n[1], n[2])
		switch v.rule {
		case "first":
			t.want(float64(high) == all && low == 0, "%s: %v", name, n)
		case "roundRobin":
			t.want(high-low <= int64(v.threads[0]-'0'), "%s: %v", name, n)
		default:
			t.want(float64(low) >= 0.3*all && float64(high) <= 0.37*all, "%s: %v", name, n)
		}
		want := v.rule
		if want == "" {
			want = "random"
		}
		t.want(total(name, r.Summary, hits) == all && r.Summary["dns_select"] == want, "%s: %v %v", name, r.Summary["dns_select"], r.Summary["addresses"])
		close()
	}

	// Второй адрес не слушает; затем не слушает ни один.
	port, hits, close := farm(a, c)
	url := fmt.Sprintf("http://farm.test:%d", port)
	r := t.run(plan(url, get, steps, 300, 1, fresh, pick("roundRobin")), resolv)
	t.want(at(r.Summary, "failures/0") == nil && float64(hits[a].Load()+hits[c].Load()) == sent("второй закрыт", r.Summary, 300) && hits[a].Load() > 50 && hits[c].Load() > 50, "второй закрыт: %d %d %v", hits[a].Load(), hits[c].Load(), r.Summary["failures"])
	total("второй закрыт", r.Summary, hits)
	close()
	r = t.run(plan(url, get, steps, 10, 1, fresh, nil), resolv)
	t.want(faults(at(r.Summary, "failures/0/transport")) == "connect_refused/connect/target=10", "все закрыты: %s", faults(at(r.Summary, "failures/0/transport")))
	t.want(r.Summary["addresses"] == nil, "все закрыты: %v", r.Summary["addresses"])
	stop()

	// Один адрес: таблицы нет.
	stop, _ = names("127.0.0.55", map[string][]string{"farm.test": {a}})
	port, _, close = farm(a)
	r = t.run(plan(fmt.Sprintf("http://farm.test:%d", port), get, steps, 10, 1, fresh, nil), resolv)
	t.want(r.Summary["addresses"] == nil && r.Summary["dns_select"] == nil, "один адрес: %v", r.Summary["addresses"])
	close()
	stop()

	// Сервер рвёт соединение на каждом втором запросе: в таблице и повторные отправки.
	stop, _ = names("127.0.0.55", map[string][]string{"farm.test": {a, b}})
	port, hits, close = farm(a, b)
	r = t.run(plan(fmt.Sprintf("http://farm.test:%d", port), get, list{step("a", "a", obj{"parameters": list{obj{"in": "query", "name": "cut", "value": "2"}}})}, 100, 2, nil, nil), resolv)
	t.want(at(r.Summary, "failures/0") == nil && num(at(r.Summary, "resent/stale")) > 50, "повторы: %v %v", r.Summary["failures"], r.Summary["resent"])
	t.want(total("повторы", r.Summary, hits) == sent("повторы", r.Summary, 200)+num(at(r.Summary, "resent/stale")), "повторы: %v %v", r.Summary["addresses"], r.Summary["resent"])
	close()
	stop()

	// Рядом: ответ сменился на 40-й секунде; резолвер отвечает за две и меняться не думает.
	longRun := func(ip string, took time.Duration, seconds int, port int) result {
		stop, _ := slowNames(ip, map[string][]string{"farm.test": {a}}, took)
		if took == 0 {
			first := stop
			stop = func() {}
			time.AfterFunc(40*time.Second, func() { first(); names(ip, map[string][]string{"farm.test": {b}}) })
		}
		defer stop()
		return t.run(plan(fmt.Sprintf("http://farm.test:%d", port), get, steps, 50, seconds, fresh, nil), resolver(ip), "LOADGEN_THREADS=1")
	}
	port, hits, close = farm(a, b)
	defer close()
	lag := make(chan result)
	go func() { lag <- longRun("127.0.0.56", 2*time.Second, 40, port) }()
	port2, hits2, close2 := farm(a, b)
	defer close2()
	late := make(chan int64)
	time.AfterFunc(62*time.Second, func() {
		old := hits2[a].Load()
		time.Sleep(3 * time.Second)
		late <- hits2[a].Load() - old
	})
	r = longRun("127.0.0.57", 0, 66, port2)
	t.want(at(r.Summary, "failures/0") == nil && hits2[b].Load() > 100, "смена ответа: %d %d %v", hits2[a].Load(), hits2[b].Load(), r.Summary["failures"])
	t.want(<-late == 0, "смена ответа: после 61-й секунды запросы ещё шли на старый адрес")
	r = <-lag
	slow, rows := 0.0, 0
	for _, x := range r.Summary["timeline"].([]any) {
		if num(at(x, "t_s")) >= 5 {
			rows++
			slow = max(slow, num(at(x, "p99_ms")))
		}
	}
	t.want(rows > 10 && slow < 200 && at(r.Summary, "failures/0") == nil, "медленный резолвер задержал запросы: %v мс, точек %d", slow, rows)
}

package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// localLimits: чего не хватило самой машине, то не ошибка цели.
func localLimits(t *t) {
	get := list{op("a", "GET", "/", nil)}
	steps := list{step("a", "a", nil)}
	fresh := func(most int) obj { return obj{"connections": "per-iteration", "maxInFlight": most} }
	var hits, open, most atomic.Int64
	l, url := listen()
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		n := open.Add(1)
		defer open.Add(-1)
		for old := most.Load(); n > old && !most.CompareAndSwap(old, n); old = most.Load() {
		}
		if r.URL.RawQuery != "" {
			time.Sleep(time.Second)
		}
		io.WriteString(w, "ok")
	}))
	slow := list{step("a", "a", obj{"parameters": list{obj{"in": "query", "name": "wait", "value": "1"}}})}

	again := list{step("a", "a", obj{"parameters": list{obj{"in": "query", "name": "wait", "value": "1"}}, "client": obj{"retry": obj{"maxAttempts": 3, "on": list{"network"}, "backoff": "fixed", "delayMs": 1, "maxDelayMs": 1, "jitter": "none", "respectRetryAfter": false}}})}

	// own: ошибок цели нет, ошибки генератора с кодом code есть, ступень не довезена.
	own := func(name, code string, s obj) {
		e := at(s, "generator_errors/0")
		sum := 0.0
		rows, _ := s["generator_errors"].([]any)
		for _, x := range rows {
			sum += num(at(x, "count"))
		}
		t.want(at(e, "code") == code && num(at(e, "count")) > 0, "%s: %v", name, s["generator_errors"])
		t.want(num(s["failed_rate"]) == 0 && at(s, "failures/0") == nil && s["target_stop"] == nil, "%s: %v %v %v", name, s["failed_rate"], s["failures"], s["target_stop"])
		t.want(at(s, "stages/0/unreliable") == true && num(at(s, "stages/0/invalid_seconds")) >= 3, "%s: недостоверных секунд %v", name, at(s, "stages/0/invalid_seconds"))
		t.want(num(s["requests"]) == float64(hits.Load()) && num(s["requests"])+sum == num(s["planned"]), "%s: запросов %v, у сервера %d, своих ошибок %v, план %v", name, s["requests"], hits.Load(), sum, s["planned"])
	}

	if os.Geteuid() != 0 {
		t.say("нужен root: порты пропущены")
	} else {
		for _, threads := range []string{"1", "4"} {
			hits.Store(0)
			ports := []string{"unshare", "-m", "sh", "-c", `echo "40000 40100" > /proc/sys/net/ipv4/ip_local_port_range && echo 0 > /proc/sys/net/ipv4/tcp_tw_reuse && exec "$@"`, "sh"}
			r := t.run(plan(url, get, steps, 200, 12, fresh(200), nil), ports, "LOADGEN_THREADS="+threads)
			own("порты на "+threads, "generator_ports", r.Summary)
			t.want(strings.Contains(r.Err, "200 new connections/s keep about 12000 ports busy to one target address, and the machine has 101"), "порты: предупреждение: %s", r.Err)
			os.WriteFile("/proc/sys/net/ipv4/ip_local_port_range", []byte("20000 60999"), 0)
			os.WriteFile("/proc/sys/net/ipv4/tcp_tw_reuse", []byte("2"), 0)
		}
	}

	// Предел упал уже на ходу: оценка перед стартом его не видела. Повтор шага своей ошибке не поможет, и его нет.
	hits.Store(0)
	cut := []string{"sh", "-c", `me=$$; (sleep 2; prlimit --pid $me --nofile=30:30) & exec "$@"`, "sh"}
	r := t.run(plan(url, get, again, 100, 10, fresh(200), nil), cut, "LOADGEN_THREADS=1")
	own("файлы", "generator_files", r.Summary)
	t.want(num(at(r.Summary, "generator/cpu_pct_max")) <= 200 && num(at(r.Summary, "generator_errors/0/first_s")) >= 1, "файлы: %v %v", at(r.Summary, "generator/cpu_pct_max"), r.Summary["generator_errors"])

	// Мало жёсткого предела — отказ до первого пакета; мягкий поднимается сам.
	hits.Store(0)
	refused := t.run(plan(url, get, steps, 10, 1, fresh(20000), nil), []string{"prlimit", "--nofile=1024:1024"})
	t.want(refused.Code == 1 && hits.Load() == 0, "отказ: код %d, запросов %d", refused.Code, hits.Load())
	for _, part := range []string{"files_limit", "20064", "1024", "ulimit -n 20064", "LimitNOFILE=20064"} {
		t.want(strings.Contains(refused.Err, part), "отказ: нет %q: %s", part, refused.Err)
	}
	most.Store(0)
	lifted := t.run(plan(url, get, slow, 400, 4, fresh(5000), nil), []string{"prlimit", "--nofile=128:10240"}, "LOADGEN_THREADS=1")
	t.want(lifted.Code == 0 && lifted.Summary["generator_errors"] == nil && most.Load() > 200, "мягкий предел: код %d, %v, разом %d", lifted.Code, lifted.Summary["generator_errors"], most.Load())

	// Настоящий отказ цели остаётся её ошибкой и останавливает прогон.
	gone, dead := listen()
	gone.Close()
	stopped := t.run(plan(dead, get, steps, 20, 30, fresh(100), nil), nil)
	t.want(fmt.Sprint(at(stopped.Summary, "target_stop/reason")) == "no_response" && num(stopped.Summary["failed_rate"]) == 1 && stopped.Summary["generator_errors"] == nil, "отказ цели: %v %v %v", stopped.Summary["target_stop"], stopped.Summary["failed_rate"], stopped.Summary["generator_errors"])
}

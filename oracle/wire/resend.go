package main

import (
	"bufio"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/http2"
)

// resend: повторы, которых сценарий не видит. Число отправок сверяется с тем, что прочёл сервер.
func resend(t *t) {
	for _, n := range []string{"1", "4"} {
		resendOn(t, "LOADGEN_THREADS="+n)
	}
}

func resendOn(t *t, threads string) {
	// Сервер рвёт соединение, прочитав на нём второй запрос.
	stale := func(name string, method string, step_ obj, top obj, requests, failed, resent, read int) {
		var got atomic.Int64
		l, url := listen()
		go func() {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				go func() {
					defer c.Close()
					in := bufio.NewReader(c)
					for n := 0; ; n++ {
						_, err := http.ReadRequest(in)
						if err != nil {
							return
						}
						got.Add(1)
						if n == 1 {
							return
						}
						fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
					}
				}()
			}
		}()
		// По одному запросу за раз: аренда соединений одна.
		r := t.run(plan(url, list{op("a", method, "/", nil)}, list{step("a", "a", step_)}, 100, requests/100, obj{"maxInFlight": 1}, top), nil, threads)
		bad := num(at(r.Summary, "failures/0/failed"))
		t.want(num(r.Summary["requests"]) == float64(requests) && bad == float64(failed), "%s: запросов %v, ошибок %v", name, r.Summary["requests"], bad)
		t.want(num(at(r.Summary, "resent/stale")) == float64(resent) && num(at(r.Summary, "operations/0/resent/stale")) == float64(resent) && at(r.Summary, "resent/refused") != 1.0, "%s: resent %v", name, r.Summary["resent"])
		t.want(got.Load() == int64(read), "%s: сервер прочёл %d, ждали %d", name, got.Load(), read)
		if failed > 0 {
			want := fmt.Sprintf("closed/wait/target=%d", failed)
			t.want(faults(at(r.Summary, "failures/0/transport")) == want, "%s: %s", name, faults(at(r.Summary, "failures/0/transport")))
		}
	}
	const n = 200
	off := obj{"requires": list{"http.stale-retry"}, "pool": obj{"staleRetry": "off"}}
	stale("GET", "GET", nil, nil, n, 0, n-1, 2*n-1)
	stale("GET, повтор выключен", "GET", nil, off, n, n/2, 0, n)
	stale("POST без ключа", "POST", nil, nil, n, n/2, 0, n)
	key := obj{"parameters": list{obj{"in": "header", "name": "Idempotency-Key", "value": "k"}}}
	stale("POST с ключом", "POST", key, nil, n, 0, n-1, 2*n-1)

	// Много потоков на одном соединении движок открывает только потоковым шагам.
	many := obj{"stream": "sse", "streamConfig": obj{"transport": "h2-multiplex"}}
	posts := list{op("a", "POST", "/", nil)}
	judge := func(name string, s obj, failed, refused float64, transport string) {
		t.want(num(s["requests"]) == 10 && num(at(s, "failures/0/failed")) == failed, "%s: запросов %v, ошибок %v", name, s["requests"], at(s, "failures/0/failed"))
		t.want(num(at(s, "resent/refused")) == refused && num(at(s, "resent/stale")) == 0, "%s: resent %v, ждали %v", name, s["resent"], refused)
		t.want(faults(at(s, "failures/0/transport")) == transport, "%s: %q, ждали %q", name, faults(at(s, "failures/0/transport")), transport)
	}
	check := func(name string, url string, stepX, workflow obj, failed float64, refused float64, transport string) obj {
		r := t.run(plan(url, posts, list{step("a", "a", stepX)}, 10, 1, workflow, nil), nil, threads)
		judge(name, r.Summary, failed, refused, transport)
		return r.Summary
	}
	// Сервер ждёт все десять запросов, на каждом соединении доводит первую половину и держит его; code — код GOAWAY, cut —
	// закрыть после неё. Соединений столько, сколько потоков у движка, поэтому сколько запросов взято, считает сам сервер.
	goaway := func(name string, code http2.ErrCode, answer, cut bool) {
		var got, taken, done atomic.Int64
		all := make(chan struct{})
		url := h2raw(func(c *h2) {
			select {
			case <-all:
				for s := c.request(); s != 0; s = c.request() {
					done.Add(1)
					c.reply(s, 200, turn)
				}
				return
			default:
			}
			// Десять мест в очереди: запросов не больше, и читающий на ней не встанет.
			streams, over := make(chan uint32, 10), make(chan struct{})
			go func() {
				defer close(over)
				for s := c.request(); s != 0; s = c.request() {
					streams <- s
					if got.Add(1) == 10 {
						close(all)
					}
				}
			}()
			select {
			case <-all:
			case <-over:
				return
			}
			var mine []uint32
			for len(streams) > 0 {
				mine = append(mine, <-streams)
			}
			mine = mine[:(len(mine)+1)/2]
			taken.Add(int64(len(mine)))
			last := uint32(0)
			if len(mine) > 0 {
				last = mine[len(mine)-1]
			}
			c.WriteGoAway(last, code, nil)
			for _, s := range mine {
				if answer {
					done.Add(1)
					c.reply(s, 200, turn)
				}
			}
			if cut {
				time.Sleep(50 * time.Millisecond)
				return
			}
			<-over
		})
		r := t.run(plan(url, posts, list{step("a", "a", many)}, 10, 1, nil, nil), nil, threads)
		failed, transport := 0.0, ""
		if !answer {
			failed = float64(taken.Load())
			transport = fmt.Sprintf("h2_goaway/wait/target=%d", taken.Load())
		}
		judge(name, r.Summary, failed, float64(10-taken.Load()), transport)
		t.want(done.Load() == 10-int64(failed), "%s: исполнено %d", name, done.Load())
	}
	goaway("GOAWAY", http2.ErrCodeNo, true, false)
	goaway("GOAWAY с ошибкой", http2.ErrCodeInternal, false, true)

	var tries atomic.Int64
	url := h2raw(func(c *h2) {
		for s := c.request(); s != 0; s = c.request() {
			tries.Add(1)
			c.WriteRSTStream(s, http2.ErrCodeRefusedStream)
		}
	})
	check("REFUSED_STREAM всегда", url, nil, nil, 10, 20, "h2_reset/wait/target=10")
	t.want(tries.Load() == 30, "REFUSED_STREAM всегда: попыток %d", tries.Load())

	// Первую попытку каждого запроса сервер узнаёт по его трассе.
	var seen sync.Map
	url = h2raw(func(c *h2) {
		for s := c.request(); s != 0; s = c.request() {
			if _, again := seen.LoadOrStore(c.trace, true); again {
				c.reply(s, 200, turn)
			} else {
				time.Sleep(200 * time.Millisecond)
				c.WriteRSTStream(s, http2.ErrCodeRefusedStream)
			}
		}
	})
	late := check("отказ через 200 мс", url, nil, obj{"connections": "per-iteration"}, 0, 10, "")
	t.want(num(at(late, "latency_ms/min")) >= 200, "отказ через 200 мс: задержка от %v", at(late, "latency_ms/min"))
	t.want(num(at(late, "exemplars/0/resent")) == 1, "отказ через 200 мс: повторов в примере %v", at(late, "exemplars/0/resent"))
}

// turn — ответ модели, который годится и потоковому шагу, и обычному.
const turn = "data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\ndata: [DONE]\n\n"

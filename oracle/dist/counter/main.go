// Цель большого замера: main АДРЕС:ПОРТ [задержка]. Считает запросы по окнам в 100 мс.
// /stat отдаёт {"total", "conns", "last_ns", "windows"} и начинает счёт заново.
package main

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"time"
)

const window = 100 * time.Millisecond

type count struct {
	start   time.Time
	last    atomic.Int64
	conns   atomic.Int64
	windows [36000]atomic.Int64 // час
}

func main() {
	delay := 5 * time.Millisecond
	if len(os.Args) > 2 {
		d, err := time.ParseDuration(os.Args[2])
		if err != nil {
			panic(err)
		}
		delay = d
	}
	var now atomic.Pointer[count]
	now.Store(&count{start: time.Now()})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stat" {
			c := now.Swap(&count{start: time.Now()})
			var total int64
			list := []int64{}
			for i := 0; i <= int(time.Since(c.start)/window) && i < len(c.windows); i++ {
				n := c.windows[i].Load()
				total += n
				list = append(list, n)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"total": total, "conns": c.conns.Load(), "last_ns": c.last.Load(), "windows": list})
			return
		}
		c, at := now.Load(), time.Now()
		if i := int(at.Sub(c.start) / window); i < len(c.windows) {
			c.windows[i].Add(1)
		}
		c.last.Store(at.UnixNano())
		time.Sleep(delay)
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	s := &http.Server{Addr: os.Args[1], Handler: h, ConnState: func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			now.Load().conns.Add(1)
		}
	}}
	panic(s.ListenAndServe())
}

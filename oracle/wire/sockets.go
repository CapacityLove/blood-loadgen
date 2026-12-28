package main

import (
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// waiting — соединения машины в TIME_WAIT к этому порту.
func waiting(port int) (n int) {
	for _, name := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		text, _ := os.ReadFile(name)
		for _, line := range strings.Split(string(text), "\n") {
			f := strings.Fields(line)
			if len(f) > 3 && strings.HasSuffix(f[2], fmt.Sprintf(":%04X", port)) && f[3] == "06" {
				n++
			}
		}
	}
	return n
}

// door — сервер, который считает соединения и помнит, с каких адресов они пришли.
type door struct {
	port  int
	conns atomic.Int64
	mu    sync.Mutex
	from  map[string]int
	proto map[string]int
	stop  func()
}

func newDoor(secure bool, protos ...string) *door {
	d := &door{from: map[string]int{}, proto: map[string]int{}}
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	d.port = l.Addr().(*net.TCPAddr).Port
	s := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip, _, _ := net.SplitHostPort(r.RemoteAddr)
			d.mu.Lock()
			d.from[ip]++
			d.proto[r.Proto]++
			d.mu.Unlock()
			io.WriteString(w, "ok")
		}),
		ConnState: func(_ net.Conn, s http.ConnState) {
			if s == http.StateNew {
				d.conns.Add(1)
			}
		},
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{leaf}, NextProtos: protos},
	}
	if secure {
		go s.ServeTLS(l, "", "")
	} else {
		go s.Serve(l)
	}
	d.stop = func() { s.Close() }
	return d
}

func (d *door) url(secure bool) string {
	if secure {
		return fmt.Sprintf("https://127.0.0.1:%d", d.port)
	}
	return fmt.Sprintf("http://127.0.0.1:%d", d.port)
}

// sockets: соединение на запрос, сброс, свои адреса и заголовок PROXY.
func sockets(t *t) {
	get := list{op("a", "GET", "/", nil)}
	two := list{step("a", "a", nil), step("b", "a", nil)}
	reset := obj{"close": "reset"}
	for _, v := range []struct {
		name, threads string
		secure        bool
		protos        []string
		close         obj
	}{
		{"http1", "1", false, nil, nil}, {"http1 reset", "4", false, nil, reset},
		{"tls http1", "4", true, []string{"http/1.1"}, nil}, {"tls http1 reset", "1", true, []string{"http/1.1"}, reset},
		{"h2", "1", true, []string{"h2", "http/1.1"}, nil}, {"h2 reset", "4", true, []string{"h2", "http/1.1"}, reset},
	} {
		d := newDoor(v.secure, v.protos...)
		w := obj{"connections": "per-request"}
		if v.close != nil {
			w["sockets"] = v.close
		}
		r := t.run(plan(d.url(v.secure), get, two, 250, 2, w, nil), nil, "LOADGEN_THREADS="+v.threads)
		sent := int64(num(r.Summary["requests"]))
		t.want(sent >= 900 && d.conns.Load() == sent && int64(num(r.Summary["new_conns"])) == sent && at(r.Summary, "failures/0") == nil,
			"%s: запросов %d, соединений %d, new_conns %v, провалы %v", v.name, sent, d.conns.Load(), r.Summary["new_conns"], r.Summary["failures"])
		left := waiting(d.port)
		// На прощание TLS сервер отвечает уже закрытому сокету, и ядро обрывает TIME_WAIT само.
		t.want(v.close == nil && (left > 0 || v.secure) || v.close != nil && left == 0, "%s: в TIME_WAIT %d", v.name, left)
		used, limit := num(at(r.Summary, "ports/in_use_max")), num(at(r.Summary, "ports/limit"))
		t.want(limit > 1000 && (v.close != nil || used >= 400), "%s: порты %v", v.name, r.Summary["ports"])
		if len(v.protos) == 2 {
			t.want(int64(d.proto["HTTP/2.0"]) == sent, "%s: %v", v.name, d.proto)
		}
		d.stop()
	}

	// Четыре адреса — поровну.
	ips := []string{"127.0.2.1", "127.0.2.2", "127.0.2.3", "127.0.2.4"}
	for _, threads := range []string{"1", "4"} {
		d := newDoor(false)
		t.flags = []string{"--source-addresses", strings.Join(ips[:2], ",") + ",127.0.2.3," + ips[3]}
		r := t.run(plan(d.url(false), get, list{step("a", "a", nil)}, 2000, 4, obj{"connections": "per-request", "sockets": reset}, nil), nil, "LOADGEN_THREADS="+threads)
		sent := num(r.Summary["requests"])
		for _, ip := range ips {
			n := float64(d.from[ip])
			t.want(n >= sent/4-4 && n <= sent/4+4, "адреса на %s: %v из %v", threads, d.from, sent)
		}
		t.want(sent >= 7000 && at(r.Summary, "failures/0") == nil, "адреса на %s: %v %v", threads, sent, r.Summary["failures"])
		d.stop()
		// Пользователь закрытой модели не меняет адреса: у двух людей их два.
		d = newDoor(false)
		closed := obj{"arrivals": obj{"kind": "closed", "maxRateMilli": 200000000, "thinkMinMs": 20, "thinkMaxMs": 20, "rampUpSeconds": 0, "holdSeconds": 2}, "maxInFlight": 2, "connections": "per-iteration"}
		t.run(plan(d.url(false), get, two, 2, 2, closed, nil), nil, "LOADGEN_THREADS="+threads)
		t.want(len(d.from) == 2, "пользователи: %v", d.from)
		d.stop()
	}
	t.flags = nil
	out, err := exec.Command(bin, "run", "--plan", "/dev/null", "--summary", filepath.Join(dir, "none"), "--source-addresses", "192.0.2.77").CombinedOutput()
	t.want(err != nil && strings.Contains(string(out), "192.0.2.77 is not an address of this machine"), "чужой адрес: %s", out)

	proxied(t)
}

// proxied: HAProxy с accept-proxy видит адрес из заголовка.
func proxied(t *t) {
	if _, err := exec.LookPath("haproxy"); err != nil {
		t.say("haproxy не найден: PROXY не сверен")
		return
	}
	pem := filepath.Join(dir, "haproxy.pem")
	crt, _ := os.ReadFile(filepath.Join(dir, "leaf.pem"))
	key, _ := os.ReadFile(filepath.Join(dir, "leaf.key"))
	os.WriteFile(pem, append(crt, key...), 0o600)
	var mu sync.Mutex
	seen := map[string]int{}
	back := must(net.Listen("tcp", "127.0.0.1:0"))
	go http.Serve(back, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.Header.Get("X-Src")]++
		mu.Unlock()
		io.WriteString(w, "ok")
	}))
	defer back.Close()
	free := func() int { l := must(net.Listen("tcp", "127.0.0.1:0")); defer l.Close(); return l.Addr().(*net.TCPAddr).Port }
	clear, secure, six := free(), free(), free()
	conf := filepath.Join(dir, "haproxy.cfg")
	os.WriteFile(conf, []byte(fmt.Sprintf(`defaults
  mode http
  timeout client 20s
  timeout server 20s
  timeout connect 5s
frontend f
  bind 127.0.0.1:%d accept-proxy
  bind 127.0.0.1:%d accept-proxy ssl crt %s alpn h2,http/1.1
  bind [::1]:%d accept-proxy
  http-request set-header X-Src %%[src]
  default_backend b
backend b
  server s %s
`, clear, secure, pem, six, back.Addr())), 0o600)
	h := exec.Command("haproxy", "-db", "-f", conf)
	if h.Start() != nil {
		t.want(false, "haproxy не запустился")
		return
	}
	defer func() { h.Process.Kill(); h.Wait() }()
	time.Sleep(500 * time.Millisecond)
	urls := []string{fmt.Sprintf("http://127.0.0.1:%d", clear), fmt.Sprintf("https://127.0.0.1:%d", secure), fmt.Sprintf("http://[::1]:%d", six)}
	get := list{op("a", "GET", "/", nil)}
	for _, version := range []int{1, 2} {
		for _, source := range []string{"203.0.113.7", "2001:db8::7"} {
			for _, url := range urls {
				name := fmt.Sprintf("v%d %s %s", version, source, url)
				mu.Lock()
				clearMap(seen)
				mu.Unlock()
				w := obj{"connections": "per-iteration", "sockets": obj{"proxyProtocol": obj{"version": version, "source": source}}}
				r := t.run(plan(url, get, list{step("a", "a", nil)}, 20, 1, w, nil), nil)
				mu.Lock()
				n := seen[source] + seen["::ffff:"+source]
				t.want(n == 20 && at(r.Summary, "failures/0") == nil, "%s: %v %v", name, seen, r.Summary["failures"])
				mu.Unlock()
			}
		}
	}
	// Свой адрес у каждой итерации, а соединения общие: чужому адресу соединение не достаётся.
	mu.Lock()
	clearMap(seen)
	mu.Unlock()
	w := obj{"sockets": obj{"proxyProtocol": obj{"version": 2, "source": "$inputs.ip"}},
		"program": obj{"id": "w", "name": "w", "steps": list{step("a", "a", nil), step("b", "a", nil)}, "inputs": obj{"n": obj{"kind": "iteration"}, "ip": obj{"kind": "template", "parts": list{"203.0.113.", "$inputs.n"}}}}}
	r := t.run(plan(urls[0], get, list{step("a", "a", nil)}, 50, 2, w, nil), nil)
	mu.Lock()
	defer mu.Unlock()
	ok := len(seen) == 100
	for _, n := range seen {
		ok = ok && n == 2
	}
	t.want(ok && at(r.Summary, "failures/0") == nil, "адрес из входа: %d разных, %v %v", len(seen), seen, r.Summary["failures"])
}

func clearMap(m map[string]int) {
	for k := range m {
		delete(m, k)
	}
}

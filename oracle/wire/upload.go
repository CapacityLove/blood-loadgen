package main

import (
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/http2"
)

// sums — сервер, который считает SHA-256 каждого тела; под корнем /413 отвечает отказом после 64 КиБ.
type sums struct {
	sync.Mutex
	seen  map[string]int
	proto map[string]int
	conns atomic.Int64
	// see смотрит запрос до подсчёта.
	see func(r *http.Request)
}

func (s *sums) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/413") {
		io.CopyN(io.Discard, r.Body, 64<<10)
		w.WriteHeader(413)
		return
	}
	if s.see != nil {
		s.see(r)
	}
	h := sha256.New()
	io.Copy(h, r.Body)
	s.Lock()
	s.seen[fmt.Sprintf("%x", h.Sum(nil))]++
	s.proto[r.Proto]++
	s.Unlock()
	io.WriteString(w, turn)
}

// uploads поднимает сервер; окно HTTP/2 — 65535 байт на поток и на соединение.
func uploads(h2 bool) (*sums, string, func()) {
	s := &sums{seen: map[string]int{}, proto: map[string]int{}}
	srv := httptest.NewUnstartedServer(s)
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			s.conns.Add(1)
		}
	}
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{leaf}, NextProtos: []string{"http/1.1"}}
	if h2 {
		srv.TLS.NextProtos = []string{"h2"}
		if err := http2.ConfigureServer(srv.Config, &http2.Server{MaxUploadBufferPerConnection: 65535, MaxUploadBufferPerStream: 65535}); err != nil {
			panic(err)
		}
	}
	srv.StartTLS()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	return s, "https://localhost:" + port, srv.Close
}

// upload: тело больше любого внутреннего предела доходит целиком, а отправку можно прервать.
func upload(t *t) {
	const mb = 1_000_000
	text := func(size int) (string, string) {
		s := strings.Repeat("capacitylab body ", size/17+1)[:size]
		return s, fmt.Sprintf("%x", sha256.Sum256([]byte(s)))
	}
	post := func(path, body string) obj {
		return op("a", "POST", path, obj{"body": obj{"kind": "text", "value": body}})
	}
	for _, h2 := range []bool{true, false} {
		name := map[bool]string{true: "h2", false: "http/1.1"}[h2]
		s, url, stop := uploads(h2)
		for _, size := range []int{1 << 10, 65535, 65536, 65537, 5 * mb, 20 * mb} {
			body, sum := text(size)
			r := t.run(plan(url, list{post("/", body)}, list{step("a", "a", nil)}, 4, 1, nil, nil), nil)
			t.want(s.seen[sum] == 4 && num(at(r.Summary, "failures/0/failed")) == 0 && num(r.Summary["requests"]) == 4, "%s, %d байт: дошло %d из 4, %s", name, size, s.seen[sum], faults(at(r.Summary, "failures/0/transport")))
			t.want(at(r.Summary, "operations/0/timing_ms/send") != nil, "%s, %d байт: нет фазы send: %v", name, size, at(r.Summary, "operations/0/timing_ms"))
		}
		body, _ := text(20 * mb)
		r := t.run(plan(url, list{post("/413", body)}, list{step("a", "a", nil)}, 4, 1, nil, nil), nil)
		t.want(num(at(r.Summary, "operations/0/statuses/413")) == 4 || strings.Contains(r.Raw, `"413"`), "%s, 413: %v", name, at(r.Summary, "operations/0"))
		t.want(at(r.Summary, "failures/0/transport") == nil, "%s, 413: причины передачи %s", name, faults(at(r.Summary, "failures/0/transport")))
		stop()
	}

	// 32 потока по 5 МБ в одном соединении, затем та же пачка вперемешку с отказами.
	many := obj{"stream": "sse", "streamConfig": obj{"transport": "h2-multiplex"}}
	body, sum := text(5 * mb)
	s, url, stop := uploads(true)
	r := t.run(plan(url, list{post("/", body)}, list{step("a", "a", many)}, 32, 1, nil, nil), nil, "LOADGEN_THREADS=1")
	t.want(s.seen[sum] == 32 && s.conns.Load() == 1 && num(at(r.Summary, "failures/0/failed")) == 0, "32 потока: дошло %d по %d соединениям, %v", s.seen[sum], s.conns.Load(), at(r.Summary, "failures"))
	stop()

	s, url, stop = uploads(true)
	bad := op("b", "POST", "/413", obj{"body": obj{"kind": "text", "value": body}})
	two := plan(url, list{post("/", body), bad}, list{step("a", "a", many), step("b", "b", many)}, 16, 1, nil, nil)
	r = t.run(two, nil, "LOADGEN_THREADS=1")
	t.want(s.seen[sum] == 16 && s.conns.Load() == 1, "соседи отказа: дошло %d из 16 по %d соединениям", s.seen[sum], s.conns.Load())
	t.want(strings.Count(r.Raw, `"413"`) > 0 && num(at(r.Summary, "failures/0/failed")) == 16, "соседи отказа: %v", at(r.Summary, "failures"))
	stop()

	// Окно не открывается: сервер молчит, срок запроса кончается на отправке.
	url = h2raw(func(c *h2) {
		for c.next() != nil {
		}
	})
	r = t.run(plan(url, list{post("/", body)}, list{step("a", "a", obj{"timeoutMilliseconds": 1500})}, 2, 1, nil, nil), nil)
	t.want(faults(at(r.Summary, "failures/0/transport")) == "timeout/send/target=2", "окно закрыто: %q", faults(at(r.Summary, "failures/0/transport")))

	nginx(t, post("/", body), sum)
}

// nginx принимает тело по HTTP/2 и HTTP/1.1 и отдаёт его серверу Go; больше предела — сам отвечает 413.
func nginx(t *t, post obj, sum string) {
	path, err := exec.LookPath("nginx")
	if err != nil {
		t.say("nginx нет: случай пропущен")
		return
	}
	s := &sums{seen: map[string]int{}, proto: map[string]int{}}
	back := httptest.NewServer(s)
	defer back.Close()
	l, _ := listen()
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	for _, v := range []struct {
		name, http2, limit string
		ok              bool
	}{{"nginx h2", "on", "50m", true}, {"nginx http/1.1", "off", "50m", true}, {"nginx h2, предел", "on", "1m", false}, {"nginx http/1.1, предел", "off", "1m", false}} {
		root := must(os.MkdirTemp(dir, "nginx"))
		conf := fmt.Sprintf(`daemon off; user root; pid %[1]s/pid; error_log %[1]s/error.log;
events {}
http { access_log off; client_body_temp_path %[1]s/b; proxy_temp_path %[1]s/p; fastcgi_temp_path %[1]s/f; uwsgi_temp_path %[1]s/u; scgi_temp_path %[1]s/s;
server { listen 127.0.0.1:%[2]d ssl; http2 %[3]s; ssl_certificate %[4]s; ssl_certificate_key %[5]s; client_max_body_size %[6]s; location / { proxy_pass %[7]s; } } }`,
			root, port, v.http2, filepath.Join(dir, "leaf.pem"), filepath.Join(dir, "leaf.key"), v.limit, back.URL)
		os.WriteFile(root+"/nginx.conf", []byte(conf), 0o644)
		cmd := exec.Command(path, "-c", root+"/nginx.conf")
		if err := cmd.Start(); err != nil {
			t.want(false, "%s: %v", v.name, err)
			return
		}
		for i := 0; i < 100; i++ {
			if c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port)); err == nil {
				c.Close()
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		s.seen[sum] = 0
		r := t.run(plan(fmt.Sprintf("https://localhost:%d", port), list{post}, list{step("a", "a", nil)}, 4, 1, nil, nil), nil)
		cmd.Process.Signal(os.Interrupt)
		cmd.Wait()
		if v.ok {
			t.want(s.seen[sum] == 4, "%s: дошло %d из 4: %s", v.name, s.seen[sum], faults(at(r.Summary, "failures/0/transport")))
		} else {
			t.want(strings.Contains(r.Raw, `"413"`) && at(r.Summary, "failures/0/transport") == nil, "%s: %v %s", v.name, at(r.Summary, "failures/0"), faults(at(r.Summary, "failures/0/transport")))
		}
	}
}

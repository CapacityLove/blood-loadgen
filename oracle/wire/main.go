// Серверы с известными сбоями на Go против движка: wire LOADGEN [случай…]. Движок гоняет настоящий план, а счётчики его
// сводки сравниваются с тем, что видел сервер. Случай — функция из cases; каждый поднимает свои серверы и пишет свой план.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}

type obj = map[string]any
type list = []any

var bin, dir string

// t — один случай: что не сошлось.
type t struct {
	name string
	mu   sync.Mutex
	bad  []string
	note []string
	// flags — добавка к командной строке движка.
	flags []string
}

func (t *t) want(ok bool, format string, a ...any) {
	if !ok {
		t.mu.Lock()
		t.bad = append(t.bad, fmt.Sprintf(format, a...))
		t.mu.Unlock()
	}
}
func (t *t) say(format string, a ...any) { t.note = append(t.note, fmt.Sprintf(format, a...)) }

func op(id, method, path string, extra obj) obj {
	o := obj{"id": id, "method": method, "path": path, "headers": obj{}, "expectedStatuses": list{200}, "responseChecks": list{}, "businessRefusals": list{}}
	for k, v := range extra {
		o[k] = v
	}
	return o
}

func step(id, operation string, extra obj) obj {
	s := obj{"stepId": id, "operationId": operation, "parameters": list{}, "replacements": list{}, "successCriteria": list{}, "outputs": obj{}}
	for k, v := range extra {
		s[k] = v
	}
	return s
}

// plan: rate стартов в секунду, seconds секунд; workflow и top дополняют план.
func plan(target string, ops, steps list, rate float64, seconds int, workflow, top obj) obj {
	w := obj{"id": "w", "deploymentId": "target", "operationId": steps[0].(obj)["operationId"], "role": "load", "arrivals": obj{"kind": "open"}, "maxInFlight": 10000, "drainSeconds": 10,
		"phases":  list{obj{"id": "s1", "startsAfterSeconds": 0, "durationSeconds": seconds, "startRateMilli": int(rate * 1000), "rateMilli": int(rate * 1000)}},
		"program": obj{"id": "w", "name": "w", "steps": steps}}
	for k, v := range workflow {
		w[k] = v
	}
	p := obj{"schema": "capacitylab.load-plan/1", "compilerVersion": "test", "loadPlanDigest": "sha256:wire", "targets": obj{"target": target}, "operations": ops, "requiredSecretEnv": list{}, "secrets": list{},
		"correlation": obj{"profile": "capacitylab_target_telemetry", "traceContext": "w3c", "loadRunIdHeader": "x-capacitylab-load-run-id"}, "workflows": list{w}}
	for k, v := range top {
		p[k] = v
	}
	return p
}

type result struct {
	Summary obj
	Raw     string
	Err     string
	Code    int
	// RSS — наибольшая память процесса, КиБ.
	RSS int64
}

var runs atomic.Int64

// run гоняет план; wrap — команда перед движком (unshare, prlimit), env — добавка к окружению.
func (t *t) run(p obj, wrap []string, env ...string) result {
	base := filepath.Join(dir, fmt.Sprintf("%s-%d", t.name, runs.Add(1)))
	os.WriteFile(base+".json", must(json.Marshal(p)), 0o600)
	ctx, stop := context.WithTimeout(context.Background(), 150*time.Second)
	defer stop()
	args := append(append([]string{}, wrap...), bin, "run", "--plan", base+".json", "--summary", base+".out", "--ca-cert", filepath.Join(dir, "ca.pem"))
	args = append(args, t.flags...)
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = append(os.Environ(), env...)
	var errs strings.Builder
	cmd.Stderr = &errs
	var rss int64
	if cmd.Start() == nil {
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		for over := false; !over; {
			select {
			case <-done:
				over = true
			case <-time.After(50 * time.Millisecond):
				// ru_maxrss для этого не годится: он достаётся и от родителя.
				text, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", cmd.Process.Pid))
				if _, after, ok := strings.Cut(string(text), "VmHWM:"); ok {
					fmt.Sscan(after, &rss)
				}
			}
		}
	}
	r := result{Summary: obj{}, Err: errs.String(), Code: cmd.ProcessState.ExitCode(), RSS: rss}
	raw, _ := os.ReadFile(base + ".out")
	r.Raw = string(raw)
	if json.Unmarshal(raw, &r.Summary) != nil {
		t.want(false, "нет сводки, код %d: %.300s", r.Code, r.Err)
	}
	return r
}

// at достаёт поле по пути: число — номер в списке, у списка строк отчёта "operation=x" — строка с таким полем.
func at(v any, path string) any {
	for _, k := range strings.Split(path, "/") {
		switch x := v.(type) {
		case obj:
			v = x[k]
		case list:
			var found any
			if name, val, ok := strings.Cut(k, "="); ok {
				for _, e := range x {
					if fmt.Sprint(e.(obj)[name]) == val {
						found = e
						break
					}
				}
			} else {
				var i int
				fmt.Sscan(k, &i)
				if i < len(x) {
					found = x[i]
				}
			}
			v = found
		default:
			return nil
		}
	}
	return v
}

func num(v any) float64 { f, _ := v.(float64); return f }

// faults: «код/этап/сторона=сколько» по убыванию имени.
func faults(v any) string {
	out := []string{}
	rows, _ := v.(list)
	for _, r := range rows {
		o := r.(obj)
		out = append(out, fmt.Sprintf("%v/%v/%v=%v", o["code"], o["phase"], o["side"], o["count"]))
	}
	sort.Strings(out)
	return strings.Join(out, " ")
}

func listen() (net.Listener, string) {
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	return l, "http://" + l.Addr().String()
}

// raw отвечает на каждый запрос HTTP/1.1 без тела: do пишет в соединение сам и говорит, держать ли его дальше.
func raw(do func(c *net.TCPConn, r *http.Request) bool) string {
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
				for {
					r, err := http.ReadRequest(in)
					if err != nil || !do(c.(*net.TCPConn), r) {
						return
					}
				}
			}()
		}
	}()
	return url
}

// names — сервер имён на адресе ip: имя → адреса; чужое имя — NXDOMAIN. AAAA у известного имени пуст.
func names(ip string, known map[string][]string) (stop func(), asked *atomic.Int64) {
	return slowNames(ip, known, 0)
}

// slowNames — то же, но каждый ответ приходит через took.
func slowNames(ip string, known map[string][]string, took time.Duration) (stop func(), asked *atomic.Int64) {
	c := must(net.ListenPacket("udp", ip+":53"))
	asked = &atomic.Int64{}
	go func() {
		b := make([]byte, 1500)
		for {
			n, from, err := c.ReadFrom(b)
			if err != nil {
				return
			}
			var m dnsmessage.Message
			if m.Unpack(b[:n]) != nil || len(m.Questions) != 1 {
				continue
			}
			asked.Add(1)
			q := m.Questions[0]
			addrs, ok := known[strings.TrimSuffix(q.Name.String(), ".")]
			m.Header = dnsmessage.Header{ID: m.ID, Response: true, RecursionDesired: true, RecursionAvailable: true}
			m.Additionals = nil
			if !ok {
				m.RCode = dnsmessage.RCodeNameError
			} else if q.Type == dnsmessage.TypeA {
				for _, a := range addrs {
					m.Answers = append(m.Answers, dnsmessage.Resource{Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: 1}, Body: &dnsmessage.AResource{A: netip.MustParseAddr(a).As4()}})
				}
			}
			answer := must(m.Pack())
			time.AfterFunc(took, func() { c.WriteTo(answer, from) })
		}
	}()
	return func() { c.Close() }, asked
}

// deaf принимает имя, но не отвечает: сервер имён на адресе ip.
func deaf(ip string) (stop func(), asked *atomic.Int64) {
	c := must(net.ListenPacket("udp", ip+":53"))
	asked = &atomic.Int64{}
	go func() {
		b := make([]byte, 1500)
		for {
			if _, _, err := c.ReadFrom(b); err != nil {
				return
			}
			asked.Add(1)
		}
	}()
	return func() { c.Close() }, asked
}

// resolver — команда-обёртка: движок видит свой resolv.conf с этим сервером имён.
func resolver(ip string) []string {
	conf := filepath.Join(dir, "resolv-"+ip)
	os.WriteFile(conf, []byte("nameserver "+ip+"\noptions timeout:3 attempts:1\n"), 0o644)
	return []string{"unshare", "-m", "sh", "-c", `mount --bind "$0" /etc/resolv.conf && exec "$@"`, conf}
}

const secret = "s3cr3t"

func hidden() obj {
	return obj{"parameters": list{obj{"in": "query", "name": "k", "value": secret}, obj{"in": "header", "name": "X-Key", "value": secret}}}
}

func taxonomy(t *t) {
	var wg sync.WaitGroup
	one := func(name, target string, wrap []string, extra obj, want string, place string, status float64) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := hidden()
			var how obj
			for k, v := range extra {
				if k == "operation" {
					how = v.(obj)
				} else {
					s[k] = v
				}
			}
			r := t.run(plan(target, list{op("a", "GET", "/"+secret, how)}, list{step("a", "a", s)}, 5, 2, nil, nil), wrap)
			row := at(r.Summary, "failures/0")
			got := faults(at(row, "transport"))
			t.want(got == want, "%s: %s, ждали %s", name, got, want)
			sample, _ := at(row, "transport/0/sample").(string)
			t.want(strings.HasPrefix(sample, place), "%s: пример %q без места %q", name, sample, place)
			t.want(faults(at(r.Summary, "stages/0/steps/0/transport")) == want, "%s: на ступени %s", name, faults(at(r.Summary, "stages/0/steps/0/transport")))
			t.want(num(at(row, "failed")) == 10 && num(at(r.Summary, "exemplars/0/status")) == status, "%s: провалов %v, статус примера %v", name, at(row, "failed"), at(r.Summary, "exemplars/0/status"))
			code, _, _ := strings.Cut(want, "/")
			t.want(at(r.Summary, "exemplars/0/error/code") == code, "%s: код примера %v", name, at(r.Summary, "exemplars/0/error/code"))
			hits := strings.Count(r.Raw, secret) - strings.Count(r.Raw, `"path":"/`+secret)
			t.want(hits == 0 && !strings.Contains(r.Err, secret), "%s: секрет запроса виден в сводке или журнале", name)
		}()
	}
	short := obj{"timeoutMilliseconds": 700}
	free, closed := listen()
	free.Close()
	one("порт без слушателя", closed, nil, nil, "connect_refused/connect/target=10", closed[7:], 0)
	one("поток к порту без слушателя", closed, nil, obj{"stream": "sse"}, "connect_refused/connect/target=10", closed[7:], 0)
	socket := obj{"operation": obj{"expectedStatuses": list{101}, "body": obj{"kind": "json", "value": list{nil}}}, "websocket": obj{"messages": list{obj{"holdMs": 100}}}}
	one("сокет к порту без слушателя", closed, nil, socket, "connect_refused/connect/target=10", closed[7:], 0)
	if os.Geteuid() == 0 {
		stop, _ := names("127.0.0.54", nil)
		defer stop()
		one("имени нет", "http://none.invalid", resolver("127.0.0.54"), nil, "dns_not_found/dns/target=10", "none.invalid", 0)
	}
	cut := raw(func(c *net.TCPConn, r *http.Request) bool {
		fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n0123456789")
		return false
	})
	one("тело оборвано", cut, nil, nil, "body_cut/receive/target=10", cut[7:]+" status 200", 0)
	mute := raw(func(c *net.TCPConn, r *http.Request) bool { time.Sleep(3 * time.Second); return false })
	one("ответа нет", mute, nil, short, "timeout/wait/target=10", mute[7:], 0)
	one("потоку ответа нет", mute, nil, obj{"stream": "sse", "timeoutMilliseconds": 700}, "timeout/wait/target=10", mute[7:], 0)
	gone := raw(func(c *net.TCPConn, r *http.Request) bool { return false })
	one("закрыто до ответа", gone, nil, nil, "closed/wait/target=10", gone[7:], 0)
	rst := raw(func(c *net.TCPConn, r *http.Request) bool { c.SetLinger(0); return false })
	one("сброшено до ответа", rst, nil, nil, "reset/wait/target=10", rst[7:], 0)
	junk := raw(func(c *net.TCPConn, r *http.Request) bool { fmt.Fprint(c, "SMTP ready\r\n\r\n"); return false })
	one("не HTTP", junk, nil, nil, "bad_response/receive/target=10", junk[7:], 0)
	one("не TLS", "https"+junk[4:], nil, nil, "tls/tls/target=10", junk[7:], 0)
	if os.Geteuid() == 0 {
		stop, asked := deaf("127.0.0.53")
		defer stop()
		one("резолвер молчит", "http://some.example", resolver("127.0.0.53"), nil, "dns_timeout/dns/target=10", "some.example", 0)
		defer func() { t.want(asked.Load() > 0, "резолвер не спрошен") }()
	} else {
		t.say("без root молчащий резолвер не проверен")
	}
	wg.Wait()
}

var cases = []struct {
	name string
	do   func(*t)
}{
	{"taxonomy", taxonomy},
	{"resend", resend},
	{"upload", upload},
	{"multipart", multipartFiles},
	{"dns", dnsSpread},
	{"limits", localLimits},
	{"overload", overload},
	{"sockets", sockets},
}

func main() {
	bin = must(filepath.Abs(os.Args[1]))
	dir = os.Getenv("WIRE_DIR")
	if dir == "" {
		dir = must(os.MkdirTemp("", "wire"))
		defer os.RemoveAll(dir)
	}
	os.MkdirAll(dir, 0o755)
	// Тысячи соединений в обе стороны.
	syscall.Setrlimit(syscall.RLIMIT_NOFILE, &syscall.Rlimit{Cur: 65535, Max: 65535})
	http.DefaultTransport.(*http.Transport).MaxIdleConns = 0
	certificate()
	good, bad := 0, 0
	for _, c := range cases {
		if len(os.Args) > 2 && !strings.Contains(" "+strings.Join(os.Args[2:], " ")+" ", " "+c.name+" ") {
			continue
		}
		t := &t{name: c.name}
		from := time.Now()
		c.do(t)
		for _, n := range t.note {
			fmt.Printf("     %s: %s\n", c.name, n)
		}
		if len(t.bad) == 0 {
			good++
			fmt.Printf("ok   %s, %.0f с\n", c.name, time.Since(from).Seconds())
			continue
		}
		bad++
		for _, b := range t.bad {
			fmt.Printf("FAIL %s: %s\n", c.name, b)
		}
	}
	fmt.Printf("случаев %d, не сошлось %d\n", good+bad, bad)
	if bad > 0 {
		os.Exit(1)
	}
}

var _ = io.Discard

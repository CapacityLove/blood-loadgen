// Стенд сравнения: serve — цель, client — минимальный генератор на настоящих dispatch и httpc движка,
// measure — запускает обоих по матрице и печатает CPU, память и сверку с сервером.
package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"capacitylab.dev/engine/internal/dispatch"
	"capacitylab.dev/engine/internal/histogram"
	"capacitylab.dev/engine/internal/httpc"
	"capacitylab.dev/engine/internal/schedule"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

type plan struct {
	URL               string           `json:"url"`
	MaxInFlight       int              `json:"maxInFlight"`
	TimeoutMs         int              `json:"timeoutMs"`
	SharedConnections bool             `json:"sharedConnections"`
	CaFile            string           `json:"caFile"`
	Phases            []map[string]any `json:"phases"`
}

func main() {
	switch os.Args[1] {
	case "serve":
		serve(os.Args[2])
	case "client":
		client(os.Args[2])
	case "measure":
		measure(os.Args[2], os.Args[3], os.Args[4])
	}
}

// serve пишет ca.pem и other.pem (чужой корень) в dir и слушает 18080 (HTTP) и 18443 (TLS 1.3, HTTP/1.1).
func serve(dir string) {
	ca := func(file string) (*x509.Certificate, *ecdsa.PrivateKey) {
		k := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
		t := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: file}, NotBefore: time.Now().Add(-time.Hour),
			NotAfter: time.Now().Add(24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
		der := must(x509.CreateCertificate(rand.Reader, t, t, &k.PublicKey, k))
		must(0, os.WriteFile(dir+"/"+file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644))
		return must(x509.ParseCertificate(der)), k
	}
	ca("other.pem")
	root, rk := ca("ca.pem")
	k := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	t := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	leaf := must(x509.CreateCertificate(rand.Reader, t, root, &k.PublicKey, rk))
	var reqs, conns atomic.Int64
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stat" {
			fmt.Fprintf(w, "%d %d", reqs.Swap(0), conns.Swap(0))
			return
		}
		reqs.Add(1)
		time.Sleep(5 * time.Millisecond)
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	state := func(_ net.Conn, s http.ConnState) {
		if s == http.StateActive { // после рукопожатия и первого запроса
			return
		}
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	go func() { panic((&http.Server{Addr: "127.0.0.1:18080", Handler: h, ConnState: state}).ListenAndServe()) }()
	s := &http.Server{Addr: "127.0.0.1:18443", Handler: h, ConnState: state, TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){},
		ErrorLog: nil, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{{Certificate: [][]byte{leaf}, PrivateKey: k}}}}
	panic(s.ListenAndServeTLS("", ""))
}

type result struct {
	Sent, OK, Failed, Unsent                int64
	P50, P95, Delay99                       float64
	FirstError                              string
	CPUms, RSSmb                            float64
	ServerRequests, ServerConns, WallMs, Gc int64
}

func client(file string) {
	var p struct {
		plan
		Phases []schedule.Phase `json:"phases"`
	}
	must(0, json.Unmarshal(must(os.ReadFile(file)), &p))
	opts := httpc.Options{Policy: func(netip.Addr) error { return nil }, RequestTimeout: time.Duration(p.TimeoutMs) * time.Millisecond, Connections: httpc.Shared}
	if !p.SharedConnections {
		opts.Connections = httpc.PerIteration
	}
	if p.CaFile != "" {
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM(must(os.ReadFile(p.CaFile)))
		opts.TLSConfig = &tls.Config{RootCAs: roots}
	}
	pool := httpc.NewPool(opts)
	var mu sync.Mutex
	var h histogram.Histogram
	var r result
	for _, s := range dispatch.Run(context.Background(), dispatch.Config{Phases: p.Phases, Start: time.Now(), InFlight: p.MaxInFlight,
		Iterate: func(ctx context.Context, _ dispatch.Tick) {
			l := pool.Acquire()
			defer l.Release()
			t := time.Now()
			res, err := l.DoDiscard(must(http.NewRequestWithContext(ctx, "GET", p.URL, nil)), 1<<20)
			d := time.Since(t)
			mu.Lock()
			defer mu.Unlock()
			h.Record(histogram.Micros(d))
			if err != nil || res.Response.StatusCode >= 400 {
				r.Failed++
				if r.FirstError == "" && err != nil {
					r.FirstError = err.Error()
				}
				return
			}
			r.OK++
		}}) {
		r.Sent += s.Sent
		r.Unsent += s.UnsentSlot + s.UnsentDispatch
		r.Delay99 = s.DispatchDelay.Quantile(.99)
	}
	r.P50, r.P95 = h.Quantile(.5), h.Quantile(.95)
	must(0, json.NewEncoder(os.Stdout).Encode(r))
}

func stat() (a, b int64) {
	r := must(http.Get("http://127.0.0.1:18080/stat"))
	defer r.Body.Close()
	fmt.Fscan(r.Body, &a, &b)
	return a, b
}

// measure: matrix — строки «https|http fresh|keep частота секунды tool:ядра[,tool:ядра…]»; tool — blood, go, go-nopq.
func measure(dir, loadgen, matrix string) {
	self := must(os.Executable())
	http.DefaultTransport.(*http.Transport).DisableKeepAlives = true
	fmt.Printf("%-6s %-5s %6s %-8s %-6s | %7s %7s %6s %6s | %8s %6s | %8s %8s %8s | %s\n", "scheme", "conn", "rate", "tool", "cores",
		"sent", "ok", "fail", "unsent", "cpu ms/r", "rss MB", "p50 ms", "p95 ms", "late99ms", "server req/conn, error")
	for _, line := range strings.Split(strings.TrimSpace(matrix), "\n") {
		f := strings.Fields(line)
		rate, secs := must(strconv.Atoi(f[2])), must(strconv.Atoi(f[3]))
		p := plan{URL: "http://localhost:18080/", MaxInFlight: 2000, TimeoutMs: 10000, SharedConnections: f[1] == "keep", Phases: []map[string]any{
			{"id": "s", "startsAfterSeconds": 0, "durationSeconds": secs, "startRateMilli": rate * 1000, "rateMilli": rate * 1000}}}
		if f[0] == "https" {
			p.URL, p.CaFile = "https://localhost:18443/", dir+"/ca.pem"
		}
		file := dir + "/plan.json"
		must(0, os.WriteFile(file, must(json.Marshal(p)), 0o644))
		for _, spec := range strings.Split(f[4], ",") {
			tool, cores, _ := strings.Cut(spec, ":")
			args := []string{"-c", cores, self, "client", file}
			if tool == "blood" {
				args = []string{"-c", cores, loadgen, "run", file}
			}
			stat()
			cmd := exec.Command("taskset", args...)
			cmd.Env = os.Environ()
			if tool == "go-nopq" {
				cmd.Env = append(cmd.Env, "GODEBUG=tlsmlkem=0")
			}
			var out, errs bytes.Buffer
			cmd.Stdout, cmd.Stderr = &out, &errs
			err := cmd.Run()
			r := parse(out.Bytes(), tool)
			if err != nil {
				r.FirstError = err.Error() + " " + errs.String()
			}
			u := cmd.ProcessState.SysUsage().(*syscall.Rusage)
			r.CPUms = float64((cmd.ProcessState.UserTime() + cmd.ProcessState.SystemTime()).Microseconds()) / 1000
			r.ServerRequests, r.ServerConns = stat()
			fmt.Printf("%-6s %-5s %6d %-8s %-6s | %7d %7d %6d %6d | %8.3f %6d | %8.2f %8.2f %8.2f | %d/%d %.160s\n", f[0], f[1], rate, tool, cores,
				r.Sent, r.OK, r.Failed, r.Unsent, r.CPUms/float64(max(r.Sent, 1)), u.Maxrss/1024, r.P50/1000, r.P95/1000, r.Delay99/1000,
				r.ServerRequests, r.ServerConns-1, r.FirstError)
			time.Sleep(time.Second)
		}
	}
}

func parse(out []byte, tool string) (r result) {
	if tool != "blood" {
		_ = json.Unmarshal(out, &r)
		return r
	}
	for _, l := range bytes.Split(bytes.TrimSpace(out), []byte("\n")) {
		var s struct {
			Sent, OK, Failed, UnsentDispatch, UnsentSlot   int64
			LatencyP50Us, LatencyP95Us, DispatchDelayP99Us float64
			FirstError                                     string
		}
		_ = json.Unmarshal(l, &s)
		if s.Sent > 0 {
			r.Sent, r.OK, r.Failed, r.Unsent = s.Sent, s.OK, s.Failed, s.UnsentDispatch+s.UnsentSlot
			r.P50, r.P95, r.Delay99 = s.LatencyP50Us, s.LatencyP95Us, s.DispatchDelayP99Us
		}
		if s.FirstError != "" {
			r.FirstError = s.FirstError
		}
	}
	return r
}

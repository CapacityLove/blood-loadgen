// Сервер TLS на Go против клиента Blood: go run main.go LOADGEN. Наборы шифров 1.2, HTTP/2, большие тела в обе
// стороны, связь по кусочкам и испорченный байт. Испорченное соединение обязано кончиться ошибкой, а не падением.
package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/big"
	mrand "math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}

func serve(conf *tls.Config, seen *sync.Map, h2 bool) string {
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	s := &http.Server{TLSConfig: conf, ErrorLog: log.New(io.Discard, "", 0), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.Store(fmt.Sprintf("%s %s %s", tls.VersionName(r.TLS.Version), tls.CipherSuiteName(r.TLS.CipherSuite), r.Proto), true)
		if r.Method == "PUT" {
			n, _ := io.Copy(io.Discard, r.Body)
			fmt.Fprintf(w, "got=%d", n)
			return
		}
		n, _ := strconv.Atoi(r.URL.Path[1:])
		w.Write(bytes.Repeat([]byte("x"), n))
	})}
	if !h2 {
		s.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){}
	}
	go func() { log.Fatal(s.ServeTLS(l, "", "")) }()
	return l.Addr().String()
}

// proxy: drip — ответы сервера по 1–7 байт; flip — один байт из первых 6000 в каждом соединении испорчен.
func proxy(to, mode string) string {
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				u := must(net.Dial("tcp", to))
				defer u.Close()
				go io.Copy(u, c)
				buf, sent, at := make([]byte, 4096), 0, mrand.Intn(6000)
				for {
					size := len(buf)
					if mode == "drip" && sent < 5000 {
						size = 1 + mrand.Intn(7)
					}
					n, err := u.Read(buf[:size])
					if mode == "flip" && at >= sent && at < sent+n {
						buf[at-sent] ^= 1 << mrand.Intn(8)
					}
					sent += n
					if n > 0 {
						c.(*net.TCPConn).SetNoDelay(true)
						c.Write(buf[:n])
					}
					if err != nil {
						return
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

// dial — тот же запрос клиентом Go с настройками движка: чем кончил бы он.
func dial(root, target string) {
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(must(os.ReadFile(root)))
	conf := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
	if c := os.Getenv("PROBE_CERT"); c != "" {
		conf.Certificates = []tls.Certificate{must(tls.LoadX509KeyPair(c, os.Getenv("PROBE_KEY")))}
	}
	res, err := (&http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: conf}}).Get(target)
	if err != nil {
		fmt.Println("no", err)
		return
	}
	fmt.Println("ok", res.StatusCode)
}

func main() {
	if os.Args[1] == "dial" {
		dial(os.Args[2], os.Args[3])
		return
	}
	bin := os.Args[1]
	caKey := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDer := must(x509.CreateCertificate(rand.Reader, ca, ca, caKey.Public(), caKey))
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	rk, ek := must(rsa.GenerateKey(rand.Reader, 2048)), must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	certs := []tls.Certificate{
		{Certificate: [][]byte{must(x509.CreateCertificate(rand.Reader, leaf, ca, rk.Public(), caKey))}, PrivateKey: rk},
		{Certificate: [][]byte{must(x509.CreateCertificate(rand.Reader, leaf, ca, ek.Public(), caKey))}, PrivateKey: ek}}
	dir := must(os.MkdirTemp("", "tls"))
	defer os.RemoveAll(dir)
	root := dir + "/ca.pem"
	os.WriteFile(root, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDer}), 0o600)

	var seen sync.Map
	var mu sync.Mutex
	good, bad := 0, 0
	verdict := func(ok bool, name, out string) {
		mu.Lock()
		defer mu.Unlock()
		if ok {
			good++
			return
		}
		bad++
		fmt.Printf("FAIL %s: %.400s\n", name, out)
	}
	probe := func(addr, mode string, times int, reqs ...string) (string, error) {
		ctx, stop := context.WithTimeout(context.Background(), 40*time.Second)
		defer stop()
		_, port, _ := net.SplitHostPort(addr)
		args := []string{"probe", mode, root, strconv.Itoa(times)}
		for _, r := range reqs {
			args = append(args, strings.Replace(r, "/", "https://localhost:"+port+"/", 1))
		}
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Env = append(os.Environ(), "PROBE_BODY=300000")
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	// Возобновление: что насчитал клиент, то видел и сервер; ключ билетов сменился посреди — полные рукопожатия, а не ошибки.
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		for _, rotate := range []bool{false, true} {
			var resumed, full atomic.Int64
			conf := &tls.Config{Certificates: certs, MinVersion: version, MaxVersion: version}
			next := conf.Clone()
			conf.VerifyConnection = func(s tls.ConnectionState) error {
				if s.DidResume {
					resumed.Add(1)
				} else {
					full.Add(1)
				}
				return nil
			}
			next.VerifyConnection = conf.VerifyConnection
			conf.SetSessionTicketKeys([][32]byte{{1}})
			next.SetSessionTicketKeys([][32]byte{{2}})
			conf.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
				if rotate && resumed.Load()+full.Load() >= 100 {
					return next, nil
				}
				return conf, nil
			}
			os.Setenv("PROBE_TLS", "resume:on")
			out, err := probe(serve(conf, &seen, false), "fresh", 200, "GET /3000")
			os.Unsetenv("PROBE_TLS")
			want := int64(1)
			if rotate {
				want = 2
			}
			verdict(err == nil && strings.Count(out, "200 in=3000 ") == 200 && full.Load() == want && strings.Contains(out, fmt.Sprintf("full=%d resumed=%d", full.Load(), resumed.Load())),
				fmt.Sprintf("%s возобновление, смена ключа %v", tls.VersionName(version), rotate), fmt.Sprint(err, " сервер: ", full.Load(), " ", resumed.Load(), " ", out[max(0, len(out)-300):]))
		}
	}
	var wg sync.WaitGroup
	for _, id := range []uint16{0xc02f, 0xc030, 0xcca8, 0xc013, 0xc014, 0xc02b, 0xc02c, 0xcca9, 0xc009, 0xc00a, 0x1301} {
		name := tls.CipherSuiteName(id)
		conf := &tls.Config{Certificates: certs, MaxVersion: tls.VersionTLS12, CipherSuites: []uint16{id}}
		if id == 0x1301 {
			conf = &tls.Config{Certificates: certs, MinVersion: tls.VersionTLS13}
		}
		// Сервер Go не включает HTTP/2, когда среди наборов 1.2 нет обязательного AES-128-GCM.
		addr := serve(conf, &seen, id == 0x1301 || id == 0xc02f || id == 0xc02b)
		for _, mode := range []string{"auto", "http1", "multi"} {
			for _, link := range []string{"", "drip"} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					to := addr
					if link != "" {
						to = proxy(addr, link)
					}
					sizes := []int{0, 1, 15, 16, 16383, 16384, 16385, 100000, 1000000}
					reqs := []string{"PUT /"}
					for _, n := range sizes {
						reqs = append(reqs, "GET /"+strconv.Itoa(n))
					}
					out, err := probe(to, mode, 3, reqs...)
					ok := err == nil && strings.Count(out, "\n200 ")+1 == 3*len(reqs) && strings.Count(out, "got=300000") == 3
					for _, n := range sizes {
						ok = ok && strings.Count(out, fmt.Sprintf("200 in=%d ", n)) == 3
					}
					verdict(ok, name+" "+mode+" "+link, fmt.Sprint(err, " ", out))
				}()
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			to := proxy(addr, "flip")
			failed := 0
			for i := 0; i < 8; i++ {
				out, err := probe(to, "fresh", 40, "GET /3000")
				failed += 40 - strings.Count(out, "200 in=3000 ")
				verdict(err == nil && !strings.Contains(out, "trap"), name+" порча", fmt.Sprint(err, " ", out))
			}
			verdict(failed > 100, name+" порча замечена", fmt.Sprint(failed, " из 320"))
		}()
	}
	wg.Wait()
	seen.Range(func(k, _ any) bool { fmt.Println("  видели", k); return true })
	fmt.Printf("TLS с Go: сошлось %d, нет %d\n", good, bad)
	if bad > 0 {
		os.Exit(1)
	}
}

// Цель, которая читает тело с заданной скоростью, и клиент net/http с httptrace для сверки фаз.
//
//	slow serve СЕРТИФИКАТ КЛЮЧ   — печатает порты HTTP/1.1 и TLS с HTTP/2
//	slow client АДРЕС БАЙТ       — фазы одного запроса, мс
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Параметры: rate — байт тела в секунду, ms — задержка ответа, early — ответить, не читая тела, size — длина ответа.
func handle(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if q.Get("early") != "" {
		_ = http.NewResponseController(w).EnableFullDuplex()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
		_ = http.NewResponseController(w).Flush()
	}
	if rate, _ := strconv.ParseFloat(q.Get("rate"), 64); rate > 0 {
		start, n, buf := time.Now(), 0, make([]byte, 32<<10)
		for {
			k, err := r.Body.Read(buf)
			n += k
			time.Sleep(time.Until(start.Add(time.Duration(float64(n) / rate * 1e9))))
			if err != nil {
				break
			}
		}
	}
	_, _ = io.Copy(io.Discard, r.Body)
	ms, _ := strconv.Atoi(q.Get("ms"))
	time.Sleep(time.Duration(ms) * time.Millisecond)
	if q.Get("early") == "" {
		w.Header().Set("Content-Type", "application/json")
		size, _ := strconv.Atoi(q.Get("size"))
		_, _ = w.Write([]byte(`{"ok":true,"pad":"` + strings.Repeat("y", size) + `"}`))
	}
}

func main() {
	if os.Args[1] == "client" {
		client(os.Args[2], os.Args[3])
		return
	}
	narrow := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) { _ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 64<<10) })
	}}
	plain, _ := narrow.Listen(context.Background(), "tcp", "127.0.0.1:0")
	secure, _ := narrow.Listen(context.Background(), "tcp", "127.0.0.1:0")
	late, _ := narrow.Listen(context.Background(), "tcp", "127.0.0.1:0")
	server := func() *http.Server {
		return &http.Server{Handler: http.HandlerFunc(handle), HTTP2: &http.HTTP2Config{MaxReceiveBufferPerConnection: 65535, MaxReceiveBufferPerStream: 65535}}
	}
	// Рукопожатие с задержкой: кому достанется готовое соединение, ждёт.
	lagging := server()
	lagging.TLSConfig = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { time.Sleep(200 * time.Millisecond); return nil, nil }}
	go func() { panic(server().Serve(plain)) }()
	go func() { panic(server().ServeTLS(secure, os.Args[2], os.Args[3])) }()
	go func() { panic(lagging.ServeTLS(late, os.Args[2], os.Args[3])) }()
	port := func(l net.Listener) int { return l.Addr().(*net.TCPAddr).Port }
	fmt.Println(port(plain), port(secure), port(late))
	select {}
}

func client(url, size string) {
	n, _ := strconv.Atoi(size)
	var conn, wrote, first time.Time
	trace := &httptrace.ClientTrace{
		GotConn:              func(httptrace.GotConnInfo) { conn = time.Now() },
		WroteRequest:         func(httptrace.WroteRequestInfo) { wrote = time.Now() },
		GotFirstResponseByte: func() { first = time.Now() },
	}
	req, _ := http.NewRequestWithContext(httptrace.WithClientTrace(context.Background(), trace), "POST", url, bytes.NewReader(make([]byte, n)))
	c := http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, ForceAttemptHTTP2: true}}
	res, err := c.Do(req)
	if err != nil {
		panic(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"proto": res.Proto, "send": ms(wrote.Sub(conn)), "wait": ms(first.Sub(wrote))})
}

// Цель на Go для check.py: HTTP/2 с окном потока 1024 байта и корень для клиента. server КОРЕНЬ.pem ОПИСАНИЯ.binpb печатает порты.
package main

import (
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
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"time"
)

func must[T any](v T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return v
}

func certificate(ca string) tls.Certificate {
	key := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	t := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign}
	der := must(x509.CreateCertificate(rand.Reader, t, t, &key.PublicKey, key))
	must(0, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644))
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

type connKey struct{}

func main() {
	cert := certificate(os.Args[1])
	mux := http.NewServeMux()
	writeDescriptors(os.Args[2])
	mux.HandleFunc("POST /describe", describeSet)
	mux.HandleFunc("POST /health", healthRising)
	mux.HandleFunc("POST /channels", channelServer)
	mux.HandleFunc("GET /channels", channelStats)
	mux.HandleFunc("POST /raw", rawServer)
	twirp(mux)
	ports := grpcServers(cert, mux)
	// Что пришло: байты, порядок номеров, сколько раз кончилось тело.
	mux.HandleFunc("/records", func(w http.ResponseWriter, r *http.Request) {
		b := make([]byte, 1000)
		n, ordered, eof := 0, true, 0
		for {
			if _, err := io.ReadFull(r.Body, b); err == io.EOF {
				eof++
				break
			} else if err != nil {
				fmt.Fprint(w, err)
				return
			}
			ordered = ordered && string(b[:4]) == fmt.Sprint(1000+n)
			n++
			if n%10 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
		fmt.Fprintf(w, "records=%d ordered=%v eof=%d length=%d", n, ordered, eof, r.ContentLength)
	})
	mux.HandleFunc("/early", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Trailer", "X-Status")
		w.WriteHeader(200)
		w.Header().Set("X-Status", "7")
	})
	mux.HandleFunc("/reset", func(w http.ResponseWriter, r *http.Request) {
		io.ReadFull(r.Body, make([]byte, 5000))
		panic(http.ErrAbortHandler)
	})
	s := &http.Server{Handler: mux, ErrorLog: log.New(io.Discard, "", 0), HTTP2: &http.HTTP2Config{MaxReceiveBufferPerStream: 1024}, TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}}}
	mux.HandleFunc("/abort", func(w http.ResponseWriter, r *http.Request) {
		io.ReadFull(r.Body, make([]byte, 5000))
		r.Context().Value(connKey{}).(net.Conn).Close()
		<-r.Context().Done()
	})
	s.ConnContext = func(ctx context.Context, c net.Conn) context.Context { return context.WithValue(ctx, connKey{}, c) }
	// Своя машина: Shutdown шлёт GOAWAY и дочитывает начатое.
	away := &http.Server{HTTP2: s.HTTP2, TLSConfig: s.TLSConfig.Clone()}
	away.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		go away.Shutdown(context.Background())
		r.URL.Path = "/records"
		mux.ServeHTTP(w, r)
	})
	la := must(net.Listen("tcp", "127.0.0.1:0"))
	go away.ServeTLS(la, "", "")
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	h1 := &http.Server{Handler: mux, TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){}, TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"http/1.1"}}}
	l1 := must(net.Listen("tcp", "127.0.0.1:0"))
	ports["h2"], ports["h1"], ports["away"] = l.Addr().(*net.TCPAddr).Port, l1.Addr().(*net.TCPAddr).Port, la.Addr().(*net.TCPAddr).Port
	json.NewEncoder(os.Stdout).Encode(ports)
	go s.ServeTLS(l, "", "")
	h1.ServeTLS(l1, "", "")
}

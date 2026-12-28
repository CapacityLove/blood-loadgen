package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	pb "google.golang.org/grpc/interop/grpc_testing"
)

// Что видел сервер каналов; GET /channels отдаёт и обнуляет.
type channelsSeen struct {
	sync.Mutex
	Conns map[string]int // по адресу, на который пришли
	Calls map[string]int
	Pings int
	Quiet int // PING без единого открытого вызова
	busy  int
}

var channels = channelsSeen{Conns: map[string]int{}, Calls: map[string]int{}}

// Соединение, в котором видны кадры клиента: преамбула, затем 9 байт заголовка и тело.
type framedConn struct {
	net.Conn
	seen  []byte
	begun bool
	calls int
}

func (c *framedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.seen = append(c.seen, b[:n]...)
	if !c.begun && len(c.seen) >= 24 {
		c.seen, c.begun = c.seen[24:], true
	}
	for c.begun && len(c.seen) >= 9 {
		size := 9 + int(binary.BigEndian.Uint32(append([]byte{0}, c.seen[:3]...)))
		if len(c.seen) < size {
			break
		}
		if c.seen[3] == 6 && c.seen[4]&1 == 0 {
			channels.Lock()
			channels.Pings++
			if channels.busy == 0 {
				channels.Quiet++
			}
			channels.Unlock()
		}
		c.seen = c.seen[size:]
	}
	return n, err
}

type framedListener struct{ net.Listener }

func (l framedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	host, _, _ := net.SplitHostPort(c.LocalAddr().String())
	channels.Lock()
	channels.Conns[host]++
	channels.Unlock()
	return &framedConn{Conn: c}, nil
}

type framedKey struct{}

// POST /channels?limit=10&each=100&hold=1s: h2c с пределом потоков, GOAWAY после каждых `each` вызовов соединения; `early` — посреди ответа, а не в конце.
func channelServer(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	each, _ := strconv.Atoi(q.Get("each"))
	hold, _ := time.ParseDuration(q.Get("hold"))
	early := q.Has("early")
	one := grpcMessage(&pb.SimpleResponse{Username: "u7"})
	s := &http.Server{ErrorLog: log.New(io.Discard, "", 0), Protocols: new(http.Protocols), HTTP2: &http.HTTP2Config{MaxConcurrentStreams: limit},
		ConnContext: func(ctx context.Context, c net.Conn) context.Context { return context.WithValue(ctx, framedKey{}, c) },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			c := r.Context().Value(framedKey{}).(*framedConn)
			host, _, _ := net.SplitHostPort(c.LocalAddr().String())
			channels.Lock()
			channels.Calls[host]++
			channels.busy++
			c.calls++
			last := each > 0 && c.calls == each
			channels.Unlock()
			w.Header().Set("Content-Type", "application/grpc")
			if last {
				w.Header().Set("Connection", "close")
			}
			if early {
				time.Sleep(hold / 2)
				w.(http.Flusher).Flush()
				time.Sleep(hold / 2)
			} else {
				time.Sleep(hold)
			}
			channels.Lock()
			channels.busy--
			channels.Unlock()
			w.Write(one)
			w.Header().Set(http.TrailerPrefix+"Grpc-Status", "0")
		})}
	s.Protocols.SetUnencryptedHTTP2(true)
	l := must(net.Listen("tcp4", "0.0.0.0:0"))
	go s.Serve(framedListener{l})
	fmt.Fprint(w, l.Addr().(*net.TCPAddr).Port)
}

func channelStats(w http.ResponseWriter, r *http.Request) {
	channels.Lock()
	defer channels.Unlock()
	json.NewEncoder(w).Encode(&channels)
	channels.Conns, channels.Calls, channels.Pings, channels.Quiet = map[string]int{}, map[string]int{}, 0, 0
}

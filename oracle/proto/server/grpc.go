package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"crypto/tls"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/encoding/gzip"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Что видели серверы; GET /stats отдаёт и обнуляет.
type grpcSeen struct {
	sync.Mutex
	Calls     int
	Checks    int // пробы готовности
	Messages  int
	Left      []int64 // остаток срока, мс
	Cancelled int
	Headers   map[string][]string // последний вызов сырого сервера
	Frame     []byte
	Written   int
	Conns     int // соединения с сервером только HTTP/1.1
}

var seen grpcSeen

func (s *grpcSeen) do(f func()) { s.Lock(); defer s.Unlock(); f() }

func stats(w http.ResponseWriter, _ *http.Request) {
	seen.do(func() {
		json.NewEncoder(w).Encode(map[string]any{"calls": seen.Calls, "left": seen.Left, "cancelled": seen.Cancelled, "headers": seen.Headers, "frame": seen.Frame, "conns": seen.Conns, "written": seen.Written, "messages": seen.Messages, "checks": seen.Checks})
		seen.Calls, seen.Left, seen.Cancelled, seen.Headers, seen.Frame, seen.Conns, seen.Written, seen.Messages, seen.Checks = 0, nil, 0, nil, nil, 0, 0, 0, 0
	})
}

type testService struct {
	pb.UnimplementedTestServiceServer
}

// Случай называет метаданное x-case.
func (testService) UnaryCall(ctx context.Context, in *pb.SimpleRequest) (*pb.SimpleResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	what := strings.Join(md["x-case"], "")
	seen.do(func() {
		seen.Calls++
		if d, ok := ctx.Deadline(); ok && what != "" {
			seen.Left = append(seen.Left, time.Until(d).Milliseconds())
		}
	})
	switch what {
	case "slow":
		select {
		case <-ctx.Done():
			seen.do(func() { seen.Cancelled++ })
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	case "echo": // два значения ключа, двоичное, секрет; всё — как пришло
		grpc.SetHeader(ctx, metadata.Pairs("x-shard", "head"))
		grpc.SetTrailer(ctx, metadata.Pairs("x-shard", "a", "x-shard", "b", "x-key-bin", md["x-key-bin"][0]))
		p := md[":authority"][0] + "|" + strings.Join(md["x-many"], ",") + "|" + strconv.Itoa(len(md["x-key-bin"][0])) + "|" + md["authorization"][0]
		return &pb.SimpleResponse{Username: p}, nil
	case "deadline":
		return nil, status.Error(codes.DeadlineExceeded, "own")
	case "details":
		s := must(status.New(codes.FailedPrecondition, "Нет").WithDetails(&errdetails.ErrorInfo{Reason: "SOLD_OUT", Domain: "shop"}, &pb.Payload{Body: []byte{1, 2}}))
		return nil, s.Err()
	}
	if n, err := strconv.Atoi(what); err == nil {
		return nil, status.Error(codes.Code(n), "code")
	}
	return &pb.SimpleResponse{Payload: in.Payload, Username: "u7"}, nil
}

func grpcMessage(m proto.Message) []byte {
	b := must(proto.Marshal(m))
	return append(binary.BigEndian.AppendUint32([]byte{0}, uint32(len(b))), b...)
}

// Гигабайт нулей в мегабайте gzip.
var bomb = sync.OnceValue(func() []byte {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	for range 1024 {
		z.Write(make([]byte, 1<<20))
	}
	z.Close()
	return b.Bytes()
})

// Ответы, каких grpc-go не пошлёт.
func rawGrpc(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	seen.do(func() { seen.Calls++; seen.Headers, seen.Frame = r.Header.Clone(), body })
	one := grpcMessage(&pb.SimpleResponse{Username: "u7", Payload: &pb.Payload{Body: []byte{1, 2}}})
	h := w.Header()
	h.Set("Content-Type", "application/grpc")
	end := func(code, message string) {
		h.Set(http.TrailerPrefix+"Grpc-Status", code)
		h.Set(http.TrailerPrefix+"Grpc-Message", message)
	}
	switch r.Header.Get("X-Case") {
	case "only": // одни заголовки
		h.Set("Grpc-Status", "5")
		h.Set("Grpc-Message", "%D0%9D%D0%B5%D1%82")
	case "torn-text":
		h.Set("Grpc-Status", "5")
		h.Set("Grpc-Message", "%ZZ%D0")
	case "silent":
		w.Write(one)
	case "html":
		h.Set("Content-Type", "text/html")
		w.WriteHeader(502)
		io.WriteString(w, "<html>bad gateway</html>")
	case "status-500": // статус gRPC главнее статуса HTTP
		h.Set("Grpc-Status", "9")
		w.WriteHeader(500)
	case "bytes":
		for i := range one {
			w.Write(one[i : i+1])
			w.(http.Flusher).Flush()
		}
		end("0", "")
	case "two":
		w.Write(append(one, one...))
		end("0", "")
	case "none":
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		end("0", "")
	case "huge":
		w.Write(binary.BigEndian.AppendUint32([]byte{0}, 4<<20+1))
		w.(http.Flusher).Flush()
		for n := 0; n < 4<<20; n += 16384 {
			if _, err := w.Write(make([]byte, 16384)); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			seen.do(func() { seen.Written += 16384 })
			time.Sleep(time.Millisecond)
		}
	case "bomb":
		h.Set("Grpc-Encoding", "gzip")
		w.Write(append(binary.BigEndian.AppendUint32([]byte{1}, uint32(len(bomb()))), bomb()...))
		end("0", "")
	case "cut":
		w.Write(one[:len(one)-1])
		end("0", "")
	default:
		w.Write(one)
		end("0", "")
	}
}

// Первое чтение ждёт: рукопожатие TLS тянется 300 мс.
type lateListener struct{ net.Listener }
type lateConn struct {
	net.Conn
	once sync.Once
}

func (l lateListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &lateConn{Conn: c}, nil
}
func (c *lateConn) Read(b []byte) (int, error) {
	c.once.Do(func() { time.Sleep(300 * time.Millisecond) })
	return c.Conn.Read(b)
}

func grpcServers(cert tls.Certificate, mux *http.ServeMux) map[string]int {
	mux.HandleFunc("GET /stats", stats)
	ports := map[string]int{}
	listen := func(name string) net.Listener {
		l := must(net.Listen("tcp", "127.0.0.1:0"))
		ports[name] = l.Addr().(*net.TCPAddr).Port
		return l
	}
	g := grpc.NewServer()
	pb.RegisterTestServiceServer(g, testService{})
	go g.Serve(listen("grpc"))
	// Окно на поток держим на 65535: очередь клиента видна.
	c := grpc.NewServer(grpc.InitialWindowSize(65535), grpc.InitialConnWindowSize(1<<20))
	pb.RegisterTestServiceServer(c, testService{})
	cutting = &cutListener{Listener: listen("cut")}
	go c.Serve(cutting)
	quiet := log.New(io.Discard, "", 0)
	raw := &http.Server{Handler: http.HandlerFunc(rawGrpc), ErrorLog: quiet, Protocols: new(http.Protocols)}
	raw.Protocols.SetUnencryptedHTTP2(true)
	go raw.Serve(listen("raw"))
	late := &http.Server{Handler: http.HandlerFunc(rawGrpc), ErrorLog: quiet, TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}}}
	go late.ServeTLS(lateListener{listen("late")}, "", "")
	old := &http.Server{Handler: mux, ErrorLog: quiet, ConnState: func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			seen.do(func() { seen.Conns++ })
		}
	}}
	go old.Serve(listen("h1c"))
	// Образец: что шлёт клиент grpc-go.
	mux.HandleFunc("GET /reference", func(w http.ResponseWriter, r *http.Request) {
		c := must(grpc.NewClient("127.0.0.1:"+strconv.Itoa(ports["raw"]), grpc.WithTransportCredentials(insecure.NewCredentials())))
		defer c.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		must(pb.NewTestServiceClient(c).UnaryCall(ctx, &pb.SimpleRequest{ResponseSize: 7, Payload: &pb.Payload{Body: []byte{1, 2}}}))
		stats(w, r)
	})
	return ports
}

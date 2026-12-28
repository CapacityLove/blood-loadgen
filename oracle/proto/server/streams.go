package main

import (
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Соединения сервера "cut": случай cut рвёт их посреди потока.
type cutListener struct {
	net.Listener
	sync.Mutex
	conns []net.Conn
}

func (l *cutListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.Lock()
		l.conns = append(l.conns, c)
		l.Unlock()
	}
	return c, err
}
func (l *cutListener) cut() {
	l.Lock()
	defer l.Unlock()
	for _, c := range l.conns {
		c.(*net.TCPConn).SetLinger(0)
		c.Close()
	}
	l.conns = nil
}

var cutting *cutListener

func caseOf(s grpc.ServerStream) string {
	md, _ := metadata.FromIncomingContext(s.Context())
	return strings.Join(md["x-case"], "")
}

func (testService) StreamingOutputCall(in *pb.StreamingOutputCallRequest, s pb.TestService_StreamingOutputCallServer) error {
	seen.do(func() { seen.Calls++ })
	what, pause, count, size := caseOf(s), 10*time.Millisecond, 1<<40, 4
	switch what {
	case "ticks":
		count = 1000
	case "internal":
		pause, count = 0, 500
	case "short":
		pause, count = 0, 3
	case "flood":
		pause, size = 0, 65536
	}
	next := time.Now()
	for i := range count {
		body := make([]byte, size)
		binary.BigEndian.PutUint32(body, uint32(i))
		if err := s.Send(&pb.StreamingOutputCallResponse{Payload: &pb.Payload{Body: body}}); err != nil {
			seen.do(func() { seen.Cancelled++ })
			return err
		}
		seen.do(func() { seen.Written += size })
		if pause == 0 {
			continue
		}
		next = next.Add(pause)
		select {
		case <-s.Context().Done():
			seen.do(func() { seen.Cancelled++ })
			return s.Context().Err()
		case <-time.After(time.Until(next)):
		}
	}
	if what == "internal" {
		return status.Error(codes.Internal, "half")
	}
	return nil
}

func (testService) StreamingInputCall(s pb.TestService_StreamingInputCallServer) error {
	seen.do(func() { seen.Calls++ })
	for n := int32(0); ; n++ {
		in, err := s.Recv()
		if err == io.EOF {
			return s.SendAndClose(&pb.StreamingInputCallResponse{AggregatedPayloadSize: n})
		}
		if err != nil {
			return err
		}
		seen.do(func() { seen.Messages++; seen.Written += len(in.Payload.GetBody()) })
	}
}

func (testService) FullDuplexCall(s pb.TestService_FullDuplexCallServer) error {
	seen.do(func() { seen.Calls++ })
	what := caseOf(s)
	for n := 1; ; n++ {
		switch what {
		case "deaf": // не читает: окно не освобождается
			<-s.Context().Done()
			return nil
		case "slow":
			time.Sleep(20 * time.Millisecond)
		}
		in, err := s.Recv()
		if err == io.EOF {
			if what == "silent" {
				<-s.Context().Done()
				seen.do(func() { seen.Cancelled++ })
			}
			return nil
		}
		if err != nil {
			seen.do(func() { seen.Cancelled++ })
			return err
		}
		seen.do(func() { seen.Messages++; seen.Written += len(in.Payload.GetBody()) })
		switch {
		case what == "cut" && n == 2:
			cutting.cut()
			return nil
		case what == "early" && n == 2:
			return nil
		case what == "exhausted" && n == 5:
			return status.Error(codes.ResourceExhausted, "five")
		}
		if err := s.Send(&pb.StreamingOutputCallResponse{Payload: in.Payload}); err != nil {
			return err
		}
	}
}


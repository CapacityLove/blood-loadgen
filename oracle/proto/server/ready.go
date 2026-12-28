package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	v1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	old "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Службы набора описаний: у них нет кода, reflection рассказывает о них по описанию.
type described map[string]grpc.ServiceInfo

func (d described) GetServiceInfo() map[string]grpc.ServiceInfo { return d }

func listenAny() (net.Listener, int) {
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	return l, l.Addr().(*net.TCPAddr).Port
}

// POST /describe?version=v1|v1alpha[&token=…]: сервер с reflection над присланным набором; ответ — его порт.
func describeSet(w http.ResponseWriter, r *http.Request) {
	set := &descriptorpb.FileDescriptorSet{}
	must(0, proto.Unmarshal(must(io.ReadAll(r.Body)), set))
	files := must(protodesc.NewFiles(set))
	names := described{"grpc.reflection.v1.ServerReflection": {}}
	files.RangeFiles(func(f protoreflect.FileDescriptor) bool {
		for i := range f.Services().Len() {
			names[string(f.Services().Get(i).FullName())] = grpc.ServiceInfo{}
		}
		return true
	})
	token := r.URL.Query().Get("token")
	guard := func(srv any, s grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		md, _ := metadata.FromIncomingContext(s.Context())
		// Недобрый сервер возвращает присланное в тексте ошибки.
		if got := strings.Join(md["authorization"], ","); token != "" && got != token {
			return status.Error(codes.Unauthenticated, "bad token "+got)
		}
		return next(srv, s)
	}
	g := grpc.NewServer(grpc.StreamInterceptor(guard))
	options := reflection.ServerOptions{Services: names, DescriptorResolver: files}
	if r.URL.Query().Get("version") == "v1" {
		v1.RegisterServerReflectionServer(g, reflection.NewServerV1(options))
	} else {
		old.RegisterServerReflectionServer(g, reflection.NewServer(options))
	}
	l, port := listenAny()
	go g.Serve(l)
	fmt.Fprint(w, port)
}

// POST /health?after=5s: новый сервер, где `shop.v1.Cart` и весь сервер поднимутся через этот срок, а `never` — никогда.
func healthRising(w http.ResponseWriter, r *http.Request) {
	h := health.NewServer()
	for _, name := range []string{"", "shop.v1.Cart", "never"} {
		h.SetServingStatus(name, healthpb.HealthCheckResponse_NOT_SERVING)
	}
	time.AfterFunc(must(time.ParseDuration(r.URL.Query().Get("after"))), func() {
		h.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
		h.SetServingStatus("shop.v1.Cart", healthpb.HealthCheckResponse_SERVING)
	})
	g := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, in any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		seen.do(func() {
			if strings.HasSuffix(info.FullMethod, "/Check") {
				seen.Checks++
			} else {
				seen.Calls++
			}
		})
		return next(ctx, in)
	}))
	healthpb.RegisterHealthServer(g, h)
	pb.RegisterTestServiceServer(g, pb.UnimplementedTestServiceServer{})
	l, port := listenAny()
	go g.Serve(l)
	fmt.Fprint(w, port)
}

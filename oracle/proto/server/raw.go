package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"
)

// Кодеки без .proto: json — настоящий JSON, raw — байты как есть.
type jsonCodec struct{}

func (jsonCodec) Name() string                      { return "json" }
func (jsonCodec) Marshal(v any) ([]byte, error)     { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error   { return json.Unmarshal(b, v) }

type rawCodec struct{}

func (rawCodec) Name() string                    { return "raw" }
func (rawCodec) Marshal(v any) ([]byte, error)   { return *v.(*[]byte), nil }
func (rawCodec) Unmarshal(b []byte, v any) error { *v.(*[]byte) = append([]byte{}, b...); return nil }

// POST /raw: сервер на grpc-go без описаний; ответ — его порт. Методы /raw.Echo/{Json,Bytes}.
func rawServer(w http.ResponseWriter, _ *http.Request) {
	encoding.RegisterCodec(jsonCodec{})
	encoding.RegisterCodec(rawCodec{})
	g := grpc.NewServer()
	g.RegisterService(&grpc.ServiceDesc{ServiceName: "raw.Echo", HandlerType: (*any)(nil), Methods: []grpc.MethodDesc{
		{MethodName: "Json", Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			var in struct {
				Id json.Number
			}
			if err := dec(&in); err != nil {
				return nil, err
			}
			id := must(in.Id.Int64())
			if id%10 == 0 {
				return nil, status.Error(codes.Unavailable, "resting")
			}
			return map[string]any{"id": id, "ok": true}, nil
		}},
		{MethodName: "Bytes", Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			in := new([]byte)
			return in, dec(in)
		}},
	}}, nil)
	l, port := listenAny()
	go g.Serve(l)
	fmt.Fprint(w, port)
}

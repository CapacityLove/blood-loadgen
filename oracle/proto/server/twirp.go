package main

import (
	"io"
	"net/http"
	"os"
	"sync/atomic"

	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Набор описаний grpc.testing: компилятор LOAD/ читает его как protoset.
func writeDescriptors(path string) {
	set, seen := &descriptorpb.FileDescriptorSet{}, map[string]bool{}
	var add func(protoreflect.FileDescriptor)
	add = func(f protoreflect.FileDescriptor) {
		if seen[f.Path()] {
			return
		}
		seen[f.Path()] = true
		for i := range f.Imports().Len() {
			add(f.Imports().Get(i))
		}
		set.File = append(set.File, protodesc.ToFileDescriptorProto(f))
	}
	add(pb.File_grpc_testing_test_proto)
	must(0, os.WriteFile(path, must(proto.Marshal(set)), 0o644))
}

// Twirp: POST /twirp/<случай> с телом SimpleRequest. Поля ответа выведены из полей запроса.
func twirp(mux *http.ServeMux) {
	var wrong atomic.Int64
	mux.HandleFunc("POST /twirp/{case}", func(w http.ResponseWriter, r *http.Request) {
		var in pb.SimpleRequest
		body, _ := io.ReadAll(r.Body)
		if proto.Unmarshal(body, &in) != nil || r.Header.Get("Content-Type") != "application/protobuf" || in.ResponseSize != 7 || string(in.Payload.GetBody()) != "\x01\x02" {
			wrong.Add(1)
			http.Error(w, "wrong", 500)
			return
		}
		out := must(proto.Marshal(&pb.SimpleResponse{Payload: in.Payload, Username: "u7", OauthScope: ""}))
		kind := "application/protobuf"
		switch r.PathValue("case") {
		case "charset":
			kind = "application/proto; charset=utf-8"
		case "error":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(404)
			io.WriteString(w, `{"code":"not_found","msg":"no"}`)
			return
		case "torn":
			out = out[:len(out)-1]
		case "json":
			kind, out = "application/json", []byte(`{"username":"u7"}`)
		case "empty":
			out = nil
		case "big":
			out = must(proto.Marshal(&pb.SimpleResponse{Username: "u7", Payload: &pb.Payload{Body: make([]byte, 5000)}}))
		}
		w.Header().Set("Content-Type", kind)
		w.Write(out)
	})
}

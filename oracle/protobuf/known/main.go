// Значения protobuf глазами Go: known DESCRIPTORS < cases.jsonl > known.jsonl. На строку {"message","json"} — кадр
// proto.Marshal и JSON protojson, а у негодного значения — ни того, ни другого.
package main

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"os"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	_ "google.golang.org/protobuf/types/known/durationpb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"
)

type row struct {
	JSON  json.RawMessage `json:"json"`
	Frame *string         `json:"frame,omitempty"`
	Back  json.RawMessage `json:"back,omitempty"`
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func main() {
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(must(os.ReadFile(os.Args[1])), &set); err != nil {
		panic(err)
	}
	files := must(protodesc.NewFiles(&set))
	types := dynamicpb.NewTypes(files)
	m := must(files.FindDescriptorByName("known.M")).(protoreflect.MessageDescriptor)
	in := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	out.SetEscapeHTML(false)
	for in.Scan() {
		r := row{JSON: append([]byte(nil), in.Bytes()...)}
		msg := dynamicpb.NewMessage(m)
		if (protojson.UnmarshalOptions{Resolver: types}).Unmarshal(r.JSON, msg) == nil {
			frame := hex.EncodeToString(must(proto.MarshalOptions{Deterministic: true}.Marshal(msg)))
			r.Frame = &frame
			r.Back = must(protojson.MarshalOptions{UseProtoNames: true, EmitDefaultValues: true, Resolver: types}.Marshal(msg))
		}
		if err := out.Encode(r); err != nil {
			panic(err)
		}
	}
}

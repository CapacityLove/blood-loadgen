// Эталон 4.23: Go заворачивает значения и сам разворачивает их обратно. Печатает JSON: имя → {wrapped, plain}.
package main

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/url"
	"os"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const file = `name: "shop.proto" package: "shop.v1" syntax: "proto3"
message_type { name: "Item" field { name: "sku" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL } field { name: "count" number: 2 type: TYPE_INT32 label: LABEL_OPTIONAL } }
message_type { name: "Cart" field { name: "items" number: 1 type: TYPE_MESSAGE type_name: ".shop.v1.Item" label: LABEL_REPEATED } field { name: "total" number: 2 type: TYPE_INT64 label: LABEL_OPTIONAL } field { name: "note" number: 3 type: TYPE_STRING label: LABEL_OPTIONAL } }`

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func main() {
	fd := &descriptorpb.FileDescriptorProto{}
	if err := prototext.Unmarshal([]byte(file), fd); err != nil {
		panic(err)
	}
	cart := must(protodesc.NewFile(fd, nil)).Messages().ByName("Cart")
	m := dynamicpb.NewMessage(cart)
	if err := protojson.Unmarshal([]byte(`{"items":[{"sku":"чай-1","count":2},{"sku":"b"}],"total":"9007199254740993"}`), m); err != nil {
		panic(err)
	}
	var packed bytes.Buffer
	w := gzip.NewWriter(&packed)
	w.Write(must(proto.Marshal(m)))
	w.Close()
	chain := base64.StdEncoding.EncodeToString(packed.Bytes())
	// Обратно — тем же порядком, что в шаге.
	raw := must(io.ReadAll(must(gzip.NewReader(bytes.NewReader(must(base64.StdEncoding.DecodeString(chain)))))))
	back := dynamicpb.NewMessage(cart)
	if err := proto.Unmarshal(raw, back); err != nil {
		panic(err)
	}
	var z bytes.Buffer
	zw := zlib.NewWriter(&z)
	zw.Write([]byte(`{"z":[1,2.5,null]}`))
	zw.Close()
	form := url.Values{"a": {"1", "я &="}, "b": {"x y"}}
	out := map[string]any{
		"payload": map[string]any{"wrapped": chain, "plain": json.RawMessage(must(protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(back)))},
		"token":   map[string]any{"wrapped": "eyJhbGciOiJub25lIn0." + base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"u-7??>>"}`)) + ".c2ln", "plain": map[string]any{"sub": "u-7??>>"}},
		"zlib":    map[string]any{"wrapped": base64.StdEncoding.EncodeToString(z.Bytes()), "plain": json.RawMessage(`{"z":[1,2.5,null]}`)},
		"hex":     map[string]any{"wrapped": hex.EncodeToString([]byte("привет, hex")), "plain": "привет, hex"},
		"url":     map[string]any{"wrapped": base64.URLEncoding.EncodeToString([]byte("a?>~\u00ff")), "plain": "a?>~\u00ff"},
		"form":    map[string]any{"wrapped": form.Encode(), "plain": map[string]any{"a": []string{"1", "я &="}, "b": "x y"}},
		"text":    map[string]any{"wrapped": `{"n":[{"k":"v"}]}`, "plain": json.RawMessage(`{"n":[{"k":"v"}]}`)},
	}
	json.NewEncoder(os.Stdout).Encode(out)
}

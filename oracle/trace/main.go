// Приёмник OTLP для сверки спанов: читает из stdin тело запроса /v1/traces (gzip) и печатает его как JSON.
package main

import (
	"compress/gzip"
	"io"
	"os"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	z, err := gzip.NewReader(os.Stdin)
	must(err)
	body, err := io.ReadAll(z)
	must(err)
	var m collector.ExportTraceServiceRequest
	must(proto.UnmarshalOptions{DiscardUnknown: false}.Unmarshal(body, &m))
	out, err := protojson.Marshal(&m)
	must(err)
	_, err = os.Stdout.Write(out)
	must(err)
}

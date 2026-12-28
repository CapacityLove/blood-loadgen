// Цель сквозной сверки: детерминированные ответы, чтобы Go и Blood видели одно и то же. Собирается внутри модуля движка
// (gorilla/websocket). `target ПОРТ [СЕРТИФИКАТ [ЧУЖОЙ_СЕРТИФИКАТ]]`: TLS — на порту + 100 и + 200, ключ рядом в .key.
package main

import (
	"compress/gzip"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"mime"
	"net/http"
	"os"
	"strconv"
	"sync"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	collmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	colltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func main() {
	var mu sync.Mutex
	counts := map[string]int{}
	next := func(k string) int { mu.Lock(); defer mu.Unlock(); counts[k]++; return counts[k] }
	pools := map[string]chan struct{}{}
	pool := func(k string, n int) chan struct{} {
		mu.Lock()
		defer mu.Unlock()
		if pools[k] == nil { pools[k] = make(chan struct{}, n) }
		return pools[k]
	}
	mux := http.NewServeMux()
	js := func(w http.ResponseWriter, code int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	ms := func(r *http.Request, d int) time.Duration {
		if n, err := strconv.Atoi(r.URL.Query().Get("ms")); err == nil { d = n }
		return time.Duration(d) * time.Millisecond
	}
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) { time.Sleep(ms(r, 5)); js(w, 200, map[string]any{"ok": true}) })
	mux.HandleFunc("/cached", func(w http.ResponseWriter, r *http.Request) {
		if next("cached"+r.Header.Get("x-k"))%2 == 0 { w.Header().Set("CF-Cache-Status", "HIT") } else { w.Header().Set("CF-Cache-Status", "MISS") }
		js(w, 200, map[string]any{"ok": true})
	})
	mux.HandleFunc("/flaky", func(w http.ResponseWriter, r *http.Request) {
		if next("flaky"+r.URL.Query().Get("k"))%5 == 0 { js(w, 500, map[string]any{"error": "boom"}); return }
		js(w, 200, map[string]any{"ok": true})
	})
	mux.HandleFunc("/busy", func(w http.ResponseWriter, r *http.Request) {
		if next("busy"+r.URL.Query().Get("k"))%4 == 0 { js(w, 409, map[string]any{"code": "sold_out"}); return }
		js(w, 200, map[string]any{"ok": true})
	})
	mux.HandleFunc("/login", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var in struct{ User string }
		_ = json.Unmarshal(b, &in)
		http.SetCookie(w, &http.Cookie{Name: "sid", Value: "s-" + in.User, Path: "/"})
		js(w, 200, map[string]any{"token": "t-" + in.User, "items": []any{map[string]any{"id": 7}, map[string]any{"id": 9}}})
	})
	mux.HandleFunc("/item/", func(w http.ResponseWriter, r *http.Request) {
		c, err := r.Cookie("sid")
		if err != nil || r.Header.Get("Authorization") != "Bearer t-"+c.Value[2:] { js(w, 401, map[string]any{"error": "auth"}); return }
		js(w, 200, map[string]any{"id": r.URL.Path[6:], "q": r.URL.RawQuery, "price": 10})
	})
	mux.HandleFunc("/number/", func(w http.ResponseWriter, r *http.Request) { n, _ := strconv.Atoi(r.URL.Path[8:]); js(w, 200, map[string]any{"id": n}) })
	mux.HandleFunc("/proto", func(w http.ResponseWriter, r *http.Request) { js(w, 200, map[string]any{"proto": r.Proto}) })
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		// Ответ больше окна HTTP/2 по умолчанию (64 КБ).
		fmt.Fprintf(w, "{\"proto\":%q,\"size\":%d,\"pad\":%q}", r.Proto, len(b), strings.Repeat("y", 150_000))
	})
	// Части формы так, как их прочёл net/http.
	mux.HandleFunc("/form", func(w http.ResponseWriter, r *http.Request) {
		kind, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		err := r.ParseForm()
		if kind == "multipart/form-data" { err = r.ParseMultipartForm(1 << 20) }
		if err != nil { js(w, 400, map[string]any{"error": err.Error()}); return }
		n, files := 0, 0
		for _, v := range r.PostForm { n += len(v) }
		if r.MultipartForm != nil { for _, v := range r.MultipartForm.File { files += len(v) } }
		js(w, 200, map[string]any{"kind": kind, "parts": n, "fields": r.PostForm, "files": files})
	})
	// Задача готова на третьем опросе.
	mux.HandleFunc("/job", func(w http.ResponseWriter, r *http.Request) { js(w, 200, map[string]any{"id": next("jobs")}) })
	mux.HandleFunc("/job/", func(w http.ResponseWriter, r *http.Request) {
		state := "running"
		if next("job"+r.URL.Path[5:]) >= 3 { state = "done" }
		js(w, 200, map[string]any{"state": state})
	})
	mux.HandleFunc("/hang", func(w http.ResponseWriter, r *http.Request) {
		select { case <-time.After(20 * time.Second): case <-r.Context().Done(): }
	})
	mux.HandleFunc("/cut", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100"); _, _ = w.Write([]byte("half")); w.(http.Flusher).Flush(); panic(http.ErrAbortHandler)
	})
	mux.HandleFunc("/big", func(w http.ResponseWriter, r *http.Request) { w.Header().Set("Content-Type", "application/json"); fmt.Fprintf(w, "{\"x\":%q}", make([]byte, 5000)) })
	// n работников по 20 мс: ёмкость 50·n запросов в секунду, дальше растёт очередь.
	mux.HandleFunc("/cap", func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.URL.Query().Get("n"))
		p := pool("cap"+r.URL.Query().Get("k"), n)
		select { case p <- struct{}{}: case <-r.Context().Done(): return }
		time.Sleep(20 * time.Millisecond)
		<-p
		js(w, 200, map[string]any{"ok": true})
	})
	mux.HandleFunc("/sse", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		time.Sleep(30 * time.Millisecond)
		for i := range 10 {
			fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok%d \"}}]}\n\n", i)
			w.(http.Flusher).Flush()
			time.Sleep(10 * time.Millisecond)
		}
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":10,\"prompt_tokens\":3}}\n\ndata: [DONE]\n\n")
	})
	mux.HandleFunc("/feed", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; r.Context().Err() == nil; i++ { fmt.Fprintf(w, "id: %d\ndata: {\"n\":%d}\n\n", i, i); w.(http.Flusher).Flush(); time.Sleep(50 * time.Millisecond) }
	})
	mux.HandleFunc("/ndjson", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		for i := range 5 { fmt.Fprintf(w, "{\"message\":{\"content\":\"t%d\"},\"done\":%v}\n", i, i == 4); w.(http.Flusher).Flush(); time.Sleep(10 * time.Millisecond) }
	})
	up := websocket.Upgrader{}
	var room atomic.Int64
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil { return }
		defer c.Close()
		room.Add(1)
		for {
			t, b, err := c.ReadMessage()
			if err != nil { return }
			time.Sleep(10 * time.Millisecond)
			if c.WriteMessage(t, b) != nil { return }
		}
	})
	// Партии поиска комнат: раз в секунду {"type":"ping"}, ход возвращается эхом. Сверх limit сессий цель ломается:
	// how=refuse — новых не пускает, how=slow — отвечает через 2 с.
	var games atomic.Int64
	mux.HandleFunc("/wsgame", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.ParseInt(r.URL.Query().Get("limit"), 10, 64)
		defer games.Add(-1)
		if games.Add(1) > limit && r.URL.Query().Get("how") == "refuse" { w.WriteHeader(503); return }
		c, err := up.Upgrade(w, r, nil)
		if err != nil { return }
		defer c.Close()
		var out sync.Mutex
		send := func(b []byte) error { out.Lock(); defer out.Unlock(); return c.WriteMessage(websocket.TextMessage, b) }
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		go func() { for range tick.C { if send([]byte(`{"type":"ping"}`)) != nil { return } } }()
		for {
			_, b, err := c.ReadMessage()
			if err != nil { return }
			wait := 100 * time.Millisecond
			if games.Load() > limit { wait = 2 * time.Second }
			time.AfterFunc(wait, func() { _ = send(b) })
		}
	})
	mux.HandleFunc("/wsclose", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil { return }
		time.Sleep(100 * time.Millisecond)
		_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(1011, "bye"), time.Now().Add(time.Second))
		c.Close()
	})
	// t.Ask → t.Reply; текстовый кадр или поле не по схеме рвут сессию.
	mux.HandleFunc("/wsproto", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil { return }
		defer c.Close()
		for {
			t, b, err := c.ReadMessage()
			if err != nil || t != websocket.BinaryMessage { return }
			reply, err := protoReply(b)
			if err != nil { _ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(1007, err.Error()), time.Now().Add(time.Second)); return }
			if c.WriteMessage(websocket.BinaryMessage, reply) != nil { return }
		}
	})
	// Приёмник OTLP: сводит пришедшее к числам, /otlp/report отдаёт их.
	report := map[string]float64{}
	read := func(r *http.Request) []byte {
		if r.Header.Get("x-key") != "k1" { mu.Lock(); report["нет ключа"]++; mu.Unlock() }
		z, err := gzip.NewReader(r.Body)
		if err != nil { return nil }
		b, _ := io.ReadAll(z)
		return b
	}
	mux.HandleFunc("/otlp/v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		var m collmetrics.ExportMetricsServiceRequest
		if err := proto.Unmarshal(read(r), &m); err != nil { w.WriteHeader(400); return }
		mu.Lock()
		defer mu.Unlock()
		// Пустая отправка — проверка приёмника, а не окно.
		if len(m.ResourceMetrics) > 0 { report["окна"]++ }
		for _, rm := range m.ResourceMetrics {
			for _, a := range rm.Resource.Attributes { report["resource "+a.Key] = 1 }
			for _, sm := range rm.ScopeMetrics {
				for _, x := range sm.Metrics {
					k := "metric " + x.Name + " " + x.Unit
					switch d := x.Data.(type) {
					case *metricspb.Metric_Sum:
						for _, p := range d.Sum.DataPoints { report[k+" sum"] += p.GetAsDouble() + float64(p.GetAsInt()); for _, a := range p.Attributes { report[k+" @"+a.Key] = 1 } }
					case *metricspb.Metric_Gauge: report[k+" gauge"] = 1
					case *metricspb.Metric_Histogram: for _, p := range d.Histogram.DataPoints { report[k+" hist"] += float64(p.Count); for _, a := range p.Attributes { report[k+" @"+a.Key] = 1 } }
					case *metricspb.Metric_ExponentialHistogram: for _, p := range d.ExponentialHistogram.DataPoints { report[k+" exp"] += float64(p.Count); for _, a := range p.Attributes { report[k+" @"+a.Key] = 1 } }
					}
				}
			}
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	})
	mux.HandleFunc("/otlp/v1/traces", func(w http.ResponseWriter, r *http.Request) {
		var m colltrace.ExportTraceServiceRequest
		if err := proto.Unmarshal(read(r), &m); err != nil { w.WriteHeader(400); return }
		mu.Lock()
		defer mu.Unlock()
		for _, rm := range m.ResourceSpans { for _, ss := range rm.ScopeSpans { for _, x := range ss.Spans {
			report["span "+x.Name]++
			for _, a := range x.Attributes { report["span "+x.Name+" @"+a.Key] = 1 }
			for _, e := range x.Events { report["event "+e.Name]++ }
		} } }
		w.Header().Set("Content-Type", "application/x-protobuf")
	})
	mux.HandleFunc("/otlp/report", func(w http.ResponseWriter, r *http.Request) { mu.Lock(); defer mu.Unlock(); js(w, 200, report) })
	n, _ := strconv.Atoi(os.Args[1])
	for i, cert := range os.Args[2:] {
		go func() { log.Fatal(http.ListenAndServeTLS(":"+strconv.Itoa(n+100*(i+1)), cert, strings.Replace(cert, ".pem", ".key", 1), mux)) }()
	}
	// n+300: только TLS 1.2 и только с сертификатом клиента, подписанным корнем стенда.
	if len(os.Args) > 2 {
		ca := x509.NewCertPool()
		pem, _ := os.ReadFile(strings.Replace(os.Args[2], "-cert.pem", "-ca.pem", 1))
		ca.AppendCertsFromPEM(pem)
		old := &http.Server{Addr: ":" + strconv.Itoa(n+300), Handler: mux, TLSConfig: &tls.Config{MaxVersion: tls.VersionTLS12, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca}}
		go func() { log.Fatal(old.ListenAndServeTLS(os.Args[2], strings.Replace(os.Args[2], ".pem", ".key", 1))) }()
	}
	log.Fatal(http.ListenAndServe(":"+os.Args[1], mux))
}

// protoReply собирает t.Reply: total — сумма delta, marks и младшего бита big, чтобы ошибка этих полей была видна.
func protoReply(b []byte) ([]byte, error) {
	want := map[protowire.Number]protowire.Type{1: protowire.VarintType, 2: protowire.BytesType, 3: protowire.VarintType, 4: protowire.Fixed64Type, 5: protowire.BytesType, 6: protowire.VarintType}
	var id, mood uint64
	var total int64
	text := ""
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 { return nil, protowire.ParseError(n) }
		b = b[n:]
		if w, ok := want[num]; !ok || w != typ { return nil, fmt.Errorf("field %d type %d", num, typ) }
		var v uint64
		var raw []byte
		switch typ {
		case protowire.VarintType: v, n = protowire.ConsumeVarint(b)
		case protowire.Fixed64Type: v, n = protowire.ConsumeFixed64(b)
		default: raw, n = protowire.ConsumeBytes(b)
		}
		if n < 0 { return nil, protowire.ParseError(n) }
		b = b[n:]
		switch num {
		case 1: id = v
		case 2: text = string(raw)
		case 3: total += protowire.DecodeZigZag(v)
		case 4: total += int64(v & 1)
		case 6: mood = v
		case 5:
			for len(raw) > 0 {
				x, n := protowire.ConsumeVarint(raw)
				if n < 0 { return nil, protowire.ParseError(n) }
				raw, total = raw[n:], total+int64(x)
			}
		}
	}
	tag := "calm"
	if mood == 1 { tag = "angry" }
	var point, out []byte
	point = protowire.AppendFixed64(protowire.AppendTag(point, 1, protowire.Fixed64Type), math.Float64bits(1.5))
	point = protowire.AppendString(protowire.AppendTag(point, 2, protowire.BytesType), tag)
	// Поля не по порядку номеров и незнакомое поле 99: читатель обязан принять.
	out = protowire.AppendString(protowire.AppendTag(out, 2, protowire.BytesType), text)
	out = protowire.AppendVarint(protowire.AppendTag(out, 99, protowire.VarintType), 5)
	out = protowire.AppendVarint(protowire.AppendTag(out, 1, protowire.VarintType), id)
	out = protowire.AppendBytes(protowire.AppendTag(out, 3, protowire.BytesType), point)
	out = protowire.AppendVarint(protowire.AppendTag(out, 4, protowire.VarintType), mood)
	return protowire.AppendVarint(protowire.AppendTag(out, 5, protowire.VarintType), protowire.EncodeZigZag(total)), nil
}

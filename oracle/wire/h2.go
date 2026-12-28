package main

import (
	"bytes"
	"crypto/tls"
	"io"
	"net"
	"strconv"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// h2 — соединение HTTP/2, кадрами которого управляет случай.
type h2 struct {
	*http2.Framer
	c   net.Conn
	enc *hpack.Encoder
	buf bytes.Buffer
	// trace — traceparent последнего запроса.
	trace string
}

// h2raw принимает соединения TLS с ALPN h2 и отдаёт каждое функции do после обмена настройками.
func h2raw(do func(c *h2), settings ...http2.Setting) string {
	l := must(tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{leaf}, NextProtos: []string{"h2"}}))
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				preface := make([]byte, len(http2.ClientPreface))
				if _, err := io.ReadFull(c, preface); err != nil {
					return
				}
				h := &h2{Framer: http2.NewFramer(c, c), c: c}
				h.enc = hpack.NewEncoder(&h.buf)
				h.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
				h.WriteSettings(settings...)
				do(h)
			}()
		}
	}()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	return "https://localhost:" + port
}

// next — следующий кадр запроса; настройки и ping отвечаются здесь. nil — соединение кончилось.
func (h *h2) next() http2.Frame {
	for {
		f, err := h.ReadFrame()
		if err != nil {
			return nil
		}
		switch f := f.(type) {
		case *http2.SettingsFrame:
			if !f.IsAck() {
				h.WriteSettingsAck()
			}
		case *http2.PingFrame:
			h.WritePing(true, f.Data)
		case *http2.WindowUpdateFrame, *http2.PriorityFrame:
		default:
			return f
		}
	}
}

// request — номер потока следующего запроса, дочитанного до конца; 0 — соединение кончилось.
func (h *h2) request() uint32 {
	for {
		switch f := h.next().(type) {
		case nil:
			return 0
		case *http2.MetaHeadersFrame:
			for _, x := range f.RegularFields() {
				if x.Name == "traceparent" {
					h.trace = x.Value
				}
			}
			if f.StreamEnded() {
				return f.StreamID
			}
		case *http2.DataFrame:
			if f.StreamEnded() {
				return f.StreamID
			}
		}
	}
}

func (h *h2) reply(stream uint32, status int, body string) {
	h.buf.Reset()
	h.enc.WriteField(hpack.HeaderField{Name: ":status", Value: strconv.Itoa(status)})
	h.enc.WriteField(hpack.HeaderField{Name: "content-type", Value: "text/event-stream"})
	h.WriteHeaders(http2.HeadersFrameParam{StreamID: stream, BlockFragment: h.buf.Bytes(), EndHeaders: true, EndStream: body == ""})
	if body != "" {
		h.WriteData(stream, true, []byte(body))
	}
}


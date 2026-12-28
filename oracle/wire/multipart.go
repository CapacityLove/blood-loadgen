package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

// parts — форма глазами сервера: имя, файл, тип и SHA-256 каждой части по порядку.
func parts(r *http.Request) (string, error) {
	in, err := r.MultipartReader()
	if err != nil {
		return "", err
	}
	out := []string{}
	for {
		p, err := in.NextPart()
		if err == io.EOF {
			return strings.Join(out, "\n"), nil
		}
		if err != nil {
			return "", err
		}
		h := sha256.New()
		if _, err := io.Copy(h, p); err != nil {
			return "", err
		}
		out = append(out, fmt.Sprintf("%s|%s|%s|%x", p.FormName(), p.FileName(), p.Header.Get("Content-Type"), h.Sum(nil)))
	}
}

// werkzeug — та же форма глазами Python: имена он раскодирует из %22.
const werkzeug = `
import sys, hashlib
from werkzeug.formparser import MultiPartParser
from werkzeug.http import parse_options_header
raw = open(sys.argv[1], "rb").read()
kind, opts = parse_options_header(sys.argv[2])
form, files = MultiPartParser(max_form_memory_size=None).parse(open(sys.argv[1], "rb"), opts["boundary"].encode(), len(raw))
print("\n".join([f"{k}={v}" for k, v in form.items(multi=True)] + [f"{k}|{f.filename}|{f.content_type}|{hashlib.sha256(f.read()).hexdigest()}" for k, f in files.items(multi=True)]))
`

func multipartFiles(t *t) {
	file := func(name, kind string, content []byte) obj {
		return obj{"format": "binary", "filename": name, "contentType": kind, "content": base64.StdEncoding.EncodeToString(content)}
	}
	line := func(name, filename, kind string, content []byte) string {
		return fmt.Sprintf("%s|%s|%s|%x", name, filename, kind, sha256.Sum256(content))
	}
	form := func(value list) list { return list{op("a", "POST", "/", obj{"body": obj{"kind": "multipart", "value": value}})} }
	needs := func(files obj) obj { return obj{"requires": list{"http.multipart-files"}, "files": files} }

	var seen atomic.Pointer[string]
	raw := filepath.Join(dir, "form.raw")
	var kind atomic.Pointer[string]
	server := func(h2 bool) (string, func()) {
		s, url, stop := uploads(h2)
		s.see = func(r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			os.WriteFile(raw, body, 0o600)
			k := r.Header.Get("Content-Type")
			kind.Store(&k)
			r.Body = io.NopCloser(bytes.NewReader(body))
			text, err := parts(r)
			if err != nil {
				text = err.Error()
			}
			if int64(len(body)) != r.ContentLength {
				text = fmt.Sprintf("Content-Length %d, а тело %d", r.ContentLength, len(body))
			}
			seen.Store(&text)
		}
		return url, stop
	}
	png := append([]byte("\x89PNG\r\n\x1a\n\x00\x00\r\n--capacitylab-\r\n--"), bytes.Repeat([]byte("\x00\r\n--\xff"), 1<<20/6)...)
	small := []byte("\r\n\x00")
	for _, h2 := range []bool{false, true} {
		url, stop := server(h2)
		files := obj{"png": file("cat.png", "image/png", png), "quote": file(`a"b.png`, "image/png", small)}
		r := t.run(plan(url, form(list{obj{"name": "title", "value": "load \"test\" avatar"}, obj{"name": "f", "file": "png"}, obj{"name": "f", "file": "quote"}}), list{step("a", "a", nil)}, 1, 1, nil, needs(files)), nil)
		want := fmt.Sprintf("title|||%x\n%s\n%s", sha256.Sum256([]byte(`load "test" avatar`)), line("f", "cat.png", "image/png", png), line("f", "a%22b.png", "image/png", small))
		if got := seen.Load(); got == nil || *got != want {
			t.want(false, "h2=%v: форма для Go\n%v\nждали\n%s\n%v", h2, got, want, at(r.Summary, "failures"))
			stop()
			return
		}
		out, err := exec.Command("python3", "-c", werkzeug, raw, *kind.Load()).CombinedOutput()
		want = "title=load \"test\" avatar\n" + line("f", "cat.png", "image/png", png) + "\n" + line("f", `a"b.png`, "image/png", small)
		if strings.Contains(string(out), "No module named") {
			t.say("werkzeug нет: проверено только Go")
		} else {
			t.want(err == nil && strings.TrimSpace(string(out)) == want, "h2=%v: форма для werkzeug\n%s", h2, out)
		}

		// Пять файлов на 20 МиБ.
		files, value, lines := obj{}, list{}, []string{}
		for i := 0; i < 5; i++ {
			content := bytes.Repeat([]byte{byte(i), 1, 2, 3}, 1<<20)
			name := fmt.Sprintf("n%d", i)
			files[name] = file(name+".bin", "application/octet-stream", content)
			value = append(value, obj{"name": name, "file": name})
			lines = append(lines, line(name, name+".bin", "application/octet-stream", content))
		}
		r = t.run(plan(url, form(value), list{step("a", "a", nil)}, 2, 1, nil, needs(files)), nil, "LOADGEN_THREADS=2")
		t.want(*seen.Load() == strings.Join(lines, "\n") && num(at(r.Summary, "failures/0/failed")) == 0, "h2=%v, 20 МиБ: %s %v", h2, *seen.Load(), at(r.Summary, "failures"))
		stop()
	}

	// Память: 200 отправок по 20 МиБ в приёмник, который прочёл 64 КиБ и молчит.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.CopyN(io.Discard, r.Body, 64<<10)
		time.Sleep(4 * time.Second)
	}))
	defer slow.Close()
	peak := func(size int, threads string) int64 {
		files := obj{"big": file("big.bin", "application/octet-stream", bytes.Repeat([]byte("0123456789abcdef"), size/16))}
		r := t.run(plan(slow.URL, form(list{obj{"name": "f", "file": "big"}}), list{step("a", "a", obj{"timeoutMilliseconds": 3000})}, 200, 1, nil, needs(files)), nil, "LOADGEN_THREADS="+threads)
		// Один поток на занятой машине успевает начать не всё; недосланное сводка называет сама, пропасть без счёта ничто не может.
		sent, unsent := num(r.Summary["requests"]), num(r.Summary["unsent_dispatch"])+num(r.Summary["unsent_slot"])
		t.want(sent >= 180 && sent+unsent == 200, "память: запросов %v, не отправлено %v из 200", sent, unsent)
		return r.RSS >> 10
	}
	for _, threads := range []string{"1", "4"} {
		base, big := peak(16, threads), peak(20<<20, threads)
		t.say("память при %s потоках: %d МиБ, с файлом 20 МиБ в 200 отправках %d МиБ", threads, base, big)
		t.want(big-base < 40+50, "память при %s потоках: %d МиБ против %d", threads, big, base)
	}
}

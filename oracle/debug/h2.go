// Сервер HTTP/2 для сверки журнала: пишет принятые заголовки в файл. h2 АДРЕС СЕРТИФИКАТ КЛЮЧ ФАЙЛ
package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
)

func main() {
	out, _ := os.OpenFile(os.Args[4], os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		seen := map[string][]string{":method": {r.Method}, ":authority": {r.Host}, ":path": {r.RequestURI}, ":scheme": {"https"}}
		for k, v := range r.Header {
			seen[strings.ToLower(k)] = v
		}
		line, _ := json.Marshal(map[string]any{"proto": r.Proto, "headers": seen})
		_, _ = out.Write(append(line, '\n'))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	panic(http.ListenAndServeTLS(os.Args[1], os.Args[2], os.Args[3], nil))
}

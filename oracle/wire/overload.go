package main

import (
	"io"
	"net/http"
)

// overload: одно ядро и план вдвое выше того, что оно тянет.
func overload(t *t) {
	get := list{op("a", "GET", "/", nil)}
	steps := list{step("a", "a", nil)}
	l, url := listen()
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") }))
	core := []string{"taskset", "-c", "0"}

	// Потолок ядра: закрытая модель берёт, сколько успеет.
	closed := obj{"arrivals": obj{"kind": "closed", "maxRateMilli": 200000000, "thinkMinMs": 0, "thinkMaxMs": 0, "rampUpSeconds": 0, "holdSeconds": 8}, "maxInFlight": 64}
	free := t.run(plan(url, get, steps, 1, 8, closed, nil), core)
	most := num(free.Summary["requests"]) / 8
	t.want(most > 100, "закрытая модель: %v %s", most, free.Err)
	if most <= 100 {
		return
	}
	for _, threads := range []string{"1", "2"} {
		r := t.run(plan(url, get, steps, 2*most, 20, nil, nil), core, "LOADGEN_THREADS="+threads)
		causes, _ := at(r.Summary, "stages/0/causes").([]any)
		found := false
		for _, x := range causes {
			// Сколько секунд — дело соседей по ядру; причина сама значит не меньше пяти подряд.
			found = found || at(x, "code") == "cpu"
		}
		t.say("потолок %.0f/с, потоков %s: %v", most, threads, causes)
		t.want(found, "нет cpu: %v", causes)
		t.want(at(r.Summary, "stages/0/unreliable") == true, "ступень довезена: %v", r.Raw[:min(len(r.Raw), 600)])
	}
	// Посильный план на том же ядре довезён.
	r := t.run(plan(url, get, steps, most/5, 20, nil, nil), core)
	t.want(at(r.Summary, "stages/0/unreliable") == false, "посильный план: %v", at(r.Summary, "stages/0/causes"))
}

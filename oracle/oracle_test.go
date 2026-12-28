// Эталон: настоящие dispatch, schedule и histogram движка CapacityLab с той же моделью цели, что в
// src/simulate.blood, в псевдовремени testing/synctest. Запускает check.sh.
package oracle

import (
	"container/heap"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"capacitylab.dev/engine/internal/dispatch"
	"capacitylab.dev/engine/internal/histogram"
	"capacitylab.dev/engine/internal/schedule"
)

type planFile struct {
	MaxInFlight int
	TimeoutMs   int64
	Target      struct{ Workers, ServiceMs, JitterPercent, DownAfterSeconds, Seed uint64 }
	Phases      []schedule.Phase
	Cuts        []struct {
		ID   string
		AtUs int64
	}
	Segment  string
	Poisson  bool
	Seed     uint64
	StopAtUs int64
}

type times []time.Time

func (t times) Len() int           { return len(t) }
func (t times) Less(i, j int) bool { return t[i].Before(t[j]) }
func (t times) Swap(i, j int)      { t[i], t[j] = t[j], t[i] }
func (t *times) Push(x any)        { *t = append(*t, x.(time.Time)) }
func (t *times) Pop() any          { o := *t; x := o[len(o)-1]; *t = o[:len(o)-1]; return x }

func mix(z uint64) uint64 {
	z = (z ^ z>>30) * 0xbf58476d1ce4e5b9
	z = (z ^ z>>27) * 0x94d049bb133111eb
	return z ^ z>>31
}

type stat struct {
	ok, failed        int64
	latency, intended histogram.Histogram
}

func TestOracle(t *testing.T) {
	raw, err := os.ReadFile(os.Getenv("PLAN"))
	if err != nil {
		t.Fatal(err)
	}
	var p planFile
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	out, err := os.Create(os.Getenv("OUT"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		free := &times{}
		for range p.Target.Workers {
			heap.Push(free, start)
		}
		var mu sync.Mutex
		var seq uint64
		stats := map[string]*stat{}
		serve := func(now time.Time) (time.Time, bool) {
			n := seq
			seq++
			if d := p.Target.DownAfterSeconds; d > 0 && now.Sub(start) >= time.Duration(d)*time.Second {
				return now, false
			}
			deadline := now.Add(time.Duration(p.TimeoutMs) * time.Millisecond)
			begin := now
			if p.Target.Workers > 0 {
				f := heap.Pop(free).(time.Time)
				if f.After(begin) {
					begin = f
				}
				if !begin.Before(deadline) {
					heap.Push(free, f)
					return deadline, false
				}
			}
			base := p.Target.ServiceMs * 1_000_000
			span := base / 100 * p.Target.JitterPercent
			svc := base
			if span > 0 {
				svc = base - span + mix(p.Target.Seed*1_000_003+n)%(2*span+1)
			}
			end := begin.Add(time.Duration(svc))
			if end.After(deadline) {
				end = deadline
			}
			if p.Target.Workers > 0 {
				heap.Push(free, end)
			}
			return end, end.Before(deadline)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var cuts *dispatch.Cuts
		if len(p.Cuts) > 0 {
			cuts = dispatch.NewCuts()
			go func() {
				for _, c := range p.Cuts {
					at := start.Add(time.Duration(c.AtUs) * time.Microsecond)
					time.Sleep(time.Until(at))
					cuts.Close(c.ID, at)
				}
			}()
		}
		if p.StopAtUs > 0 {
			time.AfterFunc(time.Duration(p.StopAtUs)*time.Microsecond, cancel)
		}
		// Доля вида lo:hi/l — номера тиков по модулю l.
		var owns func(int64) bool
		if p.Segment != "" {
			var lo, hi, l int64
			if _, err := fmt.Sscanf(p.Segment, "%d/%d:%d", &lo, &l, &hi); err != nil {
				t.Fatal(err)
			}
			if _, err := fmt.Sscanf(p.Segment[strings.Index(p.Segment, ":"):], ":%d/%d", &hi, &l); err != nil {
				t.Fatal(err)
			}
			owns = func(k int64) bool { return k%l >= lo && k%l < hi }
		}
		st := dispatch.Run(ctx, dispatch.Config{Phases: p.Phases, Start: start, InFlight: p.MaxInFlight,
			Cuts: cuts, Owns: owns, Poisson: p.Poisson, Seed: p.Seed,
			Iterate: func(_ context.Context, k dispatch.Tick) {
				sent := time.Now()
				mu.Lock()
				end, ok := serve(sent)
				mu.Unlock()
				time.Sleep(end.Sub(sent))
				mu.Lock()
				defer mu.Unlock()
				s := stats[k.Stage]
				if s == nil {
					s = &stat{}
					stats[k.Stage] = s
				}
				if ok {
					s.ok++
				} else {
					s.failed++
				}
				s.latency.Record(histogram.Micros(time.Since(sent)))
				s.intended.Record(histogram.Micros(time.Since(k.Intended)))
			}})
		q := func(h *histogram.Histogram, q float64) float64 {
			if v := h.Quantile(q); !math.IsNaN(v) {
				return v
			}
			return 0
		}
		for i := range st {
			s, r := &st[i], stats[st[i].ID]
			if r == nil {
				r = &stat{}
			}
			if s.ID == "" {
				s.ID = p.Phases[i].ID // фаза после обрыва не начиналась
			}
			b, _ := json.Marshal(map[string]any{"id": s.ID, "planned": s.Planned, "sent": s.Sent, "unsentDispatch": s.UnsentDispatch,
				"unsentSlot": s.UnsentSlot, "limitedByInFlight": s.LimitedByInFlight, "ok": r.ok, "failed": r.failed,
				"latencyP50Us": q(&r.latency, .5), "latencyP95Us": q(&r.latency, .95), "intendedP95Us": q(&r.intended, .95),
				"dispatchDelayP99Us": q(&s.DispatchDelay, .99), "slotWaitP99Us": q(&s.SlotWait, .99)})
			fmt.Fprintln(out, string(b))
		}
	})
}

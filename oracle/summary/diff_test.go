// Дифференциальная сверка Collector: пишет сценарии вызовов (NAME.jsonl) и то, что на них ответил Go (NAME.out).
// Их проигрывает src/summary/replay_tests.blood. Кладётся в копию движка, в internal/summary; запускает check.sh.
package summary

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"capacitylab.dev/engine/internal/dispatch"
	"capacitylab.dev/engine/internal/histogram"
	"capacitylab.dev/engine/internal/httpc"
	"capacitylab.dev/engine/internal/session"
)

type D = time.Duration

type xStage struct {
	ID       string  `json:"id"`
	Start    D       `json:"start,omitempty"`
	Duration D       `json:"duration,omitempty"`
	StartRPS float64 `json:"start_rps,omitempty"`
	Target   float64 `json:"target_rps,omitempty"`
}
type xMove struct {
	Name       string `json:"name"`
	Sent       int64  `json:"sent,omitempty"`
	Unanswered int64  `json:"unanswered,omitempty"`
	Replies    []D    `json:"replies,omitempty"`
}
type xTally struct {
	Name string `json:"name"`
	N    int64  `json:"n"`
}
type xSession struct {
	End             string   `json:"end,omitempty"`
	Step            string   `json:"step,omitempty"`
	Moves           []xMove  `json:"moves,omitempty"`
	Tally           []xTally `json:"tally,omitempty"`
	Replies         []D      `json:"replies,omitempty"`
	Unanswered      int64    `json:"unanswered,omitempty"`
	HasReply        bool     `json:"has_reply,omitempty"`
	Connect         D        `json:"connect,omitempty"`
	Upgraded        bool     `json:"upgraded,omitempty"`
	Received        int64    `json:"received,omitempty"`
	Session         D        `json:"session,omitempty"`
	Undecoded       int64    `json:"undecoded,omitempty"`
	Skipped         int64    `json:"skipped,omitempty"`
	First           *D       `json:"first,omitempty"`
	FirstText       *D       `json:"first_text,omitempty"`
	FirstTool       *D       `json:"first_tool,omitempty"`
	ToolCalls       int64    `json:"tool_calls,omitempty"`
	Events          int64    `json:"events,omitempty"`
	Tokens          int64    `json:"tokens,omitempty"`
	InputTokens     *int64   `json:"input_tokens,omitempty"`
	Reconnects      int64    `json:"reconnects,omitempty"`
	ReconnectFailed int64    `json:"reconnect_failed,omitempty"`
	Proto           int      `json:"proto,omitempty"`
	Buffered        bool     `json:"buffered,omitempty"`
	HoldMs          int64    `json:"hold_ms,omitempty"`
	Transport       string   `json:"transport,omitempty"`
	ITL             []D      `json:"itl,omitempty"`
	TPOT            *D       `json:"tpot,omitempty"`
	NoTPOT          bool     `json:"no_tpot,omitempty"`
	Finish          string   `json:"finish,omitempty"`
	HasPricing      bool     `json:"has_pricing,omitempty"`
	Cost            *int64   `json:"cost,omitempty"`
	NoCost          bool     `json:"no_cost,omitempty"`
}
type xStat struct {
	Planned        int64 `json:"planned,omitempty"`
	UnsentDispatch int64 `json:"unsent_dispatch,omitempty"`
	UnsentSlot     int64 `json:"unsent_slot,omitempty"`
	Delays         []D   `json:"delays,omitempty"`
	Waits          []D   `json:"waits,omitempty"`
}
type xRole struct {
	OK     bool    `json:"ok"`
	Step   *string `json:"step,omitempty"`
	Status int     `json:"status,omitempty"`
}
type xOp struct {
	Op string `json:"op"`

	Stages    []xStage        `json:"stages,omitempty"`
	Steps     [][3]string     `json:"steps,omitempty"`
	Stop      *StopConditions `json:"stop,omitempty"`
	SLO       []StopCondition `json:"slo,omitempty"`
	Timeout   D               `json:"timeout,omitempty"`
	Caps      []string        `json:"caps,omitempty"`
	Workflows []string        `json:"workflows,omitempty"`
	Series    []int           `json:"series,omitempty"`

	Stage     int       `json:"stage,omitempty"`
	Step      int       `json:"step,omitempty"`
	Name      string    `json:"name,omitempty"`
	At        D         `json:"at,omitempty"`
	Took      D         `json:"took,omitempty"`
	Intended  D         `json:"intended,omitempty"`
	Status    int       `json:"status,omitempty"`
	Failed    bool      `json:"failed,omitempty"`
	Reason    string    `json:"reason,omitempty"`
	Timing    []D       `json:"timing,omitempty"` // dns, connect, tls, ttfb, download
	Reused    bool      `json:"reused,omitempty"`
	GotConn   bool      `json:"got_conn,omitempty"`
	Trace     int       `json:"trace,omitempty"`
	TraceHex  string    `json:"trace_hex,omitempty"`
	Sampled   bool      `json:"sampled,omitempty"`
	Limit     int       `json:"limit,omitempty"`
	Cache     string    `json:"cache,omitempty"`
	Sent      bool      `json:"sent,omitempty"`
	Bytes     int64     `json:"bytes,omitempty"`
	Stream    *xSession `json:"stream,omitempty"`
	WS        *xSession `json:"ws,omitempty"`
	N         int64     `json:"n,omitempty"`
	M         int64     `json:"m,omitempty"`
	Avg       *float64  `json:"avg,omitempty"`
	Self      []float64 `json:"self,omitempty"`
	RPS       float64   `json:"rps,omitempty"`
	Stats     []xStat   `json:"stats,omitempty"`
	Setup     *xRole    `json:"setup,omitempty"`
	Teardown  *xRole    `json:"teardown,omitempty"`
}

type script struct {
	t        *testing.T
	ops, out *bufio.Writer
	c        *Collector
	close    func()
}

func newScript(t *testing.T, name string) *script {
	dir := os.Getenv("SUMMARY_DIFF")
	if dir == "" {
		t.Skip("SUMMARY_DIFF не задан")
	}
	a, err := os.Create(filepath.Join(dir, name+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.Create(filepath.Join(dir, name+".out"))
	if err != nil {
		t.Fatal(err)
	}
	s := &script{t: t, ops: bufio.NewWriter(a), out: bufio.NewWriter(b)}
	s.close = func() { s.ops.Flush(); s.out.Flush(); a.Close(); b.Close() }
	return s
}

func moves(in []xMove) map[string]*session.Move {
	if len(in) == 0 {
		return nil
	}
	out := map[string]*session.Move{}
	for _, m := range in {
		out[m.Name] = &session.Move{Sent: m.Sent, Unanswered: m.Unanswered, Replies: m.Replies}
	}
	return out
}

func tally(in []xTally) map[string]int64 {
	if len(in) == 0 {
		return nil
	}
	out := map[string]int64{}
	for _, m := range in {
		out[m.Name] = m.N
	}
	return out
}

func (x *xSession) stream() *session.StreamResult {
	if x == nil {
		return nil
	}
	r := &session.StreamResult{End: x.End, Step: x.Step, Moves: moves(x.Moves), Tally: tally(x.Tally), Replies: x.Replies, ReplyUnanswered: x.Unanswered,
		HasReplySpec: x.HasReply, ToolCalls: x.ToolCalls, Events: x.Events, Tokens: x.Tokens, Reconnects: x.Reconnects, ReconnectFailed: x.ReconnectFailed,
		ProtoMajor: x.Proto, Buffered: x.Buffered, HoldMs: x.HoldMs, RequestedTransport: x.Transport, NoTPOT: x.NoTPOT, Finish: x.Finish,
		HasPricing: x.HasPricing, NoCost: x.NoCost, ITLGaps: int64(len(x.ITL))}
	dur := func(p *D, v *D, has *bool) {
		if p != nil {
			*v, *has = *p, true
		}
	}
	dur(x.First, &r.FirstEvent, &r.HasFirst)
	dur(x.FirstText, &r.FirstText, &r.HasFirstText)
	dur(x.FirstTool, &r.FirstTool, &r.HasFirstTool)
	dur(x.TPOT, &r.TPOT, &r.HasTPOT)
	if x.InputTokens != nil {
		r.InputTokens, r.HasInputTokens = *x.InputTokens, true
	}
	if x.Cost != nil {
		r.CostMicros, r.HasCost = *x.Cost, true
	}
	for _, d := range x.ITL {
		r.ITL.Record(histogram.Micros(d))
	}
	return r
}

func (x *xSession) ws() *session.WSResult {
	if x == nil {
		return nil
	}
	return &session.WSResult{End: x.End, Step: x.Step, Moves: moves(x.Moves), Tally: tally(x.Tally), Replies: x.Replies, AnswerUnanswered: x.Unanswered,
		Connect: x.Connect, Upgraded: x.Upgraded, Received: x.Received, Session: x.Session, Undecoded: x.Undecoded, AnswerSkipped: x.Skipped}
}

func (x *xRole) role() *RoleResult {
	if x == nil {
		return nil
	}
	return &RoleResult{OK: x.OK, Step: x.Step, Status: x.Status}
}

func (s *script) say(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		s.t.Fatal(err)
	}
	s.out.Write(b)
	s.out.WriteByte('\n')
}

// do записывает вызов и делает его.
func (s *script) do(o xOp) {
	b, err := json.Marshal(o)
	if err != nil {
		s.t.Fatal(err)
	}
	s.ops.Write(b)
	s.ops.WriteByte('\n')
	c := s.c
	switch o.Op {
	case "new":
		cfg := Config{Stop: o.Stop, SLO: o.SLO, RequestTimeout: o.Timeout, Capabilities: o.Caps, Workflows: o.Workflows, SeriesSteps: o.Series, Arrivals: true}
		for _, x := range o.Stages {
			cfg.Stages = append(cfg.Stages, Stage{ID: x.ID, Start: x.Start, Duration: x.Duration, StartRPS: x.StartRPS, TargetRPS: x.Target})
		}
		for _, x := range o.Steps {
			cfg.Steps = append(cfg.Steps, Step{x[0], x[1], x[2]})
		}
		s.c = New(cfg)
	case "record":
		r := Request{Stage: o.Stage, Step: o.Step, Workflow: o.Name, At: o.At, Intended: o.Intended, Actual: o.Took, Status: o.Status, Failed: o.Failed,
			Reason: o.Reason, Sampled: o.Sampled, Stream: o.Stream.stream(), WS: o.WS.ws(), Cache: o.Cache, Sent: o.Sent, BytesIn: o.Bytes}
		if len(o.Timing) == 5 {
			r.Timing = httpc.Timing{DNS: o.Timing[0], Connect: o.Timing[1], TLS: o.Timing[2], TTFB: o.Timing[3], Download: o.Timing[4]}
		}
		r.Timing.Reused, r.Timing.GotConn = o.Reused, o.GotConn
		if o.Limit > 0 {
			r.OutputLimit = &OutputLimit{Step: "s" + strconv.Itoa(o.Trace), Output: "o", Bytes: o.Limit, Limit: 10}
		}
		if o.TraceHex != "" {
			fmt.Sscanf(o.TraceHex, "%x", &r.TraceID)
			var id []byte
			fmt.Sscanf(o.TraceHex, "%x", &id)
			copy(r.TraceID[:], id)
		} else {
			for i := range 8 {
				r.TraceID[15-i] = byte(o.Trace >> (8 * i))
			}
		}
		c.Record(r)
	case "sent": // RecordSent берёт настоящие часы, поэтому тот же вызов без них
		if o.Step < len(c.cfg.Steps) {
			c.slo.sent(o.Stage, o.At, c.cfg.Steps[o.Step].Name, o.Name, 1)
		}
	case "unanswered":
		c.RecordUnanswered(o.Stage, o.At, o.Step, o.Name)
	case "aborted":
		c.RecordAborted(o.Stage, o.Step, o.WS.ws(), o.Stream.stream(), o.Took)
	case "tick":
		c.RecordTick(o.At, o.Took, o.Intended, o.N)
	case "iteration":
		c.RecordIteration(o.Stage)
	case "second":
		self := SelfSample{SchedP99Ms: o.Self[0], CPUPct: o.Self[1], RSSMB: o.Self[2]}
		if o.Avg != nil {
			c.RecordSecond(int(o.M), self, o.N, *o.Avg)
		} else {
			c.RecordSecond(int(o.M), self, o.N)
		}
	case "workflow":
		c.RecordWorkflow(o.Name, o.At, o.Took)
	case "background":
		c.RecordBackground(o.Name, o.Took, o.Failed)
	case "background_iteration":
		c.RecordBackgroundIteration(o.Name)
	case "members":
		c.RecordRoomMembers(o.N)
	case "rooms":
		c.RecordRooms(o.At, o.N, o.M)
	case "move":
		c.RecordMoveSent(o.Name, o.At)
	case "message":
		c.RecordMessage(o.At)
	case "move_reply":
		c.RecordMoveReply(o.Name, o.At, o.Took)
	case "hold_ramp":
		c.SetHoldRamp(o.Stage)
	case "skip":
		c.SkipSLOStage(o.Stage)
	case "cut":
		c.CutStage(o.Stage, o.At)
	case "set":
		c.SetStage(o.Stage, o.At, o.RPS)
	case "roles":
		c.SetRoles(o.Setup.role(), o.Teardown.role())
	case "ask": // M — секунда, N — окно
		sent, failed, p99 := c.Progress(int(o.M), int(o.N))
		live := c.Live(int(o.M), int(o.N))
		s.say(map[string]any{"sent": sent, "failed": failed, "p99": p99})
		s.say(live.TransactionsTotal)
		s.say(append([]LiveTransaction{}, live.Transactions...))
		s.say(append([]LiveOperation{}, live.Operations...))
		s.say(c.Game(int(o.M), int(o.N)))
		s.say(c.TakeArrivals())
		s.say(c.DispatchP99(int(o.M) - 1))
		s.say(c.SloStop())
	case "build":
		var stats []dispatch.StageStats
		for _, x := range o.Stats {
			st := dispatch.StageStats{Planned: x.Planned, UnsentDispatch: x.UnsentDispatch, UnsentSlot: x.UnsentSlot}
			for _, d := range x.Delays {
				st.DispatchDelay.Record(histogram.Micros(d))
			}
			for _, d := range x.Waits {
				st.SlotWait.Record(histogram.Micros(d))
			}
			stats = append(stats, st)
		}
		_, b, err := c.BuildWithin(stats, o.At, o.Limit)
		if err != nil {
			s.out.WriteString("too large\n")
			return
		}
		s.out.Write(b)
		s.out.WriteByte('\n')
	default:
		s.t.Fatal(o.Op)
	}
}

const all = MaxBytes

// TestDiffSample — тот же прогон, что у testdata/summary2-sample.json.
func TestDiffSample(t *testing.T) {
	s := newScript(t, "sample")
	defer s.close()
	stages := []xStage{
		{ID: "s1", Duration: 20 * time.Second, StartRPS: 10, Target: 10},
		{ID: "s2", Start: 20 * time.Second, Duration: 20 * time.Second, StartRPS: 20, Target: 20},
		{ID: "s3", Start: 40 * time.Second, Duration: 20 * time.Second, StartRPS: 40, Target: 40},
	}
	s.do(xOp{Op: "new", Stages: stages, Steps: [][3]string{{"login", "POST", "/login"}, {"list", "GET", "/items"}, {"buy", "POST", "/orders"}},
		Workflows: []string{"checkout", "browse"}, Caps: []string{"arrivals.open", "stopConditions"},
		Stop: &StopConditions{WindowSeconds: 10, Conditions: []StopCondition{{Label: "p95<300ms", Bounds: []Bound{{Metric: MetricLatency, Percentile: 95, MaxMs: 300}}}}}})
	rng := rand.New(rand.NewSource(1))
	stats := make([]xStat, 3)
	for si, st := range stages {
		n := int(st.StartRPS * st.Duration.Seconds())
		for k := 0; k < n; k++ {
			at := st.Start + D(k)*st.Duration/D(n)
			delay := D(200+rng.Intn(800)) * time.Microsecond
			stats[si].Planned++
			stats[si].Delays = append(stats[si].Delays, delay)
			s.do(xOp{Op: "tick", At: at, Took: delay, N: int64(5 + si*3)})
			var iteration D
			for j := range 3 {
				lat := D(math.Exp(rng.NormFloat64()*0.5)*float64(30+si*si*60)) * time.Millisecond
				o := xOp{Op: "record", Stage: si, Step: j, Name: "checkout", At: at + D(j)*lat, Intended: lat + delay, Took: lat, Status: 200, Sampled: k%4 != 0,
					Timing: []D{0, 0, 0, lat * 9 / 10, lat / 10}}
				if k == 0 {
					o.Timing[0], o.Timing[1], o.Timing[2] = time.Millisecond, 2*time.Millisecond, 5*time.Millisecond
				}
				var id [16]byte
				rng.Read(id[:])
				o.TraceHex = fmt.Sprintf("%x", id)
				if rng.Intn(50) == 0 {
					o.Status, o.Failed = 503, true
				}
				s.do(o)
				iteration += lat
			}
			s.do(xOp{Op: "iteration", Stage: si})
			s.do(xOp{Op: "workflow", Name: "checkout", Took: iteration + 50*time.Millisecond})
		}
	}
	for sec := range 60 {
		self := []float64{0.4, 12.5, 48}
		if sec == 45 {
			self[0] = 22
		}
		s.do(xOp{Op: "second", M: int64(sec), Self: self})
	}
	s.do(xOp{Op: "build", Stats: stats, At: time.Minute, Limit: all})
}

type shape struct {
	stages, steps, workflows int
	stageSeconds             int
	perSecond                int
	sessions, game, search   bool
	gap                      int // секунд паузы между ступенями
	long                     int // длина имён шагов
	limits                   []int
}

func pickOne[T any](r *rand.Rand, xs ...T) T { return xs[r.Intn(len(xs))] }

// ms — длительность с логарифмическим разбросом, до наносекунд.
func ms(r *rand.Rand, lo, hi float64) D {
	return D(math.Exp(math.Log(lo)+r.Float64()*(math.Log(hi)-math.Log(lo))) * 1e6)
}

func maybe[T any](r *rand.Rand, share float64, v T) *T {
	if r.Float64() < share {
		return &v
	}
	return nil
}

func randomConditions(r *rand.Rand, steps [][3]string, wf []string) []StopCondition {
	metrics := []Metric{MetricLatency, MetricFirstEvent, MetricFirstText, MetricFirstTool, MetricTPOT, MetricReply}
	var out []StopCondition
	for i := range 1 + r.Intn(5) {
		c := StopCondition{Label: "c" + strconv.Itoa(i)}
		r.Shuffle(len(metrics), func(a, b int) { metrics[a], metrics[b] = metrics[b], metrics[a] })
		for _, m := range metrics[:1+r.Intn(3)] {
			c.Bounds = append(c.Bounds, Bound{Metric: m, Percentile: pickOne(r, 50, 90, 95, 99), MaxMs: pickOne(r, 20, 150.5, 800, 5000)})
		}
		if r.Intn(2) == 0 {
			c.ErrorRatio = pickOne(r, 0.01, 0.1, 0.3)
		}
		if r.Intn(3) == 0 {
			c.Operations = []string{steps[r.Intn(len(steps))][0], steps[r.Intn(len(steps))][0]}
		}
		if len(wf) > 0 && r.Intn(5) == 0 {
			c.Workflows = []string{wf[r.Intn(len(wf))]}
		}
		out = append(out, c)
	}
	return out
}

func randomMoves(r *rand.Rand) []xMove {
	var out []xMove
	for i := range 3 {
		if r.Intn(3) == 0 {
			m := xMove{Name: "m" + strconv.Itoa(i), Sent: int64(1 + r.Intn(3)), Unanswered: int64(r.Intn(2))}
			for range r.Intn(3) {
				m.Replies = append(m.Replies, ms(r, 5, 900))
			}
			out = append(out, m)
		}
	}
	return out
}

func randomSession(r *rand.Rand, ws bool, step string) *xSession {
	x := &xSession{Step: step, Moves: randomMoves(r), Unanswered: int64(r.Intn(5) / 4)}
	for range r.Intn(4) {
		x.Replies = append(x.Replies, ms(r, 5, 900))
	}
	if r.Intn(2) == 0 {
		x.Tally = append(x.Tally, xTally{pickOne(r, "tick", "book", "<b>"), int64(1 + r.Intn(9))})
	}
	if ws {
		x.End = pickOne(r, "done", "done", "done", "timeout", "closed_early", "refused", "")
		x.Upgraded = x.End != "refused"
		x.Connect, x.Session, x.Received = ms(r, 3, 80), ms(r, 500, 60000), int64(r.Intn(40))
		x.Undecoded, x.Skipped = int64(r.Intn(8)/7), int64(r.Intn(8)/7)
		return x
	}
	x.End = pickOne(r, "done", "done", "held", "timeout", "broken", "error")
	x.HasReply = r.Intn(4) == 0
	first := ms(r, 20, 2500)
	if r.Intn(10) > 0 {
		x.First = &first
		x.FirstText = maybe(r, 0.8, first+ms(r, 1, 50))
		if r.Intn(4) == 0 {
			x.ToolCalls = int64(1 + r.Intn(3))
			x.FirstTool = maybe(r, 0.9, first+ms(r, 1, 300))
		}
	}
	x.Events, x.Tokens = int64(r.Intn(60)), int64(r.Intn(400))
	x.InputTokens = maybe(r, 0.5, int64(r.Intn(3000)))
	x.Reconnects, x.ReconnectFailed = int64(r.Intn(6)/5), int64(r.Intn(9)/8)
	x.Proto, x.Buffered = pickOne(r, 0, 1, 2), r.Intn(9) == 0
	x.HoldMs, x.Transport = pickOne(r, int64(30000), 30000), pickOne(r, "sse", "sse")
	if step == "op1" {
		x.HoldMs, x.Transport = pickOne(r, int64(0), 100), pickOne(r, "", "http")
	}
	for range r.Intn(6) {
		x.ITL = append(x.ITL, ms(r, 1, 90))
	}
	x.TPOT = maybe(r, 0.6, ms(r, 2, 60))
	x.NoTPOT = x.TPOT == nil && r.Intn(2) == 0
	x.Finish = pickOne(r, "stop", "stop", "length", "tool_calls", "other", "")
	if x.HasPricing = r.Intn(2) == 0; x.HasPricing {
		x.Cost = maybe(r, 0.7, int64(r.Intn(90000)))
		x.NoCost = x.Cost == nil && r.Intn(2) == 0
	}
	return x
}

// random — прогон, похожий на настоящий: отправки, ответы (в том числе поздние), тики, секунды, вопросы снимка.
func random(t *testing.T, name string, seed int64, sh shape) {
	s := newScript(t, name)
	defer s.close()
	r := rand.New(rand.NewSource(seed))
	cfg := xOp{Op: "new", Timeout: pickOne(r, time.Second, 5*time.Second), Caps: []string{"a<b"}}
	var start D
	for i := range sh.stages {
		d := D(sh.stageSeconds) * time.Second
		cfg.Stages = append(cfg.Stages, xStage{ID: "stage" + strconv.Itoa(i), Start: start, Duration: d, StartRPS: float64(sh.perSecond), Target: float64(sh.perSecond) * 1.5})
		start += d + D(sh.gap)*time.Second
	}
	for i := range sh.steps {
		cfg.Steps = append(cfg.Steps, [3]string{"op" + strconv.Itoa(i) + strings.Repeat("n", sh.long), pickOne(r, "GET", "POST"), "/p/" + strconv.Itoa(i)})
		if r.Intn(4) > 0 {
			cfg.Series = append(cfg.Series, i)
		}
	}
	for i := range sh.workflows {
		cfg.Workflows = append(cfg.Workflows, "wf"+strconv.Itoa(i))
	}
	wf := append([]string{}, cfg.Workflows...)
	cfg.Workflows = append(cfg.Workflows, "bad id", "")
	if len(wf) > 0 {
		cfg.Workflows = append(cfg.Workflows, wf[0])
	}
	if r.Intn(3) > 0 {
		cfg.Stop = &StopConditions{WindowSeconds: pickOne(r, 1, 3, 10), Conditions: randomConditions(r, cfg.Steps, wf)}
	}
	if r.Intn(2) == 0 {
		cfg.SLO = randomConditions(r, cfg.Steps, wf)
	}
	s.do(cfg)
	if r.Intn(4) == 0 {
		s.do(xOp{Op: "hold_ramp"})
	}
	seconds := int(start / time.Second)
	stats := make([]xStat, sh.stages)
	late := map[int][]xOp{}
	trace := 0
	for sec := range seconds + 5 {
		if sh.search {
			for i, st := range cfg.Stages {
				if int(st.Start/time.Second) == sec && i < sh.stages-1 {
					s.do(xOp{Op: "set", Stage: i, At: st.Start, RPS: float64(5 * (i + 1))})
				}
			}
		}
		base := D(sec) * time.Second
		stage := stageAt(s.c.Stages(), base)
		slow := math.Exp(3 * float64(sec) / float64(seconds) * r.Float64())
		if sec < seconds {
			for k := range sh.perSecond {
				at := base + D(k)*time.Second/D(sh.perSecond) + D(r.Intn(900))
				delay, wait := ms(r, 0.01, pickOne(r, 0.5, 0.5, 0.5, 12)), D(0)
				if r.Intn(9) == 0 {
					wait = ms(r, 0.1, 100)
				}
				s.do(xOp{Op: "tick", At: at, Took: delay, Intended: wait, N: int64(r.Intn(50))})
				st := &stats[stage]
				st.Planned++
				if len(st.Delays) < 40 {
					st.Delays = append(st.Delays, delay)
				}
				if wait > 0 && len(st.Waits) < 10 {
					st.Waits = append(st.Waits, wait)
				}
				if r.Intn(60) == 0 {
					st.UnsentDispatch++
				}
				if r.Intn(60) == 0 {
					st.UnsentSlot++
				}
				o := xOp{Op: "record", Stage: stage, Step: r.Intn(sh.steps), At: at, Took: ms(r, 1, 60) * D(slow*1000) / 1000, Status: 200, Sampled: r.Intn(2) == 0, Bytes: int64(r.Intn(5000))}
				if len(wf) > 0 {
					o.Name = pickOne(r, wf...)
				}
				if r.Intn(40) == 0 {
					o.Took = 0
				}
				o.Intended = o.Took + delay + wait
				trace++
				o.Trace = trace
				kind := o.Step % 4
				if !sh.sessions {
					kind = 3
				}
				switch kind {
				case 0:
					o.Stream = randomSession(r, false, cfg.Steps[o.Step][0])
					o.Failed = session.Failure(o.Stream.End) != ""
					o.Reason = session.Failure(o.Stream.End)
				case 1:
					o.WS = randomSession(r, true, cfg.Steps[o.Step][0])
					o.Status = 101
					o.Failed = session.Failure(o.WS.End) != "" || o.WS.End == "refused"
					o.Reason = session.Failure(o.WS.End)
				default:
					o.Timing = []D{ms(r, 0.1, 5), ms(r, 0.1, 5), ms(r, 0.1, 9), o.Took / 2, o.Took / 7}
					o.GotConn, o.Reused = r.Intn(20) > 0, r.Intn(4) > 0
					if o.Reused {
						o.Timing[0], o.Timing[1], o.Timing[2] = 0, 0, 0
					}
					if r.Intn(12) == 0 {
						o.Failed = true
						o.Status = pickOne(r, 0, 500, 503, 1200, 400+r.Intn(60))
						o.Reason = pickOne(r, "", "", "", "timeout", "check & <x>", "no_response")
						if r.Intn(4) == 0 {
							o.Limit = 11 + r.Intn(5)
						}
					}
					if o.Step%3 == 0 {
						o.Cache = pickOne(r, "", CacheMiss, "cloudflare", "varnish")
					}
					s.do(xOp{Op: "sent", Stage: stage, At: at, Step: o.Step, Name: o.Name})
					if r.Intn(80) == 0 { // остановка: ответа не будет
						s.do(xOp{Op: "unanswered", Stage: stage, At: at, Step: o.Step, Name: o.Name})
						continue
					}
					o.Sent = true
				}
				when := sec + int(o.Took/time.Second) + r.Intn(12)/11
				if when == sec {
					s.do(o)
				} else {
					late[when] = append(late[when], o)
				}
				if r.Intn(3) == 0 {
					s.do(xOp{Op: "iteration", Stage: stage})
					s.do(xOp{Op: "workflow", Name: pickOne(r, append(wf, "ghost")...), At: at, Took: ms(r, 10, 5000)})
				}
			}
			if sh.game {
				s.do(xOp{Op: "rooms", At: base + 3, N: int64(r.Intn(9)), M: int64(r.Intn(40))})
				s.do(xOp{Op: "members", N: int64(r.Intn(40))})
				for k := range 4 {
					at := base + D(100+k*200)*time.Millisecond
					mv := pickOne(r, "", "mv"+strconv.Itoa(r.Intn(min(11, 1+sec))))
					s.do(xOp{Op: "move", Name: mv, At: at})
					if r.Intn(5) > 0 {
						s.do(xOp{Op: "move_reply", Name: mv, At: at, Took: ms(r, 2, 700)})
					}
					s.do(xOp{Op: "message", At: at + 1})
				}
			}
			if r.Intn(3) == 0 {
				s.do(xOp{Op: "background", Name: "bg" + strconv.Itoa(r.Intn(10)), Took: ms(r, 1, 100), Failed: r.Intn(7) == 0})
				s.do(xOp{Op: "background_iteration", Name: "bg" + strconv.Itoa(r.Intn(10))})
			}
		}
		for _, o := range late[sec] {
			s.do(o)
		}
		if r.Intn(20) > 0 {
			o := xOp{Op: "second", M: int64(sec), N: int64(r.Intn(60)), Self: []float64{r.Float64() * 5.4, r.Float64() * 100, 40 + r.Float64()*9}}
			o.Avg = maybe(r, 0.5, r.Float64()*30)
			s.do(o)
		}
		if sec == seconds/3 {
			s.do(xOp{Op: "skip", Stage: stage})
		}
		if sec == seconds/2 && sh.stages > 1 && !sh.search {
			s.do(xOp{Op: "cut", Stage: stage, At: base + 500*time.Millisecond})
		}
		if sec%max(1, seconds/6) == 0 {
			s.do(xOp{Op: "ask", M: int64(sec + 1), N: 5})
		}
	}
	if sh.sessions {
		for range 12 {
			o := xOp{Op: "aborted", Stage: r.Intn(sh.stages), Step: r.Intn(sh.steps), Took: ms(r, 10, 9000)}
			x := randomSession(r, o.Step%4 == 1, cfg.Steps[o.Step][0])
			x.End = pickOne(r, "aborted", "aborted", "cancelled", "room_wait")
			if o.Step%4 == 1 {
				o.WS = x
			} else {
				o.Stream = x
			}
			s.do(o)
		}
	}
	status, failedStep := 500, "warm"
	s.do(xOp{Op: "roles", Setup: &xRole{OK: true}, Teardown: &xRole{Step: &failedStep, Status: status}})
	for _, limit := range sh.limits {
		s.do(xOp{Op: "build", Stats: stats, At: D(seconds) * time.Second, Limit: limit})
	}
	s.do(xOp{Op: "build", At: D(seconds)*time.Second + 123456789, Limit: all})
}

func TestDiffRandom(t *testing.T) {
	ladder := []int{all, 90_000, 60_000, 40_000, 30_000, 20_000, 14_000, 9_000, 5_000, 1_000}
	random(t, "small", 7, shape{stages: 2, steps: 4, workflows: 2, stageSeconds: 6, perSecond: 6, sessions: true, game: true, limits: []int{20_000, 1_000}})
	for seed := range int64(12) {
		sh := shape{stages: 1 + int(seed)%4, steps: 1 + int(seed*5)%22, workflows: int(seed*3) % 11, stageSeconds: 12 + int(seed)*3, perSecond: 5 + int(seed),
			sessions: seed%3 != 0, game: seed%2 == 0, search: seed%4 == 1, gap: int(seed%4) % 3, limits: ladder}
		random(t, fmt.Sprintf("random%d", seed), 100+seed, sh)
	}
	random(t, "soak", 3, shape{stages: 1, steps: 5, workflows: 3, stageSeconds: 1300, perSecond: 6, sessions: true, game: true, limits: ladder})
	random(t, "wide", 4, shape{stages: 14, steps: 24, workflows: 9, stageSeconds: 30, perSecond: 60, sessions: true, long: 90, limits: append([]int{250_000, 180_000, 130_000}, ladder...)})
}

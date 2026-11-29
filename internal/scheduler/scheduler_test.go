package scheduler

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/taneracar/pingboard/internal/config"
	"github.com/taneracar/pingboard/internal/monitor"
	"github.com/taneracar/pingboard/internal/probe"
)

// fakeProber sleeps for a configurable time (virtual time inside synctest)
// and records when each call started and how many ran at once.
type fakeProber struct {
	mu       sync.Mutex
	took     map[string]time.Duration
	fail     map[string]bool
	starts   map[string][]time.Time
	inFlight map[string]int
	overlap  bool
	cur, max atomic.Int32
}

func newFake() *fakeProber {
	return &fakeProber{took: map[string]time.Duration{}, fail: map[string]bool{},
		starts: map[string][]time.Time{}, inFlight: map[string]int{}}
}

func (f *fakeProber) Probe(ctx context.Context, t *config.Target) probe.Result {
	f.mu.Lock()
	f.starts[t.Name] = append(f.starts[t.Name], time.Now())
	f.inFlight[t.Name]++
	if f.inFlight[t.Name] > 1 {
		f.overlap = true
	}
	d, fail := f.took[t.Name], f.fail[t.Name]
	f.mu.Unlock()
	n := f.cur.Add(1)
	for {
		m := f.max.Load()
		if n <= m || f.max.CompareAndSwap(m, n) {
			break
		}
	}
	start := time.Now()
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
	f.cur.Add(-1)
	f.mu.Lock()
	f.inFlight[t.Name]--
	f.mu.Unlock()
	return probe.Result{Target: t.Name, At: start, OK: !fail, Latency: time.Since(start)}
}

func targets(t *testing.T, n int, interval string) []config.Target {
	t.Helper()
	var parts []string
	for i := range n {
		parts = append(parts, fmt.Sprintf(`{"name":"t%d","url":"http://x","interval":%q,"timeout":"1s","fail_after":1}`, i, interval))
	}
	c, err := config.Parse(strings.NewReader(`{"targets":[` + strings.Join(parts, ",") + `]}`))
	if err != nil {
		t.Fatal(err)
	}
	return c.Targets
}

func run(t *testing.T, s *Scheduler, d time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	time.Sleep(d)
	cancel()
	<-done
}

func TestOffsetsAreStableAndSpread(t *testing.T) {
	ts := targets(t, 50, "30s")
	seen := map[time.Duration]bool{}
	for i := range ts {
		o := Offset(&ts[i])
		if o < 0 || o >= 30*time.Second {
			t.Fatalf("offset %s out of range", o)
		}
		if o != Offset(&ts[i]) {
			t.Fatal("offset not stable")
		}
		seen[o.Truncate(time.Second)] = true
	}
	if len(seen) < 20 { // 50 names over 30 one-second buckets
		t.Fatalf("offsets clustered: only %d distinct seconds", len(seen))
	}
}

func TestFixedRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ts := targets(t, 3, "10s")
		f := newFake()
		for _, tg := range ts {
			f.took[tg.Name] = 300 * time.Millisecond
		}
		mon := monitor.New(ts, 100)
		start := time.Now()
		run(t, &Scheduler{Prober: f, Monitor: mon, Targets: ts, Concurrency: 4}, 100*time.Second+time.Millisecond)
		for i := range ts {
			name := ts[i].Name
			st := f.starts[name]
			first := start.Add(Offset(&ts[i]))
			if !st[0].Equal(first) {
				t.Fatalf("%s first start %v, want offset %v", name, st[0].Sub(start), Offset(&ts[i]))
			}
			for k := 1; k < len(st); k++ {
				// fixed rate: exactly 10 s apart even though each check takes 300 ms
				if gap := st[k].Sub(st[k-1]); gap != 10*time.Second {
					t.Fatalf("%s gap %d = %s", name, k, gap)
				}
			}
			if len(st) < 9 || len(st) > 10 {
				t.Fatalf("%s ran %d times in 100 s", name, len(st))
			}
			// the last start may still be in flight at shutdown, and is then not recorded
			if s, _ := mon.Get(name); int(s.Checks) != len(st) && int(s.Checks) != len(st)-1 {
				t.Fatalf("%s recorded %d of %d", name, s.Checks, len(st))
			}
		}
	})
}

func TestSlowCheckSkipsTicksAndNeverOverlaps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ts := targets(t, 1, "2s")
		ts[0].Timeout = config.Duration(1900 * time.Millisecond) // the fake ignores it; we want overruns
		f := newFake()
		f.took["t0"] = 5 * time.Second // longer than 2 intervals
		run(t, &Scheduler{Prober: f, Monitor: monitor.New(ts, 10), Targets: ts, Concurrency: 1}, 31*time.Second)
		if f.overlap {
			t.Fatal("a target ran concurrently with itself")
		}
		st := f.starts["t0"]
		for k := 1; k < len(st); k++ {
			// 5 s check on a 2 s grid: next free tick is 6 s later, not a burst of catch-ups
			if gap := st[k].Sub(st[k-1]); gap != 6*time.Second {
				t.Fatalf("gap %d = %s, want 6s", k, gap)
			}
		}
		if len(st) < 4 {
			t.Fatalf("only %d runs", len(st))
		}
	})
}

func TestConcurrencyLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ts := targets(t, 20, "2s")
		f := newFake()
		for _, tg := range ts {
			f.took[tg.Name] = 800 * time.Millisecond
		}
		run(t, &Scheduler{Prober: f, Monitor: monitor.New(ts, 10), Targets: ts, Concurrency: 3}, 10*time.Second)
		if m := f.max.Load(); m != 3 {
			t.Fatalf("max concurrent = %d, want 3", m)
		}
	})
}

func TestTransitionsAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ts := targets(t, 1, "5s")
		f := newFake()
		f.fail["t0"] = true
		f.took["t0"] = 10 * time.Millisecond
		mon := monitor.New(ts, 10)
		var trs []monitor.Transition
		var results int
		s := &Scheduler{Prober: f, Monitor: mon, Targets: ts, Concurrency: 1,
			OnResult:     func(probe.Result) { results++ },
			OnTransition: func(tr monitor.Transition) { trs = append(trs, tr) }}
		run(t, s, 21*time.Second)
		if len(trs) != 1 || trs[0].To != monitor.Down {
			t.Fatalf("transitions: %+v", trs)
		}
		got, _ := mon.Get("t0")
		if results != int(got.Checks) {
			t.Fatalf("OnResult %d vs checks %d", results, got.Checks)
		}
	})
}

func TestCancelledCheckNotRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ts := targets(t, 1, "5s")
		f := newFake()
		f.took["t0"] = time.Hour
		mon := monitor.New(ts, 10)
		run(t, &Scheduler{Prober: f, Monitor: mon, Targets: ts, Concurrency: 1}, 6*time.Second)
		if len(f.starts["t0"]) != 1 {
			t.Fatalf("expected one in-flight check, got %d", len(f.starts["t0"]))
		}
		if s, _ := mon.Get("t0"); s.Checks != 0 {
			t.Fatal("a check cut short by shutdown was recorded")
		}
	})
}

type flaky struct{ calls map[string]int }

func (f *flaky) Probe(_ context.Context, t *config.Target) probe.Result {
	f.calls[t.Name]++
	return probe.Result{Target: t.Name, OK: t.Name == "t0" && f.calls[t.Name] >= 3}
}

func TestCheckOnceRetriesAndOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ts := targets(t, 2, "5s")
		f := &flaky{calls: map[string]int{}}
		start := time.Now()
		out := CheckOnce(context.Background(), f, ts, 1, 2)
		if out[0].Target != "t0" || out[1].Target != "t1" {
			t.Fatal("results not in config order")
		}
		if !out[0].OK || f.calls["t0"] != 3 {
			t.Fatalf("t0 should pass on 3rd try: %+v calls=%d", out[0], f.calls["t0"])
		}
		if out[1].OK || f.calls["t1"] != 3 {
			t.Fatalf("t1 should fail after 1+2 tries: calls=%d", f.calls["t1"])
		}
		// backoff 0.5 s + 1 s per target, run one at a time
		if el := time.Since(start); el != 3*time.Second {
			t.Fatalf("elapsed %s", el)
		}
	})
}

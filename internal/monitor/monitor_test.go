package monitor

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/taneracar/pingboard/internal/config"
	"github.com/taneracar/pingboard/internal/probe"
)

func newMon(t *testing.T, failAfter, recoverAfter, history int) *Monitor {
	t.Helper()
	c, err := config.Parse(strings.NewReader(`{"targets":[{"name":"a","url":"http://x","fail_after":` +
		itoa(failAfter) + `,"recover_after":` + itoa(recoverAfter) + `}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return New(c.Targets, history)
}

func itoa(n int) string { return string(rune('0' + n)) }

var t0 = time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)

func res(i int, ok bool, ms int) probe.Result {
	return probe.Result{Target: "a", At: t0.Add(time.Duration(i) * time.Second), OK: ok, Latency: time.Duration(ms) * time.Millisecond}
}

func TestFlapDamping(t *testing.T) {
	m := newMon(t, 3, 2, 50)
	// pattern → expected state after each result
	seq := []struct {
		ok   bool
		want State
		tr   bool
	}{
		{false, Unknown, false}, // first failure: not enough to go down
		{false, Unknown, false},
		{false, Down, true}, // third consecutive failure
		{true, Down, false}, // one success is not recovery
		{false, Down, false},
		{true, Down, false},
		{true, Up, true}, // two in a row
		{false, Up, false},
		{false, Up, false},
		{true, Up, false}, // streak broken before 3
		{false, Up, false},
		{false, Up, false},
		{false, Down, true},
	}
	for i, s := range seq {
		tr, changed := m.Record(res(i, s.ok, 10))
		got, _ := m.Get("a")
		if got.State != s.want || changed != s.tr {
			t.Fatalf("step %d: state %s changed=%v, want %s %v", i, got.State, changed, s.want, s.tr)
		}
		if changed && (tr.To != s.want || !tr.At.Equal(res(i, s.ok, 0).At) || got.Since != tr.At) {
			t.Fatalf("step %d: bad transition %+v", i, tr)
		}
	}
	s, _ := m.Get("a")
	if s.Transitions != 3 || s.Checks != uint64(len(seq)) || s.Failures != 9 {
		t.Fatalf("counters: %+v", s)
	}
}

func TestFirstSuccessGoesUp(t *testing.T) {
	m := newMon(t, 2, 1, 10)
	tr, changed := m.Record(res(0, true, 5))
	if !changed || tr.From != Unknown || tr.To != Up {
		t.Fatalf("got %+v %v", tr, changed)
	}
}

func TestRingOrderAndStats(t *testing.T) {
	m := newMon(t, 1, 1, 4)
	if s, _ := m.Get("a"); s.Uptime != -1 || s.Last != nil || len(s.Recent) != 0 {
		t.Fatalf("empty snapshot: %+v", s)
	}
	// 6 results into a ring of 4: keeps 2..5
	lat := []int{100, 100, 10, 20, 999, 40}
	oks := []bool{true, true, true, true, false, true}
	for i := range lat {
		m.Record(res(i, oks[i], lat[i]))
	}
	s, _ := m.Get("a")
	if len(s.Recent) != 4 {
		t.Fatalf("recent len %d", len(s.Recent))
	}
	for i, r := range s.Recent {
		if !r.At.Equal(t0.Add(time.Duration(i+2) * time.Second)) {
			t.Fatalf("recent[%d] out of order: %v", i, r.At)
		}
	}
	if s.Last.At != s.Recent[3].At {
		t.Fatal("last is not newest")
	}
	if s.Uptime != 0.75 {
		t.Fatalf("uptime %v", s.Uptime)
	}
	// failed check's 999 ms must not count; ok latencies are 10,20,40
	if s.P50 != 20*time.Millisecond || s.P95 != 40*time.Millisecond {
		t.Fatalf("p50 %s p95 %s", s.P50, s.P95)
	}
	if s.Checks != 6 {
		t.Fatalf("checks_total should count all-time, got %d", s.Checks)
	}
}

func TestQuantile(t *testing.T) {
	var d []time.Duration
	for i := 1; i <= 20; i++ {
		d = append(d, time.Duration(i))
	}
	cases := map[float64]time.Duration{0.5: 10, 0.95: 19, 0.99: 20, 1: 20, 0: 1}
	for q, want := range cases {
		if got := Quantile(d, q); got != want {
			t.Errorf("q%.2f = %d, want %d", q, got, want)
		}
	}
	if Quantile(nil, 0.5) != 0 {
		t.Error("empty should be 0")
	}
	if d[0] != 1 || d[19] != 20 {
		t.Error("Quantile must not reorder the input")
	}
}

func TestUnknownTargetIgnored(t *testing.T) {
	m := newMon(t, 1, 1, 4)
	if _, changed := m.Record(probe.Result{Target: "nope", OK: false}); changed {
		t.Fatal("unknown target produced a transition")
	}
	if _, ok := m.Get("nope"); ok {
		t.Fatal("unknown target appeared")
	}
}

// Run with -race: concurrent writers and readers.
func TestConcurrentUse(t *testing.T) {
	m := newMon(t, 2, 1, 16)
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 200 {
				m.Record(res(i, (i+w)%3 != 0, i))
				if i%10 == 0 {
					m.Snapshot()
				}
			}
		})
	}
	wg.Wait()
	if s, _ := m.Get("a"); s.Checks != 1600 {
		t.Fatalf("lost writes: %d", s.Checks)
	}
}

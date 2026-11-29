// Package monitor turns a stream of probe results into per-target state with
// flap damping: a target goes DOWN only after fail_after consecutive failures
// and back UP only after recover_after consecutive successes.
package monitor

import (
	"math"
	"slices"
	"sync"
	"time"

	"github.com/taneracar/pingboard/internal/config"
	"github.com/taneracar/pingboard/internal/probe"
)

// State of a target.
type State string

const (
	Unknown State = "unknown"
	Up      State = "up"
	Down    State = "down"
)

// Transition is emitted when a target's state changes.
type Transition struct {
	Target string       `json:"target"`
	From   State        `json:"from"`
	To     State        `json:"to"`
	At     time.Time    `json:"at"`
	Result probe.Result `json:"result"`
}

// Snapshot is a read-only view of one target.
type Snapshot struct {
	Name        string         `json:"name"`
	Kind        config.Kind    `json:"kind"`
	Endpoint    string         `json:"endpoint"`
	State       State          `json:"state"`
	Since       time.Time      `json:"since,omitzero"`
	ConsecFail  int            `json:"consecutive_failures"`
	ConsecOK    int            `json:"consecutive_successes"`
	Checks      uint64         `json:"checks_total"`
	Failures    uint64         `json:"failures_total"`
	Uptime      float64        `json:"uptime_ratio"` // over kept history; -1 if none
	P50         time.Duration  `json:"p50_ns"`
	P95         time.Duration  `json:"p95_ns"`
	Last        *probe.Result  `json:"last,omitempty"`
	Recent      []probe.Result `json:"recent"` // oldest first
	Transitions uint64         `json:"transitions_total"`
}

type target struct {
	cfg         *config.Target
	state       State
	since       time.Time
	consecFail  int
	consecOK    int
	checks      uint64
	failures    uint64
	transitions uint64
	ring        []probe.Result
	next        int
	full        bool
}

// Monitor is safe for concurrent use.
type Monitor struct {
	mu      sync.RWMutex
	order   []string
	targets map[string]*target
	history int
}

// New creates a monitor for the given targets.
func New(targets []config.Target, history int) *Monitor {
	m := &Monitor{targets: map[string]*target{}, history: history}
	for i := range targets {
		t := &targets[i]
		m.order = append(m.order, t.Name)
		m.targets[t.Name] = &target{cfg: t, state: Unknown, ring: make([]probe.Result, history)}
	}
	return m
}

// Record stores a result and returns a transition if the state changed.
// Results for unknown targets are ignored.
func (m *Monitor) Record(r probe.Result) (Transition, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.targets[r.Target]
	if !ok {
		return Transition{}, false
	}
	t.ring[t.next] = r
	t.next = (t.next + 1) % len(t.ring)
	if t.next == 0 {
		t.full = true
	}
	t.checks++
	if r.OK {
		t.consecOK++
		t.consecFail = 0
	} else {
		t.failures++
		t.consecFail++
		t.consecOK = 0
	}
	to := t.state
	switch {
	case r.OK && t.state != Up && t.consecOK >= t.cfg.RecoverAfter:
		to = Up
	case !r.OK && t.state != Down && t.consecFail >= t.cfg.FailAfter:
		to = Down
	}
	if to == t.state {
		return Transition{}, false
	}
	tr := Transition{Target: r.Target, From: t.state, To: to, At: r.At, Result: r}
	t.state, t.since = to, r.At
	t.transitions++
	return tr, true
}

// Snapshot returns every target in config order.
func (m *Monitor) Snapshot() []Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Snapshot, 0, len(m.order))
	for _, name := range m.order {
		out = append(out, m.targets[name].snapshot())
	}
	return out
}

// Get returns one target.
func (m *Monitor) Get(name string) (Snapshot, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.targets[name]
	if !ok {
		return Snapshot{}, false
	}
	return t.snapshot(), true
}

func (t *target) recent() []probe.Result {
	if !t.full {
		return slices.Clone(t.ring[:t.next])
	}
	return append(slices.Clone(t.ring[t.next:]), t.ring[:t.next]...)
}

func (t *target) snapshot() Snapshot {
	rec := t.recent()
	s := Snapshot{
		Name: t.cfg.Name, Kind: t.cfg.Kind, Endpoint: endpoint(t.cfg),
		State: t.state, Since: t.since,
		ConsecFail: t.consecFail, ConsecOK: t.consecOK,
		Checks: t.checks, Failures: t.failures, Transitions: t.transitions,
		Uptime: -1, Recent: rec,
	}
	if len(rec) == 0 {
		return s
	}
	last := rec[len(rec)-1]
	s.Last = &last
	ok := 0
	var lat []time.Duration
	for _, r := range rec {
		if r.OK {
			ok++
			lat = append(lat, r.Latency)
		}
	}
	s.Uptime = float64(ok) / float64(len(rec))
	s.P50, s.P95 = Quantile(lat, 0.50), Quantile(lat, 0.95)
	return s
}

func endpoint(t *config.Target) string {
	if t.Kind == config.KindTCP {
		return t.Addr
	}
	return t.URL
}

// Quantile uses the nearest-rank method on successful latencies only, so a
// timeout does not show up as a "slow" p95. Returns 0 for no data.
func Quantile(d []time.Duration, q float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	s := slices.Clone(d)
	slices.Sort(s)
	rank := int(math.Ceil(q * float64(len(s))))
	rank = max(1, min(rank, len(s)))
	return s[rank-1]
}

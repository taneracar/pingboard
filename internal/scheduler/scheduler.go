// Package scheduler runs each target on its own interval with a shared
// concurrency limit.
package scheduler

import (
	"context"
	"hash/fnv"
	"sync"
	"time"

	"github.com/taneracar/pingboard/internal/config"
	"github.com/taneracar/pingboard/internal/monitor"
	"github.com/taneracar/pingboard/internal/probe"
)

// Scheduler wires probes into the monitor.
//
// Timing rules:
//   - every target starts at a stable offset inside its first interval
//     (hash of its name), so 50 targets with "30s" do not all fire at once
//     and restarts do not reshuffle them;
//   - a target never overlaps itself: the next check waits for the current one;
//   - ticks run at a fixed rate; if a check (or waiting for a worker slot)
//     overruns, missed ticks are skipped rather than fired in a burst.
type Scheduler struct {
	Prober       probe.Prober
	Monitor      *monitor.Monitor
	Targets      []config.Target
	Concurrency  int
	OnResult     func(probe.Result)       // optional
	OnTransition func(monitor.Transition) // optional; called synchronously, keep it fast
}

// Run blocks until ctx is cancelled and every in-flight check has returned.
// Results from checks cut short by shutdown are not recorded.
func (s *Scheduler) Run(ctx context.Context) {
	sem := make(chan struct{}, max(1, s.Concurrency))
	var wg sync.WaitGroup
	for i := range s.Targets {
		t := &s.Targets[i]
		wg.Go(func() { s.loop(ctx, t, sem) })
	}
	wg.Wait()
}

// Offset is the stable start delay for a target: [0, interval).
func Offset(t *config.Target) time.Duration {
	h := fnv.New64a()
	h.Write([]byte(t.Name))
	return time.Duration(h.Sum64() % uint64(t.Interval.D()))
}

func (s *Scheduler) loop(ctx context.Context, t *config.Target, sem chan struct{}) {
	interval := t.Interval.D()
	next := time.Now().Add(Offset(t))
	timer := time.NewTimer(time.Until(next))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		select {
		case <-ctx.Done():
			return
		case sem <- struct{}{}:
		}
		r := s.Prober.Probe(ctx, t)
		<-sem
		if ctx.Err() != nil {
			return
		}
		s.record(r)

		next = next.Add(interval)
		if now := time.Now(); !next.After(now) {
			// Overran: skip to the next tick in the future, keeping the phase.
			missed := now.Sub(next)/interval + 1
			next = next.Add(missed * interval)
		}
		timer.Reset(time.Until(next))
	}
}

func (s *Scheduler) record(r probe.Result) {
	if s.OnResult != nil {
		s.OnResult(r)
	}
	if tr, changed := s.Monitor.Record(r); changed && s.OnTransition != nil {
		s.OnTransition(tr)
	}
}

// CheckOnce runs every target once (bounded by concurrency), retrying a failed
// target up to retries extra times, and returns results in config order.
func CheckOnce(ctx context.Context, p probe.Prober, targets []config.Target, concurrency, retries int) []probe.Result {
	out := make([]probe.Result, len(targets))
	sem := make(chan struct{}, max(1, concurrency))
	var wg sync.WaitGroup
	for i := range targets {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			for attempt := 0; ; attempt++ {
				out[i] = p.Probe(ctx, &targets[i])
				if out[i].OK || attempt >= retries || ctx.Err() != nil {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Duration(attempt+1) * 500 * time.Millisecond):
				}
			}
		})
	}
	wg.Wait()
	return out
}

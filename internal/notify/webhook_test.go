package notify

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/taneracar/pingboard/internal/monitor"
	"github.com/taneracar/pingboard/internal/probe"
)

type recv struct {
	mu      sync.Mutex
	codes   []int // response per call; last one repeats
	calls   []*http.Request
	bodies  [][]byte
	arrived chan struct{}
}

func (r *recv) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	b, _ := io.ReadAll(req.Body)
	r.mu.Lock()
	r.calls = append(r.calls, req)
	r.bodies = append(r.bodies, b)
	code := r.codes[min(len(r.calls), len(r.codes))-1]
	r.mu.Unlock()
	w.WriteHeader(code)
	r.arrived <- struct{}{}
}

func setup(t *testing.T, secret string, codes ...int) (*Webhook, *recv) {
	t.Helper()
	rv := &recv{codes: codes, arrived: make(chan struct{}, 100)}
	srv := httptest.NewServer(rv)
	t.Cleanup(srv.Close)
	w := NewWebhook(srv.URL, []byte(secret), time.Second, 2)
	w.Backoff = time.Millisecond
	w.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go w.Run(ctx)
	return w, rv
}

var tr = monitor.Transition{Target: "api", From: monitor.Up, To: monitor.Down,
	At: time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC), Result: probe.Result{Target: "api", Error: "timeout"}}

func wait(t *testing.T, rv *recv, n int) {
	t.Helper()
	for range n {
		select {
		case <-rv.arrived:
		case <-time.After(3 * time.Second):
			t.Fatal("webhook not called")
		}
	}
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	for range 300 {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met")
}

func TestSignedDelivery(t *testing.T) {
	w, rv := setup(t, "s3cret", 204)
	w.Enqueue(tr)
	wait(t, rv, 1)
	eventually(t, func() bool { return w.Sent.Load() == 1 })
	req, body := rv.calls[0], rv.bodies[0]
	if got := req.Header.Get("X-Pingboard-Signature"); got != Sign([]byte("s3cret"), body) {
		t.Fatalf("signature %q does not match body", got)
	}
	if Sign([]byte("other"), body) == req.Header.Get("X-Pingboard-Signature") {
		t.Fatal("signature does not depend on the secret")
	}
	var p map[string]any
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatal(err)
	}
	if p["event"] != "state_change" || p["target"] != "api" || p["to"] != "down" {
		t.Fatalf("payload %s", body)
	}
}

func TestUnsignedWhenNoSecret(t *testing.T) {
	w, rv := setup(t, "", 200)
	w.Enqueue(tr)
	wait(t, rv, 1)
	if rv.calls[0].Header.Get("X-Pingboard-Signature") != "" {
		t.Fatal("signed without a secret")
	}
}

func TestRetriesKeepEventID(t *testing.T) {
	w, rv := setup(t, "", 503, 429, 200)
	w.Enqueue(tr)
	wait(t, rv, 3)
	eventually(t, func() bool { return w.Sent.Load() == 1 })
	id := rv.calls[0].Header.Get("X-Pingboard-Event-Id")
	for i, c := range rv.calls {
		if c.Header.Get("X-Pingboard-Event-Id") != id || id == "" {
			t.Fatalf("call %d has a different event id", i)
		}
		if c.Header.Get("X-Pingboard-Attempt") != string(rune('1'+i)) {
			t.Fatalf("attempt header %q", c.Header.Get("X-Pingboard-Attempt"))
		}
	}
}

func TestNoRetryOn4xx(t *testing.T) {
	w, rv := setup(t, "", 400)
	w.Enqueue(tr)
	wait(t, rv, 1)
	eventually(t, func() bool { return w.Failed.Load() == 1 })
	time.Sleep(20 * time.Millisecond)
	rv.mu.Lock()
	defer rv.mu.Unlock()
	if len(rv.calls) != 1 {
		t.Fatalf("400 was retried %d times", len(rv.calls)-1)
	}
}

func TestGivesUpAfterAttempts(t *testing.T) {
	w, rv := setup(t, "", 500)
	w.Enqueue(tr)
	wait(t, rv, 4)
	eventually(t, func() bool { return w.Failed.Load() == 1 })
}

func TestQueueFullDropsInsteadOfBlocking(t *testing.T) {
	w := NewWebhook("http://127.0.0.1:1", nil, time.Second, 2) // never Run: nothing drains
	w.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	done := make(chan struct{})
	go func() {
		for range 5 {
			w.Enqueue(tr)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Enqueue blocked")
	}
	if w.Dropped.Load() != 3 {
		t.Fatalf("dropped %d, want 3", w.Dropped.Load())
	}
}

// RFC 4231 test case 2: checks Sign against a known HMAC-SHA256 value instead
// of against itself.
func TestSignKnownVector(t *testing.T) {
	got := Sign([]byte("Jefe"), []byte("what do ya want for nothing?"))
	want := "sha256=5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
	if got != want {
		t.Fatalf("got %s", got)
	}
}

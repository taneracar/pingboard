// Package notify posts state transitions to a webhook.
package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/taneracar/pingboard/internal/monitor"
)

// Webhook delivers transitions in order from one goroutine. The queue is
// bounded: if the receiver is down for long enough to fill it, new events are
// dropped and counted (a monitor must never block on its own alerting).
type Webhook struct {
	URL      string
	Secret   []byte // optional; signs the body as X-Pingboard-Signature: sha256=<hex>
	Client   *http.Client
	Attempts int           // total tries per event
	Backoff  time.Duration // first retry delay, doubled each time
	Log      *slog.Logger

	queue   chan monitor.Transition
	Sent    atomic.Uint64
	Dropped atomic.Uint64
	Failed  atomic.Uint64
}

// NewWebhook builds a webhook with a queue of the given size.
func NewWebhook(url string, secret []byte, timeout time.Duration, queue int) *Webhook {
	return &Webhook{
		URL: url, Secret: secret,
		Client:   &http.Client{Timeout: timeout},
		Attempts: 4, Backoff: time.Second,
		Log:   slog.Default(),
		queue: make(chan monitor.Transition, queue),
	}
}

// Enqueue never blocks.
func (w *Webhook) Enqueue(t monitor.Transition) {
	select {
	case w.queue <- t:
	default:
		w.Dropped.Add(1)
		w.Log.Warn("webhook queue full, dropping event", "target", t.Target, "to", t.To)
	}
}

// Run delivers until ctx is cancelled.
func (w *Webhook) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case t := <-w.queue:
			if err := w.deliver(ctx, t); err != nil {
				w.Failed.Add(1)
				w.Log.Error("webhook delivery failed", "target", t.Target, "to", t.To, "err", err)
			} else {
				w.Sent.Add(1)
			}
		}
	}
}

// Sign returns the signature header value for body.
func Sign(secret, body []byte) string {
	m := hmac.New(sha256.New, secret)
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

type payload struct {
	Event string `json:"event"`
	monitor.Transition
}

func (w *Webhook) deliver(ctx context.Context, t monitor.Transition) error {
	body, err := json.Marshal(payload{Event: "state_change", Transition: t})
	if err != nil {
		return err
	}
	// The same id on every retry lets the receiver deduplicate.
	id := fmt.Sprintf("%s-%d-%s", t.Target, t.At.UnixNano(), t.To)
	delay := w.Backoff
	var last error
	for attempt := 1; attempt <= max(1, w.Attempts); attempt++ {
		retry, err := w.post(ctx, body, id, attempt)
		if err == nil {
			return nil
		}
		last = err
		if !retry || attempt == w.Attempts {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay *= 2
	}
	return last
}

// post returns whether a failure is worth retrying.
func (w *Webhook) post(ctx context.Context, body []byte, id string, attempt int) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Pingboard-Event-Id", id)
	req.Header.Set("X-Pingboard-Attempt", strconv.Itoa(attempt))
	if len(w.Secret) > 0 {
		req.Header.Set("X-Pingboard-Signature", Sign(w.Secret, body))
	}
	resp, err := w.Client.Do(req)
	if err != nil {
		return true, err
	}
	resp.Body.Close()
	switch {
	case resp.StatusCode < 300:
		return false, nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return true, fmt.Errorf("webhook returned %d", resp.StatusCode)
	default:
		// 4xx other than 429: the receiver rejected the payload; retrying won't help.
		return false, fmt.Errorf("webhook returned %d", resp.StatusCode)
	}
}

// Package probe runs a single HTTP or TCP check.
package probe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/taneracar/pingboard/internal/config"
)

// MaxBody is how much of a response body is read when matching body_contains.
const MaxBody = 64 << 10

// Result is one check outcome.
type Result struct {
	Target  string        `json:"target"`
	At      time.Time     `json:"at"`
	OK      bool          `json:"ok"`
	Latency time.Duration `json:"latency_ns"`
	Status  int           `json:"status,omitempty"`
	Error   string        `json:"error,omitempty"`
}

// Prober checks one target.
type Prober interface {
	Probe(ctx context.Context, t *config.Target) Result
}

// Default handles both kinds.
type Default struct {
	Client *http.Client
	Dialer *net.Dialer
	Now    func() time.Time
}

// New returns a Prober whose HTTP client never follows redirects (a 301 to a
// login page should not count as "up") and never reuses a connection pool
// across probes, so each check measures a fresh connection.
func New() *Default {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DisableKeepAlives = true
	return &Default{
		Client: &http.Client{
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Dialer: &net.Dialer{},
		Now:    time.Now,
	}
}

func (p *Default) Probe(ctx context.Context, t *config.Target) Result {
	ctx, cancel := context.WithTimeout(ctx, t.Timeout.D())
	defer cancel()
	start := p.Now()
	r := Result{Target: t.Name, At: start}
	var err error
	switch t.Kind {
	case config.KindTCP:
		err = p.tcp(ctx, t)
	default:
		r.Status, err = p.http(ctx, t)
	}
	r.Latency = p.Now().Sub(start)
	if err != nil {
		r.Error = classify(ctx, err)
	} else {
		r.OK = true
	}
	return r
}

func (p *Default) tcp(ctx context.Context, t *config.Target) error {
	c, err := p.Dialer.DialContext(ctx, "tcp", t.Addr)
	if err != nil {
		return err
	}
	return c.Close()
}

func (p *Default) http(ctx context.Context, t *config.Target) (int, error) {
	req, err := http.NewRequestWithContext(ctx, t.Method, t.URL, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", "pingboard/1")
	resp, err := p.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var body []byte
	if t.BodyContains != "" {
		body, err = io.ReadAll(io.LimitReader(resp.Body, MaxBody))
		if err != nil {
			return resp.StatusCode, fmt.Errorf("reading body: %w", err)
		}
	}
	if !t.Status.Contains(resp.StatusCode) {
		return resp.StatusCode, fmt.Errorf("status %d not in %s", resp.StatusCode, t.ExpectStatus)
	}
	if t.BodyContains != "" && !bytes.Contains(body, []byte(t.BodyContains)) {
		return resp.StatusCode, fmt.Errorf("body does not contain %q (first %d KiB read)", t.BodyContains, MaxBody>>10)
	}
	return resp.StatusCode, nil
}

// classify turns low-level errors into a short, stable message.
func classify(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return "dns: " + dns.Err
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		var sys *os.SyscallError
		if errors.As(op.Err, &sys) {
			return "connect: " + sys.Err.Error()
		}
		return "connect: " + op.Err.Error()
	}
	return err.Error()
}

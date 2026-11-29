// Package config loads and validates a pingboard target file.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Duration is a time.Duration that reads "30s" style strings from JSON.
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"30s\"")
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// D returns the value as a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Kind is the probe type.
type Kind string

const (
	KindHTTP Kind = "http"
	KindTCP  Kind = "tcp"
)

// Target is one thing to check.
type Target struct {
	Name         string   `json:"name"`
	Kind         Kind     `json:"kind"`
	URL          string   `json:"url,omitempty"`  // http
	Addr         string   `json:"addr,omitempty"` // tcp host:port
	Method       string   `json:"method,omitempty"`
	Interval     Duration `json:"interval"`
	Timeout      Duration `json:"timeout"`
	ExpectStatus string   `json:"expect_status,omitempty"` // e.g. "200-299,304"
	BodyContains string   `json:"body_contains,omitempty"`
	FailAfter    int      `json:"fail_after,omitempty"`    // consecutive failures before DOWN
	RecoverAfter int      `json:"recover_after,omitempty"` // consecutive successes before UP

	Status StatusSet `json:"-"`
}

// Webhook receives state-change notifications.
type Webhook struct {
	URL       string   `json:"url"`
	Timeout   Duration `json:"timeout,omitempty"`
	SecretEnv string   `json:"secret_env,omitempty"` // env var holding the HMAC secret; never the secret itself
}

// Config is the whole file.
type Config struct {
	Listen      string   `json:"listen,omitempty"`
	Concurrency int      `json:"concurrency,omitempty"`
	History     int      `json:"history,omitempty"` // results kept per target
	Webhook     *Webhook `json:"webhook,omitempty"`
	Targets     []Target `json:"targets"`
}

const (
	MinInterval = time.Second
	MaxTargets  = 500
)

// Load reads and validates a config file.
func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Parse(f)
}

// Parse decodes JSON, fills defaults, and validates. Unknown fields are errors
// so a typo like "intervall" fails loudly instead of silently using a default.
func Parse(r io.Reader) (*Config, error) {
	raw, err := io.ReadAll(io.LimitReader(r, 1<<20))
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if dec.More() {
		return nil, errors.New("config: trailing data after JSON object")
	}
	if err := c.normalize(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) normalize() error {
	if c.Listen == "" {
		c.Listen = "127.0.0.1:8080"
	}
	if c.Concurrency == 0 {
		c.Concurrency = 8
	}
	if c.Concurrency < 1 || c.Concurrency > 256 {
		return fmt.Errorf("config: concurrency must be 1..256, got %d", c.Concurrency)
	}
	if c.History == 0 {
		c.History = 120
	}
	if c.History < 1 || c.History > 10000 {
		return fmt.Errorf("config: history must be 1..10000, got %d", c.History)
	}
	if c.Webhook != nil {
		u, err := url.Parse(c.Webhook.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("config: webhook.url must be an http(s) URL")
		}
		if c.Webhook.Timeout == 0 {
			c.Webhook.Timeout = Duration(5 * time.Second)
		}
	}
	if len(c.Targets) == 0 {
		return errors.New("config: at least one target is required")
	}
	if len(c.Targets) > MaxTargets {
		return fmt.Errorf("config: at most %d targets", MaxTargets)
	}
	seen := map[string]bool{}
	var errs []error
	for i := range c.Targets {
		t := &c.Targets[i]
		if err := t.normalize(); err != nil {
			errs = append(errs, fmt.Errorf("targets[%d] %q: %w", i, t.Name, err))
			continue
		}
		if seen[t.Name] {
			errs = append(errs, fmt.Errorf("targets[%d]: duplicate name %q", i, t.Name))
		}
		seen[t.Name] = true
	}
	return errors.Join(errs...)
}

func (t *Target) normalize() error {
	t.Name = strings.TrimSpace(t.Name)
	if t.Name == "" || len(t.Name) > 64 {
		return errors.New("name must be 1..64 characters")
	}
	for _, r := range t.Name {
		if !(r == '-' || r == '_' || r == '.' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
			return errors.New("name may only contain letters, digits, '-', '_' and '.'")
		}
	}
	if t.Interval == 0 {
		t.Interval = Duration(30 * time.Second)
	}
	if t.Timeout == 0 {
		t.Timeout = Duration(5 * time.Second)
	}
	if t.Interval.D() < MinInterval {
		return fmt.Errorf("interval must be at least %s", MinInterval)
	}
	if t.Timeout.D() <= 0 || t.Timeout.D() >= t.Interval.D() {
		return errors.New("timeout must be positive and shorter than interval")
	}
	if t.FailAfter == 0 {
		t.FailAfter = 2
	}
	if t.RecoverAfter == 0 {
		t.RecoverAfter = 1
	}
	if t.FailAfter < 1 || t.FailAfter > 100 || t.RecoverAfter < 1 || t.RecoverAfter > 100 {
		return errors.New("fail_after and recover_after must be 1..100")
	}
	switch t.Kind {
	case KindHTTP, "":
		t.Kind = KindHTTP
		u, err := url.Parse(t.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return errors.New("http target needs an http(s) url")
		}
		if t.Addr != "" {
			return errors.New("http target must not set addr")
		}
		if t.Method == "" {
			t.Method = "GET"
		}
		t.Method = strings.ToUpper(t.Method)
		if t.Method != "GET" && t.Method != "HEAD" {
			return errors.New("method must be GET or HEAD (probes never change state)")
		}
		if t.Method == "HEAD" && t.BodyContains != "" {
			return errors.New("body_contains needs method GET")
		}
		if t.ExpectStatus == "" {
			t.ExpectStatus = "200-299"
		}
		s, err := ParseStatusSet(t.ExpectStatus)
		if err != nil {
			return err
		}
		t.Status = s
	case KindTCP:
		if t.URL != "" || t.BodyContains != "" || t.ExpectStatus != "" || t.Method != "" {
			return errors.New("tcp target only takes addr")
		}
		host, port, err := net.SplitHostPort(t.Addr)
		if err != nil || host == "" {
			return errors.New("tcp target needs addr as host:port")
		}
		if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
			return errors.New("tcp port must be 1..65535")
		}
	default:
		return fmt.Errorf("unknown kind %q (want http or tcp)", t.Kind)
	}
	return nil
}

// StatusSet is a list of inclusive HTTP status ranges.
type StatusSet [][2]int

// ParseStatusSet reads "200-299,304".
func ParseStatusSet(s string) (StatusSet, error) {
	var out StatusSet
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("expect_status %q: empty item", s)
		}
		lo, hi, isRange := strings.Cut(part, "-")
		a, err := parseCode(lo)
		if err != nil {
			return nil, fmt.Errorf("expect_status %q: %w", s, err)
		}
		b := a
		if isRange {
			if b, err = parseCode(hi); err != nil {
				return nil, fmt.Errorf("expect_status %q: %w", s, err)
			}
			if b < a {
				return nil, fmt.Errorf("expect_status %q: range %d-%d is backwards", s, a, b)
			}
		}
		out = append(out, [2]int{a, b})
	}
	return out, nil
}

func parseCode(s string) (int, error) {
	s = strings.TrimSpace(s)
	n, err := strconv.Atoi(s)
	if err != nil || len(s) != 3 || n < 100 || n > 599 {
		return 0, fmt.Errorf("%q is not a status code 100..599", s)
	}
	return n, nil
}

// Contains reports whether code is in the set.
func (s StatusSet) Contains(code int) bool {
	for _, r := range s {
		if code >= r[0] && code <= r[1] {
			return true
		}
	}
	return false
}

package config

import (
	"strings"
	"testing"
	"time"
)

func parse(t *testing.T, s string) (*Config, error) {
	t.Helper()
	return Parse(strings.NewReader(s))
}

func TestDefaults(t *testing.T) {
	c, err := parse(t, `{"targets":[{"name":"api","url":"https://example.com/health"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	tg := c.Targets[0]
	if c.Listen != "127.0.0.1:8080" || c.Concurrency != 8 || c.History != 120 {
		t.Errorf("config defaults wrong: %+v", c)
	}
	if tg.Kind != KindHTTP || tg.Method != "GET" || tg.Interval.D() != 30*time.Second ||
		tg.Timeout.D() != 5*time.Second || tg.FailAfter != 2 || tg.RecoverAfter != 1 || tg.ExpectStatus != "200-299" {
		t.Errorf("target defaults wrong: %+v", tg)
	}
	if !tg.Status.Contains(204) || tg.Status.Contains(301) {
		t.Errorf("default status set should be 2xx only")
	}
}

func TestValidTCPAndWebhook(t *testing.T) {
	c, err := parse(t, `{"webhook":{"url":"https://hooks.example.com/x","secret_env":"PB_SECRET"},
	  "targets":[{"name":"db","kind":"tcp","addr":"db.internal:5432","interval":"10s","timeout":"2s"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if c.Webhook.Timeout.D() != 5*time.Second || c.Webhook.SecretEnv != "PB_SECRET" {
		t.Errorf("webhook: %+v", c.Webhook)
	}
}

func TestInvalid(t *testing.T) {
	cases := map[string]struct{ json, want string }{
		"no targets":       {`{"targets":[]}`, "at least one target"},
		"unknown field":    {`{"targets":[{"name":"a","url":"http://x","intervall":"5s"}]}`, "unknown field"},
		"trailing":         {`{"targets":[{"name":"a","url":"http://x"}]} {}`, "trailing data"},
		"bad url scheme":   {`{"targets":[{"name":"a","url":"ftp://x"}]}`, "http(s) url"},
		"no host":          {`{"targets":[{"name":"a","url":"http://"}]}`, "http(s) url"},
		"dup name":         {`{"targets":[{"name":"a","url":"http://x"},{"name":"a","url":"http://y"}]}`, "duplicate name"},
		"bad name":         {`{"targets":[{"name":"a b","url":"http://x"}]}`, "may only contain"},
		"empty name":       {`{"targets":[{"name":"  ","url":"http://x"}]}`, "name must be"},
		"timeout>=intv":    {`{"targets":[{"name":"a","url":"http://x","interval":"5s","timeout":"5s"}]}`, "shorter than interval"},
		"tiny interval":    {`{"targets":[{"name":"a","url":"http://x","interval":"100ms","timeout":"50ms"}]}`, "at least"},
		"bad duration":     {`{"targets":[{"name":"a","url":"http://x","interval":30}]}`, "duration must be"},
		"post method":      {`{"targets":[{"name":"a","url":"http://x","method":"POST"}]}`, "GET or HEAD"},
		"head with body":   {`{"targets":[{"name":"a","url":"http://x","method":"head","body_contains":"ok"}]}`, "needs method GET"},
		"bad status":       {`{"targets":[{"name":"a","url":"http://x","expect_status":"2xx"}]}`, "not a status code"},
		"tcp no port":      {`{"targets":[{"name":"a","kind":"tcp","addr":"db"}]}`, "host:port"},
		"tcp port range":   {`{"targets":[{"name":"a","kind":"tcp","addr":"db:70000"}]}`, "1..65535"},
		"tcp with url":     {`{"targets":[{"name":"a","kind":"tcp","addr":"db:1","url":"http://x"}]}`, "only takes addr"},
		"http with addr":   {`{"targets":[{"name":"a","url":"http://x","addr":"db:1"}]}`, "must not set addr"},
		"unknown kind":     {`{"targets":[{"name":"a","kind":"icmp","addr":"db:1"}]}`, "unknown kind"},
		"fail_after big":   {`{"targets":[{"name":"a","url":"http://x","fail_after":101}]}`, "1..100"},
		"concurrency":      {`{"concurrency":-1,"targets":[{"name":"a","url":"http://x"}]}`, "concurrency"},
		"webhook scheme":   {`{"webhook":{"url":"file:///etc/passwd"},"targets":[{"name":"a","url":"http://x"}]}`, "webhook.url"},
		"history too big":  {`{"history":20000,"targets":[{"name":"a","url":"http://x"}]}`, "history"},
		"not json":         {`targets: []`, "config:"},
		"reports all errs": {`{"targets":[{"name":"a","url":"ftp://x"},{"name":"b","kind":"tcp"}]}`, `"b"`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parse(t, tc.json)
			if err == nil {
				t.Fatalf("expected error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

func TestStatusSet(t *testing.T) {
	s, err := ParseStatusSet("200-204, 304,418")
	if err != nil {
		t.Fatal(err)
	}
	for code, want := range map[int]bool{199: false, 200: true, 204: true, 205: false, 304: true, 418: true, 500: false} {
		if s.Contains(code) != want {
			t.Errorf("Contains(%d) = %v, want %v", code, !want, want)
		}
	}
	for _, bad := range []string{"", "200,", "299-200", "99", "600", "2000", "abc", "200-", "+200", "20 0"} {
		if _, err := ParseStatusSet(bad); err == nil {
			t.Errorf("ParseStatusSet(%q) should fail", bad)
		}
	}
}

// FuzzParseStatusSet: never panics, and anything accepted is a set of valid,
// ordered ranges whose endpoints are members.
func FuzzParseStatusSet(f *testing.F) {
	for _, s := range []string{"200", "200-299", "200-204,304", "299-200", " 404 ", "1-2", "500-599,100"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		set, err := ParseStatusSet(s)
		if err != nil {
			return
		}
		if len(set) == 0 {
			t.Fatalf("accepted %q but produced empty set", s)
		}
		for _, r := range set {
			if r[0] < 100 || r[1] > 599 || r[0] > r[1] {
				t.Fatalf("accepted %q but range %v is invalid", s, r)
			}
			if !set.Contains(r[0]) || !set.Contains(r[1]) {
				t.Fatalf("endpoints of %v not contained", r)
			}
		}
	})
}

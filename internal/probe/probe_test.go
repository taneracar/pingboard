package probe

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/taneracar/pingboard/internal/config"
)

func httpTarget(t *testing.T, url, extra string) *config.Target {
	t.Helper()
	c, err := config.Parse(strings.NewReader(`{"targets":[{"name":"t","url":"` + url + `","timeout":"300ms"` + extra + `}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return &c.Targets[0]
}

func TestHTTP(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("User-Agent") != "pingboard/1" {
			w.WriteHeader(400)
		}
		w.Write([]byte(`{"status":"healthy"}`))
	})
	mux.HandleFunc("/500", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) })
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/ok", http.StatusFound) })
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("/big", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(strings.Repeat("x", MaxBody)))
		w.Write([]byte("needle"))
	})
	mux.HandleFunc("/head", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			w.WriteHeader(405)
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cases := []struct {
		name, path, extra string
		ok                bool
		status            int
		errHas            string
	}{
		{"ok", "/ok", "", true, 200, ""},
		{"body match", "/ok", `,"body_contains":"healthy"`, true, 200, ""},
		{"body mismatch", "/ok", `,"body_contains":"degraded"`, false, 200, "does not contain"},
		{"5xx", "/500", "", false, 500, "status 500"},
		{"5xx allowed", "/500", `,"expect_status":"500"`, true, 500, ""},
		{"redirect not followed", "/redirect", "", false, 302, "status 302"},
		{"redirect allowed", "/redirect", `,"expect_status":"302"`, true, 302, ""},
		{"timeout", "/slow", "", false, 0, "timeout"},
		{"body past limit not read", "/big", `,"body_contains":"needle"`, false, 200, "64 KiB"},
		{"head", "/head", `,"method":"HEAD"`, true, 200, ""},
	}
	p := New()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := p.Probe(context.Background(), httpTarget(t, srv.URL+tc.path, tc.extra))
			if r.OK != tc.ok || r.Status != tc.status || !strings.Contains(r.Error, tc.errHas) {
				t.Fatalf("got ok=%v status=%d err=%q", r.OK, r.Status, r.Error)
			}
			if r.Target != "t" || r.At.IsZero() || r.Latency <= 0 {
				t.Fatalf("metadata missing: %+v", r)
			}
			if tc.name == "timeout" && r.Latency > time.Second {
				t.Fatalf("timeout not enforced: %s", r.Latency)
			}
		})
	}
}

func tcpTarget(t *testing.T, addr string) *config.Target {
	t.Helper()
	c, err := config.Parse(strings.NewReader(`{"targets":[{"name":"t","kind":"tcp","addr":"` + addr + `","timeout":"500ms"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return &c.Targets[0]
}

func TestTCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	p := New()
	if r := p.Probe(context.Background(), tcpTarget(t, ln.Addr().String())); !r.OK {
		t.Fatalf("open port failed: %+v", r)
	}
	addr := ln.Addr().String()
	ln.Close()
	r := p.Probe(context.Background(), tcpTarget(t, addr))
	if r.OK || r.Error != "connect: connection refused" {
		t.Fatalf("closed port: %+v", r)
	}
}

func TestDNSFailure(t *testing.T) {
	r := New().Probe(context.Background(), httpTarget(t, "http://does-not-exist.invalid/", ""))
	if r.OK || !(strings.HasPrefix(r.Error, "dns:") || r.Error == "timeout") {
		t.Fatalf("got %+v", r)
	}
}

func TestParentCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	r := New().Probe(ctx, httpTarget(t, srv.URL, ""))
	if r.OK || r.Error != "canceled" {
		t.Fatalf("got %+v", r)
	}
}

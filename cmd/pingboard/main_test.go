package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "pingboard.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func runCLI(args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	code := run(context.Background(), args, &out, &errb)
	return code, out.String(), errb.String()
}

func upstream(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/down" {
			w.WriteHeader(503)
			return
		}
		w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestCheckExitCodes(t *testing.T) {
	srv := upstream(t)
	good := writeConfig(t, fmt.Sprintf(`{"targets":[{"name":"home","url":"%s/","body_contains":"ok"}]}`, srv.URL))
	code, out, _ := runCLI("check", "-config", good)
	if code != exitOK || !strings.Contains(out, "1/1 passed") || !strings.Contains(out, "HTTP 200") {
		t.Fatalf("good: code %d\n%s", code, out)
	}

	mixed := writeConfig(t, fmt.Sprintf(`{"targets":[{"name":"home","url":"%s/"},{"name":"broken","url":"%s/down"}]}`, srv.URL, srv.URL))
	code, out, _ = runCLI("check", "-config", mixed)
	if code != exitFailed || !strings.Contains(out, "FAIL") || !strings.Contains(out, "1/2 passed") {
		t.Fatalf("mixed: code %d\n%s", code, out)
	}

	code, out, _ = runCLI("check", "-config", mixed, "-target", "home")
	if code != exitOK || strings.Contains(out, "broken") {
		t.Fatalf("-target: code %d\n%s", code, out)
	}

	code, out, _ = runCLI("check", "-config", mixed, "-json")
	var res struct {
		OK      bool
		Failed  int
		Results []struct{ Target, Error string }
	}
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("json: %v\n%s", err, out)
	}
	if code != exitFailed || res.OK || res.Failed != 1 || res.Results[1].Error != "status 503 not in 200-299" {
		t.Fatalf("json result %+v", res)
	}
}

func TestUsageErrors(t *testing.T) {
	bad := writeConfig(t, `{"targets":[{"name":"x","url":"ftp://nope"}]}`)
	cases := [][]string{
		{},
		{"frobnicate"},
		{"check"},
		{"check", "-config", "/does/not/exist.json"},
		{"check", "-config", bad},
		{"check", "-config", bad, "-retries", "9"},
		{"check", "-nope"},
		{"validate", "-config", bad},
	}
	for _, args := range cases {
		if code, _, _ := runCLI(args...); code != exitUsage {
			t.Errorf("%v: exit %d, want %d", args, code, exitUsage)
		}
	}
	srv := upstream(t)
	cfg := writeConfig(t, fmt.Sprintf(`{"targets":[{"name":"home","url":"%s/"}]}`, srv.URL))
	if code, _, errs := runCLI("check", "-config", cfg, "-target", "ghost"); code != exitUsage || !strings.Contains(errs, "ghost") {
		t.Errorf("unknown -target: %d %s", code, errs)
	}
}

func TestValidateAndVersion(t *testing.T) {
	cfg := writeConfig(t, `{"targets":[{"name":"db","kind":"tcp","addr":"localhost:5432"}]}`)
	code, out, _ := runCLI("validate", "-config", cfg)
	if code != exitOK || !strings.Contains(out, `"interval": "30s"`) || !strings.Contains(out, `"fail_after": 2`) {
		t.Fatalf("validate: %d\n%s", code, out)
	}
	if code, out, _ := runCLI("version"); code != exitOK || !strings.HasPrefix(out, "pingboard ") {
		t.Fatal("version")
	}
}

func freePort(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// End to end: serve against a real upstream, see it go DOWN, deliver a
// webhook, then shut down cleanly on cancel.
func TestServeEndToEnd(t *testing.T) {
	up := upstream(t)
	hooks := make(chan []byte, 10)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b bytes.Buffer
		b.ReadFrom(r.Body)
		hooks <- b.Bytes()
	}))
	defer hook.Close()
	addr := freePort(t)
	cfg := writeConfig(t, fmt.Sprintf(`{"listen":%q,"webhook":{"url":%q},"targets":[
	  {"name":"home","url":"%s/","interval":"1s","timeout":"500ms"},
	  {"name":"broken","url":"%s/down","interval":"1s","timeout":"500ms","fail_after":2}]}`, addr, hook.URL, up.URL, up.URL))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int)
	var errb bytes.Buffer
	go func() { done <- cmdServe(ctx, []string{"-config", cfg}, &errb) }()

	var got map[string]any
	select {
	case b := <-hooks:
		if json.Unmarshal(b, &got) != nil {
			t.Fatalf("hook body %s", b)
		}
	case <-time.After(6 * time.Second):
		cancel()
		t.Fatalf("no webhook; logs:\n%s", errb.String())
	}
	// "home" goes UP first and also notifies; read until we see broken DOWN
	for got["target"] != "broken" {
		select {
		case b := <-hooks:
			json.Unmarshal(b, &got)
		case <-time.After(4 * time.Second):
			cancel()
			t.Fatalf("no DOWN webhook for broken, last %v", got)
		}
	}
	if got["to"] != "down" {
		t.Fatalf("webhook %v", got)
	}
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	var mb bytes.Buffer
	mb.ReadFrom(resp.Body)
	resp.Body.Close()
	if !strings.Contains(mb.String(), `pingboard_up{target="broken",kind="http"} 0`) ||
		!strings.Contains(mb.String(), `pingboard_up{target="home",kind="http"} 1`) {
		t.Fatalf("metrics:\n%s", mb.String())
	}
	cancel()
	select {
	case code := <-done:
		if code != exitOK {
			t.Fatalf("serve exit %d\n%s", code, errb.String())
		}
	case <-time.After(6 * time.Second):
		t.Fatal("serve did not shut down")
	}
	if !strings.Contains(errb.String(), `"msg":"stopped"`) {
		t.Fatalf("logs:\n%s", errb.String())
	}
}

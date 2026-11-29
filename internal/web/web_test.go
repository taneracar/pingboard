package web

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/taneracar/pingboard/internal/config"
	"github.com/taneracar/pingboard/internal/monitor"
	"github.com/taneracar/pingboard/internal/probe"
)

func setup(t *testing.T) *httptest.Server {
	t.Helper()
	c, err := config.Parse(strings.NewReader(`{"targets":[
	  {"name":"api","url":"https://api.example.com/health","fail_after":1},
	  {"name":"db","kind":"tcp","addr":"db.internal:5432"},
	  {"name":"never","url":"https://never.example.com"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	m := monitor.New(c.Targets, 10)
	now := time.Now()
	m.Record(probe.Result{Target: "api", At: now, OK: false, Error: `status 502 <script>alert(1)</script>`})
	m.Record(probe.Result{Target: "db", At: now, OK: true, Latency: 12 * time.Millisecond})
	srv := httptest.NewServer(Handler(m, func() map[string]uint64 {
		return map[string]uint64{"pingboard_webhook_sent_total": 7}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, url string) (*http.Response, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

func TestStatusPage(t *testing.T) {
	srv := setup(t)
	resp, body := get(t, srv.URL+"/")
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/html") {
		t.Fatalf("status %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if resp.Header.Get("Content-Security-Policy") == "" {
		t.Fatal("no CSP")
	}
	for _, want := range []string{"<title>(1 down) pingboard</title>", "1 target(s) down", "api", "db.internal:5432",
		`class="state down"`, `class="state up"`, `class="state unknown"`, "12 ms", "100.0%"} {
		if !strings.Contains(body, want) {
			t.Errorf("page missing %q", want)
		}
	}
	if strings.Contains(body, "<script>") || !strings.Contains(body, "&lt;script&gt;") {
		t.Fatal("error text not escaped")
	}
	if r, _ := get(t, srv.URL+"/nope"); r.StatusCode != 404 {
		t.Fatalf("unknown path %d", r.StatusCode)
	}
}

func TestAPI(t *testing.T) {
	srv := setup(t)
	_, body := get(t, srv.URL+"/api/status")
	var list struct{ Targets []monitor.Snapshot }
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Targets) != 3 || list.Targets[0].Name != "api" || list.Targets[0].State != monitor.Down {
		t.Fatalf("list %+v", list.Targets)
	}
	if list.Targets[1].Recent != nil {
		t.Fatal("list should omit recent results")
	}
	_, body = get(t, srv.URL+"/api/targets/db")
	var one monitor.Snapshot
	json.Unmarshal([]byte(body), &one)
	if one.Name != "db" || len(one.Recent) != 1 {
		t.Fatalf("detail %+v", one)
	}
	if r, _ := get(t, srv.URL+"/api/targets/missing"); r.StatusCode != 404 {
		t.Fatalf("missing target %d", r.StatusCode)
	}
	if r, b := get(t, srv.URL+"/healthz"); r.StatusCode != 200 || b != "ok\n" {
		t.Fatal("healthz")
	}
	resp, err := http.Post(srv.URL+"/api/status", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST got %d", resp.StatusCode)
	}
}

func TestMetrics(t *testing.T) {
	srv := setup(t)
	resp, body := get(t, srv.URL+"/metrics")
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain; version=0.0.4") {
		t.Fatal("content type")
	}
	for _, want := range []string{
		"# TYPE pingboard_up gauge",
		`pingboard_up{target="api",kind="http"} 0`,
		`pingboard_up{target="db",kind="tcp"} 1`,
		`pingboard_up{target="never",kind="http"} -1`,
		`pingboard_checks_total{target="api"} 1`,
		`pingboard_check_failures_total{target="api"} 1`,
		`pingboard_last_latency_seconds{target="db"} 0.012`,
		"pingboard_webhook_sent_total 7",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
	if strings.Contains(body, `pingboard_last_latency_seconds{target="never"}`) {
		t.Error("latency emitted for a target with no checks")
	}
	// every sample line belongs to a declared metric
	declared := map[string]bool{}
	for line := range strings.SplitSeq(strings.TrimSpace(body), "\n") {
		if name, ok := strings.CutPrefix(line, "# TYPE "); ok {
			declared[strings.Fields(name)[0]] = true
		} else if !strings.HasPrefix(line, "#") {
			name := strings.FieldsFunc(line, func(r rune) bool { return r == '{' || r == ' ' })[0]
			if !declared[name] {
				t.Errorf("sample %q has no TYPE line", line)
			}
		}
	}
}

func TestLabelEscaping(t *testing.T) {
	if got := label("a\"b\\c\nd"); got != `"a\"b\\c\nd"` {
		t.Fatalf("got %s", got)
	}
}

// Package web serves the status page, JSON API and Prometheus metrics.
package web

import (
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/taneracar/pingboard/internal/monitor"
)

//go:embed status.html
var files embed.FS

var page = template.Must(template.New("status.html").Funcs(template.FuncMap{
	"ms": func(d time.Duration) string {
		if d == 0 {
			return "–"
		}
		return fmt.Sprintf("%.0f ms", float64(d)/float64(time.Millisecond))
	},
	"pct": func(f float64) string {
		if f < 0 {
			return "–"
		}
		return fmt.Sprintf("%.1f%%", f*100)
	},
	"ago": func(t time.Time) string {
		if t.IsZero() {
			return "never"
		}
		return time.Since(t).Round(time.Second).String() + " ago"
	},
}).ParseFS(files, "status.html"))

// Counters exposes extra numbers for /metrics (e.g. webhook stats).
type Counters func() map[string]uint64

// Handler builds the HTTP mux.
func Handler(m *monitor.Monitor, extra Counters) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		snaps := m.Snapshot()
		down := 0
		for _, s := range snaps {
			if s.State == monitor.Down {
				down++
			}
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'")
		if err := page.Execute(w, map[string]any{"Targets": snaps, "Down": down, "Now": time.Now()}); err != nil {
			http.Error(w, "render failed", http.StatusInternalServerError)
		}
	})
	mux.HandleFunc("GET /api/status", func(w http.ResponseWriter, r *http.Request) {
		snaps := m.Snapshot()
		for i := range snaps {
			snaps[i].Recent = nil // keep the list response small
		}
		writeJSON(w, http.StatusOK, map[string]any{"targets": snaps})
	})
	mux.HandleFunc("GET /api/targets/{name}", func(w http.ResponseWriter, r *http.Request) {
		s, ok := m.Get(r.PathValue("name"))
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown target"})
			return
		}
		writeJSON(w, http.StatusOK, s)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		WriteMetrics(w, m.Snapshot(), extra)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

// WriteMetrics writes Prometheus text exposition format by hand (no client
// library dependency).
func WriteMetrics(w io.Writer, snaps []monitor.Snapshot, extra Counters) {
	metric := func(name, typ, help string) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
	}
	metric("pingboard_up", "gauge", "1 if the target is up, 0 if down, -1 if unknown.")
	for _, s := range snaps {
		v := -1
		switch s.State {
		case monitor.Up:
			v = 1
		case monitor.Down:
			v = 0
		}
		fmt.Fprintf(w, "pingboard_up{target=%s,kind=%s} %d\n", label(s.Name), label(string(s.Kind)), v)
	}
	metric("pingboard_checks_total", "counter", "Checks run.")
	for _, s := range snaps {
		fmt.Fprintf(w, "pingboard_checks_total{target=%s} %d\n", label(s.Name), s.Checks)
	}
	metric("pingboard_check_failures_total", "counter", "Checks that failed.")
	for _, s := range snaps {
		fmt.Fprintf(w, "pingboard_check_failures_total{target=%s} %d\n", label(s.Name), s.Failures)
	}
	metric("pingboard_transitions_total", "counter", "State changes.")
	for _, s := range snaps {
		fmt.Fprintf(w, "pingboard_transitions_total{target=%s} %d\n", label(s.Name), s.Transitions)
	}
	metric("pingboard_last_latency_seconds", "gauge", "Latency of the most recent check.")
	for _, s := range snaps {
		if s.Last != nil {
			fmt.Fprintf(w, "pingboard_last_latency_seconds{target=%s} %g\n", label(s.Name), s.Last.Latency.Seconds())
		}
	}
	if extra != nil {
		c := extra()
		keys := make([]string, 0, len(c))
		for k := range c {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			metric(k, "counter", "Notifier counter.")
			fmt.Fprintf(w, "%s %d\n", k, c[k])
		}
	}
}

// label quotes and escapes a Prometheus label value.
func label(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return `"` + r.Replace(s) + `"`
}

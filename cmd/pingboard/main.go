// Command pingboard checks HTTP and TCP endpoints, either once (for CI and
// deploy scripts) or continuously behind a status page.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/taneracar/pingboard/internal/config"
	"github.com/taneracar/pingboard/internal/monitor"
	"github.com/taneracar/pingboard/internal/notify"
	"github.com/taneracar/pingboard/internal/probe"
	"github.com/taneracar/pingboard/internal/scheduler"
	"github.com/taneracar/pingboard/internal/web"
)

var version = "dev"

// Exit codes for `check`.
const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return exitUsage
	}
	switch args[0] {
	case "check":
		return cmdCheck(ctx, args[1:], stdout, stderr)
	case "serve":
		return cmdServe(ctx, args[1:], stderr)
	case "validate":
		return cmdValidate(args[1:], stdout, stderr)
	case "version", "--version":
		fmt.Fprintln(stdout, "pingboard", version)
		return exitOK
	case "help", "-h", "--help":
		usage(stdout)
		return exitOK
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n", args[0])
		usage(stderr)
		return exitUsage
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: pingboard <command> [flags]

commands:
  check     run every target once; exit 0 if all pass, 1 if any fail, 2 on bad config
  serve     check continuously and serve a status page, /api/status and /metrics
  validate  parse the config and print the normalized targets
  version   print the version

run "pingboard <command> -h" for flags
`)
}

func loadConfig(fs *flag.FlagSet, path string, stderr io.Writer) (*config.Config, bool) {
	if path == "" {
		fmt.Fprintln(stderr, "missing -config")
		fs.Usage()
		return nil, false
	}
	cfg, err := config.Load(path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return nil, false
	}
	return cfg, true
}

func cmdValidate(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", "", "path to the JSON config")
	if fs.Parse(args) != nil {
		return exitUsage
	}
	cfg, ok := loadConfig(fs, *path, stderr)
	if !ok {
		return exitUsage
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	enc.Encode(cfg)
	return exitOK
}

func cmdCheck(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("check", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", "", "path to the JSON config")
	asJSON := fs.Bool("json", false, "print results as JSON")
	retries := fs.Int("retries", 0, "extra attempts for a failing target (0-5)")
	only := fs.String("target", "", "check only the target with this name")
	if fs.Parse(args) != nil {
		return exitUsage
	}
	if *retries < 0 || *retries > 5 {
		fmt.Fprintln(stderr, "-retries must be 0..5")
		return exitUsage
	}
	cfg, ok := loadConfig(fs, *path, stderr)
	if !ok {
		return exitUsage
	}
	targets := cfg.Targets
	if *only != "" {
		targets = nil
		for _, t := range cfg.Targets {
			if t.Name == *only {
				targets = append(targets, t)
			}
		}
		if len(targets) == 0 {
			fmt.Fprintf(stderr, "no target named %q\n", *only)
			return exitUsage
		}
	}
	results := scheduler.CheckOnce(ctx, probe.New(), targets, cfg.Concurrency, *retries)
	failed := 0
	for _, r := range results {
		if !r.OK {
			failed++
		}
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		enc.Encode(map[string]any{"ok": failed == 0, "failed": failed, "results": results})
	} else {
		tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "TARGET\tRESULT\tLATENCY\tDETAIL")
		for _, r := range results {
			res, detail := "ok", ""
			if !r.OK {
				res, detail = "FAIL", r.Error
			} else if r.Status != 0 {
				detail = fmt.Sprintf("HTTP %d", r.Status)
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", r.Target, res, r.Latency.Round(time.Millisecond), detail)
		}
		tw.Flush()
		fmt.Fprintf(stdout, "\n%d/%d passed\n", len(results)-failed, len(results))
	}
	if ctx.Err() != nil {
		return exitFailed
	}
	if failed > 0 {
		return exitFailed
	}
	return exitOK
}

func cmdServe(ctx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", "", "path to the JSON config")
	listen := fs.String("listen", "", "override the listen address from the config")
	if fs.Parse(args) != nil {
		return exitUsage
	}
	cfg, ok := loadConfig(fs, *path, stderr)
	if !ok {
		return exitUsage
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	log := slog.New(slog.NewJSONHandler(stderr, nil))
	mon := monitor.New(cfg.Targets, cfg.History)

	var hook *notify.Webhook
	if cfg.Webhook != nil {
		var secret []byte
		if cfg.Webhook.SecretEnv != "" {
			secret = []byte(os.Getenv(cfg.Webhook.SecretEnv))
			if len(secret) == 0 {
				fmt.Fprintf(stderr, "webhook.secret_env %s is empty\n", cfg.Webhook.SecretEnv)
				return exitUsage
			}
		}
		hook = notify.NewWebhook(cfg.Webhook.URL, secret, cfg.Webhook.Timeout.D(), 256)
		hook.Log = log
	}
	extra := func() map[string]uint64 {
		if hook == nil {
			return nil
		}
		return map[string]uint64{
			"pingboard_webhook_sent_total":    hook.Sent.Load(),
			"pingboard_webhook_failed_total":  hook.Failed.Load(),
			"pingboard_webhook_dropped_total": hook.Dropped.Load(),
		}
	}

	sched := &scheduler.Scheduler{
		Prober: probe.New(), Monitor: mon, Targets: cfg.Targets, Concurrency: cfg.Concurrency,
		OnTransition: func(t monitor.Transition) {
			log.Info("state change", "target", t.Target, "from", t.From, "to", t.To, "error", t.Result.Error)
			if hook != nil {
				hook.Enqueue(t)
			}
		},
	}
	srv := &http.Server{
		Addr: cfg.Listen, Handler: web.Handler(mon, extra),
		ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second,
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { sched.Run(ctx); close(done) }()
	if hook != nil {
		go hook.Run(ctx)
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("serving", "addr", cfg.Listen, "targets", len(cfg.Targets), "version", version)

	code := exitOK
	select {
	case <-ctx.Done():
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err)
			code = exitFailed
		}
	}
	cancel()
	shutdownCtx, c2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer c2()
	srv.Shutdown(shutdownCtx)
	<-done
	log.Info("stopped")
	return code
}

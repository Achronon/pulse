package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Achronon/pulse/server/internal/api"
	"github.com/Achronon/pulse/server/internal/metrics"
	"github.com/Achronon/pulse/server/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestParseTokensRejectsEmptyProject(t *testing.T) {
	// Valid: empera:tok-emp, ops:tok-ops. Rejected: ":bad" (empty project),
	// "badproj:" (empty token), "noColon" (no separator).
	got := parseTokens("empera:tok-emp, ops:tok-ops , :bad , noColon , badproj: ")

	if len(got) != 2 {
		t.Fatalf("got %d valid tokens, want 2: %#v", len(got), got)
	}
	if got["tok-emp"] != "empera" || got["tok-ops"] != "ops" {
		t.Errorf("unexpected mapping: %#v", got)
	}
	if _, ok := got["bad"]; ok {
		t.Error("empty-project token must be rejected (no wildcard via PULSE_TOKENS)")
	}
	for tok, proj := range got {
		if proj == "" {
			t.Errorf("token %q stored with empty (wildcard) project", tok)
		}
	}
}

func TestNewJSONLoggerEmitsStructuredJSON(t *testing.T) {
	var buf bytes.Buffer
	logger := newJSONLogger(&buf)
	logger.Info("pulse listening", "addr", ":8080")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("expected valid JSON log line, got %q: %v", buf.String(), err)
	}
	if entry["msg"] != "pulse listening" || entry["level"] != "INFO" || entry["addr"] != ":8080" {
		t.Errorf("unexpected JSON log fields: %#v", entry)
	}
}

func TestNewHandlerRequestIDMetricsAndQuietScrapes(t *testing.T) {
	var logBuf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(newJSONLogger(&logBuf))
	t.Cleanup(func() { slog.SetDefault(prev) })

	st, err := store.Open(filepath.Join(t.TempDir(), "pulse.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	reg := prometheus.NewRegistry()
	reg.MustRegister(metrics.NewCollector(st))

	auth := api.NewAuthenticator("top-secret-token", nil)
	ts := httptest.NewServer(newHandler(st, auth, false, reg, metrics.NewServer(reg, "abc123")))
	t.Cleanup(ts.Close)

	// 1. Check-in failure emits pulse_monitor_failing=1 and logs JSON
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/checkin/backup-job", strings.NewReader(`{"status":"fail","project":"ops"}`))
	req.Header.Set("Authorization", "Bearer top-secret-token")
	req.Header.Set("X-Request-ID", "trace-backup-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("checkin status = %d, want 204", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Request-ID"); got != "trace-backup-1" {
		t.Fatalf("checkin X-Request-ID = %q, want trace-backup-1", got)
	}
	if logBuf.Len() == 0 {
		t.Fatal("expected JSON log line for checkin")
	}
	if strings.Contains(logBuf.String(), "top-secret-token") {
		t.Fatalf("token leaked into log: %s", logBuf.String())
	}

	// 2. 200 OK /healthz and /metrics stay quiet and carry X-Request-ID
	logBuf.Reset()
	for _, path := range []string{"/healthz", "/metrics"} {
		r, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", path, r.StatusCode)
		}
		if r.Header.Get("X-Request-ID") == "" {
			t.Fatalf("%s missing X-Request-ID", path)
		}
		if path == "/metrics" && !strings.Contains(string(body), `pulse_monitor_failing{monitor="backup-job",project="ops"} 1`) {
			t.Fatalf("/metrics missing pulse_monitor_failing=1:\n%s", string(body))
		}
		if path == "/metrics" && !strings.Contains(string(body), `pulse_build_info{revision="abc123"} 1`) {
			t.Fatalf("/metrics does not report the revision:\n%s", string(body))
		}
	}
	if logBuf.Len() != 0 {
		t.Fatalf("200 /healthz and /metrics should stay quiet, got: %s", logBuf.String())
	}
}

func TestSweepNamesExpiredMonitorsAndRecordsSuccess(t *testing.T) {
	var logBuf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(newJSONLogger(&logBuf))
	t.Cleanup(func() { slog.SetDefault(prev) })

	st, err := store.Open(filepath.Join(t.TempDir(), "pulse.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Apply("stale-job", store.Scope{Project: "ops"}, store.CheckIn{Status: store.StatusRegister, Project: "ops"}); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	own := metrics.NewServer(reg, "test")
	hasLine := func(want string) bool {
		rec := httptest.NewRecorder()
		promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return strings.Contains(rec.Body.String(), "\n"+want+"\n")
	}

	// Exported as 0 before the first success, so the alert also covers a server whose
	// sweep never works.
	if !hasLine("pulse_last_successful_sweep_timestamp_seconds 0") {
		t.Error("sweep time is not 0 before the first sweep")
	}
	sweep(st, -time.Second, own) // a negative TTL makes the monitor stale at once
	if hasLine("pulse_last_successful_sweep_timestamp_seconds 0") {
		t.Error("a successful sweep did not set the time")
	}
	if !strings.Contains(logBuf.String(), `"slug":"stale-job","project":"ops"`) {
		t.Errorf("log does not name the expired monitor: %s", logBuf.String())
	}
	if !hasLine("pulse_monitors_expired_total 1") {
		t.Error("the expired monitor was not counted")
	}

	// A failed sweep must leave the time alone and say so.
	_ = st.Close()
	own.Swept(0, time.Unix(1000, 0))
	logBuf.Reset()
	sweep(st, time.Hour, own)
	if !hasLine("pulse_last_successful_sweep_timestamp_seconds 1000") {
		t.Error("a failed sweep moved the time")
	}
	if !strings.Contains(logBuf.String(), "expiry sweep failed") {
		t.Errorf("failed sweep was not logged: %s", logBuf.String())
	}
}

// A typo in PULSE_TTL must not turn into a TTL of zero, which would expire monitors.
func TestEnvDurationFallsBackOnABadValue(t *testing.T) {
	const def = 30 * 24 * time.Hour
	for value, want := range map[string]time.Duration{"": def, "30 days": def, "720": def, "48h": 48 * time.Hour} {
		t.Setenv("PULSE_TTL", value)
		if got := envDuration("PULSE_TTL", def); got != want {
			t.Errorf("PULSE_TTL=%q: %v, want %v", value, got, want)
		}
	}
}

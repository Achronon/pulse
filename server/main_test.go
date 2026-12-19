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

	"github.com/Achronon/pulse/server/internal/api"
	"github.com/Achronon/pulse/server/internal/metrics"
	"github.com/Achronon/pulse/server/internal/store"
	"github.com/prometheus/client_golang/prometheus"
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
	ts := httptest.NewServer(newHandler(st, auth, false, reg))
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
	}
	if logBuf.Len() != 0 {
		t.Fatalf("200 /healthz and /metrics should stay quiet, got: %s", logBuf.String())
	}
}

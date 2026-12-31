package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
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
	s := api.New(st, auth, false, metrics.NewServer(reg, "abc123"))
	ts := httptest.NewServer(newHandler(s, reg, nil))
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

	// 2. Successful probes and scrapes stay quiet and carry X-Request-ID.
	logBuf.Reset()
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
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
		t.Fatalf("successful probes and scrapes should stay quiet, got: %s", logBuf.String())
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

func TestParseDuration(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Duration
		ok    bool
	}{
		{"0", 0, true},
		{"-", 0, false},
		{"-1m.5s", -time.Minute - 500*time.Millisecond, true},
		{"1us2µs3μs", 6 * time.Microsecond, true},
		{"9223372036854775806ns1ns", math.MaxInt64, true},
		{"9223372036854775807ns1ns", 0, false},
		{"-9223372036854775807ns1ns", math.MinInt64, true},
		{"-9223372036854775808ns1ns", 0, false},
	} {
		if got, ok := parseDuration(tc.value); got != tc.want || ok != tc.ok {
			t.Errorf("parseDuration(%q) = %v, %t, want %v, %t", tc.value, got, ok, tc.want, tc.ok)
		}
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

func TestShutdownDurations(t *testing.T) {
	for _, tc := range []struct {
		drain, timeout         string
		wantDrain, wantTimeout time.Duration
	}{
		{"", "", 0, 10 * time.Second},
		{"5s", "15s", 5 * time.Second, 15 * time.Second},
		{"1m0.5s", "+2s250ms", time.Minute + 500*time.Millisecond, 2250 * time.Millisecond},
		{"0s", "250ms", 0, 250 * time.Millisecond},
		{"5m", "5m", 5 * time.Minute, 5 * time.Minute},
		{"invalid", "invalid", 0, 10 * time.Second},
		{"-1s", "0s", 0, 10 * time.Second},
		{"5m1s", "-1s", 0, 10 * time.Second},
		{"1s", "24h", time.Second, 10 * time.Second},
		{"9223372036854775808ns9223372036854775808ns100ms", "9223372036854775808ns9223372036854775808ns1ns", 0, 10 * time.Second},
		{"9223372036854775807ns1ns9223372036854775808ns1s", "1s-500ms", 0, 10 * time.Second},
	} {
		t.Setenv("PULSE_SHUTDOWN_DRAIN", tc.drain)
		t.Setenv("PULSE_SHUTDOWN_TIMEOUT", tc.timeout)
		if d, timeout := shutdownDurations(); d != tc.wantDrain || timeout != tc.wantTimeout {
			t.Errorf("drain=%q timeout=%q: got %v, %v, want %v, %v", tc.drain, tc.timeout, d, timeout, tc.wantDrain, tc.wantTimeout)
		}
	}
}

// Signal exactly when Shutdown stops accepting connections, without guessing
// when the drain timer will fire under -race.
type testListener struct {
	net.Listener
	closed chan struct{}
}

func (ln *testListener) Close() error {
	err := ln.Listener.Close()
	close(ln.closed)
	return err
}

func startPulse(t *testing.T, drain, timeout string) (*testListener, context.CancelFunc, <-chan error) {
	t.Helper()
	t.Setenv("PULSE_DB", filepath.Join(t.TempDir(), "pulse.db"))
	t.Setenv("PULSE_TOKEN", "secret")
	t.Setenv("PULSE_TOKENS", "")
	t.Setenv("PULSE_SHUTDOWN_DRAIN", drain)
	t.Setenv("PULSE_SHUTDOWN_TIMEOUT", timeout)
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := &testListener{raw, make(chan struct{})}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- serve(ctx, ln)
	}()
	t.Cleanup(func() {
		stop()
		raw.Close()
		<-done
	})
	return ln, stop, done
}

const checkinBody = `{"status":"ok"}`

// Wait for 100 Continue to prove the authenticated handler has started reading
// the body. The test can then hold it open across shutdown.
func startCheckin(t *testing.T, addr string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err = fmt.Fprintf(conn, "POST /v1/checkin/job HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer secret\r\nExpect: 100-continue\r\nContent-Length: %d\r\n\r\n", addr, len(checkinBody))
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	readStatus(t, reader, http.StatusContinue)
	return conn, reader
}

func readStatus(t *testing.T, reader *bufio.Reader, want int) {
	t.Helper()
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("check-in: got %d, want %d", resp.StatusCode, want)
	}
}

func TestGracefulShutdownPreservesCheckins(t *testing.T) {
	const drain = 500 * time.Millisecond
	ln, stop, done := startPulse(t, drain.String(), "2s")
	addr := ln.Addr().String()
	// Keep the probes and tail requests on one connection. An unused
	// speculative dial can keep Shutdown waiting for the header timeout.
	client := &http.Client{
		Transport: &http.Transport{MaxConnsPerHost: 1},
		Timeout:   3 * time.Second,
	}
	defer client.CloseIdleConnections()
	request := func(method, path string, want int) {
		t.Helper()
		var body io.Reader
		if method == http.MethodPost {
			body = strings.NewReader(checkinBody)
		}
		req, err := http.NewRequest(method, "http://"+addr+path, body)
		if err != nil {
			t.Fatal(err)
		}
		if method == http.MethodPost {
			req.Header.Set("Authorization", "Bearer secret")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != want {
			t.Fatalf("%s: got %d, want %d", path, resp.StatusCode, want)
		}
	}

	request(http.MethodGet, "/readyz", http.StatusOK)
	conn, reader := startCheckin(t, addr)
	start := time.Now()
	stop() // same cancellation as SIGTERM/SIGINT
	request(http.MethodGet, "/readyz", http.StatusServiceUnavailable)
	request(http.MethodGet, "/healthz", http.StatusOK)
	const tail = 8
	for range tail {
		request(http.MethodPost, "/v1/checkin/job", http.StatusNoContent)
	}
	select {
	case <-ln.closed:
		if elapsed := time.Since(start); elapsed < drain {
			t.Fatalf("listener closed after %v, before %v drain", elapsed, drain)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("listener still open after drain")
	}

	// Finish the original request only after Shutdown closed the listener.
	if _, err := io.WriteString(conn, checkinBody); err != nil {
		t.Fatal(err)
	}
	readStatus(t, reader, http.StatusNoContent)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(env("PULSE_DB", ""))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m, ok, err := st.Get("job")
	if err != nil || !ok || m.RunsOK != tail+1 {
		t.Fatalf("reopened store: runs=%d, want %d, found=%t, err=%v", m.RunsOK, tail+1, ok, err)
	}
}

func TestShutdownTimeoutClosesStalledCheckin(t *testing.T) {
	ln, stop, done := startPulse(t, "", "50ms")
	_, reader := startCheckin(t, ln.Addr().String())
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("shutdown error = %v, want deadline exceeded", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not enforce timeout")
	}
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("stalled connection: got %v, want EOF", err)
	}
}

func TestServeReturnsOnListenerError(t *testing.T) {
	ln, _, done := startPulse(t, "", "")
	// Leave the parent context live so serve must stop the expiry loop itself.
	if err := ln.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("serve error = %v, want closed listener", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not return after listener failure")
	}
}

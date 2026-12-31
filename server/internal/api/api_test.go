package api

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Achronon/pulse/server/internal/metrics"
	"github.com/Achronon/pulse/server/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func newTestServer(t *testing.T, auth *Authenticator, allowUnauth bool) (*httptest.Server, *store.Store) {
	t.Helper()
	ts, st, _ := newTestServerWithMetrics(t, auth, allowUnauth)
	return ts, st
}

func newTestServerWithMetrics(t *testing.T, auth *Authenticator, allowUnauth bool) (*httptest.Server, *store.Store, *prometheus.Registry) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "pulse.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	reg := prometheus.NewRegistry()
	mux := http.NewServeMux()
	New(st, auth, allowUnauth, metrics.NewServer(reg, "test")).RegisterRoutes(mux, nil)
	ts := httptest.NewServer(RequestLogging(mux))
	t.Cleanup(ts.Close)
	return ts, st, reg
}

func post(t *testing.T, ts *httptest.Server, slug, token, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/checkin/"+slug, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestCheckinRequiresAuth(t *testing.T) {
	ts, _ := newTestServer(t, NewAuthenticator("secret", nil), false)
	resp := post(t, ts, "job", "", `{"status":"ok"}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", resp.StatusCode)
	}
}

func TestCheckinWrongToken(t *testing.T) {
	ts, _ := newTestServer(t, NewAuthenticator("secret", nil), false)
	resp := post(t, ts, "job", "nope", `{"status":"ok"}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", resp.StatusCode)
	}
}

func TestCheckinOK(t *testing.T) {
	ts, st := newTestServer(t, NewAuthenticator("secret", nil), false)
	resp := post(t, ts, "job", "secret", `{"status":"ok","project":"empera","interval_seconds":300,"duration_seconds":2}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}
	m, found, err := st.Get("job")
	if err != nil || !found {
		t.Fatalf("monitor not stored: found=%v err=%v", found, err)
	}
	if m.RunsOK != 1 || m.Project != "empera" || m.LastDuration != 2 {
		t.Errorf("unexpected state: %+v", m)
	}
}

func TestCheckinSeverityAndCompatibilityDefault(t *testing.T) {
	ts, st := newTestServer(t, NewAuthenticator("secret", nil), false)
	resp := post(t, ts, "critical-job", "secret", `{"status":"register","project":"p","severity":"critical"}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("critical registration status = %d, want 204", resp.StatusCode)
	}
	m, found, err := st.Get("critical-job")
	if err != nil || !found || m.Severity != store.SeverityCritical {
		t.Fatalf("critical registration state: found=%v err=%v monitor=%+v", found, err, m)
	}

	resp = post(t, ts, "critical-job", "secret", `{"status":"ok"}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("bare ping status = %d, want 204", resp.StatusCode)
	}
	if m, _, _ = st.Get("critical-job"); m.Severity != store.SeverityCritical {
		t.Errorf("bare ping changed severity to %q", m.Severity)
	}

	resp = post(t, ts, "default-job", "secret", `{"status":"register"}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("default registration status = %d, want 204", resp.StatusCode)
	}
	if m, _, _ = st.Get("default-job"); m.Severity != store.SeverityWarning {
		t.Errorf("default severity = %q, want %q", m.Severity, store.SeverityWarning)
	}
}

func TestCheckinRejectsInvalidSeverityWithoutMutation(t *testing.T) {
	ts, st := newTestServer(t, NewAuthenticator("secret", nil), false)
	resp := post(t, ts, "job", "secret", `{"status":"register","project":"p","severity":"URGENT!!"}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	if _, found, _ := st.Get("job"); found {
		t.Fatal("invalid severity mutated the monitor")
	}
}

func TestScopedTokenForcesProject(t *testing.T) {
	// token scoped to project "empera"; request claims "evil" — must be overridden.
	ts, st := newTestServer(t, NewAuthenticator("", map[string]string{"tok-emp": "empera"}), false)
	resp := post(t, ts, "job", "tok-emp", `{"status":"ok","project":"evil","interval_seconds":60}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}
	m, _, _ := st.Get("job")
	if m.Project != "empera" {
		t.Errorf("project = %q, want empera (scoped token must win)", m.Project)
	}
}

func TestCheckinRejectsBadInput(t *testing.T) {
	ts, _ := newTestServer(t, NewAuthenticator("secret", nil), false)
	cases := []struct {
		name, slug, body string
	}{
		{"bad slug", "BAD SLUG", `{"status":"ok"}`},
		{"bad status", "job", `{"status":"bogus"}`},
		{"bad json", "job", `{not json`},
		{"unknown field", "job", `{"status":"ok","wat":1}`},
		{"trailing data", "job", `{"status":"ok"} garbage`},
		{"two objects", "job", `{"status":"ok"}{"status":"fail"}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			resp := post(t, ts, c.slug, "secret", c.body)
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
}

func TestAuthDisabledBypassesOnlyWhenAllowed(t *testing.T) {
	// No tokens + allowUnauth=true (explicit dev opt-in) => check-ins accepted.
	ts, st := newTestServer(t, NewAuthenticator("", nil), true)
	resp := post(t, ts, "job", "", `{"status":"ok","project":"dev","interval_seconds":60}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204 (auth disabled, explicitly allowed)", resp.StatusCode)
	}
	if m, found, _ := st.Get("job"); !found || m.Project != "dev" {
		t.Errorf("unexpected state: found=%v %+v", found, m)
	}
}

func TestNoTokenFailsClosedByDefault(t *testing.T) {
	// No tokens + allowUnauth=false (default) => endpoint must reject, not fail open.
	ts, _ := newTestServer(t, NewAuthenticator("", nil), false)
	resp := post(t, ts, "job", "", `{"status":"ok","interval_seconds":60}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 (must fail closed on missing token)", resp.StatusCode)
	}
}

func captureJSONLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func parseLogLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("invalid json log line %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func TestRequestIDGenerationEchoAndBounds(t *testing.T) {
	ts, _ := newTestServer(t, NewAuthenticator("secret", nil), false)

	t.Run("generates when absent", func(t *testing.T) {
		resp, err := http.Get(ts.URL + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		id := resp.Header.Get("X-Request-ID")
		if !validRequestID(id) {
			t.Fatalf("generated X-Request-ID %q invalid", id)
		}
	})

	t.Run("echoes bounded printable ASCII", func(t *testing.T) {
		want := strings.Repeat("a", 64)
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
		req.Header.Set("X-Request-ID", want)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if got := resp.Header.Get("X-Request-ID"); got != want {
			t.Fatalf("X-Request-ID = %q, want %q", got, want)
		}
	})

	t.Run("rejects oversized or control chars and replaces", func(t *testing.T) {
		badIDs := []string{
			strings.Repeat("x", 65),
			"has space",
			"has\ttab",
			"non-ascii-\xc3\xa9",
			"   ",
		}
		for _, bad := range badIDs {
			req, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
			req.Header.Set("X-Request-ID", bad)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			got := resp.Header.Get("X-Request-ID")
			if got == bad || !validRequestID(got) {
				t.Fatalf("bad X-Request-ID %q was not safely replaced (got %q)", bad, got)
			}
		}
	})
}

func TestStructuredAccessAndErrorLogging(t *testing.T) {
	buf := captureJSONLogs(t)
	auth := NewAuthenticator("super-secret-wildcard", map[string]string{"tok-empera-secret": "empera"})
	ts, st := newTestServer(t, auth, false)

	var allLogs strings.Builder
	// 1. 200 OK /healthz stays quiet
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if buf.Len() != 0 {
		t.Fatalf("200 /healthz logged unexpectedly: %s", buf.String())
	}

	// 2. Successful check-in logs structured JSON with echoed X-Request-ID & project
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/checkin/nightly-job", strings.NewReader(`{"status":"ok","project":"evil"}`))
	req.Header.Set("Authorization", "Bearer tok-empera-secret")
	req.Header.Set("X-Request-ID", "req-ok-1")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}
	allLogs.WriteString(buf.String())
	lines := parseLogLines(t, buf.String())
	if len(lines) != 1 {
		t.Fatalf("got %d log lines for 1 checkin, want 1: %s", len(lines), buf.String())
	}
	entry := lines[0]
	if entry["request_id"] != "req-ok-1" ||
		entry["method"] != "POST" ||
		entry["path"] != "/v1/checkin/nightly-job" ||
		entry["slug"] != "nightly-job" ||
		entry["project"] != "empera" ||
		entry["status"] != float64(http.StatusNoContent) {
		t.Errorf("unexpected checkin log entry: %#v", entry)
	}
	if _, ok := entry["duration_ms"]; !ok {
		t.Errorf("missing duration_ms in %#v", entry)
	}
	if _, hasErr := entry["error"]; hasErr {
		t.Errorf("unexpected error key on 204 checkin: %#v", entry)
	}

	// 3. All sanitized error reasons + 404 on unknown route
	type errCase struct {
		name      string
		method    string
		path      string
		token     string
		body      string
		wantCode  int
		wantError string
	}
	cases := []errCase{
		{"invalid_slug", http.MethodPost, "/v1/checkin/BAD%20SLUG", "super-secret-wildcard", `{"status":"ok"}`, http.StatusBadRequest, "invalid_slug"},
		{"unauthorized", http.MethodPost, "/v1/checkin/nightly-job", "wrong-bearer-token-value", `{"status":"ok"}`, http.StatusUnauthorized, "unauthorized"},
		{"bad_request", http.MethodPost, "/v1/checkin/nightly-job", "super-secret-wildcard", `{bad`, http.StatusBadRequest, "bad_request"},
		{"trailing_data", http.MethodPost, "/v1/checkin/nightly-job", "super-secret-wildcard", `{"status":"ok"} tail`, http.StatusBadRequest, "trailing_data"},
		{"invalid_status", http.MethodPost, "/v1/checkin/nightly-job", "super-secret-wildcard", `{"status":"bogus"}`, http.StatusBadRequest, "invalid_status"},
		{"negative_value", http.MethodPost, "/v1/checkin/nightly-job", "super-secret-wildcard", `{"status":"ok","interval_seconds":-1}`, http.StatusBadRequest, "negative_value"},
		{"invalid_severity", http.MethodPost, "/v1/checkin/nightly-job", "super-secret-wildcard", `{"status":"register","severity":"panic"}`, http.StatusBadRequest, "invalid_severity"},
		{"project_mismatch", http.MethodPost, "/v1/checkin/nightly-job", "super-secret-wildcard", `{"status":"ok","project":"other"}`, http.StatusForbidden, "project_mismatch"},
		{"not_found", http.MethodGet, "/unknown", "", "", http.StatusNotFound, "not_found"},
	}
	for _, tc := range cases {
		buf.Reset()
		r, _ := http.NewRequest(tc.method, ts.URL+tc.path, strings.NewReader(tc.body))
		if tc.token != "" {
			r.Header.Set("Authorization", "Bearer "+tc.token)
		}
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.wantCode {
			t.Fatalf("%s: status = %d, want %d", tc.name, res.StatusCode, tc.wantCode)
		}
		allLogs.WriteString(buf.String())
		gotReqID := res.Header.Get("X-Request-ID")
		if !validRequestID(gotReqID) {
			t.Fatalf("%s: invalid X-Request-ID %q", tc.name, gotReqID)
		}
		ls := parseLogLines(t, buf.String())
		if len(ls) != 1 {
			t.Fatalf("%s: got %d log lines, want 1: %s", tc.name, len(ls), buf.String())
		}
		if ls[0]["error"] != tc.wantError {
			t.Errorf("%s: error = %v, want %q", tc.name, ls[0]["error"], tc.wantError)
		}
		if ls[0]["request_id"] != gotReqID {
			t.Errorf("%s: logged request_id %v != header %q", tc.name, ls[0]["request_id"], gotReqID)
		}
		if ls[0]["status"] != float64(tc.wantCode) {
			t.Errorf("%s: logged status = %v, want %d", tc.name, ls[0]["status"], tc.wantCode)
		}
	}

	// 4. store_error when underlying DB is closed
	buf.Reset()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	r, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/checkin/nightly-job", strings.NewReader(`{"status":"ok","project":"empera"}`))
	r.Header.Set("Authorization", "Bearer tok-empera-secret")
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusInternalServerError {
		t.Fatalf("closed store status = %d, want 500", res.StatusCode)
	}
	ls := parseLogLines(t, buf.String())
	if len(ls) != 2 || ls[0]["slug"] != "nightly-job" || ls[0]["err"] == nil || ls[1]["error"] != "store_error" {
		t.Fatalf("closed store logs = %#v, want the cause and then error=store_error", ls)
	}
	allLogs.WriteString(buf.String())

	// 5. Never log bearer tokens or Authorization headers
	rawLogs := allLogs.String()
	for _, secret := range []string{"super-secret-wildcard", "tok-empera-secret", "wrong-bearer-token-value", "Bearer ", "Authorization"} {
		if strings.Contains(rawLogs, secret) {
			t.Fatalf("secret %q leaked into logs: %s", secret, rawLogs)
		}
	}
}

// A request is logged before it proves a token, so a caller without one must not be
// able to choose how much is written.
func TestLogLineIsBounded(t *testing.T) {
	buf := captureJSONLogs(t)
	ts, _ := newTestServer(t, NewAuthenticator("secret", nil), false)
	long := strings.Repeat("a", 50_000)
	for name, req := range map[string]*http.Request{
		"slug":    mustRequest(t, http.MethodPost, ts.URL+"/v1/checkin/"+long, `{}`),
		"path":    mustRequest(t, http.MethodGet, ts.URL+"/"+long, ""),
		"method":  mustRequest(t, long, ts.URL+"/healthz", ""),
		"escapes": mustRequest(t, http.MethodGet, ts.URL+"/"+strings.Repeat("%01", 20_000), ""),
		"project": mustRequest(t, http.MethodPost, ts.URL+"/v1/checkin/job", `{"status":"ok","project":"`+long[:3900]+`"}`),
	} {
		buf.Reset()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if n := buf.Len(); n == 0 || n > 1200 {
			t.Errorf("%s: log is %d bytes, want 1 to 1200", name, n)
		}
	}
}

func mustRequest(t *testing.T, method, url, body string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer secret")
	return req
}

func TestCheckinOutcomeMetrics(t *testing.T) {
	auth := NewAuthenticator("", map[string]string{"tok-emp": "empera", "tok-ops": "ops"})
	ts, st, reg := newTestServerWithMetrics(t, auth, false)
	send := func(slug, token, body string, want int) {
		t.Helper()
		resp := post(t, ts, slug, token, body)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s: status %d, want %d", slug, resp.StatusCode, want)
		}
	}
	send("job", "tok-emp", `{"status":"ok"}`, http.StatusNoContent)
	send("job", "wrong", `{"status":"ok"}`, http.StatusUnauthorized)
	send("job", "tok-emp", `{"status":"ok","unknown":1}`, http.StatusBadRequest)
	send("job", "tok-emp", `{"status":"nope"}`, http.StatusBadRequest)
	send("job", "tok-ops", `{"status":"ok"}`, http.StatusForbidden)
	_ = st.Close()
	send("job", "tok-emp", `{"status":"ok"}`, http.StatusInternalServerError)

	got := scrape(t, reg)
	for _, want := range []string{
		`pulse_checkins_total{outcome="ok"} 1`,
		`pulse_checkins_total{outcome="unauthorized"} 1`,
		`pulse_checkins_total{outcome="invalid"} 2`,
		`pulse_checkins_total{outcome="forbidden"} 1`,
		`pulse_checkins_total{outcome="store_error"} 1`,
		`pulse_store_write_errors_total 1`,
	} {
		if !strings.Contains(got, "\n"+want+"\n") {
			t.Errorf("no %q in:\n%s", want, got)
		}
	}
}

// scrape renders reg the way Prometheus reads it.
func scrape(t *testing.T, reg *prometheus.Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

func TestOnlyReadinessFollowsTheStore(t *testing.T) {
	ts, st := newTestServer(t, NewAuthenticator("secret", nil), false)
	check := func(path string, want int) {
		t.Helper()
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: %d, want %d", path, resp.StatusCode, want)
		}
	}
	check("/healthz", http.StatusOK)
	check("/readyz", http.StatusOK)
	_ = st.Close()
	check("/healthz", http.StatusOK)
	check("/readyz", http.StatusServiceUnavailable)
}

// HLM-1070, over HTTP: a scoped token gets 403 on a monitor without a project.
func TestScopedTokenCannotClaimProjectlessMonitor(t *testing.T) {
	ts, st := newTestServer(t, NewAuthenticator("wildcard", map[string]string{"tok-b": "b"}), false)
	resp := post(t, ts, "no-project", "wildcard", `{"status":"register","interval_seconds":60}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("wildcard register: %d", resp.StatusCode)
	}
	resp = post(t, ts, "no-project", "tok-b", `{"status":"register"}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("scoped register: %d, want 403", resp.StatusCode)
	}
	if m, _, _ := st.Get("no-project"); m.Project != "" || m.NextExpected == 0 {
		t.Errorf("monitor changed: %+v", m)
	}
}

// The bodies that the live clients send today. The server refuses unknown fields, so
// this is the contract that keeps running jobs connected.
func TestLiveClientBodiesAreAccepted(t *testing.T) {
	ts, st := newTestServer(t, NewAuthenticator("", map[string]string{"tok": "p"}), false)
	for name, body := range map[string]string{
		"library-start":    `{"status":"start","project":"p","next_expected_at":1900000000,"grace_seconds":120,"max_runtime_seconds":240}`,
		"library-ok":       `{"status":"ok","project":"p","next_expected_at":1900000000,"interval_seconds":300,"grace_seconds":120,"max_runtime_seconds":240,"duration_seconds":0.25}`,
		"library-fail":     `{"status":"fail","project":"p","next_expected_at":1900000000,"duration_seconds":3}`,
		"library-register": `{"status":"register","project":"p","next_expected_at":1900000000}`,
		"curl-start":       `{"status":"start","interval_seconds":3600,"grace_seconds":120}`,
		"curl-ok":          `{"status":"ok","interval_seconds":3600}`,
		"severity":         `{"status":"register","severity":"critical","interval_seconds":3600}`,
	} {
		resp := post(t, ts, name, "tok", body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Errorf("%s: status %d, want 204", name, resp.StatusCode)
		}
		if m, _, _ := st.Get(name); m.Project != "p" || m.NextExpected == 0 {
			t.Errorf("%s: stored %+v", name, m)
		}
	}
}

// Only PULSE_TOKEN may be a wildcard. A pair that lost its project must not become one.
func TestTokenPairWithoutProjectIsIgnored(t *testing.T) {
	ts, _ := newTestServer(t, NewAuthenticator("", map[string]string{"orphan": "", "tok": "p"}), false)
	for token, want := range map[string]int{"orphan": http.StatusUnauthorized, "tok": http.StatusNoContent} {
		resp := post(t, ts, "job", token, `{"status":"ok"}`)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: status %d, want %d", token, resp.StatusCode, want)
		}
	}
}

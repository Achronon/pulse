package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Achronon/pulse/server/internal/metrics"
	"github.com/Achronon/pulse/server/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	bolt "go.etcd.io/bbolt"
)

// storedRow is a complete row as the server writes it, with some fields replaced.
func storedRow(slug string, change map[string]any) string {
	row := map[string]any{
		"slug": slug, "project": "p", "severity": "critical", "last_success": 1_700_000_000,
		"last_start": 0, "last_failure": 0, "next_expected": 1_900_000_000, "grace_seconds": 30,
		"max_runtime_seconds": 90, "interval_seconds": 60, "last_duration": 1.5, "runs_ok": 4,
		"runs_fail": 1, "last_seen": 1_700_000_000,
	}
	for k, v := range change {
		row[k] = v
	}
	raw, err := json.Marshal(row)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

// serveRows starts a server on a database that already holds rows.
func serveRows(t *testing.T, auth *Authenticator, rows map[string]string) (*httptest.Server, *store.Store, *prometheus.Registry) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pulse.db")
	db, err := bolt.Open(path, 0o600, &bolt.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("monitors"))
		if err != nil {
			return err
		}
		for slug, raw := range rows {
			if err := b.Put([]byte(slug), []byte(raw)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	reg := prometheus.NewRegistry()
	reg.MustRegister(metrics.NewCollector(st))
	mux := http.NewServeMux()
	New(st, auth, false, metrics.NewServer(reg, "test")).RegisterRoutes(mux, nil)
	ts := httptest.NewServer(RequestLogging(mux))
	t.Cleanup(ts.Close)
	return ts, st, reg
}

// Who may write to an existing monitor, for every owner, kind of damage, token and
// status. Damage to a row must never give a token more rights than it has on the
// intact row.
func TestWriteRightsOnExistingMonitors(t *testing.T) {
	rows := map[string]struct {
		owner string
		raw   func(slug string) string
	}{
		"owned":                        {"p", func(slug string) string { return storedRow(slug, nil) }},
		"owned, damaged":               {"p", func(slug string) string { return storedRow(slug, map[string]any{"runs_ok": "x"}) }},
		"no project":                   {"", func(slug string) string { return storedRow(slug, map[string]any{"project": ""}) }},
		"no project, damaged":          {"", func(slug string) string { return storedRow(slug, map[string]any{"project": "", "runs_ok": "x"}) }},
		"unreadable project":           {"", func(slug string) string { return storedRow(slug, map[string]any{"project": 5}) }},
		"null project":                 {"", func(slug string) string { return storedRow(slug, map[string]any{"project": nil}) }},
		"unreadable project, and more": {"", func(slug string) string { return storedRow(slug, map[string]any{"project": 5, "last_seen": "x"}) }},
		"garbage":                      {"", func(string) string { return "not json" }},
		"empty object":                 {"", func(string) string { return "{}" }},
	}
	callers := map[string]struct {
		token, project string
		allowed        func(owner string) bool
		wantOwner      func(owner string) string
	}{
		"token of p":            {"tok-p", "", func(o string) bool { return o == "p" }, func(string) string { return "p" }},
		"token of q":            {"tok-q", "", func(string) bool { return false }, nil},
		"token of q, naming p":  {"tok-q", "p", func(string) bool { return false }, nil},
		"wildcard":              {"wild", "", func(string) bool { return true }, func(o string) string { return o }},
		"wildcard, assigning p": {"wild", "p", func(string) bool { return true }, func(string) string { return "p" }},
		"wildcard, assigning q": {"wild", "q", func(o string) bool { return o != "p" }, func(string) string { return "q" }},
	}
	auth := NewAuthenticator("wild", map[string]string{"tok-p": "p", "tok-q": "q"})
	// Every combination gets its own monitor on one server.
	statuses := []string{"register", "start", "ok", "fail"}
	stored := map[string]string{}
	slugOf := map[string]string{}
	for rowName, row := range rows {
		for callerName := range callers {
			for _, status := range statuses {
				name := rowName + "/" + callerName + "/" + status
				slugOf[name] = fmt.Sprintf("job-%d", len(slugOf))
				stored[slugOf[name]] = row.raw(slugOf[name])
			}
		}
	}
	ts, st, _ := serveRows(t, auth, stored)
	for rowName, row := range rows {
		for callerName, caller := range callers {
			for _, status := range statuses {
				name := rowName + "/" + callerName + "/" + status
				t.Run(name, func(t *testing.T) {
					slug := slugOf[name]
					before, _, beforeErr := st.Get(slug)
					body := fmt.Sprintf(`{"status":%q,"project":%q,"severity":"critical","interval_seconds":60,"grace_seconds":30,"max_runtime_seconds":90}`, status, caller.project)
					resp := post(t, ts, slug, caller.token, body)
					resp.Body.Close()
					after, _, afterErr := st.Get(slug)

					if !caller.allowed(row.owner) {
						if resp.StatusCode != http.StatusForbidden {
							t.Errorf("status %d, want 403", resp.StatusCode)
						}
						if after != before || (afterErr == nil) != (beforeErr == nil) {
							t.Errorf("a refused check-in changed the monitor:\nbefore %+v\nafter  %+v", before, after)
						}
						return
					}
					if resp.StatusCode != http.StatusNoContent {
						t.Fatalf("status %d, want 204", resp.StatusCode)
					}
					if afterErr != nil {
						t.Fatalf("not repaired: %v", afterErr)
					}
					if want := caller.wantOwner(row.owner); after.Project != want {
						t.Errorf("project %q, want %q", after.Project, want)
					}
				})
			}
		}
	}
}

// A repair must not lose configuration quietly: without max_runtime the hung alert is
// off, and without the severity a critical job no longer pages.
func TestRepairNeedsTheDamagedConfiguration(t *testing.T) {
	const slug = "job"
	full := map[string]string{
		"next_expected":       `"interval_seconds":60`,
		"grace_seconds":       `"grace_seconds":30`,
		"max_runtime_seconds": `"max_runtime_seconds":90`,
		"severity":            `"severity":"critical"`,
	}
	auth := NewAuthenticator("", map[string]string{"tok-p": "p"})
	send := func(t *testing.T, field, status string, omit string) (int, store.Monitor, error) {
		t.Helper()
		ts, st, _ := serveRows(t, auth, map[string]string{slug: storedRow(slug, map[string]any{field: []int{1}})})
		parts := []string{fmt.Sprintf(`"status":%q`, status)}
		for f, part := range full {
			if f != omit {
				parts = append(parts, part)
			}
		}
		resp := post(t, ts, slug, "tok-p", "{"+strings.Join(parts, ",")+"}")
		resp.Body.Close()
		m, _, err := st.Get(slug)
		return resp.StatusCode, m, err
	}
	for field := range full {
		for _, status := range []string{"start", "ok", "fail"} {
			if code, _, err := send(t, field, status, field); code != http.StatusInternalServerError || err == nil {
				t.Errorf("%s without the damaged %s: status %d, row readable: %v; want 500 and still damaged", status, field, code, err == nil)
			}
			if code, m, err := send(t, field, status, ""); code != http.StatusNoContent || err != nil || m.MaxRuntimeSeconds != 90 || m.GraceSeconds != 30 || m.Severity != "critical" {
				t.Errorf("%s with the damaged %s: status %d, %v, %+v", status, field, code, err, m)
			}
		}
		// register is authoritative, so what it leaves out is meant to be unset.
		if code, _, err := send(t, field, "register", field); code != http.StatusNoContent || err != nil {
			t.Errorf("register without the damaged %s: status %d, %v", field, code, err)
		}
	}
	// Only a counter is damaged: a bare ping loses nothing.
	ts, st, _ := serveRows(t, auth, map[string]string{slug: storedRow(slug, map[string]any{"runs_ok": "x"})})
	resp := post(t, ts, slug, "tok-p", `{"status":"ok"}`)
	resp.Body.Close()
	if m, _, err := st.Get(slug); resp.StatusCode != http.StatusNoContent || err != nil || m.MaxRuntimeSeconds != 90 || m.NextExpected != 1_900_000_000 {
		t.Errorf("bare ping on a damaged counter: status %d, %v, %+v", resp.StatusCode, err, m)
	}
}

// Timestamps are whole seconds, so they cannot order an ok and a fail that arrive
// within the same second. The last outcome must win, in both orders.
func TestFailingFollowsTheLastOutcome(t *testing.T) {
	auth := NewAuthenticator("", map[string]string{"tok": "p"})
	for _, tc := range []struct {
		first, second string
		want          int
	}{{"ok", "fail", 1}, {"fail", "ok", 0}} {
		ts, st, reg := serveRows(t, auth, nil)
		for try := 0; ; try++ {
			for _, status := range []string{tc.first, tc.second} {
				resp := post(t, ts, "job", "tok", fmt.Sprintf(`{"status":%q,"interval_seconds":60}`, status))
				resp.Body.Close()
			}
			if m, _, _ := st.Get("job"); m.LastSuccess == m.LastFailure {
				break
			}
			if try == 20 {
				t.Fatal("never got both check-ins within one second")
			}
		}
		// A run that is in progress does not change the last outcome.
		for _, status := range []string{"", "start", "register"} {
			if status != "" {
				resp := post(t, ts, "job", "tok", fmt.Sprintf(`{"status":%q,"interval_seconds":60}`, status))
				resp.Body.Close()
			}
			want := fmt.Sprintf(`pulse_monitor_failing{monitor="job",project="p"} %d`, tc.want)
			if got := scrape(t, reg); !strings.Contains(got, want) {
				t.Errorf("%s then %s then %q: no %q", tc.first, tc.second, status, want)
			}
		}
	}
}

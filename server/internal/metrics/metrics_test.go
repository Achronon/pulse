package metrics

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Achronon/pulse/server/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	bolt "go.etcd.io/bbolt"
)

// A started-but-never-succeeded monitor with no grace must still emit
// pulse_last_success_timestamp_seconds (0) and pulse_grace_seconds (0), or the
// hung/late alert rules drop it for lack of a matching series.
func TestCollectorAlwaysEmitsGraceAndLastSuccess(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "pulse.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, err := st.Apply("job", store.Scope{Project: "p"}, store.CheckIn{Status: store.StatusStart, Project: "p", IntervalSeconds: 60}); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(NewCollector(st))
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}

	vals := map[string]float64{}
	present := map[string]bool{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			present[mf.GetName()] = true
			vals[mf.GetName()] = m.GetGauge().GetValue()
		}
	}

	for _, name := range []string{"pulse_grace_seconds", "pulse_last_success_timestamp_seconds"} {
		if !present[name] {
			t.Errorf("%s not emitted; alert rules need it even at 0", name)
		}
		if vals[name] != 0 {
			t.Errorf("%s = %v, want 0", name, vals[name])
		}
	}
	if !present["pulse_last_start_timestamp_seconds"] {
		t.Error("pulse_last_start_timestamp_seconds should be present after a start")
	}
	// last_failure must be absent — the monitor has never failed.
	if present["pulse_last_failure_timestamp_seconds"] {
		t.Error("pulse_last_failure_timestamp_seconds should be absent (never failed)")
	}
}

func TestCollectorEmitsSeverityOnlyOnInfo(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "pulse.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	severity := store.SeverityCritical
	if _, err := st.Apply("job", store.Scope{Project: "p"}, store.CheckIn{Status: store.StatusRegister, Project: "p", Severity: &severity}); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(NewCollector(st))
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	foundCritical := false
	for _, mf := range mfs {
		for _, metric := range mf.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "severity" {
					if mf.GetName() != "pulse_monitor_info" {
						t.Errorf("severity label leaked onto %s", mf.GetName())
					}
					if label.GetValue() == store.SeverityCritical {
						foundCritical = true
					}
				}
			}
		}
	}
	if !foundCritical {
		t.Fatal("pulse_monitor_info did not expose critical severity")
	}
}

func TestCollectorEmitsMonitorFailing(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "pulse.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	// Never failed (ok only) -> 0
	if _, err := st.Apply("healthy", store.Scope{Project: "p"}, store.CheckIn{Status: store.StatusOK, Project: "p", IntervalSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	// Never succeeded, failed -> LastFailure > 0 == LastFailure > LastSuccess -> 1, and NextExpected preserved
	if _, err := st.Apply("never-ok-fail", store.Scope{Project: "p"}, store.CheckIn{Status: store.StatusFail, Project: "p", IntervalSeconds: 120}); err != nil {
		t.Fatal(err)
	}
	// Close store briefly to seed exact timestamps for failing-after-success and recovered-after-failure
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := bolt.Open(dbPath, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	seed := func(m store.Monitor) {
		raw, e := json.Marshal(m)
		if e != nil {
			t.Fatal(e)
		}
		if e := db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("monitors")).Put([]byte(m.Slug), raw)
		}); e != nil {
			t.Fatal(e)
		}
	}
	seed(store.Monitor{
		Slug:        "failing-after-ok",
		Project:     "p",
		Severity:    store.SeverityCritical,
		LastSuccess: 1_700_000_000,
		LastFailure: 1_700_000_060,
	})
	seed(store.Monitor{
		Slug:        "recovered",
		Project:     "p",
		Severity:    store.SeverityWarning,
		LastFailure: 1_700_000_060,
		LastSuccess: 1_700_000_120,
	})
	seed(store.Monitor{
		Slug:        "same-second",
		Project:     "p",
		LastFailure: 1_700_000_100,
		LastSuccess: 1_700_000_100,
	})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err = store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	reg := prometheus.NewRegistry()
	reg.MustRegister(NewCollector(st))
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}

	var failingMF *dto.MetricFamily
	var nextExpectedPresent bool
	for _, mf := range mfs {
		switch mf.GetName() {
		case "pulse_monitor_failing":
			failingMF = mf
		case "pulse_next_expected_timestamp_seconds":
			for _, m := range mf.GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "monitor" && l.GetValue() == "never-ok-fail" && m.GetGauge().GetValue() > 0 {
						nextExpectedPresent = true
					}
				}
			}
		}
	}
	if !nextExpectedPresent {
		t.Error("StatusFail with IntervalSeconds did not preserve pulse_next_expected_timestamp_seconds")
	}
	if failingMF == nil {
		t.Fatal("pulse_monitor_failing not emitted")
	}

	got := map[string]float64{}
	for _, m := range failingMF.GetMetric() {
		var monitor, project string
		if len(m.GetLabel()) != 2 {
			t.Fatalf("pulse_monitor_failing label count = %d, want 2 (monitor, project)", len(m.GetLabel()))
		}
		for _, l := range m.GetLabel() {
			switch l.GetName() {
			case "monitor":
				monitor = l.GetValue()
			case "project":
				project = l.GetValue()
			default:
				t.Errorf("unexpected label %q on pulse_monitor_failing", l.GetName())
			}
		}
		if project != "p" {
			t.Errorf("monitor %s project = %q, want p", monitor, project)
		}
		got[monitor] = m.GetGauge().GetValue()
	}

	want := map[string]float64{
		"healthy":          0,
		"never-ok-fail":    1,
		"failing-after-ok": 1,
		"recovered":        0,
		"same-second":      1, // no stored outcome, so the order is unknown; see Monitor.Failing
	}
	if len(got) != len(want) {
		t.Fatalf("got %d series, want %d: %v", len(got), len(want), got)
	}
	for slug, w := range want {
		if got[slug] != w {
			t.Errorf("pulse_monitor_failing{monitor=%q} = %v, want %v", slug, got[slug], w)
		}
	}
}

// HLM-600: one bad row used to turn the whole scrape into a 500.
func TestScrapeSurvivesUnreadableRow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pulse.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Apply("good", store.Scope{Project: "p"}, store.CheckIn{Status: store.StatusOK, Project: "p"}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("monitors")).Put([]byte("bad"), []byte(`{"slug":"bad","project":"p","runs_ok":"5"}`))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if st, err = store.Open(path); err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	reg := prometheus.NewRegistry()
	reg.MustRegister(NewCollector(st))
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	for _, want := range []string{
		`pulse_monitor_info{monitor="good",project="p",severity="warning"} 1`,
		"pulse_store_unreadable_rows 1",
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("no %q in:\n%s", want, rec.Body)
		}
	}
}

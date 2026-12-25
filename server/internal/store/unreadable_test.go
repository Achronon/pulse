package store

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"sort"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func putRaw(t *testing.T, s *Store, slug, raw string) {
	t.Helper()
	if err := s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucket).Put([]byte(slug), []byte(raw))
	}); err != nil {
		t.Fatal(err)
	}
}

// One row per way a row can be unreadable. "owned" keeps a readable project.
const wrongType = `{"slug":"owned","project":"p","runs_ok":"5","grace_seconds":30,"last_seen":1700000000}`

var unreadableRows = map[string]string{
	"owned":      wrongType,
	"garbage":    "\x00\x01not json",
	"null":       `null`,
	"empty":      `{}`,
	"wrong-slug": `{"slug":"good","project":"p"}`,
}

func TestListIsolatesUnreadableRows(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Apply("good", Scope{Project: "p"}, CheckIn{Status: StatusOK, Project: "p"}); err != nil {
		t.Fatal(err)
	}
	for slug, raw := range unreadableRows {
		putRaw(t, s, slug, raw)
	}
	ms, unreadable, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if unreadable != len(unreadableRows) {
		t.Errorf("unreadable = %d, want %d", unreadable, len(unreadableRows))
	}
	if len(ms) != 1 || ms[0].Slug != "good" {
		t.Errorf("List = %+v, want only the good monitor", ms)
	}
}

// A newer binary may add a field. After a rollback every row carries it, so it must
// not make a row unreadable, and a sweep must not delete the row.
func TestUnknownFieldStaysReadable(t *testing.T) {
	s := newTestStore(t)
	s.now = func() time.Time { return time.Unix(1_700_000_100, 0) }
	putRaw(t, s, "job", `{"slug":"job","project":"p","last_seen":1700000000,"next_expected":0,"added_later":{"a":1}}`)
	if m, found, err := s.Get("job"); err != nil || !found || m.Project != "p" {
		t.Fatalf("Get = %+v, %v, %v", m, found, err)
	}
	if res, err := s.ExpireOlderThan(time.Hour); err != nil || len(res.Expired)+len(res.Unreadable) != 0 {
		t.Fatalf("sweep = %+v, %v, want nothing", res, err)
	}
}

// Renaming a stored field makes old rows read as zero without an error. Pin the
// names: adding one is fine, but a rename or a new type needs a migration.
func TestStoredFieldNames(t *testing.T) {
	raw, err := json.Marshal(Monitor{})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	var got []string
	for f := range fields {
		got = append(got, f)
	}
	sort.Strings(got)
	want := []string{
		"grace_seconds", "interval_seconds", "last_duration", "last_failure", "last_outcome",
		"last_seen", "last_start", "last_success", "max_runtime_seconds", "next_expected", "project",
		"runs_fail", "runs_ok", "severity", "slug",
	}
	if !slices.Equal(got, want) {
		t.Errorf("stored fields = %v, want %v", got, want)
	}
}

// The write rights and repairs of damaged rows are tested over HTTP, in the api package.
func TestGetReturnsTheReadableFieldsOfADamagedRow(t *testing.T) {
	s := newTestStore(t)
	putRaw(t, s, "owned", wrongType)
	m, found, err := s.Get("owned")
	if !found || !errors.Is(err, ErrUnreadable) || m.Project != "p" || m.GraceSeconds != 30 {
		t.Errorf("Get = %+v, %v, %v", m, found, err)
	}
}

func TestFailing(t *testing.T) {
	for name, tc := range map[string]struct {
		m    Monitor
		want bool
	}{
		"outcome fail beats the times":     {Monitor{LastOutcome: StatusFail, LastSuccess: 20, LastFailure: 10}, true},
		"outcome ok beats the times":       {Monitor{LastOutcome: StatusOK, LastSuccess: 10, LastFailure: 20}, false},
		"no outcome, never ran":            {Monitor{}, false},
		"no outcome, only ok":              {Monitor{LastSuccess: 10}, false},
		"no outcome, only fail":            {Monitor{LastFailure: 10}, true},
		"no outcome, fail is newer":        {Monitor{LastSuccess: 10, LastFailure: 20}, true},
		"no outcome, ok is newer":          {Monitor{LastSuccess: 20, LastFailure: 10}, false},
		"no outcome, same second":          {Monitor{LastSuccess: 10, LastFailure: 10}, true},
		"unknown outcome falls back":       {Monitor{LastOutcome: "later", LastSuccess: 10, LastFailure: 20}, true},
		"unknown outcome falls back to ok": {Monitor{LastOutcome: "later", LastSuccess: 20, LastFailure: 10}, false},
	} {
		if got := tc.m.Failing(); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

func TestUnreadableRowSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pulse.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply("good", Scope{Project: "p"}, CheckIn{Status: StatusOK, Project: "p"}); err != nil {
		t.Fatal(err)
	}
	putRaw(t, s, "owned", wrongType)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if ms, unreadable, err := s.List(); err != nil || len(ms) != 1 || unreadable != 1 {
		t.Errorf("after reopen: %d monitors, %d unreadable, %v", len(ms), unreadable, err)
	}
}

func TestPing(t *testing.T) {
	s := newTestStore(t)
	if err := s.Ping(); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if err := s.Ping(); err == nil {
		t.Error("Ping on a closed store must fail")
	}
}

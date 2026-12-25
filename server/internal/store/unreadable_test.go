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
	if _, err := s.Apply("good", CheckIn{Status: StatusOK, Project: "p"}); err != nil {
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
	putRaw(t, s, "job", `{"slug":"job","project":"p","last_seen":1700000000,"added_later":{"a":1}}`)
	if m, found, err := s.Get("job"); err != nil || !found || m.Project != "p" {
		t.Fatalf("Get = %+v, %v, %v", m, found, err)
	}
	if res, err := s.ExpireOlderThan(time.Hour); err != nil || len(res.Expired)+len(res.Unreadable) != 0 {
		t.Fatalf("sweep = %+v, %v, want nothing", res, err)
	}
}

// Renaming a stored field makes old rows read as zero without an error. Pin the
// names: a rename needs a migration, not an edit of this list.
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
		"grace_seconds", "interval_seconds", "last_duration", "last_failure", "last_seen",
		"last_start", "last_success", "max_runtime_seconds", "next_expected", "project",
		"runs_fail", "runs_ok", "severity", "slug",
	}
	if !slices.Equal(got, want) {
		t.Errorf("stored fields = %v, want %v", got, want)
	}
}

func TestCheckInWithScheduleRepairsUnreadableRow(t *testing.T) {
	for slug, raw := range unreadableRows {
		for _, c := range []CheckIn{
			{Status: StatusRegister, Project: "p", IntervalSeconds: 60},
			{Status: StatusOK, Project: "p", IntervalSeconds: 60},
			{Status: StatusStart, Project: "p", NextExpectedAt: 1_800_000_000},
		} {
			t.Run(slug+"/"+string(c.Status), func(t *testing.T) {
				s := newTestStore(t)
				putRaw(t, s, slug, raw)
				if _, err := s.Apply(slug, c); err != nil {
					t.Fatal(err)
				}
				m, _, err := s.Get(slug)
				if err != nil {
					t.Fatalf("still unreadable: %v", err)
				}
				if m.Slug != slug || m.Project != "p" || m.NextExpected == 0 {
					t.Errorf("repaired monitor = %+v", m)
				}
			})
		}
	}
}

func TestRepairKeepsReadableFields(t *testing.T) {
	s := newTestStore(t)
	putRaw(t, s, "owned", wrongType)
	m, err := s.Apply("owned", CheckIn{Status: StatusOK, Project: "p", IntervalSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	if m.GraceSeconds != 30 {
		t.Errorf("grace = %d, want the stored 30", m.GraceSeconds)
	}
}

// A bare ping carries no schedule. Saving it would leave a monitor that looks fine
// and can never become late.
func TestBarePingDoesNotRepair(t *testing.T) {
	s := newTestStore(t)
	putRaw(t, s, "owned", wrongType)
	if _, err := s.Apply("owned", CheckIn{Status: StatusOK, Project: "p"}); !errors.Is(err, ErrUnreadable) {
		t.Fatalf("err = %v, want ErrUnreadable", err)
	}
	if _, unreadable, _ := s.List(); unreadable != 1 {
		t.Errorf("unreadable = %d, want 1", unreadable)
	}
}

func TestRepairKeepsOwnership(t *testing.T) {
	s := newTestStore(t)
	putRaw(t, s, "owned", wrongType)
	_, err := s.Apply("owned", CheckIn{Status: StatusRegister, Project: "other", IntervalSeconds: 60})
	if !errors.Is(err, ErrProjectMismatch) {
		t.Fatalf("err = %v, want ErrProjectMismatch", err)
	}
}

func TestSweepAndUnreadableRows(t *testing.T) {
	s := newTestStore(t)
	putRaw(t, s, "owned", wrongType) // last_seen 1_700_000_000
	putRaw(t, s, "garbage", "not json")

	s.now = func() time.Time { return time.Unix(1_700_000_000, 0).Add(time.Hour) }
	res, err := s.ExpireOlderThan(24 * time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Expired) != 0 || !slices.Equal(res.Unreadable, []string{"garbage", "owned"}) {
		t.Fatalf("inside the TTL: %+v, want both rows kept and reported", res)
	}

	s.now = func() time.Time { return time.Unix(1_700_000_000, 0).Add(48 * time.Hour) }
	res, err = s.ExpireOlderThan(24 * time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Expired) != 1 || res.Expired[0].Slug != "owned" || !slices.Equal(res.Unreadable, []string{"garbage"}) {
		t.Fatalf("past the TTL: %+v, want owned expired and garbage kept", res)
	}
}

func TestUnreadableRowSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pulse.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply("good", CheckIn{Status: StatusOK, Project: "p"}); err != nil {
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

// Package store is the persisted, dumb state for pulse monitors.
//
// It holds exactly what clients report (last check-in times, schedule metadata,
// run counters) and nothing more. It does NOT evaluate cron expressions, decide
// liveness, or alert — that is delegated to Prometheus/Alertmanager scraping the
// metrics derived from this state.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"time"

	bolt "go.etcd.io/bbolt"
)

// ErrProjectMismatch is returned when a scoped check-in tries to mutate an existing
// monitor outside its project: one that belongs to another project, or one that has
// no project. A scoped token must not be able to hijack or move a monitor by
// guessing its slug.
var ErrProjectMismatch = errors.New("monitor owned by a different project")

// ErrNegativeValue is returned when a check-in carries a negative duration/timestamp.
var ErrNegativeValue = errors.New("negative timing value")

// ErrInvalidSeverity is returned when a check-in supplies an unsupported
// severity. Severity is emitted as a Prometheus label, so the accepted set is
// deliberately closed to prevent unbounded label cardinality.
var ErrInvalidSeverity = errors.New("invalid severity")

// ErrUnreadable is returned when the stored row cannot be decoded and the check-in
// carries too little to rebuild it.
var ErrUnreadable = errors.New("stored monitor row is unreadable")

var slugRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// ValidSlug reports whether s is an acceptable monitor slug.
func ValidSlug(s string) bool { return slugRe.MatchString(s) }

// Status is a check-in lifecycle event.
type Status string

const (
	StatusRegister Status = "register"
	StatusStart    Status = "start"
	StatusOK       Status = "ok"
	StatusFail     Status = "fail"
)

// ValidStatus reports whether s is a known check-in status.
func ValidStatus(s string) bool {
	switch Status(s) {
	case StatusRegister, StatusStart, StatusOK, StatusFail:
		return true
	}
	return false
}

const (
	SeverityWarning  = "warning"
	SeverityCritical = "critical"
)

// ValidSeverity reports whether s is one of the supported monitor severities.
func ValidSeverity(s string) bool {
	return s == SeverityWarning || s == SeverityCritical
}

// EffectiveSeverity returns the compatibility default for rows written before
// severity was added to the monitor schema, or for an otherwise empty value.
func EffectiveSeverity(s string) string {
	if ValidSeverity(s) {
		return s
	}
	return SeverityWarning
}

// Monitor is the persisted state for a single monitored job.
// All timestamps are unix seconds; 0 means "never".
type Monitor struct {
	Slug              string  `json:"slug"`
	Project           string  `json:"project"`
	Severity          string  `json:"severity"`
	LastSuccess       int64   `json:"last_success"`
	LastStart         int64   `json:"last_start"`
	LastFailure       int64   `json:"last_failure"`
	NextExpected      int64   `json:"next_expected"`
	GraceSeconds      int64   `json:"grace_seconds"`
	MaxRuntimeSeconds int64   `json:"max_runtime_seconds"`
	IntervalSeconds   int64   `json:"interval_seconds"`
	LastDuration      float64 `json:"last_duration"`
	RunsOK            uint64  `json:"runs_ok"`
	RunsFail          uint64  `json:"runs_fail"`
	LastSeen          int64   `json:"last_seen"`
}

// CheckIn is an incoming check-in event applied to a monitor.
type CheckIn struct {
	Status            Status
	Project           string
	Severity          *string
	NextExpectedAt    int64
	IntervalSeconds   int64
	GraceSeconds      int64
	MaxRuntimeSeconds int64
	DurationSeconds   float64
}

var bucket = []byte("monitors")

// decodeMonitor decodes the row stored under slug. On an error the returned monitor
// still holds every field that could be read.
//
// Unknown and missing fields are fine. They are what a rollback or an upgrade leaves
// behind, and calling such rows unreadable would blind every monitor at once.
func decodeMonitor(slug string, raw []byte) (Monitor, error) {
	var m Monitor
	err := json.Unmarshal(raw, &m)
	if err == nil && m.Slug != slug {
		// Covers null and {}. Two rows with one slug would fail the whole scrape.
		err = errors.New("slug does not match the row key")
	}
	m.Slug = slug
	m.Severity = EffectiveSeverity(m.Severity)
	return m, err
}

// Store is a bbolt-backed monitor store.
type Store struct {
	db  *bolt.DB
	now func() time.Time
}

// Open opens (creating if needed) the bbolt database at path.
func Open(path string) (*Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("open bolt %q: %w", path, err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, e := tx.CreateBucketIfNotExists(bucket)
		return e
	}); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db, now: time.Now}, nil
}

// Close closes the underlying database.
func (s *Store) Close() error { return s.db.Close() }

// Ping reports whether the database can be read. It does not look at any monitor.
func (s *Store) Ping() error {
	return s.db.View(func(*bolt.Tx) error { return nil })
}

// Apply mutates (creating if absent) the monitor identified by slug per c, and
// returns the resulting state. Schedule metadata fields are only overwritten when
// provided (> 0), so a bare start/ok/fail ping does not clobber registration data.
func (s *Store) Apply(slug string, c CheckIn) (Monitor, error) {
	if !ValidStatus(string(c.Status)) {
		return Monitor{}, fmt.Errorf("invalid status %q", c.Status)
	}
	if c.Severity != nil && !ValidSeverity(*c.Severity) {
		return Monitor{}, ErrInvalidSeverity
	}
	if c.GraceSeconds < 0 || c.MaxRuntimeSeconds < 0 || c.IntervalSeconds < 0 ||
		c.NextExpectedAt < 0 || c.DurationSeconds < 0 {
		return Monitor{}, ErrNegativeValue
	}
	var out Monitor
	repaired := false
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		m := Monitor{Slug: slug}
		if raw := b.Get([]byte(slug)); raw != nil {
			var e error
			m, e = decodeMonitor(slug, raw)
			claimable := false
			if e != nil {
				// Repair the row from a check-in that brings a schedule. A bare ping
				// is refused: it would save a monitor that can never become late.
				if c.Status != StatusRegister && c.NextExpectedAt == 0 && c.IntervalSeconds == 0 {
					return fmt.Errorf("%w: %s", ErrUnreadable, slug)
				}
				repaired = true
				// Without a readable owner nothing is left to protect, so the slug can
				// be claimed like a new one. Otherwise its own job could not repair it.
				claimable = m.Project == ""
			}
			// Ownership guard: a scoped check-in may only mutate a monitor of its own
			// project. A monitor without a project belongs to the wildcard token, which
			// sends an empty project and is exempt.
			if c.Project != "" && m.Project != c.Project && !claimable {
				return ErrProjectMismatch
			}
		}
		m.Severity = EffectiveSeverity(m.Severity)
		now := s.now().Unix()
		m.LastSeen = now
		if c.Project != "" {
			m.Project = c.Project
		}
		// A supplied severity is an explicit update. A registration without one
		// resets to the compatibility default, while ordinary legacy pings keep
		// the registered value.
		if c.Severity != nil {
			m.Severity = *c.Severity
		} else if c.Status == StatusRegister {
			m.Severity = SeverityWarning
		}
		// next_expected: an explicit client-computed timestamp wins (full cron
		// precision); otherwise fall back to now+interval (simple-period path).
		setNext := func() {
			switch {
			case c.NextExpectedAt > 0:
				m.NextExpected = c.NextExpectedAt
			case c.IntervalSeconds > 0:
				m.NextExpected = now + c.IntervalSeconds
			}
		}
		// register is the AUTHORITATIVE config event: it overwrites schedule
		// metadata unconditionally (including to 0), so a job can disable hung
		// detection or reset grace. start/ok/fail only update metadata when
		// provided (> 0), so a bare ping never clobbers registration.
		updateMetaIfSet := func() {
			if c.GraceSeconds > 0 {
				m.GraceSeconds = c.GraceSeconds
			}
			if c.MaxRuntimeSeconds > 0 {
				m.MaxRuntimeSeconds = c.MaxRuntimeSeconds
			}
			if c.IntervalSeconds > 0 {
				m.IntervalSeconds = c.IntervalSeconds
			}
		}
		switch c.Status {
		case StatusRegister:
			m.GraceSeconds = c.GraceSeconds
			m.MaxRuntimeSeconds = c.MaxRuntimeSeconds
			m.IntervalSeconds = c.IntervalSeconds
			// Authoritative: set next_expected from the new schedule, or CLEAR it
			// when the register supplies neither — re-registering without a
			// schedule means "unknown/disabled", not "keep the old value". A stale
			// NextExpected would otherwise keep driving the late rule.
			switch {
			case c.NextExpectedAt > 0:
				m.NextExpected = c.NextExpectedAt
			case c.IntervalSeconds > 0:
				m.NextExpected = now + c.IntervalSeconds
			default:
				m.NextExpected = 0
			}
		case StatusStart:
			updateMetaIfSet()
			m.LastStart = now
			// Advance next_expected to the FOLLOWING run as soon as a run starts.
			// Otherwise a job that starts on time but runs longer than its grace
			// window would trip the late rule (time() > next_expected + grace) even
			// though it did start punctually — "running too long" is hung detection
			// (max_runtime), not lateness. Clients send next_expected_at on start.
			setNext()
		case StatusOK:
			updateMetaIfSet()
			m.LastSuccess = now
			m.LastDuration = c.DurationSeconds
			m.RunsOK++
			// Terminal: clear the in-progress marker so the hung rule
			// (last_start > last_success) cannot re-fire for a completed run.
			m.LastStart = 0
			setNext()
		case StatusFail:
			updateMetaIfSet()
			m.LastFailure = now
			m.LastDuration = c.DurationSeconds
			m.RunsFail++
			// Terminal: a reported failure already pages via PulseMonitorFailed;
			// clear LastStart so the same run does not ALSO become a hung alert
			// after max_runtime elapses.
			m.LastStart = 0
			setNext()
		}
		raw, e := json.Marshal(m)
		if e != nil {
			return e
		}
		out = m
		return b.Put([]byte(slug), raw)
	})
	if err == nil && repaired {
		slog.Warn("repaired unreadable monitor row", "slug", slug, "project", out.Project)
	}
	return out, err
}

// Get returns the monitor for slug, if present.
func (s *Store) Get(slug string) (Monitor, bool, error) {
	var m Monitor
	found := false
	err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(bucket).Get([]byte(slug))
		if raw == nil {
			return nil
		}
		found = true
		var e error
		m, e = decodeMonitor(slug, raw)
		return e
	})
	return m, found, err
}

// List returns all readable monitors and the number of unreadable rows. One bad row
// must not hide the others.
func (s *Store) List() (ms []Monitor, unreadable int, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucket).ForEach(func(k, v []byte) error {
			m, e := decodeMonitor(string(k), v)
			if e != nil {
				unreadable++
				return nil
			}
			ms = append(ms, m)
			return nil
		})
	})
	return ms, unreadable, err
}

// Sweep is the result of one expiry sweep.
type Sweep struct {
	Expired    []Monitor // removed
	Unreadable []string  // slugs of rows that could not be decoded and were kept
}

// ExpireOlderThan removes monitors not seen within ttl. This is the TTL auto-expiry
// that stops decommissioned crons from phantom-alerting forever.
//
// An unreadable row expires by the same rule when its last_seen can still be read.
// Otherwise it stays, and is reported, until a check-in repairs it. Deleting it would
// drop a monitor whose job may be dead, without an alert.
func (s *Store) ExpireOlderThan(ttl time.Duration) (Sweep, error) {
	cutoff := s.now().Add(-ttl).Unix()
	var res Sweep
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		// Collect first: deleting during cursor iteration is unsafe.
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			m, e := decodeMonitor(string(k), v)
			// Reap only a monitor that is BOTH unseen for the TTL window AND past
			// its next expected run by that window (or has no known schedule). This
			// keeps long-interval jobs alive until well after they were actually
			// due — e.g. a monthly cron must not be deleted a day before its next
			// run by a 30d sweep, which would erase its series so a real miss can
			// never alert.
			stale := m.LastSeen < cutoff && (m.NextExpected == 0 || m.NextExpected < cutoff)
			switch {
			case stale && (e == nil || m.LastSeen > 0):
				res.Expired = append(res.Expired, m)
			case e != nil:
				res.Unreadable = append(res.Unreadable, string(k))
			}
		}
		for _, m := range res.Expired {
			if e := b.Delete([]byte(m.Slug)); e != nil {
				return e
			}
		}
		return nil
	})
	if err != nil {
		return Sweep{}, err
	}
	return res, nil
}

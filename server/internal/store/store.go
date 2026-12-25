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

// ErrProjectMismatch is returned when a check-in may not change an existing monitor;
// see Scope.
var ErrProjectMismatch = errors.New("monitor owned by a different project")

// ErrNegativeValue is returned when a check-in carries a negative duration/timestamp.
var ErrNegativeValue = errors.New("negative timing value")

// ErrInvalidSeverity is returned when a check-in supplies an unsupported
// severity. Severity is emitted as a Prometheus label, so the accepted set is
// deliberately closed to prevent unbounded label cardinality.
var ErrInvalidSeverity = errors.New("invalid severity")

// ErrUnreadable is returned when configuration in the stored row is damaged and the
// check-in does not replace it.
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

// Scope says which monitors a caller may change. It comes from the caller's token and
// never from the request. The zero value may change nothing.
type Scope struct {
	Project  string // the only project a scoped token may write to
	Wildcard bool   // may write to every monitor
}

// project returns the project a monitor belongs to after a check-in that names
// requested, or ErrProjectMismatch if this caller may not make it. owner is the
// monitor's project now: empty when it has none or when it cannot be read.
//
// A scoped token may create a monitor, and may change only what provably belongs to
// its project. An unreadable owner is no proof, so only the wildcard token can repair
// such a row.
func (sc Scope) project(exists bool, owner, requested string) (string, error) {
	if !sc.Wildcard {
		if sc.Project == "" || (exists && owner != sc.Project) {
			return "", ErrProjectMismatch
		}
		return sc.Project, nil
	}
	// The wildcard token may give a project to a monitor without one, but not move a
	// monitor from one project to another.
	switch {
	case requested == "":
		return owner, nil
	case owner == "" || owner == requested:
		return requested, nil
	}
	return "", ErrProjectMismatch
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
	// LastOutcome is the status of the last finished run. Rows from before this field,
	// or last written by a server that does not know it, have none.
	LastOutcome Status `json:"last_outcome"`
}

// Failing reports whether the last finished run failed.
//
// Without a stored outcome the timestamps decide. They are whole seconds, so on a tie
// the order is unknown and the answer is true: a false alarm ends with the next
// success, while a hidden failure could stay hidden for good.
func (m Monitor) Failing() bool {
	switch m.LastOutcome {
	case StatusOK:
		return false
	case StatusFail:
		return true
	}
	return m.LastFailure > 0 && m.LastFailure >= m.LastSuccess
}

// CheckIn is an incoming check-in event applied to a monitor.
type CheckIn struct {
	Status            Status
	Project           string // the project the request names; it grants nothing
	Severity          *string
	NextExpectedAt    int64
	IntervalSeconds   int64
	GraceSeconds      int64
	MaxRuntimeSeconds int64
	DurationSeconds   float64
}

var bucket = []byte("monitors")

// row is a stored monitor together with what is known about it.
type row struct {
	Monitor
	// known holds the JSON names of the fields that were present and readable. The
	// other fields of Monitor are zero, which must not be mistaken for a stored zero.
	known map[string]bool
	// damaged is true when the row is not a complete, valid monitor. A row that only
	// lacks a field, or has one this server does not know, is not damaged: that is what
	// an upgrade or a rollback leaves behind, and it would hit every monitor at once.
	damaged bool
}

// decodeRow decodes the row stored under slug, one field at a time, so that a bad
// field does not hide which of the others are good.
func decodeRow(slug string, raw []byte) row {
	r := row{known: map[string]bool{}}
	var fields map[string]json.RawMessage
	r.damaged = json.Unmarshal(raw, &fields) != nil
	for name, value := range fields {
		one, err := json.Marshal(map[string]json.RawMessage{name: value})
		if err != nil || json.Unmarshal(one, &r.Monitor) != nil {
			r.damaged = true
			continue
		}
		r.known[name] = string(value) != "null"
	}
	// Covers null and {}. Two rows with one slug would fail the whole scrape.
	if r.Slug != slug {
		r.damaged = true
	}
	r.Slug = slug
	r.Severity = EffectiveSeverity(r.Severity)
	return r
}

// repairs reports whether c can be saved over the damaged row r without quietly losing
// configuration that drives an alert. Counters and timestamps may be lost.
func (c CheckIn) repairs(r row) bool {
	if c.Status == StatusRegister {
		return true // authoritative: what it leaves out is meant to be unset
	}
	return (r.known["next_expected"] || c.NextExpectedAt > 0 || c.IntervalSeconds > 0) &&
		(r.known["grace_seconds"] || c.GraceSeconds > 0) &&
		(r.known["max_runtime_seconds"] || c.MaxRuntimeSeconds > 0) &&
		(r.known["severity"] || c.Severity != nil)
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
// scope decides whether the caller may do this at all.
func (s *Store) Apply(slug string, scope Scope, c CheckIn) (Monitor, error) {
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
		m := Monitor{Slug: slug, Severity: SeverityWarning}
		raw := b.Get([]byte(slug))
		var old row
		if raw != nil {
			old = decodeRow(slug, raw)
			m = old.Monitor
		}
		project, e := scope.project(raw != nil, m.Project, c.Project)
		if e != nil {
			return e
		}
		m.Project = project
		if old.damaged {
			if !c.repairs(old) {
				return fmt.Errorf("%w: %s", ErrUnreadable, slug)
			}
			repaired = true
		}
		now := s.now().Unix()
		m.LastSeen = now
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
			m.LastOutcome = StatusOK
			m.LastDuration = c.DurationSeconds
			m.RunsOK++
			// Terminal: clear the in-progress marker so the hung rule
			// (last_start > last_success) cannot re-fire for a completed run.
			m.LastStart = 0
			setNext()
		case StatusFail:
			updateMetaIfSet()
			m.LastFailure = now
			m.LastOutcome = StatusFail
			m.LastDuration = c.DurationSeconds
			m.RunsFail++
			// Terminal: a reported failure already pages via PulseMonitorFailed;
			// clear LastStart so the same run does not ALSO become a hung alert
			// after max_runtime elapses.
			m.LastStart = 0
			setNext()
		}
		raw, e = json.Marshal(m)
		if e != nil {
			return e
		}
		out = m
		return b.Put([]byte(slug), raw)
	})
	if err == nil && repaired {
		slog.Warn("repaired damaged monitor row", "slug", slug, "project", out.Project)
	}
	return out, err
}

// Get returns the monitor for slug, if present. For a damaged row it returns the
// readable fields and ErrUnreadable.
func (s *Store) Get(slug string) (Monitor, bool, error) {
	var m Monitor
	found := false
	err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(bucket).Get([]byte(slug))
		if raw == nil {
			return nil
		}
		found = true
		r := decodeRow(slug, raw)
		m = r.Monitor
		if r.damaged {
			return fmt.Errorf("%w: %s", ErrUnreadable, slug)
		}
		return nil
	})
	return m, found, err
}

// List returns all readable monitors and the number of unreadable rows. One bad row
// must not hide the others.
func (s *Store) List() (ms []Monitor, unreadable int, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucket).ForEach(func(k, v []byte) error {
			r := decodeRow(string(k), v)
			if r.damaged {
				unreadable++
				return nil
			}
			ms = append(ms, r.Monitor)
			return nil
		})
	})
	return ms, unreadable, err
}

// Sweep is the result of one expiry sweep.
type Sweep struct {
	Expired    []Monitor // removed
	Unreadable []string  // slugs of rows that were kept although they are damaged or have no readable age
}

// ExpireOlderThan removes monitors not seen within ttl. This is the TTL auto-expiry
// that stops decommissioned crons from phantom-alerting forever.
//
// Only a readable age counts. A row whose last_seen or next_expected is unreadable or
// missing stays, and is reported, until a check-in rewrites it. Deleting it would drop
// a monitor whose job may be dead, without an alert.
func (s *Store) ExpireOlderThan(ttl time.Duration) (Sweep, error) {
	cutoff := s.now().Add(-ttl).Unix()
	var res Sweep
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		// Collect first: deleting during cursor iteration is unsafe.
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			r := decodeRow(string(k), v)
			dated := r.known["last_seen"] && r.known["next_expected"]
			// Reap only a monitor that is BOTH unseen for the TTL window AND past
			// its next expected run by that window (or has no known schedule). This
			// keeps long-interval jobs alive until well after they were actually
			// due — e.g. a monthly cron must not be deleted a day before its next
			// run by a 30d sweep, which would erase its series so a real miss can
			// never alert.
			stale := r.LastSeen < cutoff && (r.NextExpected == 0 || r.NextExpected < cutoff)
			switch {
			case dated && stale:
				res.Expired = append(res.Expired, r.Monitor)
			case !dated || r.damaged:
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

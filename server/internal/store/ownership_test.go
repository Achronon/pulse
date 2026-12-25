package store

import (
	"errors"
	"testing"
)

// A scoped check-in must not be able to hijack/move a monitor owned by another
// project, even if it knows the slug.
func TestCrossProjectWriteRejected(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Apply("shared-slug", Scope{Project: "empera"}, CheckIn{Status: StatusOK, Project: "empera", IntervalSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	_, err := s.Apply("shared-slug", Scope{Project: "ops"}, CheckIn{Status: StatusOK, Project: "ops", IntervalSeconds: 60})
	if !errors.Is(err, ErrProjectMismatch) {
		t.Fatalf("expected ErrProjectMismatch, got %v", err)
	}
	// original owner unchanged
	if m, _, _ := s.Get("shared-slug"); m.Project != "empera" {
		t.Errorf("project was overwritten to %q", m.Project)
	}
	// the rightful owner can still write
	if _, err := s.Apply("shared-slug", Scope{Project: "empera"}, CheckIn{Status: StatusOK, Project: "empera", IntervalSeconds: 60}); err != nil {
		t.Errorf("owner write rejected: %v", err)
	}
	// a wildcard/admin check-in (empty project) is exempt
	if _, err := s.Apply("shared-slug", Scope{Wildcard: true}, CheckIn{Status: StatusOK, IntervalSeconds: 60}); err != nil {
		t.Errorf("wildcard write rejected: %v", err)
	}
}

func TestNegativeValuesRejected(t *testing.T) {
	s := newTestStore(t)
	for _, c := range []CheckIn{
		{Status: StatusRegister, GraceSeconds: -1},
		{Status: StatusRegister, MaxRuntimeSeconds: -5},
		{Status: StatusRegister, IntervalSeconds: -10},
		{Status: StatusOK, DurationSeconds: -0.5},
		{Status: StatusRegister, NextExpectedAt: -1},
	} {
		if _, err := s.Apply("job", Scope{Wildcard: true}, c); !errors.Is(err, ErrNegativeValue) {
			t.Errorf("CheckIn %+v: expected ErrNegativeValue, got %v", c, err)
		}
	}
}

// HLM-1070: a scoped check-in must not claim a monitor that has no project. It
// would relabel the monitor and could clear its schedule, which turns off the late
// and hung alerts without a trace.
func TestScopedWriteToProjectlessMonitorRejected(t *testing.T) {
	s := newTestStore(t)
	before, err := s.Apply("no-project", Scope{Wildcard: true}, CheckIn{Status: StatusRegister, IntervalSeconds: 60, GraceSeconds: 30, MaxRuntimeSeconds: 90})
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []Status{StatusRegister, StatusStart, StatusOK, StatusFail} {
		if _, err := s.Apply("no-project", Scope{Project: "b"}, CheckIn{Status: status, Project: "b"}); !errors.Is(err, ErrProjectMismatch) {
			t.Errorf("%s: got %v, want ErrProjectMismatch", status, err)
		}
	}
	after, _, err := s.Get("no-project")
	if err != nil {
		t.Fatal(err)
	}
	if after != before {
		t.Errorf("monitor changed:\nbefore %+v\nafter  %+v", before, after)
	}

	// The wildcard token keeps its rights, including giving the monitor a project.
	if _, err := s.Apply("no-project", Scope{Wildcard: true}, CheckIn{Status: StatusOK}); err != nil {
		t.Errorf("wildcard write: %v", err)
	}
}

func TestScopedWriteCreatesNewMonitor(t *testing.T) {
	s := newTestStore(t)
	m, err := s.Apply("brand-new", Scope{Project: "b"}, CheckIn{Status: StatusStart, Project: "b", IntervalSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	if m.Project != "b" || m.NextExpected == 0 {
		t.Errorf("new monitor = %+v", m)
	}
}

// A caller whose scope was never set must not end up with the rights of the wildcard.
func TestZeroScopeMayWriteNothing(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Apply("no-project", Scope{Wildcard: true}, CheckIn{Status: StatusOK}); err != nil {
		t.Fatal(err)
	}
	for _, slug := range []string{"no-project", "brand-new"} {
		if _, err := s.Apply(slug, Scope{}, CheckIn{Status: StatusOK, Project: "p"}); !errors.Is(err, ErrProjectMismatch) {
			t.Errorf("%s: %v, want ErrProjectMismatch", slug, err)
		}
	}
}

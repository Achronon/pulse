package store

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// A sweep deletes for good, so it may only use an age it could read. Zero is not an
// age: it is also what an unreadable, null or missing field looks like.
func TestSweepNeedsAReadableAge(t *testing.T) {
	const old = 1_600_000_000
	now := time.Unix(1_700_000_000, 0)
	for _, damage := range []string{"", `,"runs_ok":"x"`} { // the rest of the row is fine, or not
		for name, tc := range map[string]struct {
			age    string
			expire bool
		}{
			"both old":                 {fmt.Sprintf(`"last_seen":%d,"next_expected":%d`, old, old), true},
			"old, no schedule":         {fmt.Sprintf(`"last_seen":%d,"next_expected":0`, old), true},
			"old, due later":           {fmt.Sprintf(`"last_seen":%d,"next_expected":1800000000`, old), false},
			"next_expected unreadable": {fmt.Sprintf(`"last_seen":%d,"next_expected":"x"`, old), false},
			"next_expected null":       {fmt.Sprintf(`"last_seen":%d,"next_expected":null`, old), false},
			"next_expected missing":    {fmt.Sprintf(`"last_seen":%d`, old), false},
			"last_seen unreadable":     {fmt.Sprintf(`"last_seen":"x","next_expected":%d`, old), false},
			"last_seen null":           {fmt.Sprintf(`"last_seen":null,"next_expected":%d`, old), false},
			"last_seen missing":        {fmt.Sprintf(`"next_expected":%d`, old), false},
		} {
			t.Run(name+damage, func(t *testing.T) {
				s := newTestStore(t)
				s.now = func() time.Time { return now }
				putRaw(t, s, "job", fmt.Sprintf(`{"slug":"job","project":"p",%s%s}`, tc.age, damage))
				res, err := s.ExpireOlderThan(24 * time.Hour)
				if err != nil {
					t.Fatal(err)
				}
				if got := len(res.Expired) == 1; got != tc.expire {
					t.Errorf("expired = %v, want %v", got, tc.expire)
				}
				if _, found, _ := s.Get("job"); found == tc.expire {
					t.Errorf("row still there = %v", found)
				}
				// A kept row is reported unless it is healthy and simply not due yet.
				report := !tc.expire && (damage != "" || name != "old, due later")
				if got := slices.Contains(res.Unreadable, "job"); got != report {
					t.Errorf("reported = %v, want %v", got, report)
				}
			})
		}
	}
}

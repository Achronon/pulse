package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// The alert rules use increase(), which misses the first event of a series that
// appears together with it. So every series must be there, at zero, from the start.
func TestServerSeriesExistFromTheStart(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewServer(reg, "abc")
	expect := func(lines ...string) {
		t.Helper()
		rec := httptest.NewRecorder()
		promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		for _, line := range lines {
			if !strings.Contains(rec.Body.String(), "\n"+line+"\n") {
				t.Errorf("no %q in:\n%s", line, rec.Body)
			}
		}
	}
	expect(
		`pulse_checkins_total{outcome="ok"} 0`,
		`pulse_checkins_total{outcome="unauthorized"} 0`,
		`pulse_checkins_total{outcome="invalid"} 0`,
		`pulse_checkins_total{outcome="forbidden"} 0`,
		`pulse_checkins_total{outcome="store_error"} 0`,
		"pulse_store_write_errors_total 0",
		"pulse_monitors_expired_total 0",
		"pulse_last_successful_sweep_timestamp_seconds 0",
		`pulse_build_info{revision="abc"} 1`,
	)

	m.CheckIn(OutcomeOK)
	m.CheckIn(OutcomeStoreError)
	m.Swept(3, time.Unix(1000, 0))
	expect(
		`pulse_checkins_total{outcome="ok"} 1`,
		`pulse_checkins_total{outcome="store_error"} 1`,
		"pulse_store_write_errors_total 1", // only the store error
		"pulse_monitors_expired_total 3",
		"pulse_last_successful_sweep_timestamp_seconds 1000",
	)
}

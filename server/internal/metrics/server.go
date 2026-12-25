package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Outcomes of a check-in request. The set is closed: slugs, projects and addresses
// must never become labels here, because callers control them.
const (
	OutcomeOK           = "ok"
	OutcomeUnauthorized = "unauthorized"
	OutcomeInvalid      = "invalid"
	OutcomeForbidden    = "forbidden"
	OutcomeStoreError   = "store_error"
)

// Server holds the metrics about pulse itself. They start at zero with each process.
type Server struct {
	checkins         *prometheus.CounterVec
	storeWriteErrors prometheus.Counter
	expired          prometheus.Counter
	lastSweep        prometheus.Gauge
}

// NewServer registers the server metrics with reg. revision is the commit the binary
// was built from.
func NewServer(reg prometheus.Registerer, revision string) *Server {
	m := &Server{
		checkins: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pulse_checkins_total",
			Help: "Check-in requests by outcome.",
		}, []string{"outcome"}),
		storeWriteErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulse_store_write_errors_total",
			Help: "Check-ins lost because the store could not save them.",
		}),
		expired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pulse_monitors_expired_total",
			Help: "Monitors removed by the expiry sweep.",
		}),
		lastSweep: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pulse_last_successful_sweep_timestamp_seconds",
			Help: "Unix time of the last expiry sweep that succeeded; 0 if none has since the start.",
		}),
	}
	build := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "pulse_build_info",
		Help:        "Commit the running server was built from; constant 1.",
		ConstLabels: prometheus.Labels{"revision": revision},
	})
	build.Set(1)
	reg.MustRegister(m.checkins, m.storeWriteErrors, m.expired, m.lastSweep, build)

	// Export every outcome from the start. increase() misses the first event of a
	// series that appears together with it.
	for _, o := range []string{OutcomeOK, OutcomeUnauthorized, OutcomeInvalid, OutcomeForbidden, OutcomeStoreError} {
		m.checkins.WithLabelValues(o)
	}
	return m
}

// CheckIn counts one check-in request.
func (m *Server) CheckIn(outcome string) {
	m.checkins.WithLabelValues(outcome).Inc()
	if outcome == OutcomeStoreError {
		m.storeWriteErrors.Inc()
	}
}

// Swept records a successful expiry sweep that removed expired monitors.
func (m *Server) Swept(expired int, at time.Time) {
	m.expired.Add(float64(expired))
	m.lastSweep.Set(float64(at.Unix()))
}

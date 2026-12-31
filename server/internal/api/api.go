// Package api is the pulse HTTP check-in surface.
package api

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Achronon/pulse/server/internal/metrics"
	"github.com/Achronon/pulse/server/internal/store"
)

// tokenEntry binds a bearer token to what it may write to.
type tokenEntry struct {
	token string
	scope store.Scope
}

// Authenticator validates bearer tokens in constant time.
type Authenticator struct {
	entries []tokenEntry
}

// NewAuthenticator builds an authenticator from an optional single wildcard
// token and a map of token->project pairs. A pair without a project is ignored: only
// single may be a wildcard.
func NewAuthenticator(single string, pairs map[string]string) *Authenticator {
	a := &Authenticator{}
	for tok, proj := range pairs {
		if tok != "" && proj != "" {
			a.entries = append(a.entries, tokenEntry{token: tok, scope: store.Scope{Project: proj}})
		}
	}
	if single != "" {
		a.entries = append(a.entries, tokenEntry{token: single, scope: store.Scope{Wildcard: true}})
	}
	return a
}

// Enabled reports whether any token is configured. When false, auth is bypassed
// (intended for local dev only).
func (a *Authenticator) Enabled() bool { return len(a.entries) > 0 }

// lookup returns the scope bound to tok. It compares every entry without
// short-circuiting to avoid leaking token length/prefix via timing.
func (a *Authenticator) lookup(tok string) (scope store.Scope, ok bool) {
	for _, e := range a.entries {
		if subtle.ConstantTimeCompare([]byte(e.token), []byte(tok)) == 1 {
			scope, ok = e.scope, true
		}
	}
	return scope, ok
}

// Server wires the store + authenticator into HTTP handlers.
type Server struct {
	store       *store.Store
	auth        *Authenticator
	allowUnauth bool
	metrics     *metrics.Server
}

// New returns a Server. allowUnauth must be set explicitly (dev only) to permit
// unauthenticated check-ins when no token is configured; otherwise the endpoint
// fails closed.
func New(s *store.Store, a *Authenticator, allowUnauth bool, m *metrics.Server) *Server {
	return &Server{store: s, auth: a, allowUnauth: allowUnauth, metrics: m}
}

// RegisterRoutes attaches the check-in and probe handlers. Closing draining
// withdraws readiness without cancelling any check-in request.
func (s *Server) RegisterRoutes(mux *http.ServeMux, draining <-chan struct{}) {
	mux.HandleFunc("POST /v1/checkin/{slug}", s.handleCheckin)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		select {
		case <-draining:
			http.Error(w, "draining", http.StatusServiceUnavailable)
		default:
			s.handleReadyz(w)
		}
	})
}

// A pod with an unreadable store should not receive new traffic.
// Failed writes show up in pulse_store_write_errors_total instead.
func (s *Server) handleReadyz(w http.ResponseWriter) {
	if err := s.store.Ping(); err != nil {
		slog.Error("readyz: store cannot be read", "err", err)
		http.Error(w, "store unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

type requestMetaKey struct{}

// requestMeta is what a handler tells RequestLogging about a request.
type requestMeta struct {
	isCheckin bool
	slug      string
	project   string
	errReason string
}

func metaFromContext(ctx context.Context) *requestMeta {
	if m, ok := ctx.Value(requestMetaKey{}).(*requestMeta); ok {
		return m
	}
	return &requestMeta{}
}

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if !r.wroteHeader {
		r.status = code
		r.wroteHeader = true
		r.ResponseWriter.WriteHeader(code)
	}
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if !r.wroteHeader {
		r.status = http.StatusOK
		r.wroteHeader = true
	}
	return r.ResponseWriter.Write(p)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

// RequestLogging attaches or echoes a bounded X-Request-ID on every HTTP response
// and logs structured JSON for every check-in request and any status >= 400
// response without leaking Authorization headers or bearer tokens. Everything the
// caller controls is cut to a fixed length, because callers need no token to be logged.
func RequestLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := resolveRequestID(r.Header.Get("X-Request-ID"))
		meta := &requestMeta{}
		w.Header().Set("X-Request-ID", reqID)

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		ctx := context.WithValue(r.Context(), requestMetaKey{}, meta)
		next.ServeHTTP(rec, r.WithContext(ctx))

		if !meta.isCheckin && rec.status < http.StatusBadRequest {
			return
		}

		level := slog.LevelInfo
		if rec.status >= http.StatusInternalServerError {
			level = slog.LevelError
		} else if rec.status >= http.StatusBadRequest {
			level = slog.LevelWarn
		}

		durationMs := float64(time.Since(start).Microseconds()) / 1000.0
		attrs := make([]slog.Attr, 0, 8)
		attrs = append(attrs,
			slog.String("request_id", reqID),
			slog.String("method", clip(r.Method, 16)),
			slog.String("path", clip(r.URL.Path, 128)),
		)
		if meta.isCheckin || meta.slug != "" {
			attrs = append(attrs, slog.String("slug", meta.slug))
		}
		if meta.isCheckin || meta.project != "" {
			attrs = append(attrs, slog.String("project", clip(meta.project, 64)))
		}
		attrs = append(attrs,
			slog.Int("status", rec.status),
			slog.Float64("duration_ms", durationMs),
		)
		if rec.status >= http.StatusBadRequest {
			errReason := meta.errReason
			if errReason == "" {
				errReason = fallbackErrorReason(rec.status)
			}
			attrs = append(attrs, slog.String("error", errReason))
		}
		slog.LogAttrs(r.Context(), level, "http_request", attrs...)
	})
}

func clip(s string, n int) string { return s[:min(len(s), n)] }

func resolveRequestID(raw string) string {
	if validRequestID(raw) {
		return raw
	}
	return generateRequestID()
}

func validRequestID(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b < 0x21 || b > 0x7e {
			return false
		}
	}
	return true
}

func generateRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b[:])
}

func fallbackErrorReason(status int) string {
	if text := http.StatusText(status); text != "" {
		return strings.ToLower(strings.ReplaceAll(text, " ", "_"))
	}
	return "http_error"
}

type checkinRequest struct {
	Status            string  `json:"status"`
	Project           string  `json:"project"`
	Severity          *string `json:"severity"`
	NextExpectedAt    int64   `json:"next_expected_at"`
	IntervalSeconds   int64   `json:"interval_seconds"`
	GraceSeconds      int64   `json:"grace_seconds"`
	MaxRuntimeSeconds int64   `json:"max_runtime_seconds"`
	DurationSeconds   float64 `json:"duration_seconds"`
}

func (s *Server) handleCheckin(w http.ResponseWriter, r *http.Request) {
	meta := metaFromContext(r.Context())
	meta.isCheckin = true
	refuse := func(code int, outcome, reason, message string) {
		s.metrics.CheckIn(outcome)
		meta.errReason = reason
		http.Error(w, message, code)
	}

	slug := r.PathValue("slug")
	if !store.ValidSlug(slug) {
		refuse(http.StatusBadRequest, metrics.OutcomeInvalid, "invalid_slug", "invalid slug")
		return
	}
	meta.slug = slug // only a valid slug is logged: it is short and plain
	scope, ok := s.authorize(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		refuse(http.StatusUnauthorized, metrics.OutcomeUnauthorized, "unauthorized", "unauthorized")
		return
	}
	meta.project = scope.Project

	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	var req checkinRequest
	if err := dec.Decode(&req); err != nil {
		refuse(http.StatusBadRequest, metrics.OutcomeInvalid, "bad_request", "bad request: "+err.Error())
		return
	}
	// Reject trailing data (e.g. `{...} garbage` or two concatenated objects) so a
	// malformed body cannot smuggle a mutation past the field validation above.
	if dec.Decode(&struct{}{}) != io.EOF {
		refuse(http.StatusBadRequest, metrics.OutcomeInvalid, "trailing_data", "unexpected trailing data")
		return
	}

	if scope.Wildcard {
		meta.project = req.Project
	}

	if !store.ValidStatus(req.Status) {
		refuse(http.StatusBadRequest, metrics.OutcomeInvalid, "invalid_status", "invalid status")
		return
	}

	_, err := s.store.Apply(slug, scope, store.CheckIn{
		Status:            store.Status(req.Status),
		Project:           req.Project,
		Severity:          req.Severity,
		NextExpectedAt:    req.NextExpectedAt,
		IntervalSeconds:   req.IntervalSeconds,
		GraceSeconds:      req.GraceSeconds,
		MaxRuntimeSeconds: req.MaxRuntimeSeconds,
		DurationSeconds:   req.DurationSeconds,
	})
	switch {
	case err == nil:
		s.metrics.CheckIn(metrics.OutcomeOK)
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, store.ErrNegativeValue):
		refuse(http.StatusBadRequest, metrics.OutcomeInvalid, "negative_value", "negative timing values not allowed")
	case errors.Is(err, store.ErrInvalidSeverity):
		refuse(http.StatusBadRequest, metrics.OutcomeInvalid, "invalid_severity", "invalid severity")
	case errors.Is(err, store.ErrProjectMismatch):
		// The slug belongs to another project or to none. Don't leak which; just forbid.
		refuse(http.StatusForbidden, metrics.OutcomeForbidden, "project_mismatch", "forbidden")
	default:
		slog.Error("check-in not saved", "slug", slug, "err", err)
		refuse(http.StatusInternalServerError, metrics.OutcomeStoreError, "store_error", "internal error")
	}
}

// authorize returns what the caller of a request may write to. When no token is
// configured it fails closed unless allowUnauth was explicitly set (dev only).
func (s *Server) authorize(r *http.Request) (scope store.Scope, ok bool) {
	if !s.auth.Enabled() {
		return store.Scope{Wildcard: true}, s.allowUnauth
	}
	tok, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !found {
		return store.Scope{}, false
	}
	return s.auth.lookup(tok)
}

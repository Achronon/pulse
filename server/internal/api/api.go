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

	"github.com/Achronon/pulse/server/internal/store"
)

// tokenEntry binds a bearer token to a project. A project of "" is a wildcard
// token that may act for any project (and trusts the request's project field).
type tokenEntry struct {
	token   string
	project string
}

// Authenticator validates bearer tokens in constant time.
type Authenticator struct {
	entries []tokenEntry
}

// NewAuthenticator builds an authenticator from an optional single wildcard
// token and a map of token->project pairs.
func NewAuthenticator(single string, pairs map[string]string) *Authenticator {
	a := &Authenticator{}
	for tok, proj := range pairs {
		if tok != "" {
			a.entries = append(a.entries, tokenEntry{token: tok, project: proj})
		}
	}
	if single != "" {
		a.entries = append(a.entries, tokenEntry{token: single, project: ""})
	}
	return a
}

// Enabled reports whether any token is configured. When false, auth is bypassed
// (intended for local dev only).
func (a *Authenticator) Enabled() bool { return len(a.entries) > 0 }

// lookup returns the project bound to tok. It compares every entry without
// short-circuiting to avoid leaking token length/prefix via timing.
func (a *Authenticator) lookup(tok string) (project string, ok bool) {
	for _, e := range a.entries {
		if subtle.ConstantTimeCompare([]byte(e.token), []byte(tok)) == 1 {
			project, ok = e.project, true
		}
	}
	return project, ok
}

// Server wires the store + authenticator into HTTP handlers.
type Server struct {
	store       *store.Store
	auth        *Authenticator
	allowUnauth bool
}

// New returns a Server. allowUnauth must be set explicitly (dev only) to permit
// unauthenticated check-ins when no token is configured; otherwise the endpoint
// fails closed.
func New(s *store.Store, a *Authenticator, allowUnauth bool) *Server {
	return &Server{store: s, auth: a, allowUnauth: allowUnauth}
}

// RegisterRoutes attaches the check-in and health handlers to mux.
func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle("POST /v1/checkin/{slug}", RequestLogging(http.HandlerFunc(s.handleCheckin)))
	mux.Handle("GET /healthz", RequestLogging(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
}

type requestMetaKey struct{}

type requestMeta struct {
	requestID string
	isCheckin bool
	slug      string
	project   string
	errReason string
}

func metaFromContext(ctx context.Context) *requestMeta {
	m, _ := ctx.Value(requestMetaKey{}).(*requestMeta)
	return m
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
// response without leaking Authorization headers or bearer tokens.
// It is idempotent if already applied by an outer middleware.
func RequestLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if metaFromContext(r.Context()) != nil {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		reqID := resolveRequestID(r.Header.Get("X-Request-ID"))
		meta := &requestMeta{requestID: reqID}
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
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
		)
		if meta.isCheckin || meta.slug != "" {
			attrs = append(attrs, slog.String("slug", meta.slug))
		}
		if meta.isCheckin || meta.project != "" {
			attrs = append(attrs, slog.String("project", meta.project))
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
	slug := r.PathValue("slug")
	if meta != nil {
		meta.isCheckin = true
		meta.slug = slug
	}
	if !store.ValidSlug(slug) {
		if meta != nil {
			meta.errReason = "invalid_slug"
		}
		http.Error(w, "invalid slug", http.StatusBadRequest)
		return
	}
	tokenProject, ok := s.authProject(r)
	if !ok {
		if meta != nil {
			meta.errReason = "unauthorized"
		}
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if meta != nil && tokenProject != "" {
		meta.project = tokenProject
	}

	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	var req checkinRequest
	if err := dec.Decode(&req); err != nil {
		if meta != nil {
			meta.errReason = "bad_request"
		}
		http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
		return
	}
	// Reject trailing data (e.g. `{...} garbage` or two concatenated objects) so a
	// malformed body cannot smuggle a mutation past the field validation above.
	if dec.Decode(&struct{}{}) != io.EOF {
		if meta != nil {
			meta.errReason = "trailing_data"
		}
		http.Error(w, "unexpected trailing data", http.StatusBadRequest)
		return
	}

	// A scoped token forces its project; a wildcard token trusts the request.
	project := req.Project
	if tokenProject != "" {
		project = tokenProject
	}
	if meta != nil {
		meta.project = project
	}

	if !store.ValidStatus(req.Status) {
		if meta != nil {
			meta.errReason = "invalid_status"
		}
		http.Error(w, "invalid status", http.StatusBadRequest)
		return
	}

	_, err := s.store.Apply(slug, store.CheckIn{
		Status:            store.Status(req.Status),
		Project:           project,
		Severity:          req.Severity,
		NextExpectedAt:    req.NextExpectedAt,
		IntervalSeconds:   req.IntervalSeconds,
		GraceSeconds:      req.GraceSeconds,
		MaxRuntimeSeconds: req.MaxRuntimeSeconds,
		DurationSeconds:   req.DurationSeconds,
	})
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, store.ErrNegativeValue):
		if meta != nil {
			meta.errReason = "negative_value"
		}
		http.Error(w, "negative timing values not allowed", http.StatusBadRequest)
	case errors.Is(err, store.ErrInvalidSeverity):
		if meta != nil {
			meta.errReason = "invalid_severity"
		}
		http.Error(w, "invalid severity", http.StatusBadRequest)
	case errors.Is(err, store.ErrProjectMismatch):
		if meta != nil {
			meta.errReason = "project_mismatch"
		}
		// Slug is owned by another project — don't leak which; just forbid.
		http.Error(w, "forbidden", http.StatusForbidden)
	default:
		if meta != nil {
			meta.errReason = "store_error"
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

// authProject returns the project a request is authorized for. When no token is
// configured it fails closed unless allowUnauth was explicitly set (dev only).
func (s *Server) authProject(r *http.Request) (project string, ok bool) {
	if !s.auth.Enabled() {
		return "", s.allowUnauth
	}
	tok, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !found {
		return "", false
	}
	return s.auth.lookup(tok)
}

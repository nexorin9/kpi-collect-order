// Package auth is the authentication boundary for the
// 绩效月结到数编排助手 REST API.
//
// The package ships only an API-Key verifier today; the public
// surface is intentionally small so a JWT or OAuth verifier can slot
// in without rewiring the server.  All verifiers MUST satisfy the
// [Verifier] interface and MUST be safe to call from concurrent
// request goroutines.
//
// # Extension path
//
//   - JWT bearer tokens (ES256 / RS256): implement the [Verifier]
//     interface and call jwt.Parse in Verify; the server picks the
//     verifier from configuration (e.g. KCO_AUTH_MODE=api_key|jwt).
//   - OAuth2 access tokens with introspection: replace the constant
//     comparison with an HTTP roundtrip to the introspection endpoint
//     and a small response cache; [Verifier.Verify] stays synchronous
//     from the caller's perspective and the [Middleware] keeps the
//     response envelope stable.
//
// The middleware never writes the API key into audit logs; verifiers
// that look up user identities should write the resolved subject
// instead.  The [Verifier] interface deliberately exposes a plain
// string credential so a future JWT verifier can pass the raw token
// into its parser without leaking through the auth boundary.
package auth

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
)

// Verifier validates a credential presented by the caller.  When
// non-nil, the returned error MUST implement HTTPStatus() (or be an
// *AuthError) so the middleware can map a structured code onto a
// response envelope.
type Verifier interface {
	Verify(ctx context.Context, credential string) error
}

// AuthError is the structured rejection reason shared by every
// built-in verifier.  Callers should match on Code (e.g. "missing_api_key")
// rather than Message, which is a human-readable hint only.
type AuthError struct {
	Code    string
	Status  int
	Message string
}

// Error implements the error interface.
func (e *AuthError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// HTTPStatus lets the middleware pick a response code without
// matching fragile strings.
func (e *AuthError) HTTPStatus() int {
	if e == nil || e.Status == 0 {
		return http.StatusForbidden
	}
	return e.Status
}

// As makes AuthError compatible with errors.As-based unwrap, so the
// middleware can lift a structured code without string-matching.
func (e *AuthError) As(target any) bool {
	if t, ok := target.(**AuthError); ok {
		*t = e
		return true
	}
	return false
}

// NewAuthError builds an AuthError; helper for tests and future
// verifiers that want to share the envelope.
func NewAuthError(code string, status int, message string) *AuthError {
	return &AuthError{Code: code, Status: status, Message: message}
}

// APIKeyVerifier accepts a constant API key.  The comparison is done
// in constant time so timing oracles cannot leak key bytes.  When the
// expected key is empty the verifier refuses every request; this is
// intentional so a misconfigured production deployment cannot fall
// through to "auth disabled" silently.
type APIKeyVerifier struct {
	expectedKey string
}

// NewAPIKeyVerifier builds an APIKeyVerifier that compares the
// supplied credential against expectedKey using subtle.ConstantTimeCompare.
func NewAPIKeyVerifier(expectedKey string) *APIKeyVerifier {
	return &APIKeyVerifier{expectedKey: strings.TrimSpace(expectedKey)}
}

// Verify returns nil when credential matches expectedKey.  An empty
// credential is rejected with code=missing_api_key (403); a non-empty
// but mismatching credential is rejected with code=invalid_api_key (403).
func (v *APIKeyVerifier) Verify(_ context.Context, credential string) error {
	if v == nil {
		return NewAuthError("auth_unconfigured", http.StatusForbidden, "auth verifier is not configured")
	}
	if strings.TrimSpace(v.expectedKey) == "" {
		return NewAuthError("auth_unconfigured", http.StatusForbidden, "auth verifier is not configured")
	}
	cred := strings.TrimSpace(credential)
	if cred == "" {
		return NewAuthError("missing_api_key", http.StatusForbidden, "API key is required")
	}
	if subtle.ConstantTimeCompare([]byte(cred), []byte(v.expectedKey)) != 1 {
		return NewAuthError("invalid_api_key", http.StatusForbidden, "API key does not match")
	}
	return nil
}

// ExpectedKey exposes the configured key for tests that need to know
// what to send.  Production callers must not surface this value over
// HTTP.
func (v *APIKeyVerifier) ExpectedKey() string {
	if v == nil {
		return ""
	}
	return v.expectedKey
}

// CredentialSource extracts a credential from the incoming request.
// Returning an empty string is fine; the verifier decides whether
// that is acceptable.
type CredentialSource func(r *http.Request) string

// HeaderSource reads the credential from a specific request header.
func HeaderSource(name string) CredentialSource {
	return func(r *http.Request) string {
		if r == nil {
			return ""
		}
		return strings.TrimSpace(r.Header.Get(name))
	}
}

// AuthorizationBearerSource reads the credential from an
// "Authorization: Bearer <token>" header.
func AuthorizationBearerSource(r *http.Request) string {
	if r == nil {
		return ""
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) < 8 {
		return ""
	}
	if !strings.EqualFold(auth[:6], "Bearer") {
		return ""
	}
	return strings.TrimSpace(auth[7:])
}

// DefaultSource prefers X-API-Key, then falls back to
// Authorization: Bearer, mirroring the order the server's
// /v1/trials/{id}/promote endpoint already accepts.
func DefaultSource(r *http.Request) string {
	if v := HeaderSource("X-API-Key")(r); v != "" {
		return v
	}
	return AuthorizationBearerSource(r)
}

// Middleware wraps an http.Handler and enforces the configured
// verifier.  When verifier is nil the middleware is a no-op, which
// lets the test server boot without an auth check.
type Middleware struct {
	verifier Verifier
	source   CredentialSource
}

// NewMiddleware builds an auth Middleware.  When source is nil
// DefaultSource is used.
func NewMiddleware(v Verifier, source CredentialSource) *Middleware {
	if source == nil {
		source = DefaultSource
	}
	return &Middleware{verifier: v, source: source}
}

// Verifier exposes the configured verifier for diagnostic purposes.
func (m *Middleware) Verifier() Verifier {
	if m == nil {
		return nil
	}
	return m.verifier
}

// Wrap installs the middleware in front of next.  When the verifier
// is nil Wrap returns next unchanged.
func (m *Middleware) Wrap(next http.Handler) http.Handler {
	if m == nil || m.verifier == nil || next == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		credential := m.source(r)
		if err := m.verifier.Verify(r.Context(), credential); err != nil {
			writeAuthError(w, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// writeAuthError renders the structured envelope shared by every
// auth rejection: {"error": "...", "code": "...", "status": N}.
func writeAuthError(w http.ResponseWriter, err error) {
	status := http.StatusForbidden
	code := "auth_failed"
	var ae *AuthError
	if errors.As(err, &ae) {
		if ae.Status != 0 {
			status = ae.Status
		}
		code = ae.Code
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error":  err.Error(),
		"code":   code,
		"status": status,
	})
}

// PlanHashMiddleware validates the X-Plan-Hash request header against
// a checker function.  It is independent of the auth middleware so
// that a future JWT verifier can be wired without breaking the
// plan-hash contract that the gate machine enforces.
//
// checker receives the header value and returns nil when it matches
// the persisted record.  The header is named X-Plan-Hash so existing
// /v1/trials/{id}/sign and /v1/trials/{id}/promote callers do not
// need to change their request shape; the server's plan-hash
// extraction lives in cmd/api/internal/server.
type PlanHashMiddleware struct {
	checker func(ctx context.Context, value string) error
}

// NewPlanHashMiddleware builds a plan-hash middleware.  When checker
// is nil Wrap returns next unchanged (useful for tests).
func NewPlanHashMiddleware(checker func(ctx context.Context, value string) error) *PlanHashMiddleware {
	return &PlanHashMiddleware{checker: checker}
}

// Wrap installs the middleware in front of next.  Rejections emit a
// 403 with code=plan_hash_mismatch or plan_hash_missing and a stable
// envelope.
func (m *PlanHashMiddleware) Wrap(next http.Handler) http.Handler {
	if m == nil || m.checker == nil || next == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		value := strings.TrimSpace(r.Header.Get("X-Plan-Hash"))
		if value == "" {
			writeAuthError(w, NewAuthError("plan_hash_missing", http.StatusForbidden, "X-Plan-Hash header is required"))
			return
		}
		if err := m.checker(r.Context(), value); err != nil {
			writeAuthError(w, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// PlanHashError marks a rejected plan-hash so the middleware can map
// it to a structured code without coupling to cmd/api/internal/server.
func PlanHashError(reason string) *AuthError {
	if reason == "" {
		reason = "plan_hash does not match the registered dry-run"
	}
	return NewAuthError("plan_hash_mismatch", http.StatusForbidden, reason)
}
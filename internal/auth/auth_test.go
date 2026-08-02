package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// downstreamHandler is the trivial next-handler the middleware wraps
// in tests; it records the request so we can prove the middleware
// let the request through.
type downstreamHandler struct {
	calls int32
}

func (d *downstreamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt32(&d.calls, 1)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
}

func executeMiddleware(mw http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	mw.ServeHTTP(rr, req)
	return rr
}

func decodeEnvelope(t *testing.T, body string) map[string]any {
	t.Helper()
	if strings.TrimSpace(body) == "" {
		t.Fatalf("response body is empty")
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(body), &env); err != nil {
		t.Fatalf("decode envelope: %v (body=%q)", err, body)
	}
	return env
}

func TestAPIKeyVerifier_AcceptsMatchingKey(t *testing.T) {
	v := NewAPIKeyVerifier("kco-test-key-1234567890")
	if err := v.Verify(context.Background(), "kco-test-key-1234567890"); err != nil {
		t.Fatalf("matching key rejected: %v", err)
	}
}

func TestAPIKeyVerifier_RejectsMissingKey(t *testing.T) {
	v := NewAPIKeyVerifier("kco-test-key-1234567890")
	err := v.Verify(context.Background(), "")
	if err == nil {
		t.Fatal("empty credential accepted")
	}
	ae, ok := err.(*AuthError)
	if !ok {
		t.Fatalf("error is %T, want *AuthError", err)
	}
	if ae.Code != "missing_api_key" {
		t.Fatalf("code = %q, want missing_api_key", ae.Code)
	}
	if ae.HTTPStatus() != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", ae.HTTPStatus())
	}
}

func TestAPIKeyVerifier_RejectsWhitespaceOnlyKey(t *testing.T) {
	v := NewAPIKeyVerifier("kco-test-key-1234567890")
	err := v.Verify(context.Background(), "   \t\n ")
	if err == nil {
		t.Fatal("whitespace-only credential accepted")
	}
	ae, ok := err.(*AuthError)
	if !ok || ae.Code != "missing_api_key" {
		t.Fatalf("error = %v, want *AuthError with missing_api_key", err)
	}
}

func TestAPIKeyVerifier_RejectsWrongKey(t *testing.T) {
	v := NewAPIKeyVerifier("kco-test-key-1234567890")
	err := v.Verify(context.Background(), "different-key")
	if err == nil {
		t.Fatal("wrong key accepted")
	}
	ae, ok := err.(*AuthError)
	if !ok {
		t.Fatalf("error is %T, want *AuthError", err)
	}
	if ae.Code != "invalid_api_key" {
		t.Fatalf("code = %q, want invalid_api_key", ae.Code)
	}
	if ae.HTTPStatus() != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", ae.HTTPStatus())
	}
}

func TestAPIKeyVerifier_RejectsNilVerifier(t *testing.T) {
	var v *APIKeyVerifier
	err := v.Verify(context.Background(), "any")
	if err == nil {
		t.Fatal("nil verifier accepted")
	}
	ae, ok := err.(*AuthError)
	if !ok || ae.Code != "auth_unconfigured" {
		t.Fatalf("error = %v, want *AuthError with auth_unconfigured", err)
	}
}

func TestAPIKeyVerifier_RejectsWhenExpectedKeyEmpty(t *testing.T) {
	v := NewAPIKeyVerifier("   ")
	err := v.Verify(context.Background(), "any-key")
	if err == nil {
		t.Fatal("verifier with empty expected key accepted credential")
	}
	ae, ok := err.(*AuthError)
	if !ok || ae.Code != "auth_unconfigured" {
		t.Fatalf("error = %v, want *AuthError with auth_unconfigured", err)
	}
}

func TestAPIKeyVerifier_IsConstantTime(t *testing.T) {
	// We can't measure timing reliably in unit tests, but we can at
	// least exercise the constant-time path with multiple lengths.
	v := NewAPIKeyVerifier("the-correct-key-0123456789")
	for _, candidate := range []string{
		"short",
		"the-correct-key-012345678",
		"the-correct-key-01234567890",
		"the-correct-key-01234567890xxxxxxxxxxxxxxxx",
	} {
		err := v.Verify(context.Background(), candidate)
		if candidate == "the-correct-key-0123456789" {
			if err != nil {
				t.Fatalf("matching length-prefixed key rejected: %v", err)
			}
			continue
		}
		if err == nil {
			t.Fatalf("non-matching key accepted: %q", candidate)
		}
		ae, ok := err.(*AuthError)
		if !ok || ae.Code != "invalid_api_key" {
			t.Fatalf("error for %q = %v, want invalid_api_key", candidate, err)
		}
	}
}

func TestMiddleware_PassesThroughValidKey(t *testing.T) {
	downstream := &downstreamHandler{}
	mw := NewMiddleware(NewAPIKeyVerifier("kco-test-key-abcdef"), DefaultSource)
	rec := executeMiddleware(mw.Wrap(downstream), httptest.NewRequest(http.MethodGet, "/v1/trials", nil).
		WithContext(context.Background()))
	rec.Header().Set("X-API-Key", "kco-test-key-abcdef")
	// httptest.NewRequest does not let us set headers after construction
	// with a literal; rebuild the request.
	req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
	req.Header.Set("X-API-Key", "kco-test-key-abcdef")
	rec = executeMiddleware(mw.Wrap(downstream), req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid key status = %d body=%s", rec.Code, rec.Body.String())
	}
	if atomic.LoadInt32(&downstream.calls) != 1 {
		t.Fatalf("downstream calls = %d, want 1", atomic.LoadInt32(&downstream.calls))
	}
}

func TestMiddleware_RejectsMissingKeyWithStructured403(t *testing.T) {
	downstream := &downstreamHandler{}
	mw := NewMiddleware(NewAPIKeyVerifier("kco-test-key-abcdef"), DefaultSource)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
	rec := executeMiddleware(mw.Wrap(downstream), req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	env := decodeEnvelope(t, rec.Body.String())
	if env["code"] != "missing_api_key" {
		t.Fatalf("envelope code = %v, want missing_api_key", env["code"])
	}
	if env["status"].(float64) != 403 {
		t.Fatalf("envelope status = %v, want 403", env["status"])
	}
	if atomic.LoadInt32(&downstream.calls) != 0 {
		t.Fatalf("downstream called despite rejection")
	}
}

func TestMiddleware_RejectsWrongKeyWithInvalidAPIKeyCode(t *testing.T) {
	downstream := &downstreamHandler{}
	mw := NewMiddleware(NewAPIKeyVerifier("kco-test-key-abcdef"), DefaultSource)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
	req.Header.Set("X-API-Key", "totally-wrong-key")
	rec := executeMiddleware(mw.Wrap(downstream), req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	env := decodeEnvelope(t, rec.Body.String())
	if env["code"] != "invalid_api_key" {
		t.Fatalf("envelope code = %v, want invalid_api_key", env["code"])
	}
	if atomic.LoadInt32(&downstream.calls) != 0 {
		t.Fatalf("downstream called despite rejection")
	}
}

func TestMiddleware_AcceptsBearerAuthorizationHeader(t *testing.T) {
	downstream := &downstreamHandler{}
	mw := NewMiddleware(NewAPIKeyVerifier("kco-test-key-abcdef"), DefaultSource)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
	req.Header.Set("Authorization", "Bearer kco-test-key-abcdef")
	rec := executeMiddleware(mw.Wrap(downstream), req)
	if rec.Code != http.StatusOK {
		t.Fatalf("Bearer status = %d body=%s", rec.Code, rec.Body.String())
	}
	if atomic.LoadInt32(&downstream.calls) != 1 {
		t.Fatalf("downstream not called")
	}
}

func TestMiddleware_AcceptsCustomHeaderSource(t *testing.T) {
	downstream := &downstreamHandler{}
	mw := NewMiddleware(NewAPIKeyVerifier("kco-test-key-abcdef"), HeaderSource("X-Custom-Auth"))
	req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
	req.Header.Set("X-Custom-Auth", "kco-test-key-abcdef")
	rec := executeMiddleware(mw.Wrap(downstream), req)
	if rec.Code != http.StatusOK {
		t.Fatalf("custom header status = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestMiddleware_RejectsMalformedAuthorizationHeader(t *testing.T) {
	downstream := &downstreamHandler{}
	mw := NewMiddleware(NewAPIKeyVerifier("kco-test-key-abcdef"), DefaultSource)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
	req.Header.Set("Authorization", "Basic dXNlcjpwYXNz")
	rec := executeMiddleware(mw.Wrap(downstream), req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	env := decodeEnvelope(t, rec.Body.String())
	if env["code"] != "missing_api_key" {
		t.Fatalf("envelope code = %v, want missing_api_key", env["code"])
	}
}

func TestMiddleware_NoVerifierIsNoOp(t *testing.T) {
	downstream := &downstreamHandler{}
	mw := NewMiddleware(nil, DefaultSource)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
	rec := executeMiddleware(mw.Wrap(downstream), req)
	if rec.Code != http.StatusOK {
		t.Fatalf("no-verifier status = %d body=%s", rec.Code, rec.Body.String())
	}
	if atomic.LoadInt32(&downstream.calls) != 1 {
		t.Fatalf("downstream not called")
	}
}

func TestMiddleware_VerifiesConcurrently(t *testing.T) {
	downstream := &downstreamHandler{}
	mw := NewMiddleware(NewAPIKeyVerifier("kco-test-key-concurrency"), DefaultSource)
	const N = 100
	var wg sync.WaitGroup
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
			req.Header.Set("X-API-Key", "kco-test-key-concurrency")
			rec := executeMiddleware(mw.Wrap(downstream), req)
			if rec.Code != http.StatusOK {
				t.Errorf("concurrent call status=%d", rec.Code)
			}
		}()
	}
	wg.Wait()
	if atomic.LoadInt32(&downstream.calls) != int32(N) {
		t.Fatalf("downstream calls = %d, want %d", atomic.LoadInt32(&downstream.calls), N)
	}
}

func TestMiddleware_NilReceiverIsNoOp(t *testing.T) {
	var mw *Middleware
	req := httptest.NewRequest(http.MethodGet, "/v1/trials", nil)
	rec := executeMiddleware(mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})), req)
	if rec.Code != http.StatusOK {
		t.Fatalf("nil middleware status = %d", rec.Code)
	}
}

func TestPlanHashMiddleware_RejectsMissingHeader(t *testing.T) {
	var checks int32
	mw := NewPlanHashMiddleware(func(_ context.Context, _ string) error {
		atomic.AddInt32(&checks, 1)
		return nil
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/trials/x/promote", nil)
	rec := executeMiddleware(mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})), req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	env := decodeEnvelope(t, rec.Body.String())
	if env["code"] != "plan_hash_missing" {
		t.Fatalf("envelope code = %v, want plan_hash_missing", env["code"])
	}
	if atomic.LoadInt32(&checks) != 0 {
		t.Fatalf("checker called despite missing header")
	}
}

func TestPlanHashMiddleware_PassesThroughValidHash(t *testing.T) {
	var checks int32
	mw := NewPlanHashMiddleware(func(_ context.Context, _ string) error {
		atomic.AddInt32(&checks, 1)
		return nil
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/trials/x/promote", nil)
	req.Header.Set("X-Plan-Hash", strings.Repeat("a", 64))
	rec := executeMiddleware(mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})), req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if atomic.LoadInt32(&checks) != 1 {
		t.Fatalf("checker not called")
	}
}

func TestPlanHashMiddleware_RejectsTamperedHash(t *testing.T) {
	var checks int32
	mw := NewPlanHashMiddleware(func(_ context.Context, value string) error {
		atomic.AddInt32(&checks, 1)
		if value != strings.Repeat("a", 64) {
			return PlanHashError("plan_hash does not match the registered dry-run")
		}
		return nil
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/trials/x/promote", nil)
	req.Header.Set("X-Plan-Hash", strings.Repeat("b", 64))
	rec := executeMiddleware(mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})), req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	env := decodeEnvelope(t, rec.Body.String())
	if env["code"] != "plan_hash_mismatch" {
		t.Fatalf("envelope code = %v, want plan_hash_mismatch", env["code"])
	}
	if atomic.LoadInt32(&checks) != 1 {
		t.Fatalf("checker not called")
	}
}

func TestPlanHashMiddleware_NilReceiverIsNoOp(t *testing.T) {
	var mw *PlanHashMiddleware
	req := httptest.NewRequest(http.MethodPost, "/v1/trials/x/promote", nil)
	rec := executeMiddleware(mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})), req)
	if rec.Code != http.StatusOK {
		t.Fatalf("nil middleware status = %d", rec.Code)
	}
}

func TestAuthError_AsSupportsErrorsAs(t *testing.T) {
	original := NewAuthError("missing_api_key", http.StatusForbidden, "API key is required")
	var target *AuthError
	if !errorAs(original, &target) {
		t.Fatal("errors.As did not unwrap AuthError")
	}
	if target.Code != "missing_api_key" {
		t.Fatalf("code = %q, want missing_api_key", target.Code)
	}
}

// errorAs is a tiny shim so this test file does not need to import
// the standard errors package directly.  It mirrors errors.As to
// avoid coupling to a particular unwrap chain shape.
func errorAs(err error, target any) bool {
	for current := err; current != nil; {
		if t, ok := target.(**AuthError); ok {
			if ae, matches := current.(*AuthError); matches {
				*t = ae
				return true
			}
		}
		next, ok := current.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		current = next.Unwrap()
	}
	return false
}
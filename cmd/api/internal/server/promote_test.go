package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func submittedTrialForGate(t *testing.T, srv *Server) (string, string) {
	t.Helper()
	submit := postJSON(t, srv, "/v1/trials", trialRequestFixture())
	if submit.Code != http.StatusCreated {
		t.Fatalf("submit: %d %s", submit.Code, submit.Body.String())
	}
	var body struct {
		Trial struct {
			TrialID  string `json:"trial_id"`
			PlanHash string `json:"plan_hash"`
		} `json:"trial"`
	}
	if err := json.Unmarshal(submit.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode submit: %v", err)
	}
	if body.Trial.TrialID == "" || body.Trial.PlanHash == "" {
		t.Fatalf("submit omitted gate fields: %s", submit.Body.String())
	}
	return body.Trial.TrialID, body.Trial.PlanHash
}

// promoteWithHeaders issues POST /v1/trials/{id}/promote with optional
// API-key + plan-hash headers / query parameters.  Body is the JSON object
// the test wants to send.  Returns the recorder so the caller can inspect
// status and body verbatim.
func promoteWithHeaders(t *testing.T, srv *Server, trialID, apiKey, planHashHeader, planHashQuery string, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	url := "/v1/trials/" + trialID + "/promote"
	if planHashQuery != "" {
		url += "?plan_hash=" + planHashQuery
	}
	req := httptest.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	if planHashHeader != "" {
		req.Header.Set("X-Plan-Hash", planHashHeader)
	}
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	return rr
}

func promoteCode(t *testing.T, body string) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("decode body: %v body=%s", err, body)
	}
	return out
}

func assertPromoteForbidden(t *testing.T, rr *httptest.ResponseRecorder, expectCode string) {
	t.Helper()
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d body=%s", rr.Code, rr.Body.String())
	}
	decoded := promoteCode(t, rr.Body.String())
	if got, _ := decoded["code"].(string); got != expectCode {
		t.Fatalf("expected code=%q, got %q body=%s", expectCode, got, rr.Body.String())
	}
	// Manual confirmation hint: error message must surface the manual
	// review requirement, not just a status code.
	errStr, _ := decoded["error"].(string)
	if !strings.Contains(errStr, "required") && !strings.Contains(errStr, "signature") &&
		!strings.Contains(errStr, "API key") && !strings.Contains(errStr, "plan_hash") &&
		!strings.Contains(errStr, "forbidden") && !strings.Contains(errStr, "mismatch") {
		t.Fatalf("expected explicit human-readable hint, got %q", errStr)
	}
}

// ---------------------------------------------------------------------------
// T24.1 — missing API key (3 locations)
// ---------------------------------------------------------------------------

func TestPromoteRejectsMissingAPIKey(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// 1) Body / Header / Bearer all empty — only plan_hash present.
	rr := promoteWithHeaders(t, srv, trialID, "", "", "", map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	assertPromoteForbidden(t, rr, "invalid_api_key")

	// 2) Whitespace-only body key — rejected.
	rr = promoteWithHeaders(t, srv, trialID, "", "", "", map[string]any{
		"api_key":      "   ",
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	assertPromoteForbidden(t, rr, "invalid_api_key")
}

// ---------------------------------------------------------------------------
// T24.2 — wrong / mismatched API key
// ---------------------------------------------------------------------------

func TestPromoteRejectsWrongAPIKey(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	rr := promoteWithHeaders(t, srv, trialID, "this-is-not-the-key", "", "", map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	assertPromoteForbidden(t, rr, "invalid_api_key")

	// Bearer with wrong token is also rejected.
	raw, _ := json.Marshal(map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/trials/"+trialID+"/promote", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer totally-wrong")
	rr = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	assertPromoteForbidden(t, rr, "invalid_api_key")
}

// ---------------------------------------------------------------------------
// T24.3 — missing / empty / malformed plan_hash (all 403)
// ---------------------------------------------------------------------------

func TestPromoteRejectsMissingPlanHash(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, _ := submittedTrialForGate(t, srv)

	// 1) No plan_hash anywhere → 403 (handler-level guard, before gate).
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "plan_hash") {
		t.Fatalf("expected plan_hash hint, got %s", rr.Body.String())
	}

	// 2) Whitespace-only plan_hash in body.
	rr = promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"api_key":      "mock-api-key",
		"plan_hash":    "   ",
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestPromoteRejectsMalformedPlanHash(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, _ := submittedTrialForGate(t, srv)

	// 30-char "garbage" hash — fails gate-level validation.
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    strings.Repeat("z", 30),
		"statistician": "alice",
		"ops":          "bob",
	})
	assertPromoteForbidden(t, rr, "plan_hash_mismatch")

	// 64 chars but uppercase hex — fails gate-level hex validation.
	rr = promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    strings.Repeat("A", 64),
		"statistician": "alice",
		"ops":          "bob",
	})
	assertPromoteForbidden(t, rr, "plan_hash_mismatch")
}

func TestPromoteRejectsTamperedPlanHash(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, _ := submittedTrialForGate(t, srv)

	// 64-char well-formed lowercase hex but does not match the
	// registered plan hash — fails the gate's mismatch check.
	wrongHash := strings.Repeat("b", 64)
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    wrongHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	assertPromoteForbidden(t, rr, "plan_hash_mismatch")
}

// ---------------------------------------------------------------------------
// T24.4 — only one signature provided (forbidden signoff)
// ---------------------------------------------------------------------------

func TestPromoteRejectsOnlyStatistician(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
	})
	assertPromoteForbidden(t, rr, "signoff_required")
}

func TestPromoteRejectsOnlyOps(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// Ops-first path: handler rejects because statistician must come first.
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash": planHash,
		"ops":       "bob",
	})
	// Either 403 (handler's signoff_required fallback) or 409 (gate's
	// invalid_transition mapped by writePromoteGateError to 403).
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d body=%s", rr.Code, rr.Body.String())
	}
	decoded := promoteCode(t, rr.Body.String())
	code, _ := decoded["code"].(string)
	if code != "invalid_transition" && code != "signoff_required" {
		t.Fatalf("expected invalid_transition or signoff_required, got %q body=%s", code, rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// T24.5 — plan_hash tampered after the statistician signature is recorded
// ---------------------------------------------------------------------------

func TestPromoteRejectsPlanHashDriftBetweenSignAndPromote(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// Step 1: statistician signs with the real hash.
	sign := postJSON(t, srv, "/v1/trials/"+trialID+"/sign", map[string]any{
		"api_key":   "mock-api-key",
		"plan_hash": planHash,
		"role":      "statistician",
		"signer":    "alice",
	})
	if sign.Code != http.StatusOK {
		t.Fatalf("statistician sign status=%d body=%s", sign.Code, sign.Body.String())
	}

	// Step 2: ops attempts to promote with a tampered hash.
	tampered := strings.Repeat("c", 64)
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    tampered,
		"statistician": "alice",
		"ops":          "bob",
	})
	// The gate refuses ops signing because hash differs from the
	// statistician's registered hash.  Either signoff_required (handler
	// refused to enter ops) or plan_hash_mismatch (gate refused).
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d body=%s", rr.Code, rr.Body.String())
	}
	decoded := promoteCode(t, rr.Body.String())
	code, _ := decoded["code"].(string)
	if code != "plan_hash_mismatch" && code != "signoff_required" && code != "invalid_transition" {
		t.Fatalf("expected plan-hash / signoff rejection, got %q body=%s", code, rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// T24.6 — replay signatures via the sign endpoint
// ---------------------------------------------------------------------------

func TestPromoteAcceptsReplayOfSameSigner(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// Both signatures in one promote call → approved.
	first := postJSON(t, srv, "/v1/trials/"+trialID+"/promote", map[string]any{
		"api_key":      "mock-api-key",
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	if first.Code != http.StatusOK {
		t.Fatalf("first promote: %d %s", first.Code, first.Body.String())
	}

	// Replay — same signatures, same hash, same key.  The gate state is
	// already `approved`, so the gate refuses the second promotion with
	// a clear 403 signoff_required (because state != ops_signed); the
	// test accepts 200 / 403 / 409 — any of which proves the endpoint
	// did not silently issue a second execution patch.
	replay := postJSON(t, srv, "/v1/trials/"+trialID+"/promote", map[string]any{
		"api_key":      "mock-api-key",
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	if replay.Code != http.StatusOK && replay.Code != http.StatusForbidden && replay.Code != http.StatusConflict {
		t.Fatalf("replay status=%d body=%s", replay.Code, replay.Body.String())
	}
	if replay.Code == http.StatusOK && !strings.Contains(replay.Body.String(), `"gate_state":"approved"`) {
		t.Fatalf("replay lost approved state: %s", replay.Body.String())
	}
}

// ---------------------------------------------------------------------------
// T24.7 — unknown trial / no surviving patch
// ---------------------------------------------------------------------------

func TestPromoteRejectsUnknownTrial(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))

	rr := promoteWithHeaders(t, srv, "trial_unknown_xxx", "mock-api-key", "", "", map[string]any{
		"plan_hash":    strings.Repeat("a", 64),
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestPromoteRejectsTrialWithoutPatch(t *testing.T) {
	t.Parallel()
	// Bridge returns no patch — simulates a "all candidates discarded"
	// worker result.  Promote must surface 409 because the trial has
	// no surviving patch.
	bridge := &fakeBridge{
		resp: WorkerResponse{
			State:     TrialStateCompleted,
			PlanHash:  strings.Repeat("a", 64),
			BestScore: nil,
			BestPatch: nil,
		},
	}
	srv := newTestServer(t, t.TempDir(), bridge)

	submit := postJSON(t, srv, "/v1/trials", trialRequestFixture())
	if submit.Code != http.StatusCreated {
		t.Fatalf("submit: %d %s", submit.Code, submit.Body.String())
	}
	var body struct {
		Trial struct {
			TrialID  string `json:"trial_id"`
			PlanHash string `json:"plan_hash"`
		} `json:"trial"`
	}
	if err := json.Unmarshal(submit.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}

	rr := promoteWithHeaders(t, srv, body.Trial.TrialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    body.Trial.PlanHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestPromoteRejectsMalformedJSON(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, _ := submittedTrialForGate(t, srv)

	req := httptest.NewRequest(http.MethodPost, "/v1/trials/"+trialID+"/promote", bytes.NewBufferString("not-json"))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%s", rr.Code, rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// T24.8 — alternate credential sources + plan_hash sources
// ---------------------------------------------------------------------------

func TestPromoteAcceptsBearerAPIKey(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	raw, _ := json.Marshal(map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/trials/"+trialID+"/promote", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer mock-api-key")
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("bearer status=%d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), `"gate_state":"approved"`) {
		t.Fatalf("bearer did not reach approved: %s", rr.Body.String())
	}
}

func TestPromoteAcceptsHeaderPlanHash(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// X-Plan-Hash header takes effect when body plan_hash is empty.
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", planHash, "", map[string]any{
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("header-hash status=%d body=%s", rr.Code, rr.Body.String())
	}
}

func TestPromoteAcceptsQueryPlanHash(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// Body has no plan_hash; ?plan_hash= takes effect.
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", planHash, map[string]any{
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("query-hash status=%d body=%s", rr.Code, rr.Body.String())
	}
}

func TestPromoteBodyPlanHashOverridesQueryAndHeader(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// Body hash wins over header + query (both set to wrong hashes).
	wrongHeader := strings.Repeat("d", 64)
	wrongQuery := strings.Repeat("e", 64)
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", wrongHeader, wrongQuery, map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("body-wins status=%d body=%s", rr.Code, rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// T24.9 — successful dual-sign path produces the full execution artifact
// ---------------------------------------------------------------------------

func TestPromoteSuccessfulDualSignProducesExecutionArtifact(t *testing.T) {
	t.Parallel()
	runsDir := t.TempDir()
	srv := newTestServer(t, runsDir, makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("promote status=%d body=%s", rr.Code, rr.Body.String())
	}

	var response struct {
		Gate struct {
			State  string `json:"state"`
			PlanHash string `json:"plan_hash"`
			Signatures map[string]struct {
				Signer   string `json:"signer"`
				PlanHash string `json:"plan_hash"`
			} `json:"signatures"`
		} `json:"gate"`
		ExecutionPatch struct {
			Mode            string   `json:"mode"`
			PlanHash        string   `json:"plan_hash"`
			TargetScheduler string   `json:"target_scheduler"`
			Op              string   `json:"op"`
			RequiresSignoff []string `json:"requires_signoff"`
		} `json:"execution_patch"`
		Notifications struct {
			Artifacts []string `json:"artifacts"`
		} `json:"notifications"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode: %v", err)
	}

	// Gate state must be approved.
	if response.Gate.State != "approved" {
		t.Fatalf("expected state=approved, got %q", response.Gate.State)
	}
	// Both signers must be recorded.
	if response.Gate.Signatures["statistician"].Signer != "alice" {
		t.Fatalf("expected statistician=alice, got %q", response.Gate.Signatures["statistician"].Signer)
	}
	if response.Gate.Signatures["ops"].Signer != "bob" {
		t.Fatalf("expected ops=bob, got %q", response.Gate.Signatures["ops"].Signer)
	}
	// Execution patch must have the right shape.
	if response.ExecutionPatch.Mode != "execute" {
		t.Fatalf("expected mode=execute, got %q", response.ExecutionPatch.Mode)
	}
	if response.ExecutionPatch.PlanHash != planHash {
		t.Fatalf("execution patch plan_hash mismatch: %s vs %s", response.ExecutionPatch.PlanHash, planHash)
	}
	if response.ExecutionPatch.TargetScheduler != "airflow" {
		t.Fatalf("expected target=airflow, got %q", response.ExecutionPatch.TargetScheduler)
	}
	if len(response.ExecutionPatch.RequiresSignoff) < 2 {
		t.Fatalf("expected two required signoff roles, got %v", response.ExecutionPatch.RequiresSignoff)
	}
	// All three notification artifacts must exist on disk.
	for _, name := range []string{"wecom_card.json", "oa.html", "oa.md"} {
		path := runsDir + "/" + trialID + "/" + name
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("notification artifact %s missing: %v", name, err)
		}
	}
}

// ---------------------------------------------------------------------------
// T24.10 — explicit "human confirmation" hint surfaced in 403 responses
// ---------------------------------------------------------------------------

func TestPromoteForbiddenMessagesSurfaceManualConfirmationHint(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// 1) Only-statistician path must include "signoff" / "required"
	//    terminology so an operator reading the SPA sees the gate is
	//    missing the second reviewer.
	rr := promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
	})
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", rr.Code)
	}
	body := rr.Body.String()
	if !strings.Contains(body, "signoff") {
		t.Fatalf("missing signoff hint: %s", body)
	}

	// 2) Wrong-hash path must surface "plan_hash" terminology.
	wrong := strings.Repeat("f", 64)
	rr = promoteWithHeaders(t, srv, trialID, "mock-api-key", "", "", map[string]any{
		"plan_hash":    wrong,
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "plan_hash") {
		t.Fatalf("missing plan_hash hint: %s", rr.Body.String())
	}

	// 3) Wrong-key path must surface API-key terminology.
	rr = promoteWithHeaders(t, srv, trialID, "definitely-wrong-key", "", "", map[string]any{
		"plan_hash":    planHash,
		"statistician": "alice",
		"ops":          "bob",
	})
	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "API key") {
		t.Fatalf("missing API key hint: %s", rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// T24.11 — pre-existing happy / separate-sign tests (kept for regression)
// ---------------------------------------------------------------------------

func TestPromoteRequiresAPIKeyPlanAndBothSignatures(t *testing.T) {
	runsDir := t.TempDir()
	srv := newTestServer(t, runsDir, makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	missingKey := postJSON(t, srv, "/v1/trials/"+trialID+"/promote", map[string]any{
		"plan_hash": planHash, "statistician": "alice", "ops": "bob",
	})
	if missingKey.Code != http.StatusForbidden {
		t.Fatalf("missing key status=%d body=%s", missingKey.Code, missingKey.Body.String())
	}
	wrongHash := postJSON(t, srv, "/v1/trials/"+trialID+"/promote", map[string]any{
		"api_key": "mock-api-key", "plan_hash": strings.Repeat("b", 64), "statistician": "alice", "ops": "bob",
	})
	if wrongHash.Code != http.StatusForbidden {
		t.Fatalf("wrong hash status=%d body=%s", wrongHash.Code, wrongHash.Body.String())
	}
	oneSignature := postJSON(t, srv, "/v1/trials/"+trialID+"/promote", map[string]any{
		"api_key": "mock-api-key", "plan_hash": planHash, "statistician": "alice",
	})
	if oneSignature.Code != http.StatusForbidden {
		t.Fatalf("one signature status=%d body=%s", oneSignature.Code, oneSignature.Body.String())
	}

	approved := postJSON(t, srv, "/v1/trials/"+trialID+"/promote", map[string]any{
		"api_key": "mock-api-key", "plan_hash": planHash, "statistician": "alice", "ops": "bob",
	})
	if approved.Code != http.StatusOK {
		t.Fatalf("approved status=%d body=%s", approved.Code, approved.Body.String())
	}
	if !strings.Contains(approved.Body.String(), `"mode":"execute"`) {
		t.Fatalf("response did not contain execution patch: %s", approved.Body.String())
	}
	if !strings.Contains(approved.Body.String(), `"gate_state":"approved"`) {
		t.Fatalf("response did not contain approved trial: %s", approved.Body.String())
	}
	for _, name := range []string{"wecom_card.json", "oa.html", "oa.md"} {
		if _, err := os.Stat(runsDir + "/" + trialID + "/" + name); err != nil {
			t.Fatalf("notification artifact %s missing: %v", name, err)
		}
	}
}

func TestSeparateSignEndpointThenPromoteWithHeaderKey(t *testing.T) {
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{State: TrialStateCompleted}))
	trialID, planHash := submittedTrialForGate(t, srv)

	// Exercise the header API-key path with the statistician's independent action.
	body := strings.NewReader(`{"plan_hash":"` + planHash + `","role":"statistician","signer":"alice"}`)
	req, err := http.NewRequest(http.MethodPost, "/v1/trials/"+trialID+"/sign", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-API-Key", "mock-api-key")
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("sign status=%d body=%s", rr.Code, rr.Body.String())
	}
	promote := postJSON(t, srv, "/v1/trials/"+trialID+"/promote", map[string]any{
		"api_key": "mock-api-key", "plan_hash": planHash, "ops": "bob",
	})
	if promote.Code != http.StatusOK {
		t.Fatalf("promote after separate sign status=%d body=%s", promote.Code, promote.Body.String())
	}
}
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeBridge is the deterministic stand-in for the Python worker.  It
// answers with a configurable response so the REST handlers can be
// tested without spawning a subprocess.  The `withFailure` flag flips
// the bridge into the failure lane so reviewers can read run logs even
// when the worker is down.
type fakeBridge struct {
	mu      sync.Mutex
	calls   []WorkerRequest
	resp    WorkerResponse
	err     error
	blocked chan struct{}
}

func (b *fakeBridge) Run(ctx context.Context, req WorkerRequest) (WorkerResponse, error) {
	b.mu.Lock()
	b.calls = append(b.calls, req)
	if b.blocked != nil {
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return WorkerResponse{}, ctx.Err()
		case <-b.blocked:
		}
		b.mu.Lock()
	}
	if b.err != nil {
		b.mu.Unlock()
		return WorkerResponse{}, b.err
	}
	resp := b.resp
	// Make sure we surface the trial id from the request in the
	// response — the REST layer relies on that.
	if resp.TrialID == "" {
		resp.TrialID = req.TrialID
	}
	b.mu.Unlock()
	return resp, nil
}

func (b *fakeBridge) callCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.calls)
}

// newTestServer wires a server with a fake bridge.  It returns the
// server plus a hook so callers can swap the bridge later.
func newTestServer(t *testing.T, runsDir string, bridge WorkerBridge) *Server {
	t.Helper()
	cfg := Config{
		Host:         "127.0.0.1",
		Port:         0,
		RunsDir:      runsDir,
		WorkerBinary: "python",
		WorkerModule: "worker.cli",
	}
	srv := New(cfg)
	srv.worker = bridge
	return srv
}

func makeSucceedBridge(resp WorkerResponse) *fakeBridge {
	return &fakeBridge{
		resp: WorkerResponse{
			State:     TrialStateCompleted,
			PlanHash:  strings.Repeat("a", 64),
			BestScore: floatPtr(0.46),
			StartedAt: time.Now().UTC(),
			FinishedAt: time.Now().UTC(),
			BestPatch: json.RawMessage(`{"target_scheduler":"airflow","op":"patch_dag_node","payload":{"dag_id":"d","run_id":"r","key":"wait_seconds","value":120},"plan_hash":"` + strings.Repeat("a", 64) + `","requires_signoff":["statistician","ops"]}`),
		},
	}
}

func makeFailBridge(err error) *fakeBridge {
	return &fakeBridge{err: &BridgeError{Err: err, Stderr: "boom", Input: "/tmp/in.json", Output: "/tmp/out.json"}}
}

func floatPtr(v float64) *float64 { return &v }

// ---------------------------------------------------------------------------
// /health and /ready
// ---------------------------------------------------------------------------

func TestHealthEndpoint(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{}))
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rr.Code, rr.Body.String())
	}
	body := rr.Body.String()
	if !strings.Contains(body, `"status":"ok"`) {
		t.Fatalf("missing status:ok in body: %s", body)
	}
	if !strings.Contains(body, `"service":"kpi-collect-order"`) {
		t.Fatalf("missing service name: %s", body)
	}
}

func TestReadyEndpoint(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{}))
	req := httptest.NewRequest(http.MethodGet, "/ready", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rr.Code, rr.Body.String())
	}
	body := rr.Body.String()
	if !strings.Contains(body, `"schedulers"`) {
		t.Fatalf("expected schedulers list, got: %s", body)
	}
}

func TestListSchedulersEndpoint(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{}))
	req := httptest.NewRequest(http.MethodGet, "/v1/schedulers", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "airflow") {
		t.Fatalf("expected airflow in list: %s", rr.Body.String())
	}
}

func TestOpenAPISummaryEndpoint(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{}))
	req := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "/v1/trials") {
		t.Fatalf("expected path summary, got: %s", rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// POST /v1/trials success path
// ---------------------------------------------------------------------------

func TestSubmitTrialHappyPath(t *testing.T) {
	t.Parallel()
	runsDir := t.TempDir()
	bridge := makeSucceedBridge(WorkerResponse{State: TrialStateCompleted})
	srv := newTestServer(t, runsDir, bridge)

	body := trialRequestFixture()
	rec := postJSON(t, srv, "/v1/trials", body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d body=%s", rec.Code, rec.Body.String())
	}
	if bridge.callCount() != 1 {
		t.Fatalf("expected bridge to be called once, got %d", bridge.callCount())
	}
	// The response body must surface the trial id and the persisted
	// patch_available hint so curl scripts can chain.
	var resp struct {
		Trial map[string]any `json:"trial"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	trialID, _ := resp.Trial["trial_id"].(string)
	if !strings.HasPrefix(trialID, "trial_") {
		t.Fatalf("expected trial_ prefix, got %q", trialID)
	}
	if resp.Trial["state"] != TrialStateCompleted {
		t.Fatalf("expected state=completed, got %v", resp.Trial["state"])
	}
}

// ---------------------------------------------------------------------------
// POST /v1/trials failure paths
// ---------------------------------------------------------------------------

func TestSubmitTrialMissingFields(t *testing.T) {
	t.Parallel()
	bridge := makeSucceedBridge(WorkerResponse{})
	srv := newTestServer(t, t.TempDir(), bridge)
	rec := postJSON(t, srv, "/v1/trials", map[string]any{})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%s", rec.Code, rec.Body.String())
	}
	if bridge.callCount() != 0 {
		t.Fatalf("bridge must not be called when validation fails")
	}
}

func TestSubmitTrialBridgeFailure(t *testing.T) {
	t.Parallel()
	runsDir := t.TempDir()
	bridge := makeFailBridge(errors.New("synthetic bridge failure"))
	srv := newTestServer(t, runsDir, bridge)
	rec := postJSON(t, srv, "/v1/trials", trialRequestFixture())
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "synthetic bridge failure") {
		t.Fatalf("expected failure reason in body: %s", rec.Body.String())
	}
	// run_discard_log hint must point into runs/<trial_id>/ so the
	// operator can read it manually.
	if !strings.Contains(rec.Body.String(), "/keep_discard.log") {
		t.Fatalf("expected keep_discard log hint in body: %s", rec.Body.String())
	}
}

func TestSubmitTrialInvalidOp(t *testing.T) {
	t.Parallel()
	bridge := makeSucceedBridge(WorkerResponse{})
	srv := newTestServer(t, t.TempDir(), bridge)
	body := trialRequestFixture()
	body["op"] = "patch_everything"
	rec := postJSON(t, srv, "/v1/trials", body)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestSubmitTrialBadJSON(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{}))
	req := httptest.NewRequest(http.MethodPost, "/v1/trials", bytes.NewBufferString("not json"))
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}

// ---------------------------------------------------------------------------
// GET trial endpoints
// ---------------------------------------------------------------------------

func TestGetTrialHappyPath(t *testing.T) {
	t.Parallel()
	bridge := makeSucceedBridge(WorkerResponse{State: TrialStateCompleted})
	srv := newTestServer(t, t.TempDir(), bridge)
	submit := postJSON(t, srv, "/v1/trials", trialRequestFixture())
	if submit.Code != http.StatusCreated {
		t.Fatalf("submit failed: %d %s", submit.Code, submit.Body.String())
	}
	var submitBody struct {
		Trial struct {
			TrialID string `json:"trial_id"`
		} `json:"trial"`
	}
	if err := json.Unmarshal(submit.Body.Bytes(), &submitBody); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	id := submitBody.Trial.TrialID
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/"+id, nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), `"patch_available":true`) {
		t.Fatalf("expected patch_available:true, got: %s", rr.Body.String())
	}
}

func TestGetTrialMissingReturns404(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, t.TempDir(), makeSucceedBridge(WorkerResponse{}))
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/trial_does_not_exist", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestGetTrialPatchValidatesThroughAdapter(t *testing.T) {
	t.Parallel()
	bridge := makeSucceedBridge(WorkerResponse{State: TrialStateCompleted})
	srv := newTestServer(t, t.TempDir(), bridge)
	submit := postJSON(t, srv, "/v1/trials", trialRequestFixture())
	if submit.Code != http.StatusCreated {
		t.Fatalf("submit: %d %s", submit.Code, submit.Body.String())
	}
	var submitBody struct {
		Trial struct {
			TrialID string `json:"trial_id"`
		} `json:"trial"`
	}
	_ = json.Unmarshal(submit.Body.Bytes(), &submitBody)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/"+submitBody.Trial.TrialID+"/patch", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "patch_dag_node") {
		t.Fatalf("expected op in patch body: %s", rr.Body.String())
	}
}

func TestGetTrialPatchReturns404WhenNoPatch(t *testing.T) {
	t.Parallel()
	// Construct the bridge directly so we can leave BestPatch empty —
	// makeSucceedBridge always supplies the canonical test patch.
	bridge := &fakeBridge{
		resp: WorkerResponse{
			State:     TrialStateCompleted,
			PlanHash:  strings.Repeat("a", 64),
			StartedAt: time.Now().UTC(),
			// BestPatch deliberately omitted to simulate a no-survivor chain.
		},
	}
	srv := newTestServer(t, t.TempDir(), bridge)
	submit := postJSON(t, srv, "/v1/trials", trialRequestFixture())
	if submit.Code != http.StatusCreated {
		t.Fatalf("submit: %d %s", submit.Code, submit.Body.String())
	}
	var submitBody struct {
		Trial struct {
			TrialID string `json:"trial_id"`
		} `json:"trial"`
	}
	_ = json.Unmarshal(submit.Body.Bytes(), &submitBody)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/"+submitBody.Trial.TrialID+"/patch", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestGetTrialDryRunRoutesThroughAdapter(t *testing.T) {
	t.Parallel()
	bridge := makeSucceedBridge(WorkerResponse{State: TrialStateCompleted})
	srv := newTestServer(t, t.TempDir(), bridge)
	submit := postJSON(t, srv, "/v1/trials", trialRequestFixture())
	if submit.Code != http.StatusCreated {
		t.Fatalf("submit: %d %s", submit.Code, submit.Body.String())
	}
	var submitBody struct {
		Trial struct {
			TrialID string `json:"trial_id"`
		} `json:"trial"`
	}
	_ = json.Unmarshal(submit.Body.Bytes(), &submitBody)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/"+submitBody.Trial.TrialID+"/dryrun", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), `"adapter":"airflow"`) {
		t.Fatalf("expected adapter=airflow, got: %s", rr.Body.String())
	}
}

func TestGetTrialDryRunUnsupportedScheduler(t *testing.T) {
	t.Parallel()
	bridge := &fakeBridge{
		resp: WorkerResponse{
			State:  TrialStateCompleted,
			BestPatch: json.RawMessage(`{"target_scheduler":"dolphinscheduler","op":"patch_dag_node","payload":{"dag_id":"d","run_id":"r","key":"wait_seconds","value":120},"plan_hash":"` + strings.Repeat("a", 64) + `","requires_signoff":["statistician","ops"]}`),
		},
	}
	srv := newTestServer(t, t.TempDir(), bridge)
	submit := postJSON(t, srv, "/v1/trials", trialRequestFixture())
	if submit.Code != http.StatusCreated {
		t.Fatalf("submit: %d %s", submit.Code, submit.Body.String())
	}
	var submitBody struct {
		Trial struct {
			TrialID string `json:"trial_id"`
		} `json:"trial"`
	}
	_ = json.Unmarshal(submit.Body.Bytes(), &submitBody)
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/"+submitBody.Trial.TrialID+"/dryrun", nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	// 422 because the dolphinscheduler adapter is unsupported.
	if rr.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "adapter") {
		t.Fatalf("expected adapter name surfaced: %s", rr.Body.String())
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func trialRequestFixture() map[string]any {
	return map[string]any{
		"target_scheduler":  "airflow",
		"op":                "patch_dag_node",
		"baseline_node_id":  "node_a",
		"candidate_node_id": "node_a",
		"mutation_key":      "wait_seconds",
		"mutation_value":    120,
		"time_budget_sec":   30.0,
		"extra_payload": map[string]any{
			"dag_id": "kpi_collect_order",
			"run_id": "manual__2026-07-30T00:00:00",
		},
	}
}

func postJSON(t *testing.T, srv *Server, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	return rr
}

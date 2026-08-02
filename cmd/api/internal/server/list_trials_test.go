package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// listTrialsFixture seeds the trial store with a deterministic spread
// of records so filter / sort / pagination assertions are reproducible.
func listTrialsFixture() []*TrialRecord {
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	scores := []*float64{
		ptrFloat(0.92),
		ptrFloat(0.10),
		ptrFloat(0.50),
		nil,
	}
	states := []string{TrialStateCompleted, TrialStateFailed, TrialStateCompleted, TrialStateRunning}
	targets := []string{"airflow", "airflow", "dolphinscheduler", "tds"}
	gates := []string{"approved", "draft", "statistician_signed", "ops_signed"}
	ids := []string{
		"trial_2024_001_kco",
		"trial_2024_002_kco",
		"trial_2024_003_kco",
		"trial_2024_004_kco",
	}
	out := make([]*TrialRecord, 0, len(ids))
	for i := range ids {
		out = append(out, &TrialRecord{
			TrialID:   ids[i],
			State:     states[i],
			StartedAt: base.Add(time.Duration(i) * 24 * time.Hour),
			UpdatedAt: base.Add(time.Duration(i)*24*time.Hour + time.Duration(i)*time.Minute),
			Target:    targets[i],
			Op:        "patch_dag_node",
			GateState: gates[i],
			BestScore: scores[i],
		})
	}
	return out
}

func ptrFloat(v float64) *float64 { return &v }

func TestListTrialsHappyPath(t *testing.T) {
	srv := newListTrialsServer(t, listTrialsFixture())

	rr := callList(t, srv, "/v1/trials/?limit=10")
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	var body listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.Total != 4 {
		t.Fatalf("expected total=4, got %d", body.Total)
	}
	if len(body.Trials) != 4 {
		t.Fatalf("expected 4 trials, got %d", len(body.Trials))
	}
	// Default sort = started_at desc; first record should be the
	// newest (i=3, day 4).
	if body.Trials[0].TrialID != "trial_2024_004_kco" {
		t.Fatalf("expected first trial to be trial_2024_004_kco, got %s", body.Trials[0].TrialID)
	}
}

func TestListTrialsFilterByState(t *testing.T) {
	srv := newListTrialsServer(t, listTrialsFixture())
	rr := callList(t, srv, "/v1/trials/?state=completed")
	var body listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Total != 2 {
		t.Fatalf("expected 2 completed trials, got %d", body.Total)
	}
	for _, tr := range body.Trials {
		if tr.State != TrialStateCompleted {
			t.Fatalf("non-completed leaked through filter: %s", tr.State)
		}
	}
}

func TestListTrialsFilterByTrigger(t *testing.T) {
	srv := newListTrialsServer(t, listTrialsFixture())
	rr := callList(t, srv, "/v1/trials/?trigger=AIRFLOW")
	var body listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Total != 2 {
		t.Fatalf("expected 2 airflow trials, got %d", body.Total)
	}
}

func TestListTrialsFilterByScoreRange(t *testing.T) {
	srv := newListTrialsServer(t, listTrialsFixture())
	rr := callList(t, srv, "/v1/trials/?min_score=0.7&max_score=1.0")
	var body listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Total != 1 {
		t.Fatalf("expected exactly 1 trial in [0.7,1.0], got %d", body.Total)
	}
	if body.Trials[0].BestScore == nil || *body.Trials[0].BestScore != 0.92 {
		t.Fatalf("expected the 0.92 trial, got %+v", body.Trials[0].BestScore)
	}
}

func TestListTrialsSortByBestScoreAsc(t *testing.T) {
	srv := newListTrialsServer(t, listTrialsFixture())
	rr := callList(t, srv, "/v1/trials/?sort=best_score&dir=asc")
	var body listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	// nil scores sink to the bottom; first row should be 0.10.
	if body.Trials[0].BestScore == nil || *body.Trials[0].BestScore != 0.10 {
		t.Fatalf("expected first row to have score 0.10, got %+v", body.Trials[0].BestScore)
	}
}

func TestListTrialsPagination(t *testing.T) {
	srv := newListTrialsServer(t, listTrialsFixture())
	rr := callList(t, srv, "/v1/trials/?limit=2&offset=0")
	var first listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&first); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if first.Total != 4 || len(first.Trials) != 2 {
		t.Fatalf("expected 2 of 4, got %d/%d", len(first.Trials), first.Total)
	}
	rr = callList(t, srv, "/v1/trials/?limit=2&offset=2")
	var second listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&second); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if second.Total != 4 || len(second.Trials) != 2 {
		t.Fatalf("expected 2 of 4 on page 2, got %d/%d", len(second.Trials), second.Total)
	}
	for _, a := range first.Trials {
		for _, b := range second.Trials {
			if a.TrialID == b.TrialID {
				t.Fatalf("trial %s appeared on both pages", a.TrialID)
			}
		}
	}
}

func TestListTrialsInvalidQueryReturns400(t *testing.T) {
	srv := newListTrialsServer(t, listTrialsFixture())
	cases := []string{
		"/v1/trials/?state=unknown",
		"/v1/trials/?sort=unknown",
		"/v1/trials/?dir=sideways",
		"/v1/trials/?min_score=abc",
		"/v1/trials/?offset=-3",
		"/v1/trials/?min_score=0.9&max_score=0.1",
	}
	for _, c := range cases {
		rr := callList(t, srv, c)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d", c, rr.Code)
		}
	}
}

func TestListTrialsEmptyStoreReturnsZero(t *testing.T) {
	srv := newListTrialsServer(t, nil)
	rr := callList(t, srv, "/v1/trials/")
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	var body listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Total != 0 || len(body.Trials) != 0 {
		t.Fatalf("expected empty list, got %+v", body)
	}
	if body.Filters == nil {
		t.Fatalf("expected filters map to be present")
	}
}

func TestListTrialsLimitClamped(t *testing.T) {
	srv := newListTrialsServer(t, listTrialsFixture())
	rr := callList(t, srv, "/v1/trials/?limit=99999")
	var body listTrialsResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Limit != 200 {
		t.Fatalf("expected limit clamped to 200, got %d", body.Limit)
	}
}

func TestListTrialsOpenAPIReflectsEndpoint(t *testing.T) {
	srv := newListTrialsServer(t, nil)
	rr := callList(t, srv, "/openapi.json")
	if rr.Code != http.StatusOK {
		t.Fatalf("openapi.json returned %d", rr.Code)
	}
	if !contains(rr.Body.String(), `"/v1/trials":`) || !contains(rr.Body.String(), `"get":`) {
		t.Fatalf("openapi.json did not list GET /v1/trials: %s", rr.Body.String())
	}
}

// --- helpers ---

func newListTrialsServer(t *testing.T, fixture []*TrialRecord) *Server {
	t.Helper()
	srv := New(Config{APIKey: "mock-api-key"})
	for _, rec := range fixture {
		srv.store.put(rec)
	}
	return srv
}

func callList(t *testing.T, srv *Server, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	return rr
}

func contains(haystack, needle string) bool {
	return len(haystack) >= len(needle) && indexOf(haystack, needle) >= 0
}

func indexOf(haystack, needle string) int {
	if len(needle) == 0 {
		return 0
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return i
		}
	}
	return -1
}

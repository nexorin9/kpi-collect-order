package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestDocsEndpointReturnsHTML proves /docs serves the Swagger UI shell
// and points the bundle at /openapi.json on the same origin.  We don't
// load the actual Swagger UI bundle (that needs a browser), only assert
// the shell HTML is well-formed.
func TestDocsEndpointReturnsHTML(t *testing.T) {
	srv := newTestServer(t, t.TempDir(), &fakeBridge{resp: defaultBridgeResp()})
	req := httptest.NewRequest(http.MethodGet, "/docs", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("docs expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("docs expected text/html, got %q", ct)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "swagger-ui") {
		t.Fatalf("docs body should reference swagger-ui, got %q", body[:min(200, len(body))])
	}
	if !strings.Contains(body, "/openapi.json") {
		t.Fatalf("docs body should point at /openapi.json")
	}
}

// TestOpenAPISpecEndpointReturnsJSON proves /openapi.json emits a
// parseable OpenAPI 3 document with the canonical paths the SPA and
// curl smoke tests rely on.
func TestOpenAPISpecEndpointReturnsJSON(t *testing.T) {
	srv := newTestServer(t, t.TempDir(), &fakeBridge{resp: defaultBridgeResp()})
	req := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("openapi.json expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("openapi.json expected application/json, got %q", ct)
	}
	var doc map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("openapi.json not valid JSON: %v", err)
	}
	if doc["openapi"] != "3.0.3" {
		t.Fatalf("openapi version should be 3.0.3, got %v", doc["openapi"])
	}
	paths, ok := doc["paths"].(map[string]any)
	if !ok {
		t.Fatal("paths missing or wrong type")
	}
	for _, want := range []string{
		"/health", "/ready", "/v1/schedulers", "/v1/trials",
		"/v1/trials/{id}", "/v1/trials/{id}/patch", "/v1/trials/{id}/log",
		"/v1/trials/{id}/dryrun", "/v1/trials/{id}/sign",
		"/v1/trials/{id}/promote", "/docs", "/openapi.json",
	} {
		if _, ok := paths[want]; !ok {
			t.Errorf("openapi.json missing path %q", want)
		}
	}
	// TrialRequest schema must declare required fields.
	components, ok := doc["components"].(map[string]any)
	if !ok {
		t.Fatal("components missing")
	}
	schemas, ok := components["schemas"].(map[string]any)
	if !ok {
		t.Fatal("components.schemas missing")
	}
	trReq, ok := schemas["TrialRequest"].(map[string]any)
	if !ok {
		t.Fatal("TrialRequest schema missing")
	}
	required, ok := trReq["required"].([]any)
	if !ok {
		t.Fatal("TrialRequest.required missing")
	}
	for _, want := range []string{"target_scheduler", "op", "baseline_node_id", "candidate_node_id", "mutation_key"} {
		found := false
		for _, r := range required {
			if r == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("TrialRequest.required missing %q", want)
		}
	}
}

// TestHealthEndpointAndReadyEndpointStillPass is a regression guard:
// the new routes() must not displace the original health and ready
// paths the orchestrator depends on.
func TestHealthEndpointAndReadyEndpointStillPass(t *testing.T) {
	srv := newTestServer(t, t.TempDir(), &fakeBridge{resp: defaultBridgeResp()})
	for _, path := range []string{"/health", "/ready"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s expected 200, got %d", path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("%s expected application/json, got %q", path, ct)
		}
	}
}

// defaultBridgeResp returns a minimal successful trial response so the
// fake bridge doesn't trip when /docs and /openapi.json are hit.
func defaultBridgeResp() WorkerResponse {
	score := 0.5
	return WorkerResponse{
		State:     TrialStateCompleted,
		Reason:    "",
		PlanHash:  "0000000000000000000000000000000000000000000000000000000000000000",
		BestScore: &score,
	}
}

// min is a tiny helper so docs_test.go doesn't need an extra import.
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTrialLogMissingFileReturnsEmpty(t *testing.T) {
	srv := New(Config{APIKey: "mock-api-key", RunsDir: t.TempDir()})
	srv.store.put(&TrialRecord{TrialID: "trial_missing", State: TrialStateCompleted})

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/trial_missing/log", nil)
	srv.Handler().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 for missing log, got %d", rr.Code)
	}
	var body trialLogResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Count != 0 || len(body.Entries) != 0 {
		t.Fatalf("expected empty log, got %+v", body)
	}
}

func TestTrialLogReadsExistingFile(t *testing.T) {
	tmp := t.TempDir()
	trialID := "trial_log_ok"
	logPath := filepath.Join(tmp, trialID, "keep_discard.log")
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	logBody := strings.Join([]string{
		`{"trial_id":"trial_log_ok","round":1,"candidate_id":"c1","target_node":"node_a","key":"wait_seconds","value":120,"punctuality":0.9,"scan_ratio":0.1,"unready_reads":0,"score":0.45,"decision":"keep","reason":"","first_divergence_event":"","progress":0.1,"plan_hash":""}`,
		"",
		`{"trial_id":"trial_log_ok","round":2,"candidate_id":"c2","target_node":"node_b","key":"retry_edge","value":3,"punctuality":0.5,"scan_ratio":0.2,"unready_reads":1,"score":-1000000,"decision":"discard","reason":"unready","first_divergence_event":"node_b:missing","progress":0.3,"plan_hash":""}`,
	}, "\n")
	if err := os.WriteFile(logPath, []byte(logBody), 0o644); err != nil {
		t.Fatalf("write log: %v", err)
	}

	srv := New(Config{APIKey: "mock-api-key", RunsDir: tmp})
	srv.store.put(&TrialRecord{
		TrialID:   trialID,
		State:     TrialStateCompleted,
		StartedAt: time.Now(),
		UpdatedAt: time.Now(),
		Target:    "airflow",
		Op:        "patch_dag_node",
	})

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/"+trialID+"/log", nil)
	srv.Handler().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rr.Code, rr.Body.String())
	}
	var body trialLogResponse
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Count != 2 {
		t.Fatalf("expected 2 entries, got %d", body.Count)
	}
	if body.Entries[0].CandidateID != "c1" || body.Entries[1].CandidateID != "c2" {
		t.Fatalf("entries out of order: %+v", body.Entries)
	}
	if body.Entries[1].FirstDivergenceEvent != "node_b:missing" {
		t.Fatalf("first divergence not preserved: %s", body.Entries[1].FirstDivergenceEvent)
	}
}

func TestTrialLogUnknownTrialReturns404(t *testing.T) {
	srv := New(Config{APIKey: "mock-api-key", RunsDir: t.TempDir()})
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/no_such/log", nil)
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestTrialLogSkipsCorruptLines(t *testing.T) {
	tmp := t.TempDir()
	trialID := "trial_corrupt"
	logPath := filepath.Join(tmp, trialID, "keep_discard.log")
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	body := strings.Join([]string{
		`{"trial_id":"trial_corrupt","round":1,"candidate_id":"good","target_node":"a","key":"wait_seconds","value":1,"punctuality":1,"scan_ratio":0,"unready_reads":0,"score":1,"decision":"keep","reason":"","first_divergence_event":"","progress":0.1,"plan_hash":""}`,
		`{this is not valid json`,
		"",
		`{"trial_id":"trial_corrupt","round":2,"candidate_id":"good2","target_node":"b","key":"retry_edge","value":2,"punctuality":1,"scan_ratio":0,"unready_reads":0,"score":1,"decision":"keep","reason":"","first_divergence_event":"","progress":0.2,"plan_hash":""}`,
	}, "\n")
	if err := os.WriteFile(logPath, []byte(body), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	srv := New(Config{APIKey: "mock-api-key", RunsDir: tmp})
	srv.store.put(&TrialRecord{TrialID: trialID, State: TrialStateCompleted})

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/trials/"+trialID+"/log", nil)
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	var resp trialLogResponse
	_ = json.NewDecoder(rr.Body).Decode(&resp)
	// 2 valid rows + 1 corrupt placeholder
	if resp.Count != 3 {
		t.Fatalf("expected 3 entries (2 valid + 1 corrupt), got %d", resp.Count)
	}
	if resp.Entries[1].CandidateID != "" || !strings.Contains(resp.Entries[1].Reason, "could not be parsed") {
		t.Fatalf("expected a parse-error placeholder row, got %+v", resp.Entries[1])
	}
}

package server

import (
	"encoding/json"
	"sync"
	"time"
)

// TrialState values are the literal strings the REST layer surfaces.
// Tests pin the values so a future rename is caught at compile time.
const (
	TrialStateAccepted  = "accepted"
	TrialStateRunning   = "running"
	TrialStateCompleted = "completed"
	TrialStateFailed    = "failed"
)

// TrialRequest is what POST /v1/trials accepts.  Only the minimum
// fields needed to keep the request honest in the Phase 4 build —
// candidate generation and DAG regression tests live in later tasks.
type TrialRequest struct {
	TargetScheduler string          `json:"target_scheduler"`
	Op              string          `json:"op"`
	BaselineNodeID  string          `json:"baseline_node_id"`
	CandidateNodeID string          `json:"candidate_node_id"`
	MutationKey     string          `json:"mutation_key"`
	MutationValue   any             `json:"mutation_value"`
	TimeBudgetSec   float64         `json:"time_budget_sec"`
	CorpusRef       string          `json:"corpus_ref,omitempty"`
	ExtraPayload    json.RawMessage `json:"extra_payload,omitempty"`
}

// TrialRecord is the in-memory view the REST layer exposes.  Only
// fields safe to log live here; the full Patch sits in [TrialState.Patch].
type TrialRecord struct {
	TrialID               string           `json:"trial_id"`
	State                 string           `json:"state"`
	Reason                string           `json:"reason,omitempty"`
	StartedAt             time.Time        `json:"started_at"`
	UpdatedAt             time.Time        `json:"updated_at"`
	FinishedAt            time.Time        `json:"finished_at,omitempty"`
	PlanHash              string           `json:"plan_hash,omitempty"`
	BestScore             *float64         `json:"best_score,omitempty"`
	Target                string           `json:"target_scheduler"`
	Op                    string           `json:"op"`
	Patch                 *json.RawMessage `json:"-"`
	GateState             string           `json:"gate_state,omitempty"`
	NotificationArtifacts []string         `json:"notification_artifacts,omitempty"`
}

// TrialStore is the in-memory trial database.  Phase 4 keeps state
// in-process; T22 swaps the implementation for SQLite (WAL) without
// changing the public surface.
type trialStore struct {
	mu    sync.RWMutex
	items map[string]*TrialRecord
}

func newTrialStore() *trialStore {
	return &trialStore{items: map[string]*TrialRecord{}}
}

// put inserts or replaces a record.
func (s *trialStore) put(rec *TrialRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[rec.TrialID] = rec
}

// get looks up a record by id.  The second return value is false when
// nothing matches.
func (s *trialStore) get(id string) (*TrialRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.items[id]
	return rec, ok
}

// snapshot returns every trial in insertion order.  It is used by the
// test harness; production never paginates over an in-memory store.
func (s *trialStore) snapshot() []*TrialRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*TrialRecord, 0, len(s.items))
	for _, rec := range s.items {
		out = append(out, rec)
	}
	return out
}

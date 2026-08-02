package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/kpi-collect-order/api/cmd/api/adapters"
)

// generateTrialID returns a stable, monotonically-increasing-ish
// trial id.  The Python side uses the same prefix so logs align across
// stacks.
func generateTrialID() string {
	return fmt.Sprintf("trial_%d_%s", time.Now().UnixNano(), "kco")
}

// handleSubmitTrial accepts a TrialRequest, materialises a trial
// record, calls the worker bridge synchronously (Phase 4 keeps things
// simple — async/long-running trials arrive in T21), and updates the
// record with the outcome.
//
// On worker failure the trial state moves to "failed" with the
// reviewable reason.  The runs/<trial_id>/ directory is never
// deleted; the operator can re-submit or read keep_discard.log
// manually.
func (s *Server) handleSubmitTrial(w http.ResponseWriter, r *http.Request) {
	var body TrialRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be a JSON object")
		return
	}
	if err := validateTrialRequest(body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	trialID := generateTrialID()
	runsDir := s.cfg.RunsDir
	if !filepath.IsAbs(runsDir) {
		runsDir = filepath.Join(".", runsDir)
	}
	rec := &TrialRecord{
		TrialID:   trialID,
		State:     TrialStateAccepted,
		StartedAt: time.Now(),
		UpdatedAt: time.Now(),
		Target:    body.TargetScheduler,
		Op:        body.Op,
	}
	s.store.put(rec)

	// Phase 4 runs synchronously: the bridge's Run call is bounded by
	// the worker's time_budget_sec, maxing out at the 30s default
	// defined in worker.trial.TIME_BUDGET.  T21 swaps this for a real
	// async dispatcher.
	rec.State = TrialStateRunning
	rec.UpdatedAt = time.Now()
	s.store.put(rec)

	wctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer cancel()

	resp, err := s.worker.Run(wctx, WorkerRequest{
		TrialID:         trialID,
		TargetScheduler: body.TargetScheduler,
		Op:              body.Op,
		BaselineNodeID:  body.BaselineNodeID,
		CandidateNodeID: body.CandidateNodeID,
		MutationKey:     body.MutationKey,
		MutationValue:   body.MutationValue,
		TimeBudgetSec:   body.TimeBudgetSec,
		RunsDir:         runsDir,
		ExtraPayload:    body.ExtraPayload,
	})
	rec.UpdatedAt = time.Now()
	rec.FinishedAt = rec.UpdatedAt
	if err != nil {
		rec.State = TrialStateFailed
		rec.Reason = err.Error()
		s.store.put(rec)
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"trial": rec,
			"error": rec.Reason,
			"hint":  "runs/" + trialID + "/keep_discard.log is preserved; resubmit or read it manually",
		})
		return
	}
	rec.State = resp.State
	if rec.State == "" {
		rec.State = TrialStateCompleted
	}
	rec.Reason = resp.Reason
	rec.PlanHash = resp.PlanHash
	rec.BestScore = resp.BestScore
	if len(resp.BestPatch) > 0 {
		raw := json.RawMessage(resp.BestPatch)
		rec.Patch = &raw
		if err := s.registerTrialGate(rec); err != nil {
			rec.State = TrialStateFailed
			rec.Reason = "cannot register approval gate: " + err.Error()
			s.store.put(rec)
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"trial": rec,
				"error": rec.Reason,
			})
			return
		}
	}
	s.store.put(rec)
	writeJSON(w, http.StatusCreated, map[string]any{
		"trial": rec,
	})
}

// validateTrialRequest enforces the minimum field set the Phase 4
// build requires.  T21 expands to the full schema; today we keep the
// rules simple so the smoke tests stay readable.
func validateTrialRequest(r TrialRequest) error {
	if strings.TrimSpace(r.TargetScheduler) == "" {
		return errors.New("target_scheduler is required")
	}
	if strings.TrimSpace(r.Op) == "" {
		return errors.New("op is required")
	}
	allowedOps := map[string]bool{"patch_dag_node": true, "patch_retry_edge": true, "patch_skip_until": true}
	if !allowedOps[r.Op] {
		return errors.New("op must be one of patch_dag_node|patch_retry_edge|patch_skip_until")
	}
	if strings.TrimSpace(r.BaselineNodeID) == "" {
		return errors.New("baseline_node_id is required")
	}
	if strings.TrimSpace(r.CandidateNodeID) == "" {
		return errors.New("candidate_node_id is required")
	}
	if r.TimeBudgetSec < 0 {
		return errors.New("time_budget_sec must be non-negative")
	}
	return nil
}

// handleGetTrial returns the trial record.  The Patch body is omitted
// from this view; use GET /v1/trials/{id}/patch for that.
func (s *Server) handleGetTrial(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	rec, ok := s.store.get(id)
	if !ok {
		writeError(w, http.StatusNotFound, "trial not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"trial":           rec,
		"patch_available": rec.Patch != nil,
	})
}

// handleGetTrialPatch returns the dry-run Patch the worker produced,
// routed through the adapter's DryRun so we exercise the factory.  If
// the trial is still running or failed we surface the appropriate
// status; if the trial is complete with no patch (worker discarded
// everything) we return 404 because there is literally no patch.
func (s *Server) handleGetTrialPatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	rec, ok := s.store.get(id)
	if !ok {
		writeError(w, http.StatusNotFound, "trial not found")
		return
	}
	if rec.State != TrialStateCompleted {
		writeError(w, http.StatusConflict, "trial state is "+rec.State+"; patch is unavailable")
		return
	}
	if rec.Patch == nil {
		writeError(w, http.StatusNotFound, "trial has no surviving patch")
		return
	}
	// Re-marshal the stored patch as a generic JSON object so the
	// adapter layer can validate it through its ValidatePatch path.
	var patch adapters.Patch
	if err := json.Unmarshal(*rec.Patch, &patch); err != nil {
		writeError(w, http.StatusInternalServerError, "stored patch is malformed")
		return
	}
	if err := adapters.ValidatePatch(patch); err != nil {
		writeError(w, http.StatusInternalServerError, "patch failed adapters.ValidatePatch: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, patch)
}

// handleGetTrialDryRun routes the stored patch through the adapter's
// DryRun method and returns the rendered HTTP body the real scheduler
// would have received.  This is what the SPA shows on the TrialDetail
// page so the operator can review what would have happened.
func (s *Server) handleGetTrialDryRun(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	rec, ok := s.store.get(id)
	if !ok {
		writeError(w, http.StatusNotFound, "trial not found")
		return
	}
	if rec.Patch == nil {
		writeError(w, http.StatusNotFound, "trial has no surviving patch; nothing to dry-run")
		return
	}
	var patch adapters.Patch
	if err := json.Unmarshal(*rec.Patch, &patch); err != nil {
		writeError(w, http.StatusInternalServerError, "stored patch is malformed")
		return
	}
	a, err := adapters.NewAdapter(patch.TargetScheduler)
	if err != nil {
		writeError(w, http.StatusBadRequest, "unknown scheduler in stored patch: "+err.Error())
		return
	}
	res, dryErr := a.DryRun(patch)
	writeJSON(w, statusFor(dryErr), map[string]any{
		"trial_id": rec.TrialID,
		"adapter":  a.Name(),
		"result":   res,
		"error":    errString(dryErr),
	})
}

// errString handles nil errors gracefully — json.Marshal would emit a
// null but a string is what the SPA renders nicely.
func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// handleOpenAPISummary returns a hand-rolled JSON object describing
// the trial endpoints.  It's not the full OpenAPI 3 schema (T33 wires
// swag/swaggo); for Phase 4 it is enough to expose /openapi.json so
// curl smoke tests can grep it.
func (s *Server) handleOpenAPISummary(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"openapi": "3.0.0",
		"info": map[string]any{
			"title":   "绩效月结到数编排助手 REST API",
			"version": "phase4-t10",
		},
		"paths": map[string]any{
			"/health":        map[string]any{"get": map[string]any{"summary": "Liveness probe"}},
			"/ready":         map[string]any{"get": map[string]any{"summary": "Readiness probe"}},
			"/v1/schedulers": map[string]any{"get": map[string]any{"summary": "List known schedulers"}},
			"/v1/trials": map[string]any{
				"get":  map[string]any{"summary": "List trials with filter / sort / pagination"},
				"post": map[string]any{"summary": "Submit a new trial"},
			},
			"/v1/trials/{id}": map[string]any{
				"get": map[string]any{"summary": "Get trial status"},
			},
			"/v1/trials/{id}/patch": map[string]any{
				"get": map[string]any{"summary": "Get the dry-run patch for a trial"},
			},
			"/v1/trials/{id}/log": map[string]any{
				"get": map[string]any{"summary": "Read the keep/discard log for a trial"},
			},
			"/v1/trials/{id}/dryrun": map[string]any{
				"get": map[string]any{"summary": "Render the dry-run for the trial's patch via the adapter"},
			},
			"/v1/trials/{id}/sign": map[string]any{
				"post": map[string]any{"summary": "Record one reviewer signature"},
			},
			"/v1/trials/{id}/promote": map[string]any{
				"post": map[string]any{"summary": "Require both signatures and create an execution patch"},
			},
		},
	})
}

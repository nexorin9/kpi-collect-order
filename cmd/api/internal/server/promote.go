package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/kpi-collect-order/api/cmd/api/adapters"
	"github.com/kpi-collect-order/api/internal/gate"
	"github.com/kpi-collect-order/api/internal/notify"
)

// approvalRequest accepts both the compact single-signature form used by the
// SPA and the two-signature form convenient for a CLI or an OA callback.  The
// aliases keep integrations readable without requiring callers to know an
// internal Go field name.
type approvalRequest struct {
	APIKey   string `json:"api_key"`
	PlanHash string `json:"plan_hash"`
	Role     string `json:"role"`
	Signer   string `json:"signer"`

	Statistician       string            `json:"statistician"`
	Ops                string            `json:"ops"`
	StatisticianSigner string            `json:"statistician_signer"`
	OpsSigner          string            `json:"ops_signer"`
	StatisticianSig    string            `json:"statistician_signature"`
	OpsSig             string            `json:"ops_signature"`
	Signatures         map[string]string `json:"signatures"`
}

type requestedSignature struct {
	role   gate.Role
	signer string
}

// registerTrialGate translates the worker patch into the scheduler-neutral
// gate record.  Registration happens before the trial response is returned, so
// every visible patch has a corresponding immutable plan hash and draft state.
func (s *Server) registerTrialGate(rec *TrialRecord) error {
	if rec == nil || rec.Patch == nil {
		return errors.New("trial has no patch")
	}
	var patch adapters.Patch
	if err := json.Unmarshal(*rec.Patch, &patch); err != nil {
		return fmt.Errorf("stored patch is malformed: %w", err)
	}
	if err := adapters.ValidatePatch(patch); err != nil {
		return fmt.Errorf("patch failed validation: %w", err)
	}
	if rec.PlanHash != "" && rec.PlanHash != patch.PlanHash {
		return errors.New("worker plan_hash differs from patch plan_hash")
	}
	if rec.PlanHash == "" {
		rec.PlanHash = patch.PlanHash
	}
	if err := s.gate.RegisterPatch(rec.TrialID, gate.Patch{
		TargetScheduler: patch.TargetScheduler,
		Op:              patch.Op,
		Payload:         patch.Payload,
		PlanHash:        patch.PlanHash,
		RequiresSignoff: append([]string(nil), patch.RequiresSignoff...),
	}); err != nil {
		return err
	}
	rec.GateState = string(gate.StateDraft)
	return nil
}

// handleSignTrial records exactly one reviewer signature.  Promote also
// accepts signatures in one request, but this endpoint lets the statistician
// and operations reviewer work from separate browser sessions.
func (s *Server) handleSignTrial(w http.ResponseWriter, r *http.Request) {
	trialID := chi.URLParam(r, "id")
	if _, ok := s.store.get(trialID); !ok {
		writeError(w, http.StatusNotFound, "trial not found")
		return
	}
	var body approvalRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be a JSON object")
		return
	}
	apiKey := approvalAPIKey(r, body.APIKey)
	planHash := approvalPlanHash(r, body.PlanHash)
	requests := body.requestedSignatures()
	if len(requests) != 1 {
		writeError(w, http.StatusBadRequest, "sign requires exactly one role and signer")
		return
	}
	rec, err := s.gate.Sign(trialID, requests[0].role, requests[0].signer, planHash, apiKey)
	if err != nil {
		writeGateError(w, err)
		return
	}
	s.updateTrialGateState(trialID, rec)
	writeJSON(w, http.StatusOK, map[string]any{"trial_id": trialID, "gate": rec})
}

// handlePromoteTrial is the safety boundary: missing API key, stale plan hash,
// or either signature returns 403.  When both signatures are present, the
// handler only materialises an execution patch and notification artifacts; it
// never invokes an adapter's Apply method.
func (s *Server) handlePromoteTrial(w http.ResponseWriter, r *http.Request) {
	trialID := chi.URLParam(r, "id")
	trial, ok := s.store.get(trialID)
	if !ok {
		writeError(w, http.StatusNotFound, "trial not found")
		return
	}
	if trial.Patch == nil {
		writeError(w, http.StatusConflict, "trial has no surviving patch; promote is unavailable")
		return
	}
	var body approvalRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be a JSON object")
		return
	}
	apiKey := approvalAPIKey(r, body.APIKey)
	planHash := approvalPlanHash(r, body.PlanHash)
	if strings.TrimSpace(planHash) == "" {
		writeError(w, http.StatusForbidden, "plan_hash is required for promote")
		return
	}

	// Apply requested signatures in deterministic business order.  If a prior
	// /sign call recorded the same signer, treating that exact action as already
	// applied makes a retry safe; a different signer remains a conflict.
	for _, requested := range body.requestedSignaturesInOrder() {
		current, exists := s.gate.Get(trialID)
		if !exists {
			writeError(w, http.StatusNotFound, "trial gate not found")
			return
		}
		if previous, signed := current.Signatures[requested.role]; signed {
			if previous.Signer == requested.signer && previous.PlanHash == planHash {
				continue
			}
		}
		record, err := s.gate.Sign(trialID, requested.role, requested.signer, planHash, apiKey)
		if err != nil {
			writePromoteGateError(w, err)
			return
		}
		s.updateTrialGateState(trialID, record)
	}

	promotion, err := s.gate.Promote(trialID, planHash, apiKey)
	if err != nil {
		writePromoteGateError(w, err)
		return
	}

	data := s.notificationData(trial, promotion.Record)
	artifactDir := filepath.Join(s.runsDirectory(), trialID)
	paths, artifactErr := notify.WriteArtifacts(artifactDir, data)
	var delivery notify.Delivery
	var deliveryErr error
	if s.notifier != nil {
		delivery, deliveryErr = s.notifier.Send(r.Context(), data)
	}
	if artifactErr == nil {
		trial.NotificationArtifacts = append([]string(nil), paths[:]...)
	}
	trial.GateState = string(promotion.Record.State)
	trial.PlanHash = promotion.Record.PlanHash
	s.store.put(trial)

	response := map[string]any{
		"trial":           trial,
		"gate":            promotion.Record,
		"execution_patch": promotion.ExecutionPatch,
		"notifications": map[string]any{
			"artifacts": paths,
			"wecom":     delivery,
		},
	}
	if artifactErr != nil {
		// Approval has already been recorded.  Report the artifact failure
		// explicitly rather than claiming a notification was delivered.
		response["notification_error"] = artifactErr.Error()
	}
	if deliveryErr != nil {
		response["wecom_error"] = deliveryErr.Error()
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) updateTrialGateState(trialID string, record gate.Record) {
	if trial, ok := s.store.get(trialID); ok {
		trial.GateState = string(record.State)
		s.store.put(trial)
	}
}

func (s *Server) runsDirectory() string {
	runs := s.cfg.RunsDir
	if runs == "" {
		runs = "runs"
	}
	if !filepath.IsAbs(runs) {
		return filepath.Join(".", runs)
	}
	return runs
}

func (s *Server) notificationData(trial *TrialRecord, record gate.Record) notify.NotificationData {
	data := notify.NotificationData{
		TrialID:         record.TrialID,
		TargetScheduler: record.TargetScheduler,
		Op:              record.Op,
		PlanHash:        record.PlanHash,
		GateState:       string(record.State),
		PromoteURL:      "/v1/trials/" + record.TrialID + "/promote",
		Signatures: []notify.SignatureStatus{
			{Role: string(gate.RoleStatistician)},
			{Role: string(gate.RoleOps)},
		},
	}
	for i := range data.Signatures {
		role := gate.Role(data.Signatures[i].Role)
		if signature, ok := record.Signatures[role]; ok {
			data.Signatures[i].Signer = signature.Signer
			data.Signatures[i].Signed = true
			data.Signatures[i].SignedAt = signature.SignedAt
		}
	}
	if trial != nil && trial.Patch != nil {
		var patch adapters.Patch
		if json.Unmarshal(*trial.Patch, &patch) == nil {
			dataFromPayload(&data, patch.Payload)
		}
	}
	data.GeneratedAt = record.UpdatedAt
	return data
}

func dataFromPayload(data *notify.NotificationData, payload map[string]any) {
	if data == nil || payload == nil {
		return
	}
	for _, key := range []string{"impact_nodes", "affected_nodes", "downstream_nodes"} {
		if values, ok := payload[key].([]any); ok {
			for _, value := range values {
				if text, ok := value.(string); ok && text != "" {
					data.ImpactNodes = append(data.ImpactNodes, text)
				}
			}
			if len(data.ImpactNodes) > 0 {
				break
			}
		}
	}
	if values, ok := payload["candidates"].([]any); ok {
		for _, raw := range values {
			if item, ok := raw.(map[string]any); ok {
				candidate := notify.CandidateComparison{}
				if text, ok := item["candidate_key"].(string); ok {
					candidate.CandidateKey = text
				}
				if number, ok := item["score"].(float64); ok {
					candidate.Score = number
				}
				if text, ok := item["decision"].(string); ok {
					candidate.Decision = text
				}
				if text, ok := item["reason"].(string); ok {
					candidate.Reason = text
				}
				if text, ok := item["first_divergence_event"].(string); ok {
					candidate.FirstDivergenceEvent = text
				}
				candidate.Value = item["value"]
				data.Candidates = append(data.Candidates, candidate)
			}
		}
	}
	if values, ok := payload["elimination_stamps"].([]any); ok {
		for _, raw := range values {
			if item, ok := raw.(map[string]any); ok {
				stamp := notify.EliminationStamp{}
				stamp.Kind, _ = item["kind"].(string)
				stamp.Reason, _ = item["reason"].(string)
				stamp.FirstDivergenceEvent, _ = item["first_divergence_event"].(string)
				if number, ok := item["violation_count"].(float64); ok {
					stamp.ViolationCount = int(number)
				}
				data.Eliminations = append(data.Eliminations, stamp)
			}
		}
	}
}

func (r approvalRequest) requestedSignatures() []requestedSignature {
	all := r.requestedSignaturesInOrder()
	if len(all) <= 1 {
		return all
	}
	// The sign endpoint accepts exactly one; preserve the caller's explicit
	// role when supplied, otherwise let the handler reject the batch.
	return all
}

func (r approvalRequest) requestedSignaturesInOrder() []requestedSignature {
	var out []requestedSignature
	appendRole := func(role gate.Role, signer string) {
		signer = strings.TrimSpace(signer)
		if signer == "" {
			return
		}
		for _, existing := range out {
			if existing.role == role {
				return
			}
		}
		out = append(out, requestedSignature{role: role, signer: signer})
	}
	if r.Role != "" {
		appendRole(normalizeServerRole(r.Role), r.Signer)
	}
	appendRole(gate.RoleStatistician, firstNonEmpty(r.Statistician, r.StatisticianSigner, r.StatisticianSig))
	appendRole(gate.RoleOps, firstNonEmpty(r.Ops, r.OpsSigner, r.OpsSig))
	if len(r.Signatures) > 0 {
		// Map iteration order is intentionally ignored; the gate requires the
		// statistician transition before ops.
		appendRole(gate.RoleStatistician, signatureMapValue(r.Signatures, gate.RoleStatistician))
		appendRole(gate.RoleOps, signatureMapValue(r.Signatures, gate.RoleOps))
	}
	return out
}

func signatureMapValue(values map[string]string, role gate.Role) string {
	for key, value := range values {
		if normalizeServerRole(key) == role {
			return value
		}
	}
	return ""
}

func normalizeServerRole(value string) gate.Role {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "statistician", "statistics", "统计员":
		return gate.RoleStatistician
	case "ops", "operator", "operations", "运维":
		return gate.RoleOps
	default:
		return gate.Role(value)
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func approvalAPIKey(r *http.Request, body string) string {
	if strings.TrimSpace(body) != "" {
		return strings.TrimSpace(body)
	}
	if value := r.Header.Get("X-API-Key"); value != "" {
		return strings.TrimSpace(value)
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) >= 7 && strings.EqualFold(auth[:6], "Bearer") {
		return strings.TrimSpace(auth[6:])
	}
	return ""
}

func approvalPlanHash(r *http.Request, body string) string {
	if strings.TrimSpace(body) != "" {
		return strings.TrimSpace(body)
	}
	if value := r.Header.Get("X-Plan-Hash"); value != "" {
		return strings.TrimSpace(value)
	}
	return strings.TrimSpace(r.URL.Query().Get("plan_hash"))
}

func writeGateError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	code := "gate_error"
	var structured *gate.Error
	if errors.As(err, &structured) {
		status = structured.HTTPStatus()
		code = structured.Code
	}
	writeJSON(w, status, map[string]any{"error": err.Error(), "code": code, "status": status})
}

// Promote treats an incomplete or out-of-order approval as a forbidden
// attempt, even though the lower-level state machine reports a 409 conflict.
// This keeps the public safety contract simple: no complete two-party signoff,
// no promotion.
func writePromoteGateError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	code := "gate_error"
	var structured *gate.Error
	if errors.As(err, &structured) {
		status = structured.HTTPStatus()
		code = structured.Code
		if code == "invalid_transition" || code == "signoff_required" {
			status = http.StatusForbidden
		}
	}
	writeJSON(w, status, map[string]any{"error": err.Error(), "code": code, "status": status})
}

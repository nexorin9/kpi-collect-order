package adapters

import (
	"fmt"
	"net/url"
)

// AirflowAdapter is the supported DryRun adapter for Apache Airflow.
//
// In this build the adapter never reaches a real Airflow REST API
// (the gate prevents Apply without a double signoff, and DryRun never
// performs a network POST).  When the build starts routing real
// requests, the only place that needs to change is the URL scheme
// resolved from cfg.BaseURL — every other code path already accepts
// structured input.
//
// The HTTP method chosen per op mirrors what Airflow's REST API
// accepts:
//
//   - patch_dag_node   -> PATCH  /api/v1/dags/{dag_id}/dagRuns/{run_id}
//   - patch_retry_edge -> PATCH  same path, different body shape
//   - patch_skip_until -> PATCH  same path, different body shape
//
// Three ops land on the same endpoint because Airflow's DAG update
// surface is monolithic; the body's "keys" differ.
type AirflowAdapter struct {
	// BaseURL is the upstream Airflow REST endpoint.  Defaults to
	// http://airflow-webserver:8080 which matches the docker-compose
	// service name in T31.  Tests override it.
	BaseURL string
}

// Name returns the canonical scheduler id this adapter serves.
func (a *AirflowAdapter) Name() string { return SchedulerAirflow }

// DryRun renders the request the adapter would have made.
// Accept/Reject is deterministic — it never calls out to the network.
// The "Rendered" map mirrors the request shape the gate persists to
// the keep_discard.log.
func (a *AirflowAdapter) DryRun(patch Patch) (DryRunResult, error) {
	if err := ValidatePatch(patch); err != nil {
		return DryRunResult{}, err
	}
	base := a.baseURL()
	dagID, runID, body, err := renderAirflowBody(patch)
	if err != nil {
		return DryRunResult{Accepted: false, Reason: err.Error(), PlanHash: patch.PlanHash, Scheduler: a.Name(), ReachedAt: nowFunc()}, nil
	}
	path, _ := url.JoinPath(base, "/api/v1/dags", dagID, "dagRuns", runID)
	return DryRunResult{
		Accepted:  true,
		Method:    "PATCH",
		URL:       path,
		Rendered:  body,
		ReachedAt: nowFunc(),
		PlanHash:  patch.PlanHash,
		Scheduler: a.Name(),
	}, nil
}

// Apply is intentionally not implemented in the DryRun phase.  The
// gate prevents callers from reaching this without double signoff,
// so the adapter propagates the gate's verdict upstream and never
// pretends to have applied anything.
func (a *AirflowAdapter) Apply(patch Patch) (ApplyResult, error) {
	if err := ValidatePatch(patch); err != nil {
		return ApplyResult{}, err
	}
	return ApplyResult{Applied: false, AppliedAt: nowFunc(), PlanHash: patch.PlanHash, Scheduler: a.Name()}, nil
}

// Status returns a stable "pending" view because no Apply has been
// recorded.  The REST layer exposes this so trial cards have something
// to render.
func (a *AirflowAdapter) Status(planHash string) (StatusResult, error) {
	if _, err := decodePlanHash(planHash); err != nil {
		return StatusResult{}, err
	}
	return StatusResult{
		State:     "pending",
		UpdatedAt: nowFunc(),
		Scheduler: a.Name(),
		PlanHash:  planHash,
	}, nil
}

func (a *AirflowAdapter) baseURL() string {
	if a.BaseURL != "" {
		return a.BaseURL
	}
	return "http://airflow-webserver:8080"
}

// renderAirflowBody maps the KCO op onto Airflow's DAG update body.
// Returns (dag_id, run_id, body, error).  All three ops map onto
// PATCH /api/v1/dags/{dag_id}/dagRuns/{run_id} so only the body
// shape differs; the caller composes the URL with [baseURL].
func renderAirflowBody(patch Patch) (string, string, map[string]any, error) {
	dagID, _ := patch.Payload["dag_id"].(string)
	runID, _ := patch.Payload["run_id"].(string)
	if dagID == "" || runID == "" {
		return "", "", nil, fmt.Errorf("airflow adapter: payload missing dag_id or run_id")
	}
	body := map[string]any{}
	switch patch.Op {
	case "patch_dag_node":
		key, _ := patch.Payload["key"].(string)
		value := patch.Payload["value"]
		body["dag_run_patch"] = map[string]any{"node_key": key, "value": value}
	case "patch_retry_edge":
		from, _ := patch.Payload["from"].(string)
		to, _ := patch.Payload["to"].(string)
		body["dag_run_patch"] = map[string]any{"retry_edge": map[string]any{"from": from, "to": to}}
	case "patch_skip_until":
		until, _ := patch.Payload["until"].(string)
		body["dag_run_patch"] = map[string]any{"skip_until": until}
	default:
		return "", "", nil, fmt.Errorf("airflow adapter: unsupported op %q", patch.Op)
	}
	return dagID, runID, body, nil
}

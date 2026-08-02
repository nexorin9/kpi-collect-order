// Package adapters holds the uniform scheduler adapter contract used by the
// 绩效月结到数编排助手 REST API.  Every supported scheduler implements the
// [Adapter] interface; schedulers that are intentionally not supported yet
// (DolphinScheduler, TDS) return [ErrUnsupported] so the caller can record a
// reviewable failure without aborting the trial that already wrote a
// keep_discard.log.
package adapters

import (
	"errors"
	"time"
)

// ErrUnsupported is returned by schedulers that are explicitly not supported
// in this build.  The factory surfaces it verbatim and the REST layer
// translates it into a 422 response that still carries the plan_hash so the
// trial log stays auditable.
var ErrUnsupported = errors.New("scheduler adapter: unsupported target_scheduler")

// Patch mirrors the DryRunPatch produced by the Python worker
// (worker.dryrun.DryRunPatch).  Keeping the field names identical to the
// Python side lets the REST layer proxy the patch verbatim.
type Patch struct {
	TargetScheduler string         `json:"target_scheduler"`
	Op              string         `json:"op"`
	Payload         map[string]any `json:"payload"`
	PlanHash        string         `json:"plan_hash"`
	RequiresSignoff []string       `json:"requires_signoff"`
}

// DryRunResult is what every adapter returns from [Adapter.DryRun].
// It tells the caller (a) whether the adapter understood the patch,
// (b) what HTTP method/URL/path it would have called on the real
// scheduler, and (c) the structured payload it would have sent.  The
// "rendered" view is for the keep_discard.log and the OA 附件 — we
// never POST anything in this build, we just record intent.
type DryRunResult struct {
	Accepted  bool      `json:"accepted"`
	Method    string    `json:"method"`
	URL       string    `json:"url,omitempty"`
	Rendered  any       `json:"rendered,omitempty"`
	ReachedAt time.Time `json:"reached_at"`
	Reason    string    `json:"reason,omitempty"`
	PlanHash  string    `json:"plan_hash"`
	Scheduler string    `json:"scheduler"`
}

// ApplyResult describes the outcome of [Adapter.Apply].  For unsupported
// schedulers Apply returns ErrUnsupported and the caller should not have
// reached Apply in the first place — the gate is supposed to block
// promotion.  We still return a Result so a defensive caller can render
// the error consistently.
type ApplyResult struct {
	Applied    bool      `json:"applied"`
	AppliedAt  time.Time `json:"applied_at,omitempty"`
	ExternalID string    `json:"external_id,omitempty"`
	PlanHash   string    `json:"plan_hash"`
	Scheduler  string    `json:"scheduler"`
}

// StatusResult reports the last known state the adapter has for a patch
// against its scheduler.  For unsupported schedulers Status is also
// ErrUnsupported.
type StatusResult struct {
	State      string    `json:"state"`
	UpdatedAt  time.Time `json:"updated_at"`
	ExternalID string    `json:"external_id,omitempty"`
	Scheduler  string    `json:"scheduler"`
	PlanHash   string    `json:"plan_hash"`
}

// Adapter is the uniform contract every scheduler adapter implements.
//
// Concrete adapters (Airflow) honour every call.  Unsupported stub
// adapters (DolphinScheduler, TDS) return ErrUnsupported from all three
// methods so the REST layer can map them to a 422 response without
// crashing the trial loop.
type Adapter interface {
	// Name returns the canonical scheduler id this adapter serves —
	// matches Patch.TargetScheduler.  Useful for log lines and adapter
	// registry messages.
	Name() string
	// DryRun pretends to submit the patch to the scheduler and returns
	// what would have happened.  It must be safe to call without any
	// external dependency: an Airflow adapter that can't reach the
	// Airflow REST API still returns a structured DryRunResult with
	// Accepted=false and a Reason instead of failing.
	DryRun(patch Patch) (DryRunResult, error)
	// Apply is the real submission.  In this build the gate prevents
	// any call to Apply without a valid double signoff, so adapters may
	// assume that whoever calls Apply has been authorised.  Unsupported
	// adapters still return ErrUnsupported.
	Apply(patch Patch) (ApplyResult, error)
	// Status reports the last known state of a previously applied patch.
	// Unsupported adapters return ErrUnsupported.
	Status(planHash string) (StatusResult, error)
}

// Keep the scheduler implementations tied to the shared contract at compile
// time.  Adding a scheduler without implementing every lifecycle method then
// fails at the adapter package boundary instead of at a REST request.
var (
	_ Adapter = (*AirflowAdapter)(nil)
	_ Adapter = (*UnsupportedAdapter)(nil)
)

// nowFunc is a package-private hook so tests can pin a deterministic
// timestamp on DryRunResult.ReachedAt without depending on time.Now.
var nowFunc = time.Now

// EmptyPatch reports whether a patch carries the minimum fields that
// adapters expect.  Empty or zero-valued patches are treated as
// "nothing to do" so the REST layer can answer 400 instead of letting the
// adapter silently accept no-op traffic.
func EmptyPatch(p Patch) bool {
	return p.TargetScheduler == "" && p.Op == "" && p.Payload == nil && p.PlanHash == ""
}

// ValidatePatch enforces the minimum invariants the adapter layer
// expects from the Python worker.  These mirror the Python-side
// worker.dryrun contract (target_scheduler non-empty, plan_hash 64 hex
// chars, supported op, requires_signoff non-empty).  Returning
// descriptive errors here keeps the REST layer free of value-specific
// branches.
func ValidatePatch(p Patch) error {
	if p.TargetScheduler == "" {
		return errors.New("adapters: target_scheduler is required")
	}
	if p.Op == "" {
		return errors.New("adapters: op is required")
	}
	if _, err := decodePlanHash(p.PlanHash); err != nil {
		return err
	}
	if len(p.RequiresSignoff) == 0 {
		return errors.New("adapters: requires_signoff must list at least one role")
	}
	return nil
}

// decodePlanHash validates the SHA-256 hex format (64 lowercase hex chars).
func decodePlanHash(hash string) (struct{}, error) {
	if len(hash) != 64 {
		return struct{}{}, errors.New("adapters: plan_hash must be 64 hex chars")
	}
	for _, c := range hash {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return struct{}{}, errors.New("adapters: plan_hash must be lowercase hex")
		}
	}
	return struct{}{}, nil
}

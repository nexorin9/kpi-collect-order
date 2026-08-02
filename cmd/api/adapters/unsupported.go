package adapters

// UnsupportedAdapter is the explicit "this build does not talk to this
// scheduler" stub for DolphinScheduler and TDS.
//
// Every method returns ErrUnsupported verbatim.  The REST layer maps
// this to HTTP 422 + a JSON body that carries PlanHash so the trial
// log stays auditable (the support verdict — not a panic — is the
// sole thing in keep_discard.log).
type UnsupportedAdapter struct {
	Name_value string
	Reason     string
}

// Name returns the canonical scheduler id this stub represents.
func (u *UnsupportedAdapter) Name() string { return u.Name_value }

// DryRun renders nothing and propagates ErrUnsupported.
func (u *UnsupportedAdapter) DryRun(patch Patch) (DryRunResult, error) {
	return DryRunResult{
		Accepted:  false,
		ReachedAt: nowFunc(),
		Reason:    "unsupported:" + u.Name_value + ":" + u.Reason,
		PlanHash:  patch.PlanHash,
		Scheduler: u.Name_value,
	}, ErrUnsupported
}

// Apply returns ErrUnsupported — Apply would never be allowed for an
// unsupported scheduler because the gate cannot sign it off.
func (u *UnsupportedAdapter) Apply(patch Patch) (ApplyResult, error) {
	return ApplyResult{
		Applied:   false,
		AppliedAt: nowFunc(),
		PlanHash:  patch.PlanHash,
		Scheduler: u.Name_value,
	}, ErrUnsupported
}

// Status returns ErrUnsupported.
func (u *UnsupportedAdapter) Status(planHash string) (StatusResult, error) {
	return StatusResult{
		State:     "unsupported",
		UpdatedAt: nowFunc(),
		Scheduler: u.Name_value,
		PlanHash:  planHash,
	}, ErrUnsupported
}

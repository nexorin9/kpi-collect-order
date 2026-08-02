package adapters

import (
	"strings"
	"sync"
	"testing"
)

// canonicalPatch builds a minimum-valid Airflow patch used by most
// tests.  plan_hash is a deterministic 64-char hex string so the
// adapter layer can complete its checks.
func canonicalPatch() Patch {
	return Patch{
		TargetScheduler: "airflow",
		Op:              "patch_dag_node",
		Payload: map[string]any{
			"dag_id": "kpi_collect_order",
			"run_id": "manual__2026-07-30T00:00:00",
			"node":   "node_3",
			"key":    "wait_seconds",
			"value":  90,
		},
		PlanHash:        strings.Repeat("a", 64),
		RequiresSignoff: []string{"statistician", "ops"},
	}
}

func TestValidatePatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		patch   Patch
		wantErr string
	}{
		{"canonical_ok", canonicalPatch(), ""},
		{"missing_scheduler", func() Patch { p := canonicalPatch(); p.TargetScheduler = ""; return p }(), "target_scheduler"},
		{"missing_op", func() Patch { p := canonicalPatch(); p.Op = ""; return p }(), "op is required"},
		{"bad_hash_length", func() Patch { p := canonicalPatch(); p.PlanHash = "abc"; return p }(), "plan_hash must be 64"},
		{"bad_hash_hex", func() Patch { p := canonicalPatch(); p.PlanHash = strings.Repeat("Z", 64); return p }(), "plan_hash must be lowercase hex"},
		{"missing_signoff", func() Patch { p := canonicalPatch(); p.RequiresSignoff = nil; return p }(), "requires_signoff"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidatePatch(tt.patch)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tt.wantErr, err)
			}
		})
	}
}

func TestAirflowDryRunRendersBody(t *testing.T) {
	t.Parallel()
	a := &AirflowAdapter{BaseURL: "http://airflow.test:8080"}
	res, err := a.DryRun(canonicalPatch())
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if !res.Accepted {
		t.Fatalf("expected Accepted=true, got result=%+v", res)
	}
	if res.Method != "PATCH" {
		t.Fatalf("expected PATCH method, got %s", res.Method)
	}
	if !strings.Contains(res.URL, "/api/v1/dags/kpi_collect_order/dagRuns/manual__2026-07-30T00:00:00") {
		t.Fatalf("unexpected URL: %s", res.URL)
	}
	if res.PlanHash != canonicalPatch().PlanHash {
		t.Fatalf("plan_hash not propagated: got %s", res.PlanHash)
	}
	body, ok := res.Rendered.(map[string]any)
	if !ok {
		t.Fatalf("rendered body missing or wrong type: %T", res.Rendered)
	}
	patch, _ := body["dag_run_patch"].(map[string]any)
	if _, ok := patch["node_key"]; !ok {
		t.Fatalf("expected dag_run_patch.node_key, got %+v", patch)
	}
}

func TestAirflowDryRunOpVariants(t *testing.T) {
	t.Parallel()
	a := &AirflowAdapter{BaseURL: "http://airflow.test:8080"}
	tests := []struct {
		op        string
		payload   map[string]any
		keyInBody string
	}{
		{"patch_dag_node", map[string]any{"dag_id": "d", "run_id": "r", "node": "n1", "key": "wait_seconds", "value": 30}, "node_key"},
		{"patch_retry_edge", map[string]any{"dag_id": "d", "run_id": "r", "from": "n1", "to": "n2"}, "retry_edge"},
		{"patch_skip_until", map[string]any{"dag_id": "d", "run_id": "r", "until": "2026-08-01T00:00:00Z"}, "skip_until"},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.op, func(t *testing.T) {
			t.Parallel()
			p := canonicalPatch()
			p.Op = tt.op
			p.Payload = tt.payload
			res, err := a.DryRun(p)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			body, _ := res.Rendered.(map[string]any)
			patchAny, _ := body["dag_run_patch"].(map[string]any)
			if _, ok := patchAny[tt.keyInBody]; !ok {
				t.Fatalf("expected %s in body, got %+v", tt.keyInBody, patchAny)
			}
		})
	}
}

func TestAirflowDryRunRejectsUnknownOp(t *testing.T) {
	t.Parallel()
	a := &AirflowAdapter{}
	p := canonicalPatch()
	p.Op = "patch_unknown_thing"
	res, err := a.DryRun(p)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if res.Accepted {
		t.Fatalf("expected Accepted=false for unknown op, got %+v", res)
	}
	if !strings.Contains(res.Reason, "unsupported op") {
		t.Fatalf("expected Reason to mention unsupported op, got %s", res.Reason)
	}
}

func TestAirflowDryRunRejectsMissingDAGContext(t *testing.T) {
	t.Parallel()
	a := &AirflowAdapter{}
	p := canonicalPatch()
	delete(p.Payload, "dag_id")
	res, err := a.DryRun(p)
	if err != nil {
		t.Fatalf("expected graceful DryRunResult, got err: %v", err)
	}
	if res.Accepted {
		t.Fatalf("expected Accepted=false when dag_id missing, got result=%+v", res)
	}
	if !strings.Contains(res.Reason, "dag_id") {
		t.Fatalf("expected reason to mention dag_id, got %s", res.Reason)
	}
}

func TestUnsupportedAdapterReturnsErr(t *testing.T) {
	t.Parallel()
	for _, name := range []string{SchedulerDolphinScheduler, SchedulerTDS} {
		name := name
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, err := NewAdapter(name)
			if err != nil {
				t.Fatalf("expected NewAdapter to succeed for stub, got %v", err)
			}
			if a.Name() != name {
				t.Fatalf("expected name %s, got %s", name, a.Name())
			}
			res, err := a.DryRun(canonicalPatch())
			if err == nil || err.Error() != ErrUnsupported.Error() {
				t.Fatalf("expected ErrUnsupported, got res=%+v err=%v", res, err)
			}
			if res.Scheduler != name || !strings.Contains(res.Reason, "unsupported") {
				t.Fatalf("expected unsupported result, got %+v", res)
			}
			if _, err := a.Apply(canonicalPatch()); err == nil {
				t.Fatalf("expected Apply ErrUnsupported, got nil")
			}
			if _, err := a.Status(canonicalPatch().PlanHash); err == nil {
				t.Fatalf("expected Status ErrUnsupported, got nil")
			}
		})
	}
}

func TestFactoryReturnsAirflow(t *testing.T) {
	t.Parallel()
	a, err := NewAdapter(SchedulerAirflow)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if _, ok := a.(*AirflowAdapter); !ok {
		t.Fatalf("expected *AirflowAdapter, got %T", a)
	}
}

func TestFactoryConcurrentInitializationReturnsSharedAdapter(t *testing.T) {
	t.Parallel()
	const callers = 16
	results := make(chan Adapter, callers)
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			a, err := NewAdapter(SchedulerAirflow)
			if err != nil {
				errs <- err
				return
			}
			results <- a
		}()
	}
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent factory lookup failed: %v", err)
	}
	var first Adapter
	for a := range results {
		if first == nil {
			first = a
			continue
		}
		if a != first {
			t.Fatalf("factory returned distinct adapter instances: %p and %p", first, a)
		}
	}
	if first == nil {
		t.Fatal("factory returned no adapter")
	}
}

func TestKnownSchedulersIsStable(t *testing.T) {
	t.Parallel()
	got := KnownSchedulers()
	want := []string{SchedulerAirflow, SchedulerDolphinScheduler, SchedulerTDS}
	if len(got) != len(want) {
		t.Fatalf("expected %d schedulers, got %d", len(want), len(got))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expected %s at index %d, got %s", want[i], i, got[i])
		}
	}
}

func TestRegisterAndUnregisterAreIdempotent(t *testing.T) {
	t.Parallel()
	original := KnownSchedulers()
	Register("smoke_adapter", &UnsupportedAdapter{Name_value: "smoke_adapter", Reason: "test only"})
	defer Unregister("smoke_adapter")
	a, err := NewAdapter("smoke_adapter")
	if err != nil {
		t.Fatalf("expected lookup to succeed, got %v", err)
	}
	if a.Name() != "smoke_adapter" {
		t.Fatalf("expected stub name, got %s", a.Name())
	}
	Unregister("smoke_adapter")
	if _, err := NewAdapter("smoke_adapter"); err == nil {
		t.Fatalf("expected unknown scheduler error after unregister, got nil")
	}
	if len(KnownSchedulers()) != len(original) {
		t.Fatalf("KnownSchedulers length changed after unregister")
	}
}

func TestAirflowStatusStableForValidHash(t *testing.T) {
	t.Parallel()
	a := &AirflowAdapter{}
	res, err := a.Status(strings.Repeat("0", 64))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if res.State != "pending" || res.PlanHash != strings.Repeat("0", 64) {
		t.Fatalf("unexpected status result: %+v", res)
	}
}

func TestAirflowStatusRejectsBadHash(t *testing.T) {
	t.Parallel()
	a := &AirflowAdapter{}
	if _, err := a.Status("not-hex"); err == nil {
		t.Fatalf("expected err on bad hash")
	}
}

func TestEmptyPatch(t *testing.T) {
	t.Parallel()
	if !EmptyPatch(Patch{}) {
		t.Fatalf("expected zero-value patch to be empty")
	}
	if EmptyPatch(canonicalPatch()) {
		t.Fatalf("expected canonical patch to be non-empty")
	}
}

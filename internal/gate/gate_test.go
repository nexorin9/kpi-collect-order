package gate

import (
	"strings"
	"testing"
	"time"
)

func testPatch() Patch {
	return Patch{
		TargetScheduler: "airflow",
		Op:              "patch_dag_node",
		Payload:         map[string]any{"dag_id": "kpi", "run_id": "manual", "key": "wait_seconds", "value": 120},
		PlanHash:        strings.Repeat("a", 64),
		RequiresSignoff: []string{"statistician", "ops"},
	}
}

func TestDoubleSignThenPromoteOnlyBuildsExecutionPatch(t *testing.T) {
	clock := func() time.Time { return time.Unix(100, 0).UTC() }
	machine := NewWithClock("secret", clock)
	patch := testPatch()
	if err := machine.RegisterPatch("trial-1", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := machine.SignStatistician("trial-1", "统计员甲", patch.PlanHash, "secret"); err != nil {
		t.Fatalf("statistician sign: %v", err)
	}
	if _, err := machine.SignOps("trial-1", "运维乙", patch.PlanHash, "secret"); err != nil {
		t.Fatalf("ops sign: %v", err)
	}
	promotion, err := machine.Promote("trial-1", patch.PlanHash, "secret")
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if promotion.Record.State != StateApproved {
		t.Fatalf("state = %s, want approved", promotion.Record.State)
	}
	if promotion.ExecutionPatch.Mode != "execute" {
		t.Fatalf("mode = %q, want execute artifact", promotion.ExecutionPatch.Mode)
	}
	if promotion.ExecutionPatch.PlanHash != patch.PlanHash {
		t.Fatalf("plan hash changed")
	}
	if promotion.Record.ExecutionPatch == nil {
		t.Fatal("approved record did not retain generated patch")
	}
}

func TestGateRejectsMissingKeyAndPlanMismatchAsForbidden(t *testing.T) {
	machine := New("secret")
	patch := testPatch()
	if err := machine.RegisterPatch("trial-2", patch); err != nil {
		t.Fatal(err)
	}
	if _, err := machine.SignStatistician("trial-2", "alice", patch.PlanHash, ""); err == nil {
		t.Fatal("missing key unexpectedly accepted")
	} else if got := err.(*Error).HTTPStatus(); got != 403 {
		t.Fatalf("missing key status = %d", got)
	}
	if _, err := machine.SignStatistician("trial-2", "alice", strings.Repeat("b", 64), "secret"); err == nil {
		t.Fatal("changed plan unexpectedly accepted")
	} else if got := err.(*Error).HTTPStatus(); got != 403 {
		t.Fatalf("plan mismatch status = %d", got)
	}
}

func TestGateRejectsOutOfOrderAndDuplicateSignatures(t *testing.T) {
	machine := New("secret")
	patch := testPatch()
	if err := machine.RegisterPatch("trial-3", patch); err != nil {
		t.Fatal(err)
	}
	if _, err := machine.SignOps("trial-3", "ops", patch.PlanHash, "secret"); err == nil {
		t.Fatal("ops signature accepted before statistician")
	} else if got := err.(*Error).Code; got != "invalid_transition" {
		t.Fatalf("out-of-order code = %q", got)
	}
	if _, err := machine.SignStatistician("trial-3", "alice", patch.PlanHash, "secret"); err != nil {
		t.Fatal(err)
	}
	if _, err := machine.SignStatistician("trial-3", "alice", patch.PlanHash, "secret"); err == nil {
		t.Fatal("duplicate signature accepted")
	} else if got := err.(*Error).Code; got != "duplicate_signature" {
		t.Fatalf("duplicate code = %q", got)
	}
	if _, err := machine.Promote("trial-3", patch.PlanHash, "secret"); err == nil {
		t.Fatal("promote accepted with one signature")
	} else if got := err.(*Error).HTTPStatus(); got != 403 {
		t.Fatalf("missing ops status = %d", got)
	}
}

func TestRegisterRejectsNonSha256Plan(t *testing.T) {
	if err := New("secret").Register("trial-4", "not-a-hash"); err == nil {
		t.Fatal("invalid plan hash accepted")
	}
}

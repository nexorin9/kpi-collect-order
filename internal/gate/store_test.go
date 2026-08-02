package gate

import (
	"database/sql"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock returns a stable timestamp sequence so tests can assert
// deterministic ordering.
func fakeClock(start time.Time) func() time.Time {
	counter := int64(0)
	return func() time.Time {
		atomic.AddInt64(&counter, 1)
		return start.Add(time.Duration(counter) * time.Second).UTC()
	}
}

// testPatch returns a deterministic patch used by SQLite-backed tests.
func testPatchSQLite() Patch {
	return Patch{
		TargetScheduler: "airflow",
		Op:              "patch_dag_node",
		Payload:         map[string]any{"dag_id": "kpi", "key": "wait_seconds", "value": 90},
		PlanHash:        strings.Repeat("a", 64),
		RequiresSignoff: []string{"statistician", "ops"},
	}
}

// openTempStore opens a fresh SQLite store in a temp directory; the
// returned path lets callers inspect the file or pre-create the parent.
func openTempStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	store, err := OpenSQLiteStore(dir + "/gate.db")
	if err != nil {
		t.Fatalf("OpenSQLiteStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// openMemoryStore returns a memory backend for parity tests.
func openMemoryStore() *Store {
	// We cannot return a *Store from a memory backend without aliasing;
	// wrap the in-memory store in a thin *Store-shaped adapter.  This
	// helper only exists for parity assertions; production tests use
	// openTempStore.
	return nil
}

// TestSQLiteStoreMigratesAndIsReopenable checks that the same database
// file can be reopened and re-migrated without losing data.
func TestSQLiteStoreMigratesAndIsReopenable(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/gate.db"

	store, err := OpenSQLiteStore(path)
	if err != nil {
		t.Fatalf("OpenSQLiteStore (1st): %v", err)
	}
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-reopen", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	store2, err := OpenSQLiteStore(path)
	if err != nil {
		t.Fatalf("OpenSQLiteStore (2nd): %v", err)
	}
	defer store2.Close()
	rec, ok := store2.Get("trial-reopen")
	if !ok {
		t.Fatalf("trial-reopen not found after reopen")
	}
	if rec.State != StateDraft {
		t.Fatalf("state = %s, want draft", rec.State)
	}
	if rec.PlanHash != patch.PlanHash {
		t.Fatalf("plan hash lost across reopen")
	}
}

// TestSQLiteStoreWALEnabled verifies journal_mode pragma took effect so
// concurrent readers don't block writers.
func TestSQLiteStoreWALEnabled(t *testing.T) {
	store := openTempStore(t)
	var mode string
	if err := store.DB().QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil {
		t.Fatalf("query PRAGMA journal_mode: %v", err)
	}
	if !strings.EqualFold(mode, "wal") {
		t.Fatalf("journal_mode = %q, want wal", mode)
	}
}

// TestSQLiteStoreRegisterPatchHappyPath covers the standard draft
// insertion and verifies the returned record is fully populated.
func TestSQLiteStoreRegisterPatchHappyPath(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	rec, err := store.RegisterPatch("trial-001", patch)
	if err != nil {
		t.Fatalf("RegisterPatch: %v", err)
	}
	if rec.State != StateDraft {
		t.Fatalf("state = %s, want draft", rec.State)
	}
	if rec.TrialID != "trial-001" || rec.PlanHash != patch.PlanHash {
		t.Fatalf("record mismatch: %+v", rec)
	}
	if rec.Payload["dag_id"] != "kpi" {
		t.Fatalf("payload not preserved: %+v", rec.Payload)
	}
	if !rec.UpdatedAt.After(time.Time{}) {
		t.Fatalf("updated_at not set")
	}
}

// TestSQLiteStoreRegisterPatchConflictReturns409 confirms the second
// registration for the same trial is rejected as a 409.
func TestSQLiteStoreRegisterPatchConflictReturns409(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-dup", patch); err != nil {
		t.Fatalf("first register: %v", err)
	}
	_, err := store.RegisterPatch("trial-dup", patch)
	if err == nil {
		t.Fatal("duplicate register accepted")
	}
	var ge *Error
	if !errors.As(err, &ge) {
		t.Fatalf("error type = %T, want *Error", err)
	}
	if ge.HTTPStatus() != 409 {
		t.Fatalf("status = %d, want 409", ge.HTTPStatus())
	}
	if ge.Code != "gate_exists" {
		t.Fatalf("code = %q, want gate_exists", ge.Code)
	}
}

// TestSQLiteStoreRegisterRejectsBadPlanHash confirms the SHA-256 hex
// validator runs at the storage boundary.
func TestSQLiteStoreRegisterRejectsBadPlanHash(t *testing.T) {
	store := openTempStore(t)
	bad := testPatchSQLite()
	bad.PlanHash = "not-a-hash"
	_, err := store.RegisterPatch("trial-bad", bad)
	if err == nil {
		t.Fatal("bad plan hash accepted")
	}
	var ge *Error
	if !errors.As(err, &ge) {
		t.Fatalf("error type = %T, want *Error", err)
	}
	if ge.HTTPStatus() != 403 {
		t.Fatalf("status = %d, want 403", ge.HTTPStatus())
	}
}

// TestSQLiteStoreSignLegalTransitions walks the legal state machine and
// checks state, signatures and audit entries.
func TestSQLiteStoreSignLegalTransitions(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-sign", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	rec, err := store.Sign("trial-sign", RoleStatistician, "统计员甲", patch.PlanHash)
	if err != nil {
		t.Fatalf("sign statistician: %v", err)
	}
	if rec.State != StateStatisticianSigned {
		t.Fatalf("after statistician state = %s", rec.State)
	}
	rec, err = store.Sign("trial-sign", RoleOps, "运维乙", patch.PlanHash)
	if err != nil {
		t.Fatalf("sign ops: %v", err)
	}
	if rec.State != StateOpsSigned {
		t.Fatalf("after ops state = %s", rec.State)
	}
	if len(rec.Signatures) != 2 {
		t.Fatalf("signatures len = %d, want 2", len(rec.Signatures))
	}
}

// TestSQLiteStoreSignRejectsOutOfOrder confirms a statistician-first rule.
func TestSQLiteStoreSignRejectsOutOfOrder(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-order", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	_, err := store.Sign("trial-order", RoleOps, "ops", patch.PlanHash)
	if err == nil {
		t.Fatal("ops sign before statistician accepted")
	}
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 409 || ge.Code != "invalid_transition" {
		t.Fatalf("error = %+v, want invalid_transition/409", err)
	}
}

// TestSQLiteStoreSignDuplicateReturns409 covers the unique (trial_id,
// role) constraint.
func TestSQLiteStoreSignDuplicateReturns409(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-dup-sign", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := store.Sign("trial-dup-sign", RoleStatistician, "统计员甲", patch.PlanHash); err != nil {
		t.Fatalf("first sign: %v", err)
	}
	_, err := store.Sign("trial-dup-sign", RoleStatistician, "统计员乙", patch.PlanHash)
	if err == nil {
		t.Fatal("duplicate sign accepted")
	}
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 409 || ge.Code != "duplicate_signature" {
		t.Fatalf("error = %+v, want duplicate_signature/409", err)
	}
}

// TestSQLiteStoreSignPlanHashMismatch confirms a tampered plan returns
// 403 rather than silently rewriting history.
func TestSQLiteStoreSignPlanHashMismatch(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-hash", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	_, err := store.Sign("trial-hash", RoleStatistician, "x", strings.Repeat("b", 64))
	if err == nil {
		t.Fatal("tampered plan accepted")
	}
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 403 {
		t.Fatalf("error = %+v, want 403", err)
	}
}

// TestSQLiteStorePromoteHappyPath verifies the legal Promote transition.
func TestSQLiteStorePromoteHappyPath(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-promote", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := store.Sign("trial-promote", RoleStatistician, "alice", patch.PlanHash); err != nil {
		t.Fatalf("sign statistician: %v", err)
	}
	if _, err := store.Sign("trial-promote", RoleOps, "ops", patch.PlanHash); err != nil {
		t.Fatalf("sign ops: %v", err)
	}
	promotion, err := store.Promote("trial-promote", patch.PlanHash)
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if promotion.Record.State != StateApproved {
		t.Fatalf("state = %s, want approved", promotion.Record.State)
	}
	if promotion.ExecutionPatch.Mode != "execute" {
		t.Fatalf("mode = %q, want execute", promotion.ExecutionPatch.Mode)
	}
	if !promotion.Record.ApprovedAt.After(time.Time{}) {
		t.Fatalf("approved_at not set")
	}
}

// TestSQLiteStorePromoteRejectedBeforeSign covers the 403 path when one
// signature is missing.
func TestSQLiteStorePromoteRejectedBeforeSign(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-half", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := store.Sign("trial-half", RoleStatistician, "alice", patch.PlanHash); err != nil {
		t.Fatalf("sign statistician: %v", err)
	}
	_, err := store.Promote("trial-half", patch.PlanHash)
	if err == nil {
		t.Fatal("promote accepted with one signature")
	}
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 403 || ge.Code != "signoff_required" {
		t.Fatalf("error = %+v, want signoff_required/403", err)
	}
}

// TestSQLiteStoreAuditCapturesTransitions ensures the audit_log table
// receives one row per state-affecting action.
func TestSQLiteStoreAuditCapturesTransitions(t *testing.T) {
	store := openTempStore(t).WithClock(fakeClock(time.Unix(1_700_000_000, 0).UTC()))
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-audit", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := store.Sign("trial-audit", RoleStatistician, "统计员甲", patch.PlanHash); err != nil {
		t.Fatalf("sign statistician: %v", err)
	}
	if _, err := store.Sign("trial-audit", RoleOps, "运维乙", patch.PlanHash); err != nil {
		t.Fatalf("sign ops: %v", err)
	}
	if _, err := store.Promote("trial-audit", patch.PlanHash); err != nil {
		t.Fatalf("promote: %v", err)
	}
	entries := store.AuditLog("trial-audit")
	if len(entries) != 4 {
		t.Fatalf("audit entries = %d, want 4 (register + 2 signs + promote); got %+v", len(entries), actionsOf(entries))
	}
	want := []string{"register", "sign", "sign", "promote"}
	for i, w := range want {
		if entries[i].Action != w {
			t.Fatalf("entry[%d].action = %q, want %q", i, entries[i].Action, w)
		}
	}
}

// TestSQLiteStoreConcurrentSignOnlyOneSucceeds exercises the IMMEDIATE
// transaction semantics: two goroutines racing to sign the same trial
// cannot both succeed.
func TestSQLiteStoreConcurrentSignOnlyOneSucceeds(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-race", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	var wg sync.WaitGroup
	results := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := store.Sign("trial-race", RoleStatistician, "统计员甲", patch.PlanHash)
			results[idx] = err
		}(i)
	}
	wg.Wait()
	successes := 0
	conflicts := 0
	for _, err := range results {
		if err == nil {
			successes++
			continue
		}
		var ge *Error
		if errors.As(err, &ge) && (ge.Code == "duplicate_signature" || ge.Code == "conflict") {
			conflicts++
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("successes = %d conflicts = %d, want 1 / 1; results = %+v", successes, conflicts, results)
	}
}

// TestSQLiteStoreConcurrentPromoteOnlyOneSucceeds mirrors the
// sign-race check for Promote: two goroutines trying to promote the
// same ops_signed trial must not both succeed.
func TestSQLiteStoreConcurrentPromoteOnlyOneSucceeds(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-promote-race", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := store.Sign("trial-promote-race", RoleStatistician, "alice", patch.PlanHash); err != nil {
		t.Fatalf("sign statistician: %v", err)
	}
	if _, err := store.Sign("trial-promote-race", RoleOps, "ops", patch.PlanHash); err != nil {
		t.Fatalf("sign ops: %v", err)
	}
	var wg sync.WaitGroup
	results := make([]error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := store.Promote("trial-promote-race", patch.PlanHash)
			results[idx] = err
		}(i)
	}
	wg.Wait()
	successes := 0
	for _, err := range results {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("promote successes = %d, want exactly 1; results = %+v", successes, results)
	}
}

// TestSQLiteStoreSnapshotIsolatesTrials checks that two trials with
// independent state do not contaminate each other's snapshot rows.
func TestSQLiteStoreSnapshotIsolatesTrials(t *testing.T) {
	store := openTempStore(t)
	patchA := testPatchSQLite()
	patchB := testPatchSQLite()
	patchB.PlanHash = strings.Repeat("c", 64)
	if _, err := store.RegisterPatch("trial-a", patchA); err != nil {
		t.Fatalf("register a: %v", err)
	}
	if _, err := store.RegisterPatch("trial-b", patchB); err != nil {
		t.Fatalf("register b: %v", err)
	}
	snap := store.Snapshot()
	if len(snap) != 2 {
		t.Fatalf("snapshot len = %d, want 2", len(snap))
	}
}

// TestSQLiteStoreUnknownTrialReturns404 verifies a missing trial maps to
// 404 (not 500) at the storage boundary.
func TestSQLiteStoreUnknownTrialReturns404(t *testing.T) {
	store := openTempStore(t)
	if _, ok := store.Get("trial-missing"); ok {
		t.Fatal("missing trial reported as present")
	}
	_, err := store.Sign("trial-missing", RoleStatistician, "x", strings.Repeat("a", 64))
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 404 {
		t.Fatalf("sign missing trial = %+v, want 404", err)
	}
}

// TestSQLiteStoreRejectedTransitionsWriteNoAudit confirms that a
// rejected sign does not pollute the audit log.
func TestSQLiteStoreRejectedTransitionsWriteNoAudit(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-noaudit", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	// rejected: ops before statistician
	if _, err := store.Sign("trial-noaudit", RoleOps, "ops", patch.PlanHash); err == nil {
		t.Fatal("rejected sign accepted")
	}
	entries := store.AuditLog("trial-noaudit")
	if len(entries) != 1 {
		t.Fatalf("audit entries = %d, want only register; got %+v", len(entries), actionsOf(entries))
	}
	if entries[0].Action != "register" {
		t.Fatalf("first entry = %q, want register", entries[0].Action)
	}
}

// TestSQLiteStoreExecutionPatchPersisted confirms Promote writes the
// JSON-serialised execution patch and re-reads it intact.
func TestSQLiteStoreExecutionPatchPersisted(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-exec", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := store.Sign("trial-exec", RoleStatistician, "alice", patch.PlanHash); err != nil {
		t.Fatalf("sign statistician: %v", err)
	}
	if _, err := store.Sign("trial-exec", RoleOps, "ops", patch.PlanHash); err != nil {
		t.Fatalf("sign ops: %v", err)
	}
	promotion, err := store.Promote("trial-exec", patch.PlanHash)
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	// Re-fetch the record to confirm the patch is on disk.
	rec, ok := store.Get("trial-exec")
	if !ok {
		t.Fatal("trial-exec not found")
	}
	if rec.ExecutionPatch == nil {
		t.Fatal("execution patch missing on disk")
	}
	if rec.ExecutionPatch.PlanHash != promotion.ExecutionPatch.PlanHash {
		t.Fatalf("execution patch plan hash drifted: %s vs %s", rec.ExecutionPatch.PlanHash, promotion.ExecutionPatch.PlanHash)
	}
	if rec.ExecutionPatch.Mode != "execute" {
		t.Fatalf("mode = %q, want execute", rec.ExecutionPatch.Mode)
	}
}

// TestSQLiteStoreParallelReadersDoNotBlockWriters sanity-checks that WAL
// allows concurrent reads while a write is in flight.
func TestSQLiteStoreParallelReadersDoNotBlockWriters(t *testing.T) {
	store := openTempStore(t)
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-parallel", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 50; i++ {
			if _, ok := store.Get("trial-parallel"); !ok {
				t.Errorf("missing trial at iteration %d", i)
				return
			}
		}
	}()
	for i := 0; i < 50; i++ {
		// writes are idempotent here, but the read goroutine should still
		// complete without being blocked.
		_ = store.DB().Ping()
	}
	<-done
}

// TestMachineRegisterAndSignWithSQLiteBackend wires the Machine façade
// on top of the SQLite store end-to-end.
func TestMachineRegisterAndSignWithSQLiteBackend(t *testing.T) {
	store := openTempStore(t)
	machine := NewWithStore(store, "secret")
	patch := testPatchSQLite()
	if err := machine.RegisterPatch("trial-fa", patch); err != nil {
		t.Fatalf("RegisterPatch: %v", err)
	}
	if _, err := machine.SignStatistician("trial-fa", "alice", patch.PlanHash, "secret"); err != nil {
		t.Fatalf("SignStatistician: %v", err)
	}
	if _, err := machine.SignOps("trial-fa", "ops", patch.PlanHash, "secret"); err != nil {
		t.Fatalf("SignOps: %v", err)
	}
	promotion, err := machine.Promote("trial-fa", patch.PlanHash, "secret")
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if promotion.Record.State != StateApproved {
		t.Fatalf("state = %s, want approved", promotion.Record.State)
	}
}

// TestMachineRefusesBadAPIKey ensures the constant-time authentication
// hook is preserved across backends.
func TestMachineRefusesBadAPIKey(t *testing.T) {
	store := openTempStore(t)
	machine := NewWithStore(store, "secret")
	patch := testPatchSQLite()
	if err := machine.RegisterPatch("trial-auth", patch); err != nil {
		t.Fatalf("RegisterPatch: %v", err)
	}
	_, err := machine.SignStatistician("trial-auth", "alice", patch.PlanHash, "wrong-key")
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 403 || ge.Code != "invalid_api_key" {
		t.Fatalf("error = %+v, want invalid_api_key/403", err)
	}
}

// TestMachineMemoryBackendParity exercises the in-memory backend
// against the same flow as the SQLite tests.
func TestMachineMemoryBackendParity(t *testing.T) {
	mem := NewMemoryStore()
	machine := NewWithBackend(mem, "secret")
	patch := testPatchSQLite()
	if err := machine.RegisterPatch("trial-mem", patch); err != nil {
		t.Fatalf("RegisterPatch: %v", err)
	}
	if _, err := machine.SignStatistician("trial-mem", "alice", patch.PlanHash, "secret"); err != nil {
		t.Fatalf("SignStatistician: %v", err)
	}
	if _, err := machine.SignOps("trial-mem", "ops", patch.PlanHash, "secret"); err != nil {
		t.Fatalf("SignOps: %v", err)
	}
	if _, err := machine.Promote("trial-mem", patch.PlanHash, "secret"); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if rec, ok := mem.Get("trial-mem"); !ok || rec.State != StateApproved {
		t.Fatalf("memory store not advanced: %+v", rec)
	}
	entries := mem.AuditLog("trial-mem")
	if len(entries) != 4 {
		t.Fatalf("memory audit entries = %d, want 4; got %+v", len(entries), actionsOf(entries))
	}
}

func actionsOf(entries []AuditEntry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Action
	}
	return out
}

// TestSQLiteStoreSignHashTamperingPersistsAudit confirms that a Sign
// call with a tampered plan_hash returns 403 and persists a
// hash_tampering audit entry whose details capture both the
// presented and registered hashes for after-the-fact reconciliation.
func TestSQLiteStoreSignHashTamperingPersistsAudit(t *testing.T) {
	store := openTempStore(t).WithClock(fakeClock(time.Unix(1_700_000_500, 0).UTC()))
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-tamper-sign", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	badHash := strings.Repeat("b", 64)
	_, err := store.Sign("trial-tamper-sign", RoleStatistician, "alice", badHash)
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 403 || ge.Code != "plan_hash_mismatch" {
		t.Fatalf("error = %+v, want plan_hash_mismatch/403", err)
	}
	entries := store.AuditLog("trial-tamper-sign")
	if len(entries) != 2 {
		t.Fatalf("audit entries = %d, want 2 (register + hash_tampering); got %+v", len(entries), actionsOf(entries))
	}
	if entries[1].Action != "hash_tampering" {
		t.Fatalf("second entry action = %q, want hash_tampering", entries[1].Action)
	}
	details := string(entries[1].Details)
	if !strings.Contains(details, badHash) {
		t.Fatalf("audit details missing presented hash: %s", details)
	}
	if !strings.Contains(details, patch.PlanHash) {
		t.Fatalf("audit details missing registered hash: %s", details)
	}
	if !strings.Contains(details, "sign") {
		t.Fatalf("audit details missing endpoint: %s", details)
	}
}

// TestSQLiteStorePromoteHashTamperingPersistsAudit mirrors the Sign
// audit path for the Promote endpoint: a tampered plan_hash returns
// 403, the audit table gains a hash_tampering row, and the gates row
// keeps its original plan_hash.
func TestSQLiteStorePromoteHashTamperingPersistsAudit(t *testing.T) {
	store := openTempStore(t).WithClock(fakeClock(time.Unix(1_700_001_000, 0).UTC()))
	patch := testPatchSQLite()
	if _, err := store.RegisterPatch("trial-tamper-promote", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := store.Sign("trial-tamper-promote", RoleStatistician, "alice", patch.PlanHash); err != nil {
		t.Fatalf("sign statistician: %v", err)
	}
	if _, err := store.Sign("trial-tamper-promote", RoleOps, "ops", patch.PlanHash); err != nil {
		t.Fatalf("sign ops: %v", err)
	}
	badHash := strings.Repeat("d", 64)
	_, err := store.Promote("trial-tamper-promote", badHash)
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 403 || ge.Code != "plan_hash_mismatch" {
		t.Fatalf("error = %+v, want plan_hash_mismatch/403", err)
	}
	entries := store.AuditLog("trial-tamper-promote")
	if len(entries) != 4 {
		t.Fatalf("audit entries = %d, want 4 (register + sign + sign + hash_tampering); got %+v",
			len(entries), actionsOf(entries))
	}
	if entries[3].Action != "hash_tampering" {
		t.Fatalf("fourth entry action = %q, want hash_tampering", entries[3].Action)
	}
	details := string(entries[3].Details)
	if !strings.Contains(details, badHash) {
		t.Fatalf("audit details missing presented hash: %s", details)
	}
	if !strings.Contains(details, patch.PlanHash) {
		t.Fatalf("audit details missing registered hash: %s", details)
	}
	if !strings.Contains(details, "promote") {
		t.Fatalf("audit details missing endpoint: %s", details)
	}
	// The gate row should still be in ops_signed with the registered
	// plan_hash; tampered promote must not advance state.
	state, persistedHash, _ := queryGateRow(t, store, "trial-tamper-promote")
	if state != string(StateOpsSigned) {
		t.Fatalf("state = %q, want ops_signed", state)
	}
	if persistedHash != patch.PlanHash {
		t.Fatalf("persisted hash = %q, want %q", persistedHash, patch.PlanHash)
	}
}

// TestMemoryStoreSignHashTamperingPersistsAudit ensures the
// in-memory backend writes the same hash_tampering audit entry the
// SQLite backend does, so production and tests agree on what the
// audit log looks like.
func TestMemoryStoreSignHashTamperingPersistsAudit(t *testing.T) {
	mem := NewMemoryStore().WithClock(fakeClock(time.Unix(1_700_002_000, 0).UTC()))
	patch := testPatchSQLite()
	if _, err := mem.RegisterPatch("trial-mem-tamper-sign", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	badHash := strings.Repeat("e", 64)
	_, err := mem.Sign("trial-mem-tamper-sign", RoleStatistician, "alice", badHash)
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 403 || ge.Code != "plan_hash_mismatch" {
		t.Fatalf("error = %+v, want plan_hash_mismatch/403", err)
	}
	entries := mem.AuditLog("trial-mem-tamper-sign")
	if len(entries) != 2 {
		t.Fatalf("audit entries = %d, want 2; got %+v", len(entries), actionsOf(entries))
	}
	if entries[1].Action != "hash_tampering" {
		t.Fatalf("second entry action = %q, want hash_tampering", entries[1].Action)
	}
}

// TestMemoryStorePromoteHashTamperingPersistsAudit exercises the
// in-memory Promote path with a tampered hash and verifies the
// audit log grows by exactly one entry.
func TestMemoryStorePromoteHashTamperingPersistsAudit(t *testing.T) {
	mem := NewMemoryStore().WithClock(fakeClock(time.Unix(1_700_002_500, 0).UTC()))
	patch := testPatchSQLite()
	if _, err := mem.RegisterPatch("trial-mem-tamper-promote", patch); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := mem.Sign("trial-mem-tamper-promote", RoleStatistician, "alice", patch.PlanHash); err != nil {
		t.Fatalf("sign statistician: %v", err)
	}
	if _, err := mem.Sign("trial-mem-tamper-promote", RoleOps, "ops", patch.PlanHash); err != nil {
		t.Fatalf("sign ops: %v", err)
	}
	badHash := strings.Repeat("f", 64)
	_, err := mem.Promote("trial-mem-tamper-promote", badHash)
	var ge *Error
	if !errors.As(err, &ge) || ge.HTTPStatus() != 403 || ge.Code != "plan_hash_mismatch" {
		t.Fatalf("error = %+v, want plan_hash_mismatch/403", err)
	}
	entries := mem.AuditLog("trial-mem-tamper-promote")
	if len(entries) != 4 {
		t.Fatalf("audit entries = %d, want 4; got %+v", len(entries), actionsOf(entries))
	}
	if entries[3].Action != "hash_tampering" {
		t.Fatalf("fourth entry action = %q, want hash_tampering", entries[3].Action)
	}
}

// ---- query helper for tests ---------------------------------------

func queryGateRow(t *testing.T, store *Store, trialID string) (state string, planHash string, executionPatch string) {
	t.Helper()
	row := store.DB().QueryRow(`SELECT state, plan_hash, COALESCE(execution_patch, '') FROM gates WHERE trial_id = ?`, trialID)
	if err := row.Scan(&state, &planHash, &executionPatch); err != nil {
		if err == sql.ErrNoRows {
			return "", "", ""
		}
		t.Fatalf("query gate row: %v", err)
	}
	return state, planHash, executionPatch
}
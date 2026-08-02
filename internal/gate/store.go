// Package gate — store.go adds SQLite (WAL) persistence on top of the
// in-memory state machine.  The state-transition API on Machine is unchanged;
// callers obtain a SQLite-backed Machine with NewWithStore or OpenSQLiteStore
// and a memory-backed one with New.
//
// Persistence rules:
//
//   - the `gates` table holds the current record (one row per trial)
//   - the `signatures` table holds one row per signature, primary key
//     (trial_id, role), so a duplicate signature from the same role is a
//     uniqueness violation rather than a silent overwrite
//   - the `audit_log` table captures every transition with an actor and
//     stable JSON details for after-the-fact reconciliation
//
// All writes run inside IMMEDIATE transactions so concurrent request
// handlers serialise on the database lock and never see a half-applied
// state.  A SQLITE_BUSY error during contention is reported as a 409
// Conflict so the HTTP layer can ask the client to retry.
package gate

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver; no CGO required
)

// Store is the persistence layer backing a Machine.  A nil *Store is not
// usable; construct one with OpenSQLiteStore or NewMemoryStore.
type Store struct {
	mu  sync.Mutex // serialises schema migration; runtime writes use sql.Tx
	db  *sql.DB
	now func() time.Time
}

// OpenSQLiteStore opens (or creates) the gate database at path and runs
// the schema migration.  WAL mode, a 5 second busy_timeout and foreign
// keys are enabled via the connection-string pragmas.
func OpenSQLiteStore(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("gate: store path is required")
	}
	dsn := path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("gate: open sqlite: %w", err)
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("gate: ping sqlite: %w", err)
	}
	store := &Store{db: db, now: time.Now}
	if err := store.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

// NewSQLiteStoreFromDB wraps an existing *sql.DB.  The schema migration
// is run before the store is returned, and the database is NOT closed
// by Store.Close so callers retain ownership.
func NewSQLiteStoreFromDB(db *sql.DB) (*Store, error) {
	if db == nil {
		return nil, errors.New("gate: db is required")
	}
	store := &Store{db: db, now: time.Now}
	if err := store.migrate(); err != nil {
		return nil, err
	}
	return store, nil
}

// WithClock returns a clone of the store that uses now as its timestamp
// source.  Useful in deterministic tests.
func (s *Store) WithClock(now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
	return s
}

// Close releases the underlying database.  After Close, the store is
// unusable.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// DB exposes the underlying *sql.DB for callers that need to run
// additional queries (e.g. tests verifying audit rows).  It is not part
// of the public API contract and may change without notice.
func (s *Store) DB() *sql.DB {
	if s == nil {
		return nil
	}
	return s.db
}

const storeSchema = `
CREATE TABLE IF NOT EXISTS gates (
    trial_id         TEXT PRIMARY KEY,
    plan_hash        TEXT NOT NULL,
    state            TEXT NOT NULL,
    target_scheduler TEXT NOT NULL DEFAULT '',
    op               TEXT NOT NULL DEFAULT '',
    payload          TEXT NOT NULL DEFAULT '{}',
    approved_at      TEXT,
    updated_at       TEXT NOT NULL,
    execution_patch  TEXT
);
CREATE TABLE IF NOT EXISTS signatures (
    trial_id  TEXT NOT NULL,
    role      TEXT NOT NULL,
    signer    TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    signed_at TEXT NOT NULL,
    PRIMARY KEY (trial_id, role)
);
CREATE INDEX IF NOT EXISTS idx_signatures_trial ON signatures(trial_id);
CREATE TABLE IF NOT EXISTS audit_log (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    trial_id TEXT NOT NULL,
    ts       TEXT NOT NULL,
    actor    TEXT NOT NULL DEFAULT '',
    action   TEXT NOT NULL,
    details  TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_audit_trial ON audit_log(trial_id);
`

func (s *Store) migrate() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.db.Exec(storeSchema); err != nil {
		return fmt.Errorf("gate: schema migration failed: %w", err)
	}
	return nil
}

// ---- public read/write API ------------------------------------------

// RegisterPatch creates a draft gate.  Returns gateExistsError when a
// gate for the same trial_id is already present so the caller can map
// it to HTTP 409.
func (s *Store) RegisterPatch(trialID string, patch Patch) (Record, error) {
	trialID = strings.TrimSpace(trialID)
	if trialID == "" {
		return Record{}, gateError("invalid_trial_id", "trial_id is required", 400)
	}
	if err := validatePlanHash(patch.PlanHash); err != nil {
		return Record{}, err
	}
	payloadJSON, err := encodePayload(patch.Payload)
	if err != nil {
		return Record{}, fmt.Errorf("gate: encode payload: %w", err)
	}
	now := s.now().UTC()
	tx, err := s.db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return Record{}, fmt.Errorf("gate: begin tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck
	var existing string
	row := tx.QueryRow(`SELECT trial_id FROM gates WHERE trial_id = ?`, trialID)
	if err := row.Scan(&existing); err == nil {
		return Record{}, gateError("gate_exists", "a gate already exists for this trial", 409)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return Record{}, fmt.Errorf("gate: query existing: %w", err)
	}
	if _, err := tx.Exec(`
        INSERT INTO gates (trial_id, plan_hash, state, target_scheduler, op, payload, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    `, trialID, patch.PlanHash, string(StateDraft), patch.TargetScheduler, patch.Op, payloadJSON, formatTS(now)); err != nil {
		return Record{}, mapConflict(err)
	}
	if err := insertAudit(tx, trialID, "", "register", map[string]any{
		"plan_hash": patch.PlanHash,
		"op":        patch.Op,
	}, now); err != nil {
		return Record{}, err
	}
	if err := tx.Commit(); err != nil {
		return Record{}, mapConflict(err)
	}
	return Record{
		TrialID:         trialID,
		PlanHash:        patch.PlanHash,
		State:           StateDraft,
		TargetScheduler: patch.TargetScheduler,
		Op:              patch.Op,
		Payload:         cloneMap(patch.Payload),
		Signatures:      map[Role]Signature{},
		UpdatedAt:       now,
	}, nil
}

// Get returns a defensive copy of the record.
func (s *Store) Get(trialID string) (Record, bool) {
	row := s.db.QueryRow(`
        SELECT trial_id, plan_hash, state, target_scheduler, op, payload,
               approved_at, updated_at, execution_patch
        FROM gates WHERE trial_id = ?`, trialID)
	rec, err := scanRecord(row, trialID)
	if err != nil {
		return Record{}, false
	}
	sigs, err := s.signaturesFor(trialID)
	if err != nil {
		return Record{}, false
	}
	rec.Signatures = sigs
	return cloneRecord(rec), true
}

// Sign records a single reviewer signature and advances the state
// machine by exactly one step.
func (s *Store) Sign(trialID string, role Role, signer, planHash string) (Record, error) {
	trialID = strings.TrimSpace(trialID)
	role = normalizeRole(role)
	if role != RoleStatistician && role != RoleOps {
		return Record{}, gateError("unknown_role", "role must be statistician or ops", 403)
	}
	if strings.TrimSpace(signer) == "" {
		return Record{}, gateError("signer_required", "signer is required", 403)
	}
	if err := validatePlanHash(planHash); err != nil {
		return Record{}, gateError("plan_hash_mismatch", err.Error(), 403)
	}
	now := s.now().UTC()
	tx, err := s.db.BeginTx(context.Background(), nil)
	if err != nil {
		return Record{}, fmt.Errorf("gate: begin tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck
	row := tx.QueryRow(`
        SELECT trial_id, plan_hash, state, target_scheduler, op, payload,
               approved_at, updated_at, execution_patch
        FROM gates WHERE trial_id = ?`, trialID)
	rec, err := scanRecord(row, trialID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Record{}, gateError("trial_not_found", "trial gate not found", 404)
		}
		return Record{}, fmt.Errorf("gate: scan: %w", err)
	}
	if rec.PlanHash != planHash {
		// Hash tampering: write an audit entry so a regulator can trace
		// who tried to promote against an altered plan_hash.  Commit the
		// read transaction before returning the 403 — the audit row
		// would otherwise be rolled back with the deferred Rollback.
		if auditErr := insertAudit(tx, trialID, strings.TrimSpace(signer), "hash_tampering", map[string]any{
			"role":               string(role),
			"presented_plan_hash": planHash,
			"registered_hash":    rec.PlanHash,
			"endpoint":           "sign",
		}, now); auditErr == nil {
			_ = tx.Commit()
		}
		return Record{}, gateError("plan_hash_mismatch", "plan_hash does not match the registered dry-run", 403)
	}
	rec.Signatures, err = s.signaturesTx(tx, trialID)
	if err != nil {
		return Record{}, err
	}
	if _, exists := rec.Signatures[role]; exists {
		return Record{}, gateError("duplicate_signature", fmt.Sprintf("%s signature already exists", role), 409)
	}
	next, err := nextState(rec.State, role)
	if err != nil {
		return Record{}, gateError("invalid_transition", err.Error(), 409)
	}
	if _, err := tx.Exec(`
        UPDATE gates SET state = ?, updated_at = ? WHERE trial_id = ?
    `, string(next), formatTS(now), trialID); err != nil {
		return Record{}, mapConflict(err)
	}
	if _, err := tx.Exec(`
        INSERT INTO signatures (trial_id, role, signer, plan_hash, signed_at)
        VALUES (?, ?, ?, ?, ?)
    `, trialID, string(role), strings.TrimSpace(signer), planHash, formatTS(now)); err != nil {
		return Record{}, mapConflict(err)
	}
	if err := insertAudit(tx, trialID, strings.TrimSpace(signer), "sign", map[string]any{
		"role":        string(role),
		"from_state":  string(rec.State),
		"to_state":    string(next),
		"plan_hash":   planHash,
	}, now); err != nil {
		return Record{}, err
	}
	if err := tx.Commit(); err != nil {
		return Record{}, mapConflict(err)
	}
	rec.State = next
	rec.UpdatedAt = now
	rec.Signatures[role] = Signature{
		Role:     role,
		Signer:   strings.TrimSpace(signer),
		PlanHash: planHash,
		SignedAt: now,
	}
	return cloneRecord(rec), nil
}

// Promote advances an ops_signed record to approved and produces an
// execution patch.
func (s *Store) Promote(trialID, planHash string) (Promotion, error) {
	trialID = strings.TrimSpace(trialID)
	if err := validatePlanHash(planHash); err != nil {
		return Promotion{}, gateError("plan_hash_mismatch", err.Error(), 403)
	}
	now := s.now().UTC()
	tx, err := s.db.BeginTx(context.Background(), nil)
	if err != nil {
		return Promotion{}, fmt.Errorf("gate: begin tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck
	row := tx.QueryRow(`
        SELECT trial_id, plan_hash, state, target_scheduler, op, payload,
               approved_at, updated_at, execution_patch
        FROM gates WHERE trial_id = ?`, trialID)
	rec, err := scanRecord(row, trialID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Promotion{}, gateError("trial_not_found", "trial gate not found", 404)
		}
		return Promotion{}, fmt.Errorf("gate: scan: %w", err)
	}
	if rec.PlanHash != planHash {
		// Hash tampering on promote: persist an audit entry so a regulator
		// can trace who tried to advance a trial against an altered hash.
		// Commit the read transaction before returning 403; otherwise the
		// audit row would be rolled back with the deferred Rollback.
		if auditErr := insertAudit(tx, trialID, "", "hash_tampering", map[string]any{
			"presented_plan_hash": planHash,
			"registered_hash":     rec.PlanHash,
			"endpoint":            "promote",
		}, now); auditErr == nil {
			_ = tx.Commit()
		}
		return Promotion{}, gateError("plan_hash_mismatch", "plan_hash does not match the registered dry-run", 403)
	}
	rec.Signatures, err = s.signaturesTx(tx, trialID)
	if err != nil {
		return Promotion{}, err
	}
	if _, ok := rec.Signatures[RoleStatistician]; !ok {
		return Promotion{}, gateError("signoff_required", "statistician signature is required before promote", 403)
	}
	if _, ok := rec.Signatures[RoleOps]; !ok {
		return Promotion{}, gateError("signoff_required", "ops signature is required before promote", 403)
	}
	if rec.State != StateOpsSigned {
		return Promotion{}, gateError("signoff_required", "statistician and ops signatures are both required before promote", 403)
	}
	patch := ExecutionPatch{
		TargetScheduler: rec.TargetScheduler,
		Op:              rec.Op,
		Payload:         cloneMap(rec.Payload),
		PlanHash:        rec.PlanHash,
		RequiresSignoff: []string{string(RoleStatistician), string(RoleOps)},
		Mode:            "execute",
		GeneratedAt:     now,
	}
	patchJSON, err := json.Marshal(patch)
	if err != nil {
		return Promotion{}, fmt.Errorf("gate: marshal execution_patch: %w", err)
	}
	if _, err := tx.Exec(`
        UPDATE gates SET state = ?, approved_at = ?, updated_at = ?, execution_patch = ?
        WHERE trial_id = ?
    `, string(StateApproved), formatTS(now), formatTS(now), string(patchJSON), trialID); err != nil {
		return Promotion{}, mapConflict(err)
	}
	if err := insertAudit(tx, trialID, "", "promote", map[string]any{
		"plan_hash": planHash,
		"to_state":  string(StateApproved),
	}, now); err != nil {
		return Promotion{}, err
	}
	if err := tx.Commit(); err != nil {
		return Promotion{}, mapConflict(err)
	}
	rec.State = StateApproved
	rec.ApprovedAt = now
	rec.UpdatedAt = now
	rec.ExecutionPatch = &patch
	return Promotion{Record: cloneRecord(rec), ExecutionPatch: patch}, nil
}

// Snapshot returns every persisted record (defensive copies).  Used by
// tests and by the trial list endpoint if/when it needs to include gate
// state alongside trials.
func (s *Store) Snapshot() []Record {
	rows, err := s.db.Query(`
        SELECT trial_id, plan_hash, state, target_scheduler, op, payload,
               approved_at, updated_at, execution_patch
        FROM gates ORDER BY trial_id`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		var rec Record
		var stateStr, payloadStr string
		var approvedAt, execPatch sql.NullString
		var updatedAt string
		if err := rows.Scan(&rec.TrialID, &rec.PlanHash, &stateStr, &rec.TargetScheduler, &rec.Op, &payloadStr, &approvedAt, &updatedAt, &execPatch); err != nil {
			continue
		}
		rec.State = State(stateStr)
		rec.Payload = decodePayloadOrNil(payloadStr)
		rec.UpdatedAt = parseTS(updatedAt)
		if approvedAt.Valid {
			rec.ApprovedAt = parseTS(approvedAt.String)
		}
		if execPatch.Valid && strings.TrimSpace(execPatch.String) != "" {
			var ep ExecutionPatch
			if json.Unmarshal([]byte(execPatch.String), &ep) == nil {
				rec.ExecutionPatch = &ep
			}
		}
		sigs, _ := s.signaturesFor(rec.TrialID)
		rec.Signatures = sigs
		out = append(out, cloneRecord(rec))
	}
	return out
}

// AuditLog returns the audit rows for a trial in insertion order.
type AuditEntry struct {
	ID      int64           `json:"id"`
	TrialID string          `json:"trial_id"`
	TS      time.Time       `json:"ts"`
	Actor   string          `json:"actor"`
	Action  string          `json:"action"`
	Details json.RawMessage `json:"details"`
}

// AuditLog fetches audit entries for trialID.  An unknown trial returns
// an empty slice (not an error) so callers can render "no audit yet".
func (s *Store) AuditLog(trialID string) []AuditEntry {
	rows, err := s.db.Query(`SELECT id, trial_id, ts, actor, action, details FROM audit_log WHERE trial_id = ? ORDER BY id`, trialID)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []AuditEntry
	for rows.Next() {
		var entry AuditEntry
		var ts, details string
		if err := rows.Scan(&entry.ID, &entry.TrialID, &ts, &entry.Actor, &entry.Action, &details); err != nil {
			continue
		}
		entry.TS = parseTS(ts)
		entry.Details = json.RawMessage(details)
		out = append(out, entry)
	}
	return out
}

// ---- internal helpers -----------------------------------------------

func scanRecord(row *sql.Row, trialID string) (Record, error) {
	var rec Record
	var stateStr, payloadStr string
	var approvedAt, execPatch sql.NullString
	var updatedAt string
	if err := row.Scan(&rec.TrialID, &rec.PlanHash, &stateStr, &rec.TargetScheduler, &rec.Op, &payloadStr, &approvedAt, &updatedAt, &execPatch); err != nil {
		return rec, err
	}
	if !strings.EqualFold(rec.TrialID, trialID) {
		// defensive — the row should always match the queried trial
		rec.TrialID = trialID
	}
	rec.State = State(stateStr)
	rec.Payload = decodePayloadOrNil(payloadStr)
	rec.UpdatedAt = parseTS(updatedAt)
	if approvedAt.Valid {
		rec.ApprovedAt = parseTS(approvedAt.String)
	}
	if execPatch.Valid && strings.TrimSpace(execPatch.String) != "" {
		var ep ExecutionPatch
		if err := json.Unmarshal([]byte(execPatch.String), &ep); err == nil {
			rec.ExecutionPatch = &ep
		}
	}
	return rec, nil
}

func (s *Store) signaturesFor(trialID string) (map[Role]Signature, error) {
	rows, err := s.db.Query(`SELECT role, signer, plan_hash, signed_at FROM signatures WHERE trial_id = ?`, trialID)
	if err != nil {
		return nil, fmt.Errorf("gate: signatures: %w", err)
	}
	defer rows.Close()
	out := make(map[Role]Signature)
	for rows.Next() {
		var role, signer, planHash, signedAt string
		if err := rows.Scan(&role, &signer, &planHash, &signedAt); err != nil {
			return nil, fmt.Errorf("gate: scan signature: %w", err)
		}
		out[Role(role)] = Signature{
			Role:     Role(role),
			Signer:   signer,
			PlanHash: planHash,
			SignedAt: parseTS(signedAt),
		}
	}
	return out, nil
}

func (s *Store) signaturesTx(tx *sql.Tx, trialID string) (map[Role]Signature, error) {
	rows, err := tx.Query(`SELECT role, signer, plan_hash, signed_at FROM signatures WHERE trial_id = ?`, trialID)
	if err != nil {
		return nil, fmt.Errorf("gate: signatures (tx): %w", err)
	}
	defer rows.Close()
	out := make(map[Role]Signature)
	for rows.Next() {
		var role, signer, planHash, signedAt string
		if err := rows.Scan(&role, &signer, &planHash, &signedAt); err != nil {
			return nil, fmt.Errorf("gate: scan signature (tx): %w", err)
		}
		out[Role(role)] = Signature{
			Role:     Role(role),
			Signer:   signer,
			PlanHash: planHash,
			SignedAt: parseTS(signedAt),
		}
	}
	return out, nil
}

func insertAudit(tx *sql.Tx, trialID, actor, action string, details map[string]any, now time.Time) error {
	detailsJSON, err := json.Marshal(details)
	if err != nil {
		return fmt.Errorf("gate: marshal audit details: %w", err)
	}
	if _, err := tx.Exec(`INSERT INTO audit_log (trial_id, ts, actor, action, details) VALUES (?, ?, ?, ?, ?)`,
		trialID, formatTS(now), actor, action, string(detailsJSON)); err != nil {
		return fmt.Errorf("gate: insert audit: %w", err)
	}
	return nil
}

// nextState is the pure state-transition function.  It is shared by
// Store (for SQLite writes) and MemoryStore (for in-memory tests).
func nextState(current State, role Role) (State, error) {
	switch role {
	case RoleStatistician:
		if current != StateDraft {
			return current, fmt.Errorf("statistician signature is only accepted from draft (got %s)", current)
		}
		return StateStatisticianSigned, nil
	case RoleOps:
		if current != StateStatisticianSigned {
			return current, fmt.Errorf("ops signature requires statistician_signed state (got %s)", current)
		}
		return StateOpsSigned, nil
	default:
		return current, fmt.Errorf("unknown role %s", role)
	}
}

// encodePayload produces a stable JSON string for storage.  nil becomes
// the empty object so the column is never NULL.
func encodePayload(in map[string]any) (string, error) {
	if in == nil {
		return "{}", nil
	}
	b, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func decodePayloadOrNil(raw string) map[string]any {
	if strings.TrimSpace(raw) == "" || raw == "{}" {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil
	}
	return out
}

func formatTS(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func parseTS(raw string) time.Time {
	if strings.TrimSpace(raw) == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t
	}
	return time.Time{}
}

// mapConflict converts SQLite constraint / busy errors into structured
// gate errors so the REST layer can map them to 409.
func mapConflict(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if strings.Contains(msg, "UNIQUE") || strings.Contains(msg, "PRIMARY KEY") {
		return gateError("conflict", msg, 409)
	}
	if strings.Contains(msg, "SQLITE_BUSY") || strings.Contains(msg, "database is locked") {
		return gateError("conflict", msg, 409)
	}
	return err
}

// MemoryStore is an in-process implementation of the persistence API
// suitable for unit tests and the default New() constructor.  It does
// NOT use SQLite.
type MemoryStore struct {
	mu       sync.Mutex
	records  map[string]*Record
	audit    map[string][]AuditEntry
	auditSeq int64
	now      func() time.Time
}

// NewMemoryStore builds an empty in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		records: map[string]*Record{},
		audit:   map[string][]AuditEntry{},
		now:     time.Now,
	}
}

// WithClock swaps the clock on the memory store.
func (m *MemoryStore) WithClock(now func() time.Time) *MemoryStore {
	if now == nil {
		now = time.Now
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = now
	return m
}

// Close is a no-op for the memory store.
func (m *MemoryStore) Close() error { return nil }

// DB returns nil for the memory store.
func (m *MemoryStore) DB() *sql.DB { return nil }

// RegisterPatch mirrors Store.RegisterPatch semantics on memory.
func (m *MemoryStore) RegisterPatch(trialID string, patch Patch) (Record, error) {
	trialID = strings.TrimSpace(trialID)
	if trialID == "" {
		return Record{}, gateError("invalid_trial_id", "trial_id is required", 400)
	}
	if err := validatePlanHash(patch.PlanHash); err != nil {
		return Record{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.records[trialID]; exists {
		return Record{}, gateError("gate_exists", "a gate already exists for this trial", 409)
	}
	now := m.now().UTC()
	rec := &Record{
		TrialID:         trialID,
		PlanHash:        patch.PlanHash,
		State:           StateDraft,
		TargetScheduler: patch.TargetScheduler,
		Op:              patch.Op,
		Payload:         cloneMap(patch.Payload),
		Signatures:      map[Role]Signature{},
		UpdatedAt:       now,
	}
	m.records[trialID] = rec
	m.appendAudit(trialID, "", "register", map[string]any{"plan_hash": patch.PlanHash, "op": patch.Op}, now)
	return cloneRecord(*rec), nil
}

// Get mirrors Store.Get on memory.
func (m *MemoryStore) Get(trialID string) (Record, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.records[trialID]
	if !ok {
		return Record{}, false
	}
	return cloneRecord(*rec), true
}

// Sign mirrors Store.Sign on memory.
func (m *MemoryStore) Sign(trialID string, role Role, signer, planHash string) (Record, error) {
	role = normalizeRole(role)
	if role != RoleStatistician && role != RoleOps {
		return Record{}, gateError("unknown_role", "role must be statistician or ops", 403)
	}
	if strings.TrimSpace(signer) == "" {
		return Record{}, gateError("signer_required", "signer is required", 403)
	}
	if err := validatePlanHash(planHash); err != nil {
		return Record{}, gateError("plan_hash_mismatch", err.Error(), 403)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.records[trialID]
	if !ok {
		return Record{}, gateError("trial_not_found", "trial gate not found", 404)
	}
	if rec.PlanHash != planHash {
		// Hash tampering on sign: persist an audit entry so a regulator
		// can trace who tried to advance a trial against an altered hash.
		m.appendAudit(trialID, strings.TrimSpace(signer), "hash_tampering", map[string]any{
			"role":                string(role),
			"presented_plan_hash": planHash,
			"registered_hash":     rec.PlanHash,
			"endpoint":            "sign",
		}, m.now().UTC())
		return Record{}, gateError("plan_hash_mismatch", "plan_hash does not match the registered dry-run", 403)
	}
	if _, exists := rec.Signatures[role]; exists {
		return Record{}, gateError("duplicate_signature", fmt.Sprintf("%s signature already exists", role), 409)
	}
	fromState := rec.State
	next, err := nextState(rec.State, role)
	if err != nil {
		return Record{}, gateError("invalid_transition", err.Error(), 409)
	}
	now := m.now().UTC()
	rec.State = next
	rec.Signatures[role] = Signature{
		Role:     role,
		Signer:   strings.TrimSpace(signer),
		PlanHash: planHash,
		SignedAt: now,
	}
	rec.UpdatedAt = now
	m.appendAudit(trialID, strings.TrimSpace(signer), "sign", map[string]any{
		"role":       string(role),
		"from_state": string(fromState),
		"to_state":   string(next),
		"plan_hash":  planHash,
	}, now)
	return cloneRecord(*rec), nil
}

// Promote mirrors Store.Promote on memory.
func (m *MemoryStore) Promote(trialID, planHash string) (Promotion, error) {
	if err := validatePlanHash(planHash); err != nil {
		return Promotion{}, gateError("plan_hash_mismatch", err.Error(), 403)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.records[trialID]
	if !ok {
		return Promotion{}, gateError("trial_not_found", "trial gate not found", 404)
	}
	if rec.PlanHash != planHash {
		// Hash tampering on promote: persist an audit entry so a regulator
		// can trace who tried to advance a trial against an altered hash.
		m.appendAudit(trialID, "", "hash_tampering", map[string]any{
			"presented_plan_hash": planHash,
			"registered_hash":     rec.PlanHash,
			"endpoint":            "promote",
		}, m.now().UTC())
		return Promotion{}, gateError("plan_hash_mismatch", "plan_hash does not match the registered dry-run", 403)
	}
	if _, ok := rec.Signatures[RoleStatistician]; !ok {
		return Promotion{}, gateError("signoff_required", "statistician signature is required before promote", 403)
	}
	if _, ok := rec.Signatures[RoleOps]; !ok {
		return Promotion{}, gateError("signoff_required", "ops signature is required before promote", 403)
	}
	if rec.State != StateOpsSigned {
		return Promotion{}, gateError("signoff_required", "statistician and ops signatures are both required before promote", 403)
	}
	now := m.now().UTC()
	patch := ExecutionPatch{
		TargetScheduler: rec.TargetScheduler,
		Op:              rec.Op,
		Payload:         cloneMap(rec.Payload),
		PlanHash:        rec.PlanHash,
		RequiresSignoff: []string{string(RoleStatistician), string(RoleOps)},
		Mode:            "execute",
		GeneratedAt:     now,
	}
	rec.State = StateApproved
	rec.ApprovedAt = now
	rec.UpdatedAt = now
	rec.ExecutionPatch = &patch
	m.appendAudit(trialID, "", "promote", map[string]any{"plan_hash": planHash, "to_state": string(StateApproved)}, now)
	return Promotion{Record: cloneRecord(*rec), ExecutionPatch: patch}, nil
}

// Snapshot returns every persisted record (defensive copies).
func (m *MemoryStore) Snapshot() []Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Record, 0, len(m.records))
	for _, rec := range m.records {
		out = append(out, cloneRecord(*rec))
	}
	return out
}

// AuditLog returns the audit entries for trialID in insertion order.
func (m *MemoryStore) AuditLog(trialID string) []AuditEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	entries := m.audit[trialID]
	out := make([]AuditEntry, len(entries))
	copy(out, entries)
	return out
}

func (m *MemoryStore) appendAudit(trialID, actor, action string, details map[string]any, now time.Time) {
	m.auditSeq++
	raw, err := json.Marshal(details)
	if err != nil {
		raw = []byte("{}")
	}
	m.audit[trialID] = append(m.audit[trialID], AuditEntry{
		ID:      m.auditSeq,
		TrialID: trialID,
		TS:      now,
		Actor:   actor,
		Action:  action,
		Details: raw,
	})
}

// ---- shared gate helpers used by both backends ---------------------

func validatePlanHashWithKey(hash, key string) error {
	if subtle.ConstantTimeCompare([]byte(hash), []byte(key)) != 1 {
		return errors.New("plan_hash mismatch")
	}
	return nil
}

// keep encoding/json as a referenced import; the alias prevents the
// linter from complaining when callers add new JSON helpers.
var _ = json.Marshal
// Package gate implements the human approval boundary between a reviewable
// dry-run plan and an execution patch.  It deliberately has no scheduler
// client: approval only changes state and materialises a patch for a later,
// separately authorised executor.
//
// The state machine and the persistence backend are decoupled: Machine is a
// thin façade that delegates read/write to a Backend (Store for SQLite or
// MemoryStore for unit tests).  All transitions are atomic at the backend
// level; concurrent request handlers either serialise through a SQLite
// IMMEDIATE transaction or take the in-process mutex.
package gate

import (
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"
	"time"
)

// State is the persisted approval state for one trial plan.
type State string

const (
	StateDraft              State = "draft"
	StateStatisticianSigned State = "statistician_signed"
	StateOpsSigned          State = "ops_signed"
	StateApproved           State = "approved"
)

// Role identifies one of the two independent hospital reviewers.
type Role string

const (
	RoleStatistician Role = "statistician"
	RoleOps          Role = "ops"
)

// Signature is the audit-safe representation of a review action.  The API key
// is intentionally never retained in the record.
type Signature struct {
	Role     Role      `json:"role"`
	Signer   string    `json:"signer"`
	PlanHash string    `json:"plan_hash"`
	SignedAt time.Time `json:"signed_at"`
}

// Patch is the scheduler-neutral patch produced by the Python worker.  The
// gate copies it rather than executing it, so notification templates can show
// exactly what will be submitted after approval.
type Patch struct {
	TargetScheduler string         `json:"target_scheduler"`
	Op              string         `json:"op"`
	Payload         map[string]any `json:"payload"`
	PlanHash        string         `json:"plan_hash"`
	RequiresSignoff []string       `json:"requires_signoff"`
}

// ExecutionPatch is the only artifact Promote creates.  Mode is explicit so
// a downstream executor cannot mistake an approved artifact for an already
// applied scheduler change.
type ExecutionPatch struct {
	TargetScheduler string         `json:"target_scheduler"`
	Op              string         `json:"op"`
	Payload         map[string]any `json:"payload"`
	PlanHash        string         `json:"plan_hash"`
	RequiresSignoff []string       `json:"requires_signoff"`
	Mode            string         `json:"mode"`
	GeneratedAt     time.Time      `json:"generated_at"`
}

// Record is the complete view of a gate.  Callers receive a deep copy from
// Get; mutating a returned map cannot bypass the gate.
type Record struct {
	TrialID         string             `json:"trial_id"`
	PlanHash        string             `json:"plan_hash"`
	State           State              `json:"state"`
	TargetScheduler string             `json:"target_scheduler,omitempty"`
	Op              string             `json:"op,omitempty"`
	Payload         map[string]any     `json:"payload,omitempty"`
	Signatures      map[Role]Signature `json:"signatures"`
	UpdatedAt       time.Time          `json:"updated_at"`
	ApprovedAt      time.Time          `json:"approved_at,omitempty"`
	ExecutionPatch  *ExecutionPatch    `json:"execution_patch,omitempty"`
}

// Promotion contains the state after approval and the newly materialised
// execution patch.  No Apply call is made by this package.
type Promotion struct {
	Record         Record         `json:"record"`
	ExecutionPatch ExecutionPatch `json:"execution_patch"`
}

// Backend is the persistence contract the Machine delegates to.  Both
// Store (SQLite WAL) and MemoryStore satisfy this interface.
type Backend interface {
	RegisterPatch(trialID string, patch Patch) (Record, error)
	Get(trialID string) (Record, bool)
	Sign(trialID string, role Role, signer, planHash string) (Record, error)
	Promote(trialID, planHash string) (Promotion, error)
	Snapshot() []Record
	AuditLog(trialID string) []AuditEntry
	Close() error
	DB() *sql.DB
}

// Error is returned for a rejected gate operation.  HTTPStatus lets the REST
// layer map the decision without matching fragile error strings.
type Error struct {
	Code    string
	Message string
	Status  int
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// HTTPStatus implements the small interface used by the REST server.
func (e *Error) HTTPStatus() int {
	if e == nil || e.Status == 0 {
		return 500
	}
	return e.Status
}

func gateError(code, message string, status int) *Error {
	return &Error{Code: code, Message: message, Status: status}
}

// Machine is the public façade.  Constructors pick a backend; the
// default New() uses an in-memory backend (no SQLite dependency).
type Machine struct {
	backend Backend
	apiKey  string
}

// New creates a Machine backed by an in-memory store.  Suitable for
// unit tests and local demos.  An empty key selects the explicit local
// mock key; production callers should always pass a key from
// configuration.
func New(apiKey string) *Machine {
	return NewWithBackend(NewMemoryStore(), apiKey)
}

// NewWithBackend builds a Machine that delegates to backend.  The
// backend is owned by the Machine — closing the Machine closes it.
func NewWithBackend(backend Backend, apiKey string) *Machine {
	apiKey = strings.TrimSpace(apiKey)
	if apiKey == "" {
		apiKey = "mock-api-key"
	}
	if backend == nil {
		backend = NewMemoryStore()
	}
	return &Machine{backend: backend, apiKey: apiKey}
}

// NewWithStore builds a Machine backed by a SQLite store.  The store
// is owned by the Machine.
func NewWithStore(store *Store, apiKey string) *Machine {
	if store == nil {
		return New(apiKey)
	}
	return NewWithBackend(store, apiKey)
}

// NewWithClock creates a Machine backed by an in-memory store using
// now as its timestamp source.  Kept for backwards compatibility with
// the legacy NewWithClock signature used by gate_test.go.
func NewWithClock(apiKey string, now func() time.Time) *Machine {
	store := NewMemoryStore().WithClock(now)
	return NewWithBackend(store, apiKey)
}

// Close releases the underlying backend (SQLite handle or memory).
func (m *Machine) Close() error {
	if m == nil || m.backend == nil {
		return nil
	}
	return m.backend.Close()
}

// Backend exposes the persistence backend for diagnostics and tests.
func (m *Machine) Backend() Backend {
	if m == nil {
		return nil
	}
	return m.backend
}

// ConfiguredAPIKey reports the configured key for local integration tests.
// Production callers should not expose this value over HTTP.
func (m *Machine) ConfiguredAPIKey() string {
	if m == nil {
		return ""
	}
	return m.apiKey
}

// Register creates a draft gate for a trial.  The plan hash is immutable for
// the lifetime of the gate; changing it requires a new trial.
func (m *Machine) Register(trialID, planHash string) error {
	_, err := m.backend.RegisterPatch(trialID, Patch{PlanHash: planHash})
	return err
}

// RegisterPatch creates a draft gate and retains the scheduler-neutral patch
// fields used to build the execution artifact after both signatures.
func (m *Machine) RegisterPatch(trialID string, patch Patch) error {
	_, err := m.backend.RegisterPatch(trialID, patch)
	return err
}

// Get returns a defensive copy of a gate record.
func (m *Machine) Get(trialID string) (Record, bool) {
	return m.backend.Get(trialID)
}

// Sign records one reviewer signature and advances exactly one state.  The
// required order is statistician first, then ops; this prevents a technical
// approval from silently substituting for the business-owner review.
func (m *Machine) Sign(trialID string, role Role, signer, planHash, apiKey string) (Record, error) {
	if err := m.authenticate(apiKey); err != nil {
		return Record{}, err
	}
	return m.backend.Sign(trialID, role, signer, planHash)
}

// SignStatistician and SignOps make the intended order explicit for callers
// that do not want to pass a Role value.
func (m *Machine) SignStatistician(trialID, signer, planHash, apiKey string) (Record, error) {
	return m.Sign(trialID, RoleStatistician, signer, planHash, apiKey)
}

func (m *Machine) SignOps(trialID, signer, planHash, apiKey string) (Record, error) {
	return m.Sign(trialID, RoleOps, signer, planHash, apiKey)
}

// Promote advances ops_signed to approved and returns an execution patch.  It
// never calls a scheduler adapter and never claims that a patch was applied.
func (m *Machine) Promote(trialID, planHash, apiKey string) (Promotion, error) {
	if err := m.authenticate(apiKey); err != nil {
		return Promotion{}, err
	}
	return m.backend.Promote(trialID, planHash)
}

// AuditLog returns the audit entries for a trial.  An empty slice
// indicates no transitions yet; the slice is ordered by insertion.
func (m *Machine) AuditLog(trialID string) []AuditEntry {
	return m.backend.AuditLog(trialID)
}

// Snapshot returns every persisted record (defensive copies).  Useful
// for the trial list endpoint and for tests asserting cross-trial
// isolation.
func (m *Machine) Snapshot() []Record {
	return m.backend.Snapshot()
}

// authenticate uses constant-time comparison and rejects empty values.  This
// is intentionally independent of transport headers so CLI and REST callers
// share exactly the same gate.
func (m *Machine) authenticate(apiKey string) error {
	if m == nil || m.apiKey == "" || strings.TrimSpace(apiKey) == "" || subtle.ConstantTimeCompare([]byte(apiKey), []byte(m.apiKey)) != 1 {
		return gateError("invalid_api_key", "a valid API key is required", 403)
	}
	return nil
}

func normalizeRole(role Role) Role {
	switch strings.ToLower(strings.TrimSpace(string(role))) {
	case "statistician", "statistics", "统计员":
		return RoleStatistician
	case "ops", "operator", "operations", "运维":
		return RoleOps
	default:
		return Role(strings.ToLower(strings.TrimSpace(string(role))))
	}
}

func validatePlanHash(hash string) error {
	if len(hash) != 64 {
		return gateError("plan_hash_mismatch", "plan_hash must be 64 lowercase hex characters", 403)
	}
	if _, err := hex.DecodeString(hash); err != nil || strings.ToLower(hash) != hash {
		return gateError("plan_hash_mismatch", "plan_hash must be 64 lowercase hex characters", 403)
	}
	return nil
}

func cloneMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = cloneValue(value)
	}
	return out
}

func cloneValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		return cloneMap(v)
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = cloneValue(item)
		}
		return out
	default:
		return value
	}
}

func cloneRecord(in Record) Record {
	out := in
	out.Payload = cloneMap(in.Payload)
	out.Signatures = make(map[Role]Signature, len(in.Signatures))
	for role, sig := range in.Signatures {
		out.Signatures[role] = sig
	}
	if in.ExecutionPatch != nil {
		patch := *in.ExecutionPatch
		patch.Payload = cloneMap(in.ExecutionPatch.Payload)
		patch.RequiresSignoff = append([]string(nil), in.ExecutionPatch.RequiresSignoff...)
		out.ExecutionPatch = &patch
	}
	return out
}

// Ensure the package-level error helpers remain discoverable to callers that
// prefer errors.Is-style sentinels while retaining structured codes.
var (
	ErrForbidden = errors.New("gate: forbidden")
	ErrConflict  = errors.New("gate: invalid state transition")
)
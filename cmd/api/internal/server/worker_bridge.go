package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

// WorkerRequest is the JSON contract Go writes to disk and hands the
// Python worker.  Field names mirror the Python snake_case to keep the
// wire format symmetric.
type WorkerRequest struct {
	TrialID         string          `json:"trial_id"`
	TargetScheduler string          `json:"target_scheduler"`
	Op              string          `json:"op"`
	BaselineNodeID  string          `json:"baseline_node_id"`
	CandidateNodeID string          `json:"candidate_node_id"`
	MutationKey     string          `json:"mutation_key"`
	MutationValue   any             `json:"mutation_value"`
	TimeBudgetSec   float64         `json:"time_budget_sec"`
	RunsDir         string          `json:"runs_dir"`
	ExtraPayload    json.RawMessage `json:"extra_payload,omitempty"`
}

// WorkerResponse is the JSON the Python worker writes to its output
// file.  Go reads it back, reads `keep_discard.log` for the structured
// log, and stores the Patch bytes in the in-memory trial record.
type WorkerResponse struct {
	TrialID        string          `json:"trial_id"`
	State          string          `json:"state"`
	Reason         string          `json:"reason,omitempty"`
	PlanHash       string          `json:"plan_hash,omitempty"`
	BestScore      *float64        `json:"best_score,omitempty"`
	BestPatch      json.RawMessage `json:"best_patch,omitempty"`
	KeepDiscardLog string          `json:"keep_discard_log,omitempty"`
	StartedAt      time.Time       `json:"started_at"`
	FinishedAt     time.Time       `json:"finished_at"`
}

// WorkerBridge abstracts how the Go layer talks to the Python worker.
// The production implementation shells out via [defaultBridge]; tests
// inject a deterministic stub.  Either way, calling Run synchronously
// blocks until the worker has written its response or failed.
//
// The bridge must NEVER delete keep_discard.log or runs/<trial_id>/ —
// on failure it surfaces a [BridgeError] the REST layer records as the
// trial's reason and the trial stays queryable.
type WorkerBridge interface {
	Run(ctx context.Context, req WorkerRequest) (WorkerResponse, error)
}

// defaultBridge is the subprocess implementation.  It spawns
// `python -m worker.cli run-trial --input <tmp.json> --output <tmp.json>`
// (configurable via [Config.WorkerBinary] and [Config.WorkerModule]).
type defaultBridge struct {
	cfg Config
}

func newDefaultBridge(cfg Config) WorkerBridge {
	return &defaultBridge{cfg: cfg}
}

// Run is the production worker path: it materialises WorkerRequest as
// a JSON file, runs the configured Python module, and parses the
// response file written by the worker.  Errors that surface here are
// reviewable — the file paths are returned so the operator can read the
// log tail manually.
func (b *defaultBridge) Run(ctx context.Context, req WorkerRequest) (WorkerResponse, error) {
	if req.TrialID == "" {
		return WorkerResponse{}, errors.New("worker_bridge: trial_id required")
	}
	if req.TargetScheduler == "" {
		return WorkerResponse{}, errors.New("worker_bridge: target_scheduler required")
	}
	inputPath, outputPath, err := writeTrialInputs(req)
	if err != nil {
		return WorkerResponse{}, fmt.Errorf("worker_bridge: cannot write inputs: %w", err)
	}
	// The worker expects RUNS_DIR env to be set so it knows where to
	// write keep_discard.log.  We pass the absolute path the request
	// gave us so the worker agrees with the REST layer.
	args := []string{"-m", b.cfg.WorkerModule, "run-trial", "--input", inputPath, "--output", outputPath}
	args = append(args, b.cfg.WorkerExtraArgs...)

	cmd := exec.CommandContext(ctx, b.cfg.WorkerBinary, args...)
	cmd.Env = append(cmd.Environ(), "RUNS_DIR="+req.RunsDir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return WorkerResponse{}, &BridgeError{
			Err:    err,
			Stderr: string(out),
			Input:  inputPath,
			Output: outputPath,
		}
	}
	resp, err := readTrialOutput(outputPath)
	if err != nil {
		return WorkerResponse{}, &BridgeError{
			Err:    err,
			Stderr: string(out),
			Input:  inputPath,
			Output: outputPath,
		}
	}
	return resp, nil
}

// BridgeError is the typed error the REST layer maps to a 502
// response (the trial is still queryable, the log is still on disk).
type BridgeError struct {
	Err    error
	Stderr string
	Input  string
	Output string
}

func (e *BridgeError) Error() string {
	return fmt.Sprintf("worker_bridge: %v (stderr=%q)", e.Err, e.Stderr)
}

func (e *BridgeError) Unwrap() error { return e.Err }

// writeTrialInputs stages the JSON payload and returns the input and
// output file paths.  Both files live under runs/<trial_id>/ so a
// failed invocation does not litter the project root.
func writeTrialInputs(req WorkerRequest) (string, string, error) {
	trialDir := filepath.Join(req.RunsDir, req.TrialID)
	if err := os.MkdirAll(trialDir, 0o755); err != nil {
		return "", "", err
	}
	inputPath := filepath.Join(trialDir, "input.json")
	outputPath := filepath.Join(trialDir, "worker_output.json")
	body, err := json.MarshalIndent(req, "", "  ")
	if err != nil {
		return "", "", err
	}
	tmp := inputPath + ".tmp"
	if err := os.WriteFile(tmp, body, 0o644); err != nil {
		return "", "", err
	}
	if err := os.Rename(tmp, inputPath); err != nil {
		return "", "", err
	}
	return inputPath, outputPath, nil
}

// readTrialOutput loads the JSON the worker wrote into
// runs/<trial_id>/worker_output.json.  Missing files become
// errors.New("worker did not write output") so the REST layer surfaces
// the failure mode explicitly.
func readTrialOutput(path string) (WorkerResponse, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return WorkerResponse{}, fmt.Errorf("worker_bridge: cannot read output %s: %w", path, err)
	}
	var resp WorkerResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		return WorkerResponse{}, fmt.Errorf("worker_bridge: cannot parse output: %w", err)
	}
	return resp, nil
}

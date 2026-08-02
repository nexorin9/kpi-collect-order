// Package config mirrors worker/config.py so the Go API fails fast at
// startup with the same validation contract.  Every field has a
// sensible default; the operator overrides via environment variables.
//
// The schema is intentionally narrow — it only covers knobs the Go
// process reads (port, runs dir, worker bridge, api keys, mock mode).
// Deep schema validation for scheduler targets lives in the adapter
// factory; webhook URLs are passed through to the notifier.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

// ValidationError is the structured error returned by Validate.  The
// HTTP main() wrapper exits with code 3 on a ValidationError so the
// container restart policy can distinguish config failures from
// runtime panics.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("kco.config: %s: %s", e.Field, e.Message)
}

// Config is the resolved startup configuration.
type Config struct {
	// HTTP listener
	Host           string
	Port           int
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	ShutdownGrace  time.Duration

	// Worker bridge
	WorkerBinary    string
	WorkerModule    string
	WorkerExtraArgs []string

	// Shared volume
	RunsDir string

	// Auth
	APIKey               string
	StatisticianAPIKey   string
	OpsAPIKey            string
	APIKeyHeader         string

	// Scheduler
	SchedulerTarget  string
	SchedulerBaseURL string

	// Notification
	WeComWebhookURL string

	// Mock mode
	MockMode bool

	// Log level
	LogLevel string

	// Gate persistence (T22).  The gate keeps its state in a SQLite
	// database under <RunsDir>/gate.db unless explicitly overridden via
	// KCO_GATE_DB_PATH (used by tests and by external operators who
	// prefer a dedicated volume).  When KCO_GATE_IN_MEMORY=true the
	// server falls back to the in-memory backend (useful for one-off
	// CLI runs that should not leave a database behind).
	GateDBPath    string
	GateInMemory  bool
}

// FromEnv builds a Config from environment variables.  Validate() must
// be called before the config is treated as production-executable.
func FromEnv() *Config {
	return &Config{
		Host:                getenv("KCO_API_HOST", "0.0.0.0"),
		Port:                getenvInt("KCO_API_PORT", 8080),
		ReadTimeout:         time.Duration(getenvInt("KCO_API_READ_TIMEOUT_SEC", 15)) * time.Second,
		WriteTimeout:        time.Duration(getenvInt("KCO_API_WRITE_TIMEOUT_SEC", 60)) * time.Second,
		ShutdownGrace:       time.Duration(getenvInt("KCO_API_SHUTDOWN_GRACE_SEC", 30)) * time.Second,
		WorkerBinary:        getenv("KCO_WORKER_BINARY", "python"),
		WorkerModule:        getenv("KCO_WORKER_MODULE", "worker.cli"),
		WorkerExtraArgs:     splitCSV(getenv("KCO_WORKER_EXTRA_ARGS", "")),
		RunsDir:             getenvFirst("KCO_RUNS_DIR", "KCO_SHARED_RUNS_DIR", "runs"),
		APIKey:              getenv("KCO_API_KEY", ""),
		StatisticianAPIKey:  getenv("KCO_API_KEY_STATISTICIAN", ""),
		OpsAPIKey:           getenv("KCO_API_KEY_OPS", ""),
		APIKeyHeader:        getenv("KCO_API_KEY_HEADER", "X-KCO-API-Key"),
		SchedulerTarget:     getenv("KCO_SCHEDULER_TARGET", "airflow"),
		SchedulerBaseURL:    getenv("KCO_SCHEDULER_BASE_URL", "http://airflow.internal:8080"),
		WeComWebhookURL:     getenv("KCO_WECOM_WEBHOOK_URL", ""),
		MockMode:            getenvBool("KCO_MOCK_MODE", true),
		LogLevel:            getenv("KCO_LOG_LEVEL", "info"),
		GateDBPath:          getenv("KCO_GATE_DB_PATH", ""),
		GateInMemory:        getenvBool("KCO_GATE_IN_MEMORY", false),
	}
}

// Load resolves and validates the API startup configuration in one operation.
// Keeping this boundary in the config package prevents callers from
// accidentally starting the HTTP listener with an unvalidated Config.
func Load() (*Config, error) {
	cfg := FromEnv()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate enforces required field ranges and minimum contracts.  Any
// returned error is fatal — the caller MUST exit before opening the
// listener.
func (c *Config) Validate() error {
	if c.Port <= 0 || c.Port > 65535 {
		return &ValidationError{Field: "KCO_API_PORT", Message: "must be 1..65535"}
	}
	if c.ReadTimeout <= 0 {
		return &ValidationError{Field: "KCO_API_READ_TIMEOUT_SEC", Message: "must be > 0"}
	}
	if c.WriteTimeout <= 0 {
		return &ValidationError{Field: "KCO_API_WRITE_TIMEOUT_SEC", Message: "must be > 0"}
	}
	if c.WorkerBinary == "" {
		return &ValidationError{Field: "KCO_WORKER_BINARY", Message: "must be non-empty"}
	}
	if c.WorkerModule == "" {
		return &ValidationError{Field: "KCO_WORKER_MODULE", Message: "must be non-empty"}
	}
	if c.RunsDir == "" {
		return &ValidationError{Field: "KCO_RUNS_DIR", Message: "must be non-empty"}
	}
	if !c.MockMode {
		// Production-executable mode requires both signing keys to be
		// non-empty so /v1/trials/{id}/sign doesn't accept every caller.
		if c.StatisticianAPIKey == "" || c.OpsAPIKey == "" {
			return &ValidationError{
				Field: "KCO_API_KEY_STATISTICIAN/KCO_API_KEY_OPS",
				Message: "must be set when KCO_MOCK_MODE=false; " +
					"otherwise the service refuses to start (mock-mode is not production-executable)",
			}
		}
		if c.APIKey == "" {
			return &ValidationError{
				Field: "KCO_API_KEY",
				Message: "must be set when KCO_MOCK_MODE=false",
			}
		}
	}
	switch c.SchedulerTarget {
	case "airflow", "dolphinscheduler", "tds":
		// ok — dolphinscheduler / tds are explicitly unsupported stubs.
	default:
		return &ValidationError{
			Field:   "KCO_SCHEDULER_TARGET",
			Message: fmt.Sprintf("must be one of airflow|dolphinscheduler|tds, got %q", c.SchedulerTarget),
		}
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
		// ok
	default:
		return &ValidationError{
			Field:   "KCO_LOG_LEVEL",
			Message: fmt.Sprintf("must be one of debug|info|warn|error, got %q", c.LogLevel),
		}
	}
	return nil
}

// AsMap returns the config as a JSON-compatible map for /openapi.json
// introspection and the smoke-test CLI.
func (c *Config) AsMap() map[string]any {
	return map[string]any{
		"host":                c.Host,
		"port":                c.Port,
		"runs_dir":            c.RunsDir,
		"worker_binary":       c.WorkerBinary,
		"worker_module":       c.WorkerModule,
		"scheduler_target":    c.SchedulerTarget,
		"scheduler_base_url":  c.SchedulerBaseURL,
		"wecom_webhook_url":   c.WeComWebhookURL,
		"mock_mode":           c.MockMode,
		"log_level":           c.LogLevel,
		"api_key_header":      c.APIKeyHeader,
		"has_statistician_key": c.StatisticianAPIKey != "",
		"has_ops_key":          c.OpsAPIKey != "",
		"gate_db_path":        c.GateDBPath,
		"gate_in_memory":       c.GateInMemory,
	}
}

// JSONString is a debug-friendly serialisation used by the smoke CLI.
func (c *Config) JSONString() string {
	b, _ := json.MarshalIndent(c.AsMap(), "", "  ")
	return string(b)
}

// ---- env helpers -------------------------------------------------------

// getenvFirst supports the historical KCO_SHARED_RUNS_DIR name while
// preferring the canonical KCO_RUNS_DIR used by the worker and README.
func getenvFirst(keys ...string) string {
	if len(keys) == 0 {
		return ""
	}
	def := keys[len(keys)-1]
	for _, key := range keys[:len(keys)-1] {
		if value := os.Getenv(key); value != "" {
			return value
		}
	}
	return def
}

func getenv(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}

func getenvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getenvBool(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	return def
}

func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	out := []string{}
	cur := ""
	for _, r := range s {
		if r == ',' {
			if cur != "" {
				out = append(out, cur)
				cur = ""
			}
			continue
		}
		cur += string(r)
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

// IsValidationError lets callers use errors.As without importing the
// pydantic-style library.
func IsValidationError(err error) bool {
	var v *ValidationError
	return errors.As(err, &v)
}
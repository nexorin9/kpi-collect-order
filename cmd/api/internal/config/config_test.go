package config

import (
	"strings"
	"testing"
)

// TestValidateOKDefaults asserts a freshly-built Config (with all
// defaults) validates cleanly so the smoke CLI can boot.
func TestValidateOKDefaults(t *testing.T) {
	cfg := FromEnv()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("defaults should validate, got %v", err)
	}
	if !cfg.MockMode {
		t.Fatalf("default MockMode should be true")
	}
}

// TestLoadValidatesBeforeReturning ensures the API entrypoint uses the
// one-call loader rather than relying on every caller to remember Validate.
func TestLoadValidatesBeforeReturning(t *testing.T) {
	t.Setenv("KCO_MOCK_MODE", "true")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("mock defaults should load, got %v", err)
	}
	if cfg == nil || !cfg.MockMode {
		t.Fatalf("Load should return a mock config in test mode: %#v", cfg)
	}

	t.Setenv("KCO_MOCK_MODE", "false")
	t.Setenv("KCO_API_KEY", "")
	t.Setenv("KCO_API_KEY_STATISTICIAN", "")
	t.Setenv("KCO_API_KEY_OPS", "")
	if cfg, err := Load(); err == nil || cfg != nil {
		t.Fatalf("production mode without keys must fail before startup: cfg=%#v err=%v", cfg, err)
	}
}

// TestFromEnvAcceptsLegacyRunsDir keeps older compose files compatible
// while KCO_RUNS_DIR remains the canonical setting.
func TestFromEnvAcceptsLegacyRunsDir(t *testing.T) {
	t.Setenv("KCO_RUNS_DIR", "")
	t.Setenv("KCO_SHARED_RUNS_DIR", "/legacy/runs")
	cfg := FromEnv()
	if cfg.RunsDir != "/legacy/runs" {
		t.Fatalf("legacy runs dir was not resolved: %q", cfg.RunsDir)
	}
}

// TestValidateRejectsBadPort covers the port-range check.
func TestValidateRejectsBadPort(t *testing.T) {
	cfg := FromEnv()
	cfg.Port = 70000
	if err := cfg.Validate(); err == nil {
		t.Fatal("port out of range should be rejected")
	} else if !strings.Contains(err.Error(), "KCO_API_PORT") {
		t.Fatalf("error must name KCO_API_PORT, got %v", err)
	}
}

// TestValidateRejectsNegativeTimeout covers read/write timeout validation.
func TestValidateRejectsNegativeTimeout(t *testing.T) {
	cfg := FromEnv()
	cfg.ReadTimeout = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("zero read timeout should be rejected")
	}
	cfg = FromEnv()
	cfg.WriteTimeout = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("zero write timeout should be rejected")
	}
}

// TestValidateRequiresKeysWhenMockDisabled covers the production-mode
// check: when the operator flips KCO_MOCK_MODE=false, both signing
// keys must be set.
func TestValidateRequiresKeysWhenMockDisabled(t *testing.T) {
	cfg := FromEnv()
	cfg.MockMode = false
	cfg.APIKey = "valid-key"
	cfg.StatisticianAPIKey = ""
	cfg.OpsAPIKey = "ops-key"
	if err := cfg.Validate(); err == nil {
		t.Fatal("missing statistician key in non-mock mode should be rejected")
	}
}

// TestValidateRequiresApiKeyWhenMockDisabled covers the same guard for
// the global API key.
func TestValidateRequiresApiKeyWhenMockDisabled(t *testing.T) {
	cfg := FromEnv()
	cfg.MockMode = false
	cfg.APIKey = ""
	cfg.StatisticianAPIKey = "stk"
	cfg.OpsAPIKey = "ops"
	if err := cfg.Validate(); err == nil {
		t.Fatal("missing KCO_API_KEY in non-mock mode should be rejected")
	}
}

// TestValidateAllowsMockWithEmptyKeys proves the mock mode skips the
// production key checks — the boot log will still print mock=true.
func TestValidateAllowsMockWithEmptyKeys(t *testing.T) {
	cfg := FromEnv()
	cfg.MockMode = true
	cfg.APIKey = ""
	cfg.StatisticianAPIKey = ""
	cfg.OpsAPIKey = ""
	if err := cfg.Validate(); err != nil {
		t.Fatalf("mock mode with empty keys should validate, got %v", err)
	}
}

// TestValidateRejectsUnknownScheduler checks the scheduler-target
// whitelist.
func TestValidateRejectsUnknownScheduler(t *testing.T) {
	cfg := FromEnv()
	cfg.SchedulerTarget = "jenkins"
	if err := cfg.Validate(); err == nil {
		t.Fatal("unknown scheduler target should be rejected")
	}
}

// TestValidateAcceptsKnownSchedulers enumerates the three whitelisted
// values: airflow (implemented), dolphinscheduler / tds (stub).
func TestValidateAcceptsKnownSchedulers(t *testing.T) {
	for _, target := range []string{"airflow", "dolphinscheduler", "tds"} {
		cfg := FromEnv()
		cfg.SchedulerTarget = target
		if err := cfg.Validate(); err != nil {
			t.Fatalf("scheduler %q should validate, got %v", target, err)
		}
	}
}

// TestValidateRejectsUnknownLogLevel covers the log-level whitelist.
func TestValidateRejectsUnknownLogLevel(t *testing.T) {
	cfg := FromEnv()
	cfg.LogLevel = "trace"
	if err := cfg.Validate(); err == nil {
		t.Fatal("unknown log level should be rejected")
	}
}

// TestAsMapStableShape covers the introspection payload used by
// /openapi.json smoke tests.
func TestAsMapStableShape(t *testing.T) {
	cfg := FromEnv()
	m := cfg.AsMap()
	for _, key := range []string{
		"host", "port", "runs_dir", "worker_binary", "worker_module",
		"scheduler_target", "mock_mode", "log_level", "api_key_header",
	} {
		if _, ok := m[key]; !ok {
			t.Errorf("AsMap missing key %q", key)
		}
	}
}

// TestSplitCSV covers the comma-split worker-args helper.
func TestSplitCSV(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{"", nil},
		{"a", []string{"a"}},
		{"a,b,c", []string{"a", "b", "c"}},
		{"a,,b", []string{"a", "b"}},
	}
	for _, tc := range cases {
		got := splitCSV(tc.in)
		if len(got) != len(tc.want) {
			t.Errorf("splitCSV(%q) = %v, want %v", tc.in, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("splitCSV(%q)[%d] = %q, want %q", tc.in, i, got[i], tc.want[i])
			}
		}
	}
}

// TestIsValidationError proves the errors.As shim works.
func TestIsValidationError(t *testing.T) {
	cfg := FromEnv()
	cfg.Port = 0
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error")
	}
	if !IsValidationError(err) {
		t.Fatal("IsValidationError should return true")
	}
}

// TestProductionModeValidatesGreen covers the happy path with every
// required production key populated — the contract that lets a real
// hospital deploy pass startup validation.
func TestProductionModeValidatesGreen(t *testing.T) {
	cfg := FromEnv()
	cfg.MockMode = false
	cfg.APIKey = "real-api-key"
	cfg.StatisticianAPIKey = "real-stk-key"
	cfg.OpsAPIKey = "real-ops-key"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("production config should validate, got %v", err)
	}
}
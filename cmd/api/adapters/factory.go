package adapters

import (
	"fmt"
	"sync"
)

// scheduler names — single source of truth.  The factory only accepts
// these exact spellings; any other value (including different casings)
// goes through "unsupported" so the REST layer can answer a clean 422.
const (
	SchedulerAirflow          = "airflow"
	SchedulerDolphinScheduler = "dolphinscheduler"
	SchedulerTDS              = "tds"
)

// registry caches adapter instances.  Adapters in this build are
// stateless, so a single shared instance is safe.
var (
	registryMu sync.RWMutex
	registry   = map[string]Adapter{}
)

// Register makes an adapter available by scheduler name.  The factory
// consults this map.  Tests register stand-in adapters; production wires
// the real ones in main.go (see T9.2 + T20).
func Register(name string, a Adapter) {
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[name] = a
}

// Unregister removes a registered adapter.  Tests use this to clean up
// between cases; production never calls it.
func Unregister(name string) {
	registryMu.Lock()
	defer registryMu.Unlock()
	delete(registry, name)
}

// NewAdapter resolves a target_scheduler to its adapter.  Unknown and
// intentionally-unsupported schedulers return ErrUnsupported via the
// stub adapters; only totally-unknown names (factory never heard of
// them) trigger the "unknown scheduler" error.
func NewAdapter(targetScheduler string) (Adapter, error) {
	// Hold the write lock through lookup and lazy registration.  The old
	// read-then-register sequence left a window where concurrent callers
	// could both construct an adapter and the final map read happened
	// without a lock.  Keeping the whole operation atomic makes the
	// factory safe to use from concurrent REST requests and guarantees
	// that all callers receive the registered instance.
	registryMu.Lock()
	defer registryMu.Unlock()

	if a, ok := registry[targetScheduler]; ok {
		return a, nil
	}

	var a Adapter
	switch targetScheduler {
	case SchedulerAirflow:
		a = &AirflowAdapter{}
	case SchedulerDolphinScheduler:
		a = &UnsupportedAdapter{Name_value: SchedulerDolphinScheduler, Reason: "DolphinScheduler is intentionally not supported in this build"}
	case SchedulerTDS:
		a = &UnsupportedAdapter{Name_value: SchedulerTDS, Reason: "TDS (Tencent Data Studio) is intentionally not supported in this build"}
	default:
		return nil, fmt.Errorf("adapters: unknown scheduler %q (known: airflow, dolphinscheduler, tds)", targetScheduler)
	}

	registry[targetScheduler] = a
	return a, nil
}

// KnownSchedulers returns the canonical scheduler names.  The factory
// keeps order stable; REST routes expose this list at GET /v1/schedulers.
func KnownSchedulers() []string {
	return []string{SchedulerAirflow, SchedulerDolphinScheduler, SchedulerTDS}
}

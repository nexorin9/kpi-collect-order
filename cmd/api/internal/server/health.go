package server

import (
	"net/http"
	"time"

	"github.com/kpi-collect-order/api/cmd/api/adapters"
)

// healthResponse is the shape `/health` returns.  `dependencies` lists
// every component the service runtime depends on so the readiness probe
// can give a specific answer to a load balancer.
type healthResponse struct {
	Status      string            `json:"status"`
	Service     string            `json:"service"`
	Build       string            `json:"build"`
	StartedAt   time.Time         `json:"started_at"`
	Dependencies map[string]string `json:"dependencies"`
}

var (
	serverStartTime = time.Now()
)

// handleHealth answers the liveness probe — it must never depend on
// external systems because Kubernetes restarts the pod if it fails.
// The body reports the live component map but the HTTP code stays 200
// even if a scheduler adapter is "unsupported".
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	resp := healthResponse{
		Status:    "ok",
		Service:   "kpi-collect-order",
		Build:     "phase4-t9",
		StartedAt: serverStartTime,
		Dependencies: map[string]string{
			"airflow":          "dry-run-supported",
			"dolphinscheduler": "unsupported-stub",
			"tds":              "unsupported-stub",
		},
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleReady answers the readiness probe.  It is intentionally cheap
// (no subprocess invocation) and signals "we can accept trial
// submissions" once the server is up and adapters resolve.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	known := adapters.KnownSchedulers()
	ready := true
	for _, name := range known {
		if _, err := adapters.NewAdapter(name); err != nil {
			ready = false
			break
		}
	}
	body := map[string]any{
		"status":     ternary(ready, "ready", "degraded"),
		"schedulers": known,
		"runs_dir":   s.cfg.RunsDir,
	}
	writeJSON(w, ternaryI(ready, http.StatusOK, http.StatusServiceUnavailable), body)
}

func ternary[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}

func ternaryI(cond bool, a, b int) int {
	if cond {
		return a
	}
	return b
}

// handleListSchedulers reports the canonical scheduler names.  The
// SPA uses this to populate the target_scheduler dropdown without
// hard-coding the list.
func (s *Server) handleListSchedulers(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"schedulers": adapters.KnownSchedulers(),
	})
}

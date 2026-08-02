// Package server wires the HTTP handlers the 绩效月结到数编排助手 REST
// API exposes.  It owns:
//
//   - a chi router with health, ready and /v1/trials routes
//   - an in-memory trial store (sync.Map) for the trial lifecycle
//   - a SQLite (WAL) backed gate machine (T22) so state, signatures and
//     audit entries survive process restarts
//   - a thin CLI bridge to the Python worker that Go spawns via
//     `python -m worker.cli run-trial`.  When the bridge fails the
//     server records a reviewable error on the trial state but never
//     destroys runs/<trial_id>/keep_discard.log — T9.3's contract.
//
// The server does not authenticate callers; that is the API Key
// middleware's job (T23).
package server

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/kpi-collect-order/api/cmd/api/adapters"
	"github.com/kpi-collect-order/api/internal/gate"
	"github.com/kpi-collect-order/api/internal/notify"
)

// defaultWorkerBinary is what Go spawns to invoke the Python worker.
// Override via [Config.WorkerBinary].  Tests pin a stub script.
const defaultWorkerBinary = "python"

// defaultWorkerModule is the dotted module the Go layer hands to Python —
// `python -m worker.cli run-trial`.
const defaultWorkerModule = "worker.cli"

// Config controls how the HTTP server is wired and how the worker is
// invoked.  Every field has a sensible default; production callers
// override Host, Port and the worker paths only.
type Config struct {
	Host            string        // listen host (default "0.0.0.0")
	Port            int           // listen port (default 8080)
	ReadTimeout     time.Duration // http.Server ReadTimeout
	WriteTimeout    time.Duration // http.Server WriteTimeout
	WorkerBinary    string        // binary invoked for run-trial (default "python")
	WorkerModule    string        // dotted module path (default "worker.cli")
	WorkerExtraArgs []string      // additional flags, e.g. {"--config", "config.yaml"}
	RunsDir         string        // base directory for run artifacts (default "runs")
	APIKey          string        // API key required by sign/promote (local default is explicit mock-api-key)
	WeComWebhookURL string        // optional enterprise-WeChat webhook; empty means local mock delivery
	GateDBPath      string        // optional override for the gate SQLite file (default <RunsDir>/gate.db)
	GateInMemory    bool          // when true the gate uses the in-memory backend (tests / one-off runs)
}

// withDefaults fills in any unset values so callers can build a Server
// with a zero-value Config and still get a working process.
func (c Config) withDefaults() Config {
	if c.Host == "" {
		c.Host = "0.0.0.0"
	}
	if c.Port == 0 {
		c.Port = 8080
	}
	if c.ReadTimeout == 0 {
		c.ReadTimeout = 10 * time.Second
	}
	if c.WriteTimeout == 0 {
		c.WriteTimeout = 30 * time.Second
	}
	if c.WorkerBinary == "" {
		c.WorkerBinary = defaultWorkerBinary
	}
	if c.WorkerModule == "" {
		c.WorkerModule = defaultWorkerModule
	}
	if c.RunsDir == "" {
		c.RunsDir = "runs"
	}
	if c.APIKey == "" {
		c.APIKey = os.Getenv("KCO_API_KEY")
	}
	if c.APIKey == "" {
		c.APIKey = "mock-api-key"
	}
	if c.WeComWebhookURL == "" {
		c.WeComWebhookURL = os.Getenv("KCO_WECOM_WEBHOOK_URL")
	}
	if c.GateDBPath == "" {
		c.GateDBPath = os.Getenv("KCO_GATE_DB_PATH")
	}
	return c
}

// Server is the http.Handler-compatible façade.  It is safe to share
// across goroutines — the in-memory trial store uses sync.Map and the
// chi router is concurrency-safe.
type Server struct {
	cfg      Config
	router   chi.Router
	store    *trialStore
	worker   WorkerBridge
	gate     *gate.Machine
	notifier *notify.Client
	listen   string
}

// New builds a Server with the chi router mounted and the trial store
// primed.  The returned Server is ready to serve — call
// [Server.ListenAndServe] to block or [Server.Handler] to obtain the
// router for unit tests.
func New(cfg Config) *Server {
	cfg = cfg.withDefaults()
	gateMachine := newGateMachine(cfg)
	srv := &Server{
		cfg:      cfg,
		router:   chi.NewRouter(),
		store:    newTrialStore(),
		worker:   newDefaultBridge(cfg),
		gate:     gateMachine,
		notifier: notify.NewClient(cfg.WeComWebhookURL),
	}
	srv.routes()
	return srv
}

// newGateMachine picks the persistence backend for the gate.  The
// default is SQLite (WAL) on disk so state survives restarts; tests
// and one-off CLI runs can opt into the in-memory backend via
// Config.GateInMemory=true.
func newGateMachine(cfg Config) *gate.Machine {
	if cfg.GateInMemory {
		log.Printf("kco.api: gate persistence = in-memory (KCO_GATE_IN_MEMORY=true)")
		return gate.New(cfg.APIKey)
	}
	dbPath := cfg.GateDBPath
	if dbPath == "" {
		runsDir := cfg.RunsDir
		if runsDir == "" {
			runsDir = "runs"
		}
		dbPath = filepath.Join(runsDir, "gate.db")
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		log.Printf("kco.api: gate persistence = in-memory fallback (mkdir %s failed: %v)", filepath.Dir(dbPath), err)
		return gate.New(cfg.APIKey)
	}
	store, err := gate.OpenSQLiteStore(dbPath)
	if err != nil {
		log.Printf("kco.api: gate persistence = in-memory fallback (open %s failed: %v)", dbPath, err)
		return gate.New(cfg.APIKey)
	}
	log.Printf("kco.api: gate persistence = sqlite (path=%s)", dbPath)
	return gate.NewWithStore(store, cfg.APIKey)
}

// ListenAddr returns the resolved address the server will bind to.  It
// is useful in tests that need to dial the listener the server picks.
func (s *Server) ListenAddr() string {
	return s.listen
}

// Handler exposes the underlying http.Handler for tests that want to
// fire requests through httptest.
func (s *Server) Handler() http.Handler {
	return s.router
}

// routes mounts all handlers under their canonical paths.  Keep this
// function pure (no I/O) so test harnesses can observe the same layout.
func (s *Server) routes() {
	s.router.Use(jsonContentType)

	s.router.Get("/health", s.handleHealth)
	s.router.Get("/ready", s.handleReady)
	s.router.Get("/v1/schedulers", s.handleListSchedulers)

	s.router.Route("/v1/trials", func(r chi.Router) {
		r.Get("/", s.handleListTrials)
		r.Post("/", s.handleSubmitTrial)
		r.Get("/{id}", s.handleGetTrial)
		r.Get("/{id}/log", s.handleGetTrialLog)
		r.Get("/{id}/patch", s.handleGetTrialPatch)
		r.Get("/{id}/dryrun", s.handleGetTrialDryRun)
		r.Post("/{id}/sign", s.handleSignTrial)
		r.Post("/{id}/promote", s.handlePromoteTrial)
	})

	s.router.Get("/openapi.json", s.handleOpenAPISpec)
	s.router.Get("/docs", s.handleDocs)
}

// ---- middleware -----------------------------------------------------

// jsonContentType is a tiny middleware that forces every JSON-shaped
// handler to answer application/json; a stray default text/plain would
// force the SPA to be defensive.
func jsonContentType(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		next.ServeHTTP(w, r)
	})
}

// ---- error helpers ---------------------------------------------------

// writeError emits a stable error envelope: {"error": "...", "status":
// N}.  The message is short and safe (no stack, no internal types).
func writeError(w http.ResponseWriter, status int, message string) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error":  message,
		"status": status,
	})
}

// writeJSON is the small convenience used by every successful handler.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.WriteHeader(status)
	if body == nil {
		return
	}
	if err := json.NewEncoder(w).Encode(body); err != nil {
		// Cannot do much; the headers are already written.
		return
	}
}

// ---- shared parse helpers -------------------------------------------

// parsePlanHash enforces the SHA-256 hex format.  Empty strings are
// treated as 400 — callers must supply a hash if they ask for it.
func parsePlanHash(s string) error {
	if len(s) != 64 {
		return errShortHash
	}
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return errBadHash
		}
	}
	return nil
}

var (
	errShortHash = httpErr{code: 400, msg: "plan_hash must be 64 hex chars"}
	errBadHash   = httpErr{code: 400, msg: "plan_hash must be lowercase hex"}
)

type httpErr struct {
	code int
	msg  string
}

func (e httpErr) Error() string { return e.msg }

// statusFor pulls the HTTP code out of err-compatible returned values.
// Falls back to 500.
func statusFor(err error) int {
	if err == nil {
		return http.StatusOK
	}
	var he httpErr
	if errAs(err, &he) {
		return he.code
	}
	if errIs(err, adapters.ErrUnsupported) {
		return http.StatusUnprocessableEntity
	}
	return http.StatusInternalServerError
}

// errAs / errIs indirection keeps this file free of imports for the
// errors package — keeps the test surface small.
type asAble interface {
	As(any) bool
}

func errAs(err error, target any) bool {
	for err != nil {
		if a, ok := err.(asAble); ok {
			if a.As(target) {
				return true
			}
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

func errIs(err, target error) bool {
	if err == nil {
		return target == nil
	}
	if err == target {
		return true
	}
	u, ok := err.(interface{ Unwrap() error })
	if !ok {
		return false
	}
	return errIs(u.Unwrap(), target)
}

// ---- utility: header parsing ----------------------------------------

// positiveInt reads a positive int from r.URL.Query() for ?limit=NN.
// Empty / unparseable / non-positive values fall back to def.
func positiveInt(values map[string][]string, key string, def int) int {
	raw, ok := values[key]
	if !ok || len(raw) == 0 {
		return def
	}
	v, err := strconv.Atoi(strings.TrimSpace(raw[0]))
	if err != nil || v <= 0 {
		return def
	}
	return v
}

// suppress unused: keep imports referenced.  ctxCancelCtx surfaces the
// two-arg pattern our handlers use.
func ctxCancelCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(ctx)
}

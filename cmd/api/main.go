// Command api is the Go REST entrypoint for 绩效月结到数编排助手.
//
// Phase 4 build wires:
//
//   - chi router hosting /health, /ready, /v1/schedulers, /docs,
//     /openapi.json and /v1/trials routes
//   - the scheduler adapter registry (Airflow supported, others stub)
//   - the thin CLI bridge to the Python worker (worker.cli run-trial)
//   - startup configuration validation via cmd/api/internal/config so a
//     missing production key or invalid scheduler target fails fast
//
// Configuration is read from environment variables; no secrets live in
// source.  See config.yaml.example for the full set.
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"syscall"

	"github.com/kpi-collect-order/api/cmd/api/internal/config"
	"github.com/kpi-collect-order/api/cmd/api/internal/server"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("kco.api: config validation failed: %v", err)
	}
	log.Printf(
		"kco.api: starting; mock=%t scheduler.target=%s runs_dir=%s log_level=%s",
		cfg.MockMode, cfg.SchedulerTarget, cfg.RunsDir, cfg.LogLevel,
	)

	srvCfg := server.Config{
		Host:            cfg.Host,
		Port:            cfg.Port,
		RunsDir:         cfg.RunsDir,
		WorkerBinary:    cfg.WorkerBinary,
		WorkerModule:    cfg.WorkerModule,
		ReadTimeout:     cfg.ReadTimeout,
		WriteTimeout:    cfg.WriteTimeout,
		WorkerExtraArgs: cfg.WorkerExtraArgs,
		APIKey:          cfg.APIKey,
		WeComWebhookURL: cfg.WeComWebhookURL,
	}
	srv := server.New(srvCfg)

	httpSrv := &http.Server{
		Addr:         fmt.Sprintf("%s:%d", cfg.Host, cfg.Port),
		Handler:      srv.Handler(),
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}

	// Graceful shutdown — give in-flight trial submissions 30s to
	// wrap up so the runs/<trial_id>/ keeps its keep_discard.log.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	go func() {
		log.Printf("kpi-collect-order API listening on %s", httpSrv.Addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("shutdown signal received, draining connections for 30s")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
	defer shutdownCancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
	}
}

package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	tracekit "medivhc/tracekit"

	"github.com/medivhc/floweye/internal/config"
	"github.com/medivhc/floweye/internal/server"
	"github.com/medivhc/floweye/internal/telemetry"
)

func main() {
	cfg := config.Load()
	addr := flag.String("addr", cfg.Addr, "listen address (env PLTN_ADDR)")
	mode := flag.String("mode", cfg.Mode, "agent|server|all (env PLTN_MODE)")
	dataDir := flag.String("data-dir", cfg.DataDir, "data directory (env PLTN_DATA_DIR)")
	traceDir := flag.String("trace-dir", cfg.TraceDir, "tracekit NDJSON directory (env PLTN_TRACE_DIR)")
	version := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *version {
		log.Printf("floweye %s", cfg.Version)
		return
	}
	cfg.Addr, cfg.Mode, cfg.DataDir, cfg.TraceDir = *addr, *mode, *dataDir, *traceDir

	tel, err := telemetry.Init(cfg.TraceDir, cfg.Version)
	if err != nil {
		log.Fatalf("tracekit: %v", err)
	}
	defer func() { _ = tel.Close() }()
	tel.Event("floweye.config", tracekit.Str("mode", cfg.Mode), tracekit.Str("addr", cfg.Addr))

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           server.New(cfg, tel).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("floweye %s mode=%s listening on %s (trace dir %s)", cfg.Version, cfg.Mode, cfg.Addr, cfg.TraceDir)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
}

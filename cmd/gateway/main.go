package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dakshpathak/llm-gateway/internal/config"
	"github.com/dakshpathak/llm-gateway/internal/gateway"
)

func main() {
	path := flag.String("config", "config.json", "path to the JSON config")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := config.Load(*path)
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(1)
	}
	g := gateway.New(cfg, os.Getenv, log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go g.EvictIdle(ctx, time.Minute)

	srv := &http.Server{Addr: cfg.Listen, Handler: g.Routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Info("listening", "addr", cfg.Listen, "providers", len(cfg.Providers), "auth", len(cfg.ClientKeys) > 0)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	// Let in-flight requests (including long streams) finish for up to 30 s.
	shutdown, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		log.Error("shutdown", "err", err)
	}
	log.Info("stopped")
}

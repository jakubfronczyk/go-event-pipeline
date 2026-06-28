package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jakubfronczyk/go-event-pipeline/internal/config"
	"github.com/jakubfronczyk/go-event-pipeline/internal/db"
	"github.com/jakubfronczyk/go-event-pipeline/internal/outbox"
	"github.com/jakubfronczyk/go-event-pipeline/internal/producer"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		slog.Error("failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	publisher, err := outbox.NewNatsPublisher(
		cfg.NatsURL,
		cfg.NatsStream,
		cfg.NatsSubject,
	)
	if err != nil {
		slog.Error("nats publisher fails", "error", err)
		os.Exit(1)
	}

	defer publisher.Close()

	// Create the JetStream stream before anything publishes or consumes.
	// Idempotent: safe to call on every startup.
	if err := publisher.EnsureStream(ctx); err != nil {
		slog.Error("failed to ensure nats stream", "error", err)
		os.Exit(1)
	}

	dispatcher := outbox.NewDispatcher(pool, publisher, 5*time.Second, 10)
	dispatcherDone := make(chan struct{})
	go func() {
		defer close(dispatcherDone)
		if err := dispatcher.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("dispatcher stopped unexpectedly", "error", err)
		}
	}()

	slog.Info(
		"producer started",
		"service", "producer",
		"db_host", pool.Config().ConnConfig.Host,
		"db_port", pool.Config().ConnConfig.Port,
		"db_name", pool.Config().ConnConfig.Database,
	)

	usersService := producer.NewService(pool)
	usersHandler := producer.NewHandler(usersService)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", healthHandler)
	mux.HandleFunc("POST /users", usersHandler.Register)
	mux.HandleFunc("PATCH /users/{id}", usersHandler.Update)

	server := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serverErrCh := make(chan error, 1)
	go func() {
		slog.Info("http server listening", "addr", server.Addr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
		close(serverErrCh)
	}()

	select {
	case err := <-serverErrCh:
		slog.Error("http server failed", "error", err)
		os.Exit(1)
	case <-ctx.Done():
		slog.Info("http server shutting down")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		slog.Error("http server shutdown failed", "error", err)
	} else {
		slog.Info("http server stopped cleanly")
	}

	<-dispatcherDone

	if err := dispatcher.Flush(context.Background()); err != nil {
		slog.Error("final outbox flush failed", "error", err)
	} else {
		slog.Info("dispatcher stopped wihtout problems")
	}
	slog.Info("final outbox flush done")
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

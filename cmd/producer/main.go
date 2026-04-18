package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/jakubfronczyk/go-event-pipeline/internal/config"
	"github.com/jakubfronczyk/go-event-pipeline/internal/db"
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

	ctx := context.Background()

	pool, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		slog.Error("failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	slog.Info("producer started",
		"service", "producer",
		"db_host", pool.Config().ConnConfig.Host,
		"db_port", pool.Config().ConnConfig.Port,
		"db_name", pool.Config().ConnConfig.Database,
	)
}

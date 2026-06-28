package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jakubfronczyk/go-event-pipeline/internal/config"
	"github.com/jakubfronczyk/go-event-pipeline/internal/consumer"
	"github.com/jakubfronczyk/go-event-pipeline/internal/consumer/read"
	"github.com/jakubfronczyk/go-event-pipeline/internal/db"
	"github.com/jakubfronczyk/go-event-pipeline/internal/dlq"
)

const durableName = "user-consumer"

type noopDLQ struct{}

func (n *noopDLQ) Publish(_ context.Context, eventID uuid.UUID, eventType string, _ []byte, reason string) error {
	slog.Warn("dlq: dropping", "event_id", eventID, "event_type", eventType, "reason",
		reason)
	return nil
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.LoadConsumer()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		slog.Error("failed to connect to db", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	nc, err := natsgo.Connect(
		cfg.NatsURL,
		natsgo.RetryOnFailedConnect(true),
		natsgo.MaxReconnects(-1),
		natsgo.ReconnectWait(2*time.Second),
	)
	if err != nil {
		slog.Error("failed to connect to nats", "error", err)
		os.Exit(1)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		slog.Error("failed to open jetstream", "error", err)
		os.Exit(1)
	}

	httpErr := startHTTPServer(ctx, pool)
	natsErr := startNATSConsumer(ctx, cfg, js, pool)

	slog.Info("consumer started", "durable", durableName)

	select {
	case err := <-httpErr:
		slog.Error("http server crashed", "error", err)
	case err := <-natsErr:
		slog.Error("nats consumer crashed", "error", err)
	case <-ctx.Done():
		slog.Info("consumer shutting down")
	}
}

func startHTTPServer(ctx context.Context, pool *pgxpool.Pool) <-chan error {
	errCh := make(chan error, 1)

	store := read.NewStore(pool)
	handler := read.NewHandler(store)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /users", handler.List)
	mux.HandleFunc("GET /users/{id}", handler.GetByID)

	server := &http.Server{
		Addr:              ":8081",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		slog.Info("read api listening", "addr", server.Addr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	return errCh
}

func startNATSConsumer(
	ctx context.Context,
	cfg *config.ConsumerConfig,
	js jetstream.JetStream,
	pool *pgxpool.Pool,
) <-chan error {
	errCh := make(chan error, 1)
	var wg sync.WaitGroup

	h := consumer.NewHandler(pool)
	dlgStore := dlq.NewStore(pool)
	msgRouter := consumer.NewRouter(dlgStore, map[string]consumer.HandlerFunc{
		"user.UserRegistered": h.HandleUserRegistered,
		"user.UserUpdated":    h.HandleUserUpdated,
	})

	go func() {
		cons, err := js.CreateOrUpdateConsumer(ctx, cfg.NatsStream, jetstream.ConsumerConfig{
			Durable:       durableName,
			AckPolicy:     jetstream.AckExplicitPolicy,
			FilterSubject: cfg.NatsSubject,
			MaxDeliver:    5,
		})
		if err != nil {
			errCh <- err
			return
		}

		cc, err := cons.Consume(func(msg jetstream.Msg) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				handleMessage(ctx, msgRouter, msg)
			}()
		})
		if err != nil {
			errCh <- err
			return
		}

		<-ctx.Done()
		cc.Stop()
		wg.Wait()
	}()

	return errCh
}

func handleMessage(ctx context.Context, msgRouter *consumer.Router, msg jetstream.Msg) {
	idStr := msg.Headers().Get(jetstream.MsgIDHeader)
	eventID, err := uuid.Parse(idStr)
	if err != nil {
		slog.Error("bad event id", "value", idStr, "error", err)
		_ = msg.Term()
		return
	}

	eventType := msg.Subject()

	if err := msgRouter.Route(ctx, eventID, eventType, msg.Data()); err != nil {
		slog.Error("route failed", "event_id", eventID, "error", err)
		_ = msg.Nak()
		return
	}

	if err := msg.Ack(); err != nil {
		slog.Error("ack failed", "event_id", eventID, "error", err)
	}
}

package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jakubfronczyk/go-event-pipeline/internal/config"
	"github.com/jakubfronczyk/go-event-pipeline/internal/consumer"
	"github.com/jakubfronczyk/go-event-pipeline/internal/db"
)

const durableName = "user-consumer"

type noopDLQ struct{}

func (n *noopDLQ) Publish(_ context.Context, eventType string, _ []byte) error {
	slog.Warn("dlq: unknown event type, dropping", "event_type", eventType)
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
		slog.Error("failed to connect do db", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	nc, err := nats.Connect(
		cfg.NatsURL,
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2*time.Second),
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

	// Durable consumer: the server remembers our position
	// across restarts. AckExplicit = we ACK each message
	// by hand. MaxDeliver caps redelivery of a poison msg.
	cons, err := js.CreateOrUpdateConsumer(
		ctx,
		cfg.NatsStream,
		jetstream.ConsumerConfig{
			Durable:       durableName,
			AckPolicy:     jetstream.AckExplicitPolicy,
			FilterSubject: cfg.NatsSubject,
			MaxDeliver:    5,
		},
	)
	if err != nil {
		slog.Error("failed to create consumer", "error", err)
		os.Exit(1)
	}

	handler := consumer.NewHandler(pool)
	router := consumer.NewRouter(&noopDLQ{}, map[string]consumer.HandlerFunc{
		"user.UserRegistered": handler.HandleUserRegistered,
		"user.UserUpdated":    handler.HandleUserUpdated,
	})
	slog.Info("consumer started", "durable", durableName)

	// Consume runs the callback in background goroutines
	// until we Stop it.
	cc, err := cons.Consume(func(msg jetstream.Msg) {
		handleMessage(ctx, router, msg)
	})
	if err != nil {
		slog.Error("failed to start consume", "error", err)
		os.Exit(1)
	}
	defer cc.Stop()

	<-ctx.Done()
	slog.Info("consumer shutting down")
}

func handleMessage(
	ctx context.Context,
	router *consumer.Router,
	msg jetstream.Msg,
) {
	// event_id rides in the Nats-Msg-Id header.
	idStr := msg.Headers().Get(jetstream.MsgIDHeader)
	eventID, err := uuid.Parse(idStr)
	if err != nil {
		slog.Error("bad event id", "value", idStr, "error", err)
		_ = msg.Term() // unparseable — never redeliver
		return
	}

	// event_type is the subject, e.g. "user.UserRegistered".
	eventType := msg.Subject()

	if err := router.Route(ctx, eventID, eventType, msg.Data()); err != nil {
		slog.Error("route failed", "event_id", eventID, "error", err)
		_ = msg.Nak() // don't ack — JetStream redelivers
		return
	}

	if err := msg.Ack(); err != nil {
		slog.Error("ack failed", "event_id", eventID, "error", err)
	}
}

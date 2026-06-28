package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jakubfronczyk/go-event-pipeline/internal/inbox"
)

type HandlerFunc func(ctx context.Context, eventID uuid.UUID, payload []byte) error

type DLQPublisher interface {
	Publish(ctx context.Context, eventID uuid.UUID, eventType string, payload []byte, reason string) error
}

type Router struct {
	hanlders map[string]HandlerFunc
	dlq      DLQPublisher
}

func NewRouter(dlq DLQPublisher, handlers map[string]HandlerFunc) *Router {
	return &Router{
		hanlders: handlers,
		dlq:      dlq,
	}
}

func (r *Router) Route(ctx context.Context, eventID uuid.UUID, eventType string, payload []byte) error {
	handler, ok := r.hanlders[eventType]
	if !ok {
		_ = r.dlq.Publish(ctx, eventID, eventType, payload, "unknown event type")
		return nil
	}
	return handler(ctx, eventID, payload)
}

var ErrUnknownEventType = errors.New("consumer: unknown event type")

// userRegistered mirrors the producer's JSON conrtact.
// The consumer keeps its OWN copy, the contract is the JSON shape, not a shareed Go type
type userRegistered struct {
	UserID    int64     `json:"user_id"`
	Email     string    `json:"email"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

type userUpdated struct {
	UserID int64  `json:"user_id"`
	Email  string `json:"email"`
	Name   string `json:"name"`
}

type Handler struct {
	pool *pgxpool.Pool
}

func NewHandler(pool *pgxpool.Pool) *Handler {
	return &Handler{pool: pool}
}

func (h *Handler) HandleUserRegistered(ctx context.Context, eventID uuid.UUID, payload []byte) error {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("consumer: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := inbox.MarkProcessed(ctx, tx, eventID, "user.UserRegistered"); err != nil {
		if errors.Is(err, inbox.ErrDuplicate) {
			return nil
		}
		return fmt.Errorf("consumer: mark processed: %w", err)
	}

	var evt userRegistered
	if err := json.Unmarshal(payload, &evt); err != nil {
		return fmt.Errorf("consumer: unmarshall:%w", err)
	}

	const q = `INSERT INTO users (id, email, name, created_at) VALUES ($1, $2, $3, $4)`
	if _, err := tx.Exec(ctx, q, evt.UserID, evt.Email, evt.Name, evt.CreatedAt); err != nil {
		return fmt.Errorf("consumer: insert projection: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("consumer: commit: %w", err)
	}

	slog.InfoContext(
		ctx, "user registered",
		"event_id", eventID,
		"user_id", evt.UserID,
		"email", evt.Email,
	)

	return nil
}

func (h *Handler) HandleUserUpdated(ctx context.Context, eventID uuid.UUID, payload []byte) error {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("consumer: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := inbox.MarkProcessed(ctx, tx, eventID, "user.UserUpdated"); err != nil {
		return fmt.Errorf("consumer: mark processed: %w", err)
	}

	var evt userUpdated
	if err := json.Unmarshal(payload, &evt); err != nil {
		return fmt.Errorf("consumer: unmarshall: %w", err)
	}

	const q = `UPDATE users SET email = $2, name = $3, updated_at = NOW() WHERE id = $1`
	if _, err := tx.Exec(ctx, q, evt.UserID, evt.Email, evt.Name); err != nil {
		return fmt.Errorf("consumer: update projection: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("consumer: commit: %w", err)
	}

	slog.InfoContext(
		ctx, "user updated",
		"event_id", eventID,
		"user_id", evt.UserID,
		"email", evt.Email,
	)

	return nil
}

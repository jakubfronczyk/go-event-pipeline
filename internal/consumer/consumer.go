package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jakubfronczyk/go-event-pipeline/internal/inbox"
)

// userRegistered mirrors the producer's JSON conrtact.
// The consumer keeps its OWN copy, the contract is the JSON shape, not a shareed Go type
type userRegistered struct {
	UserID    int64     `json:"user_id"`
	Email     string    `json:"email"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

type Handler struct {
	pool *pgxpool.Pool
}

func NewHandler(pool *pgxpool.Pool) *Handler {
	return &Handler{pool: pool}
}

// Process handles one evet. Return nil on succer or on duplicate.
// Returns an error only on a real failure. so the caller naks and JetStream redelivers.
func (h *Handler) Process(
	ctx context.Context,
	eventID uuid.UUID,
	eventType string,
	payload []byte,
) error {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("consumer: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Dedup insert + business write share one tx.
	err = inbox.MarkProcessed(ctx, tx, eventID, eventType)
	if errors.Is(err, inbox.ErrDuplicate) {
		return nil // already hanlded ack
	}
	if err != nil {
		return fmt.Errorf("consumer: mark processed: %w", err)
	}

	var evt userRegistered
	if err := json.Unmarshal(payload, &evt); err != nil {
		return fmt.Errorf("consumer: unmarshal: %w", err)
	}

	const insertUser = `
                INSERT INTO users (id, email, name, created_at)
                VALUES ($1, $2, $3, $4)
        `
	_, err = tx.Exec(
		ctx, insertUser,
		evt.UserID,
		evt.Email,
		evt.Name,
		evt.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("consumer: insert projection: %w", err)
	}

	// Commit DB first, caller acks only after nil returns.
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("consumer: commit: %w", err)
	}

	return nil
}

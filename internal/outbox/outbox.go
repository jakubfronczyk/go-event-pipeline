// Package outbox provides outbox functionality
package outbox

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Event struct {
	EventID       uuid.UUID
	AggregateType string
	AggregateID   string
	EventType     string
	Payload       []byte
}

// Insert stages an event into the outbox. Must be called within the same
// transaction as the business write so both succeed or fail together.
func Insert(ctx context.Context, tx pgx.Tx, evt Event) error {
	const query = `
		INSERT INTO outbox (event_id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, $2, $3, $4, $5)
		`
	_, err := tx.Exec(ctx, query,
		evt.EventID,
		evt.AggregateType,
		evt.AggregateID,
		evt.EventType,
		evt.Payload,
	)
	if err != nil {
		return fmt.Errorf("outbox: insert event %s: %w", evt.EventID, err)
	}
	return nil
}

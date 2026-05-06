package outbox

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Row struct {
	ID            int64
	EventID       uuid.UUID
	EventType     string
	AggregateID   string
	AggregateType string
	Payload       []byte
	Attempts      int
	CreatedAt     time.Time
}

// FetchBatch returns up to limit undelivered events ordered oldest-first (FIFO).
func FetchBatch(ctx context.Context, pool *pgxpool.Pool, limit int) ([]Row, error) {
	const query = `
          SELECT id, event_id, aggregate_type, aggregate_id,
					event_type, payload, attempts, created_at
          FROM outbox
          WHERE status = 'undelivered'
          ORDER BY created_at ASC
          LIMIT $1
      `
	rows, err := pool.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("outbox.FetchBatch: query %w", err)
	}
	defer rows.Close()

	var batch []Row
	for rows.Next() {
		var row Row
		if err := rows.Scan(
			&row.ID,
			&row.EventID,
			&row.AggregateType,
			&row.AggregateID,
			&row.EventType,
			&row.Payload,
			&row.Attempts,
			&row.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("outbox.FetchBatch: scan %w", err)
		}
		batch = append(batch, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox.FetchBatch: rows.Err %w", err)
	}

	return batch, nil
}

// MarkDelivered flips status to delivered for all ids in one query using
// ANY($1) so the batch is a single round-trip regardless of size.
func MarkDelivered(ctx context.Context, pool *pgxpool.Pool, ids []int64) error {
	const query = `
                UPDATE outbox
                SET    status        = 'delivered',
                       dispatched_at = NOW()
                WHERE  id = ANY($1)
        `
	_, err := pool.Exec(ctx, query, ids)
	if err != nil {
		return fmt.Errorf("outbox.MarkDelivered:  %w", err)
	}
	return nil
}

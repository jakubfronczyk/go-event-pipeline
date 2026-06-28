package dlq

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) Publish(ctx context.Context, eventID uuid.UUID, eventType string,
	payload []byte, reason string,
) error {
	const q = `
          INSERT INTO dead_letters (event_id, event_type, payload, reason)
          VALUES ($1, $2, $3, $4)
      `
	_, err := s.pool.Exec(ctx, q, eventID, eventType, payload, reason)
	return err
}

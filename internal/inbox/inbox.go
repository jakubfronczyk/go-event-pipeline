package inbox

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrDuplicate means this event_id was already proccessd
// Not a failure - the caller should just ACK and move one
var ErrDuplicate = errors.New("inbox: duplicate event")

func MarkProcessed(ctx context.Context, tx pgx.Tx, eventID uuid.UUID, eventType string) error {
	_, err := tx.Exec(ctx, `INSERT INTO processed_events (event_id, event_type) VALUES ($1, $2)`, eventID, eventType)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrDuplicate
		}
		return err
	}
	return nil
}

package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Dispatcher struct {
	pool      *pgxpool.Pool
	publisher Publisher
	interval  time.Duration
	batchSize int
}

func NewDispatcher(pool *pgxpool.Pool, publisher Publisher, interval time.Duration, batchSize int) *Dispatcher {
	return &Dispatcher{
		pool:      pool,
		publisher: publisher,
		interval:  interval,
		batchSize: batchSize,
	}
}

func (d *Dispatcher) Run(ctx context.Context) error {
	ticker := time.NewTicker(d.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			// app is shutting down
			return ctx.Err()
		case <-ticker.C:
			if err := d.dispatch(ctx); err != nil {
				slog.ErrorContext(ctx, "outbox dispatch failed", "error", err)
				// log and continue — a failed tick should not crash the loop
			}

		}
	}
}

func (d *Dispatcher) Flush(ctx context.Context) error {
	return d.dispatch(ctx)
}

func (d *Dispatcher) dispatch(ctx context.Context) error {
	batch, err := FetchBatch(ctx, d.pool, d.batchSize)
	if err != nil {
		return err
	}
	if len(batch) == 0 {
		return nil
	}

	var delivered []int64
	for _, row := range batch {
		evt := Event{
			EventID:       row.EventID,
			AggregateType: row.AggregateType,
			AggregateID:   row.AggregateID,
			EventType:     row.EventType,
			Payload:       row.Payload,
		}
		if err := d.publisher.Publish(ctx, evt); err != nil {
			slog.ErrorContext(ctx, "publish failed", "event_id", row.EventID)
			continue
		}
		delivered = append(delivered, row.ID)
	}

	if len(delivered) == 0 {
		return nil
	}

	if err := MarkDelivered(ctx, d.pool, delivered); err != nil {
		return err
	}

	slog.InfoContext(ctx, "outbox dispatched", "count", len(delivered))
	return nil
}

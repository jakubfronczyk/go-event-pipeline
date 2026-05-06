package outbox

import (
	"context"
	"log/slog"
)

// StdoutPublisher is a publisher that prints the event to stdout.
// TOOO: existsto prove the dispatch works before we introduce a real broker.
type StdoutPublisher struct{}

// Compile-time guard: fails to build if StdoutPublisher no longer satisfies Publisher.
var _ Publisher = StdoutPublisher{}

func (StdoutPublisher) Publish(ctx context.Context, evt Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	slog.InfoContext(ctx, "publish event",
		"event_id", evt.EventID,
		"event_type", evt.EventType,
		"aggregate_id", evt.AggregateID,
		"aggregate_type", evt.AggregateType,
		"payload_bytes", len(evt.Payload),
	)

	return nil
}

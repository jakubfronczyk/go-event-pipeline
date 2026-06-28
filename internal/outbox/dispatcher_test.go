package outbox_test

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jakubfronczyk/go-event-pipeline/internal/outbox"
)

var testPool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("PRODUCER_DB_URL"))
	if err != nil {
		panic("failed to connect to test db: " + err.Error())
	}
	testPool = pool
	defer pool.Close()

	os.Exit(m.Run())
}

type mockPublisher struct {
	mu     sync.Mutex
	events []outbox.Event
}

func (m *mockPublisher) Publish(_ context.Context, evt outbox.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, evt)
	return nil
}

func TestDispatcher_Flush(t *testing.T) {
	ctx := context.Background()

	evt := outbox.Event{
		EventID:       uuid.New(),
		AggregateType: "user",
		AggregateID:   "1",
		EventType:     "UserRegistered",
		Payload:       []byte(`{"user_id":1}`),
	}

	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal("begin tx:", err)
	}
	if err := outbox.Insert(ctx, tx, evt); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal("insert outbox:", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal("commit:", err)
	}

	pub := &mockPublisher{}
	d := outbox.NewDispatcher(testPool, pub, 0, 10)

	if err := d.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}

	pub.mu.Lock()
	count := len(pub.events)
	pub.mu.Unlock()

	if count == 0 {
		t.Fatal("expected at least one event published, got 0")
	}

	// cleanup
	_, _ = testPool.Exec(ctx, "DELETE FROM outbox WHERE event_id = $1", evt.EventID)
}

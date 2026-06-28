package inbox_test

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jakubfronczyk/go-event-pipeline/internal/inbox"
)

var testPool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Getenv("CONSUMER_DB_URL"))
	if err != nil {
		panic("failed to connect to test db: " + err.Error())
	}
	testPool = pool
	defer pool.Close()

	os.Exit(m.Run())
}

func TestMarkProcessed_FirstTime(t *testing.T) {
	ctx := context.Background()
	eventID := uuid.New()

	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal("begin tx:", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := inbox.MarkProcessed(ctx, tx, eventID, "user.UserRegistered"); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatal("commit:", err)
	}

	_, _ = testPool.Exec(ctx, "DELETE FROM processed_events WHERE event_id = $1", eventID)
}

func TestMarkProcessed_Duplicate(t *testing.T) {
	ctx := context.Background()
	eventID := uuid.New()

	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal("begin tx:", err)
	}
	if err := inbox.MarkProcessed(ctx, tx, eventID, "user.UserRegistered"); err != nil {
		t.Fatalf("first insert: expected nil, got %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal("commit:", err)
	}

	tx2, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal("begin tx2:", err)
	}
	defer func() { _ = tx2.Rollback(ctx) }()

	err = inbox.MarkProcessed(ctx, tx2, eventID, "user.UserRegistered")
	if err != inbox.ErrDuplicate {
		t.Fatalf("expected ErrDuplicate, got %v", err)
	}

	_, _ = testPool.Exec(ctx, "DELETE FROM processed_events WHERE event_id = $1", eventID)
}

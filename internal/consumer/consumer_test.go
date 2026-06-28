package consumer_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jakubfronczyk/go-event-pipeline/internal/consumer"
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

func TestHandleUserRegistered(t *testing.T) {
	ctx := context.Background()
	eventID := uuid.New()
	userID := int64(99999)

	payload, _ := json.Marshal(map[string]any{
		"user_id":    userID,
		"email":      "test@example.com",
		"name":       "Test User",
		"created_at": time.Now(),
	})

	h := consumer.NewHandler(testPool)
	if err := h.HandleUserRegistered(ctx, eventID, payload); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}

	var email string
	err := testPool.QueryRow(ctx, "SELECT email FROM users WHERE id = $1", userID).Scan(&email)
	if err != nil {
		t.Fatalf("user not found in projection: %v", err)
	}
	if email != "test@example.com" {
		t.Fatalf("expected test@example.com, got %s", email)
	}

	_, _ = testPool.Exec(ctx, "DELETE FROM users WHERE id = $1", userID)
	_, _ = testPool.Exec(ctx, "DELETE FROM processed_events WHERE event_id = $1", eventID)
}

func TestHandleUserRegistered_Duplicate(t *testing.T) {
	ctx := context.Background()
	eventID := uuid.New()
	userID := int64(99998)

	payload, _ := json.Marshal(map[string]any{
		"user_id":    userID,
		"email":      "dup@example.com",
		"name":       "Dup User",
		"created_at": time.Now(),
	})

	h := consumer.NewHandler(testPool)

	if err := h.HandleUserRegistered(ctx, eventID, payload); err != nil {
		t.Fatalf("first call: expected nil, got %v", err)
	}

	if err := h.HandleUserRegistered(ctx, eventID, payload); err != nil {
		t.Fatalf("duplicate call: expected nil, got %v", err)
	}

	_, _ = testPool.Exec(ctx, "DELETE FROM users WHERE id = $1", userID)
	_, _ = testPool.Exec(ctx, "DELETE FROM processed_events WHERE event_id = $1", eventID)
}

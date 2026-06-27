package producer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jakubfronczyk/go-event-pipeline/internal/outbox"
)

type Service struct {
	pool *pgxpool.Pool
}

func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool}
}

type UserRegistered struct {
	UserID    int64     `json:"user_id"`
	Email     string    `json:"email"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

var ErrNotFound = errors.New("users: not found")

func (s *Service) Register(ctx context.Context, email, name string) (*User, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("users.Register: begin tx: %w", err)
	}
	// Rollback is a no-op if Commit already succeeded.
	defer func() { _ = tx.Rollback(ctx) }()

	var user User
	const insertUser = `
          INSERT INTO users (email, name)
          VALUES ($1, $2)
          RETURNING id, email, name, created_at
		`
	err = tx.QueryRow(ctx, insertUser, email, name).Scan(&user.ID, &user.Email, &user.Name, &user.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("users.insert user: %w", err)
	}

	payload, err := json.Marshal(UserRegistered{
		UserID:    user.ID,
		Email:     user.Email,
		Name:      user.Name,
		CreatedAt: user.CreatedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("users.Register: marshal event: %w", err)
	}

	evt := outbox.Event{
		EventID:       uuid.New(),
		AggregateType: "user",
		AggregateID:   fmt.Sprintf("%d", user.ID),
		EventType:     "UserRegistered",
		Payload:       payload,
	}
	if err := outbox.Insert(ctx, tx, evt); err != nil {
		return nil, fmt.Errorf("users.Register: stage event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("users.Register: commit tx: %w", err)
	}

	return &user, nil
}

type UserUpdated struct {
	UserID int64  `json:"user_id"`
	Email  string `json:"email"`
	Name   string `json:"name"`
}

func (s *Service) Update(ctx context.Context, userID int64, email, name string) (*User, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("users.Update: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var user User
	const updateUser = `
        UPDATE users SET email = $2, name = $3
        WHERE id = $1
        RETURNING id, email, name, created_at
    `
	err = tx.QueryRow(ctx, updateUser, userID, email, name).Scan(
		&user.ID, &user.Email, &user.Name, &user.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("users.Update: update user: %w", err)
	}

	payload, err := json.Marshal(UserUpdated{
		UserID: user.ID,
		Email:  user.Email,
		Name:   user.Name,
	})
	if err != nil {
		return nil, fmt.Errorf("users.Update: marshal event: %w", err)
	}

	evt := outbox.Event{
		EventID:       uuid.New(),
		AggregateType: "user",
		AggregateID:   fmt.Sprintf("%d", user.ID),
		EventType:     "UserUpdated",
		Payload:       payload,
	}
	if err := outbox.Insert(ctx, tx, evt); err != nil {
		return nil, fmt.Errorf("users.Update: stage event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("users.Update: commit tx: %w", err)
	}

	return &user, nil
}

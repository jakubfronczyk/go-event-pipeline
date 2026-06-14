package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type NatsPublisher struct {
	conn    *nats.Conn
	js      jetstream.JetStream
	stream  string
	subject string
}

var _ Publisher = (*NatsPublisher)(nil)

// NewNatsPublisher connects to NATS, opens a JetStream context, and ensures
// that the stream exists. Call once on startup.
func NewNatsPublisher(url, streamName, subject string) (*NatsPublisher, error) {
	// Layer 1: the raw connection (core NATS lives there)
	conn, err := nats.Connect(
		url,
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("connecting to NATS: %w", err)
	}

	// Layer 2: the JetStream context built from the connection
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("nats: connecting to JetStream: %w", err)
	}

	// // Layer 3: Ensure the stream exists. Idempotent: creeate if a untouched if present.
	// _, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
	// 	Name: streamName,
	// 	Subjects: []string{
	// 		subject,
	// 	},
	// 	Storage: jetstream.FileStorage, // durable, on-disk
	// })
	// if err != nil {
	// 	conn.Close()
	// 	return nil, fmt.Errorf("nats: stream %q: %w", streamName, err)
	// }

	return &NatsPublisher{
		conn:    conn,
		js:      js,
		stream:  streamName,
		subject: subject,
	}, nil
}

// EnsureStream makes sure the JetStream stream exists. It does a round-trip
// to the server, so it can only succeed once the connect is live.
func (p *NatsPublisher) EnsureStream(ctx context.Context) error {
	for {
		err := p.createStream(ctx)
		if err == nil {
			return nil // stream ready
		}
		slog.Warn("nats: stream not ready", "error", err)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

func (p *NatsPublisher) createStream(ctx context.Context) error {
	_, err := p.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     p.stream,
		Subjects: []string{p.subject},
		Storage:  jetstream.FileStorage,
	})
	return err
}

// Close tears down the NATS connection. Call on shutdown.
func (p *NatsPublisher) Close() {
	p.conn.Close()
}

// Publish ships one event to the JetStream and waits for the server's durable ack.
// Returns an error unless JetStream confirms the message is stored on disk
// so the dispatcher only mark the outbox row delivered on real success.
func (p *NatsPublisher) Publish(ctx context.Context, evt Event) error {
	subject := p.subjectFor(evt)

	msg := &nats.Msg{
		Subject: subject,
		Data:    evt.Payload,
		Header:  nats.Header{},
	}

	// Publisher-side dedup: if the dispatcher accidentlay publishes hte same
	// outbox row twice, JetStream collapses them by this id.
	msg.Header.Set(jetstream.MsgIDHeader, evt.EventID.String())

	// PublishMsg block until the server acks durable Storage
	if _, err := p.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("nats: publish event %s: %w", evt.EventID, err)
	}

	return nil
}

// subjectFor maps an event to its NATS subject, e.g. "user" + "registered"
// -> "user.registered".  Keeping it in one place avoids stringly-typed drift.
func (p *NatsPublisher) subjectFor(evt Event) string {
	return fmt.Sprintf("%s.%s", evt.AggregateType, evt.EventType)
}

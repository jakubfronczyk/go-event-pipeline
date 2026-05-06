// Package outbox provides the outbox storage and dispatcher.
package outbox

import "context"

// Publisher ships a staged outbox event to the "outside world".
// The dispatcher depends on this abstraction not on any concrete transport.
type Publisher interface {
	Publish(ctx context.Context, evt Event) error
}

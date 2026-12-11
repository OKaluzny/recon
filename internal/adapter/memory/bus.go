package memory

import (
	"context"
	"errors"
	"sync"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

// Bus is an in-process port.Publisher and port.Consumer backed by a
// buffered channel. Events are handled in publish order.
type Bus struct {
	ch   chan domain.Event
	once sync.Once
}

// NewBus returns a Bus that buffers up to size events.
func NewBus(size int) *Bus { return &Bus{ch: make(chan domain.Event, size)} }

var (
	_ port.Publisher = (*Bus)(nil)
	_ port.Consumer  = (*Bus)(nil)
)

func (b *Bus) Publish(ctx context.Context, e domain.Event) error {
	select {
	case b.ch <- e:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close ends the stream: Run returns once the buffered events are handled.
func (b *Bus) Close() { b.once.Do(func() { close(b.ch) }) }

// Run handles events until the bus is closed and drained, the handler
// fails, or ctx is cancelled.
func (b *Bus) Run(ctx context.Context, h port.Handler) error {
	for {
		select {
		case e, ok := <-b.ch:
			if !ok {
				return nil
			}
			if err := h(ctx, e); err != nil {
				return err
			}
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return ctx.Err()
		}
	}
}

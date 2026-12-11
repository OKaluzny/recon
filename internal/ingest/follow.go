package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/OKaluzny/recon/internal/port"
)

// Pass is a Reader over a bounded stretch of an endless source. After
// Next returned io.EOF, Position is where the next pass starts.
type Pass interface {
	Reader
	Position() int64
}

// saveTimeout bounds saving the cursor of a finished pass during shutdown.
const saveTimeout = 10 * time.Second

// Follower reads an endless source pass by pass and remembers how far
// it got (docs/adr/0006).
//
// The cursor is saved only after every event of a pass was published.
// A crash in between repeats the pass: the events are published again
// and the matcher drops them by their IDs. So nothing is skipped, and
// duplicates on the bus have no effect.
type Follower struct {
	Name      string // cursor name, unique per source
	Cursors   port.CursorStore
	Publisher port.Publisher
	// Start chooses the position when no cursor was saved yet.
	Start func(ctx context.Context) (int64, error)
	// NewPass returns the pass that begins at from.
	NewPass func(ctx context.Context, from int64) (Pass, error)
	// Idle is how long to wait when a pass found nothing new.
	Idle time.Duration
	Log  *slog.Logger
}

// Run follows the source until ctx is cancelled (it then returns nil)
// or something fails.
func (f Follower) Run(ctx context.Context) error {
	log := f.Log
	if log == nil {
		log = slog.Default()
	}
	pos, ok, err := f.Cursors.Cursor(ctx, f.Name)
	if err != nil {
		return fmt.Errorf("read cursor %s: %w", f.Name, err)
	}
	if !ok {
		if pos, err = f.Start(ctx); err != nil {
			return fmt.Errorf("start position of %s: %w", f.Name, err)
		}
		// Saved before anything is read: a restart must not choose a
		// later start and skip what lies between.
		if err := f.Cursors.SaveCursor(ctx, f.Name, pos); err != nil {
			return fmt.Errorf("save cursor %s: %w", f.Name, err)
		}
	}
	log.InfoContext(ctx, "following", "cursor", f.Name, "position", pos, "resumed", ok)

	for ctx.Err() == nil {
		pass, err := f.NewPass(ctx, pos)
		if err != nil {
			return fmt.Errorf("%s at %d: %w", f.Name, pos, err)
		}
		published, err := Pump(ctx, pass, f.Publisher)
		if err != nil {
			if ctx.Err() != nil {
				return nil // the shutdown interrupted the pass; it is repeated
			}
			return fmt.Errorf("%s at %d: %w", f.Name, pos, err)
		}
		next := pass.Position()
		if next <= pos {
			select {
			case <-ctx.Done():
			case <-time.After(f.Idle):
			}
			continue
		}
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
		err = f.Cursors.SaveCursor(saveCtx, f.Name, next)
		cancel()
		if err != nil {
			return fmt.Errorf("save cursor %s: %w", f.Name, err)
		}
		if published > 0 {
			log.InfoContext(ctx, "pass finished", "cursor", f.Name, "from", pos, "next", next, "published", published)
		}
		pos = next
	}
	return nil
}

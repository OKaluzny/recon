// Package port declares the interfaces between the core (domain, matching)
// and the outside world. Adapters in internal/adapter implement them.
package port

import (
	"context"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
)

// Publisher sends canonical events to the bus.
type Publisher interface {
	Publish(ctx context.Context, e domain.Event) error
	Close()
}

// Handler processes one event. Returning an error stops the consumer
// without acknowledging the event, so it is delivered again later.
type Handler func(ctx context.Context, e domain.Event) error

// Consumer delivers events from the bus at least once.
type Consumer interface {
	Run(ctx context.Context, h Handler) error
	Close()
}

// BreakFilter selects breaks for ListBreaks.
type BreakFilter struct {
	Status string // "open" (default), "resolved" or "all"
	Limit  int    // 0 means the store default
}

// CandidateQuery selects open events that could pair with a new event
// by amount inside a time window.
type CandidateQuery struct {
	Sources   []domain.Source
	Asset     string
	Network   string
	Direction domain.Direction
	Amount    domain.Amount
	From, To  time.Time
}

// Store is the persistence port.
type Store interface {
	// WithTx runs fn in one transaction. Everything fn does through tx is
	// committed together or not at all.
	WithTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error
	// ListBreaks returns breaks ordered by detection time, then by ID.
	ListBreaks(ctx context.Context, f BreakFilter) ([]domain.Break, error)
	Stats(ctx context.Context) (domain.Stats, error)
	Ping(ctx context.Context) error
	Close()
}

// Tx is the set of operations the matching engine needs inside a transaction.
type Tx interface {
	// InsertEvent stores an event with status open. It returns false when
	// an event with the same ID already exists (a redelivery).
	InsertEvent(ctx context.Context, e domain.Event) (inserted bool, err error)
	// OpenByRef returns open events with the given reference, oldest first.
	OpenByRef(ctx context.Context, sources []domain.Source, asset, ref string, dir domain.Direction) ([]domain.Event, error)
	// OpenByAmount returns open events that satisfy q, oldest first.
	OpenByAmount(ctx context.Context, q CandidateQuery) ([]domain.Event, error)
	// OpenOlderThan returns open events that occurred before cutoff and
	// have no missing_counterpart break yet, oldest first.
	OpenOlderThan(ctx context.Context, cutoff time.Time, limit int) ([]domain.Event, error)
	// SaveMatch stores the match, marks both events matched and resolves
	// their open breaks. It fails when either event is not open: an event
	// is in at most one match.
	SaveMatch(ctx context.Context, m domain.Match) error
	// SaveBreak stores a break. For amount_mismatch it also marks the
	// events mismatched. Saving the same break ID twice is a no-op.
	SaveBreak(ctx context.Context, b domain.Break) error
}

// CursorStore remembers where a continuous reader resumes after a
// restart (docs/adr/0006). A position is the next unit to read: for a
// blockchain reader, a block number.
type CursorStore interface {
	// Cursor returns the saved position. ok is false when the reader has
	// never saved one.
	Cursor(ctx context.Context, name string) (position int64, ok bool, err error)
	// SaveCursor stores the position. A cursor never moves backwards: a
	// position that is not greater than the saved one is ignored, so a
	// second instance that lags behind cannot cause re-reading.
	SaveCursor(ctx context.Context, name string, position int64) error
}

// SnapshotFilter selects balance snapshots for ListSnapshots.
type SnapshotFilter struct {
	Asset string // empty means every asset
	Limit int    // 0 means the store default
}

// BalanceStore is the persistence port of the balance reconciliation
// (docs/adr/0007).
type BalanceStore interface {
	// SaveSnapshot stores a snapshot with its components, in one
	// transaction with its consequences: brk, when not nil, is stored as
	// well; a balanced snapshot resolves the open balance_mismatch breaks
	// of earlier snapshots of the same asset. It returns false and
	// changes nothing when a snapshot with the same ID exists: snapshots
	// are written once.
	SaveSnapshot(ctx context.Context, s domain.BalanceSnapshot, brk *domain.Break) (saved bool, err error)
	// ListSnapshots returns snapshots with their components, newest
	// cut-off first.
	ListSnapshots(ctx context.Context, f SnapshotFilter) ([]domain.BalanceSnapshot, error)
	// OpenTotals sums the open events of an asset that occurred up to
	// until, per source and direction.
	OpenTotals(ctx context.Context, asset string, until time.Time) ([]domain.OpenTotal, error)
}

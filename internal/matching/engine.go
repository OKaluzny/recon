// Package matching pairs ledger events with chain and bank events and
// raises breaks for what does not pair. It talks to the outside world
// only through port.Store.
package matching

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

// Config tunes the matching rules.
type Config struct {
	// Window is how far apart in time two events may be for the
	// amount_window rule.
	Window time.Duration
	// Grace is how long an event may stay open before it is reported as
	// a missing_counterpart break.
	Grace time.Duration
	// Tolerance is the accepted absolute difference per asset, in minor
	// units, for events paired by reference (network fee, rounding).
	// Assets that are not listed have zero tolerance.
	Tolerance map[string]domain.Amount
	// SweepBatch limits how many events one Sweep call inspects.
	SweepBatch int
}

// DefaultConfig returns conservative defaults.
func DefaultConfig() Config {
	return Config{Window: 30 * time.Minute, Grace: time.Hour, SweepBatch: 500}
}

// Engine applies the matching rules. It is safe for concurrent use as
// long as the Store is: all state lives in the Store.
type Engine struct {
	store port.Store
	cfg   Config
	now   func() time.Time
	log   *slog.Logger
}

// New builds an Engine. now may be nil (time.Now is used).
func New(store port.Store, cfg Config, now func() time.Time, log *slog.Logger) *Engine {
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.Default()
	}
	if cfg.SweepBatch <= 0 {
		cfg.SweepBatch = 500
	}
	return &Engine{store: store, cfg: cfg, now: now, log: log}
}

// Handle stores one event and tries to pair it. It is idempotent: a
// redelivered event is ignored. It implements port.Handler.
func (e *Engine) Handle(ctx context.Context, ev domain.Event) error {
	ev.Normalize()
	if err := ev.Validate(); err != nil {
		// A malformed event will never become valid, so retrying is
		// pointless. Log it and move on; see docs/development.md.
		e.log.ErrorContext(ctx, "invalid event dropped", "err", err)
		return nil
	}
	return e.store.WithTx(ctx, func(ctx context.Context, tx port.Tx) error {
		inserted, err := tx.InsertEvent(ctx, ev)
		if err != nil {
			return fmt.Errorf("insert event %s: %w", ev.ID, err)
		}
		if !inserted {
			return nil
		}
		done, err := e.matchByRef(ctx, tx, ev)
		if err != nil || done {
			return err
		}
		return e.matchByAmount(ctx, tx, ev)
	})
}

// matchByRef is rule 1: same reference, asset and direction.
func (e *Engine) matchByRef(ctx context.Context, tx port.Tx, ev domain.Event) (bool, error) {
	if ev.Ref == "" {
		return false, nil
	}
	cands, err := tx.OpenByRef(ctx, ev.CounterpartSources(), ev.Asset, ev.Ref, ev.Direction)
	if err != nil {
		return false, fmt.Errorf("candidates by ref for %s: %w", ev.ID, err)
	}
	if len(cands) == 0 {
		return false, nil
	}
	other := cands[0]
	diff := ev.Amount.Sub(other.Amount).Abs()
	if diff.Cmp(e.cfg.Tolerance[ev.Asset]) <= 0 {
		return true, tx.SaveMatch(ctx, e.newMatch(ev, other, domain.RuleExactRef, diff))
	}
	ledger, external := order(ev, other)
	return true, tx.SaveBreak(ctx, domain.Break{
		ID:         "mismatch:" + ledger.ID + "|" + external.ID,
		Kind:       domain.BreakAmountMismatch,
		EventIDs:   []string{ledger.ID, external.ID},
		Asset:      ev.Asset,
		Diff:       diff,
		Detail:     fmt.Sprintf("ref %s: ledger %s, %s %s", ev.Ref, ledger.Amount, external.Source, external.Amount),
		DetectedAt: e.now().UTC(),
	})
}

// matchByAmount is rule 2: same amount, asset and direction inside the
// time window, used when at least one side carries no reference.
func (e *Engine) matchByAmount(ctx context.Context, tx port.Tx, ev domain.Event) error {
	cands, err := tx.OpenByAmount(ctx, port.CandidateQuery{
		Sources:   ev.CounterpartSources(),
		Asset:     ev.Asset,
		Network:   ev.Network,
		Direction: ev.Direction,
		Amount:    ev.Amount,
		From:      ev.OccurredAt.Add(-e.cfg.Window),
		To:        ev.OccurredAt.Add(e.cfg.Window),
	})
	if err != nil {
		return fmt.Errorf("candidates by amount for %s: %w", ev.ID, err)
	}
	// Two events that both carry a reference and did not pair by it are
	// different transfers, even if the amounts are equal.
	usable := cands[:0:0]
	for _, c := range cands {
		if c.Ref == "" || ev.Ref == "" {
			usable = append(usable, c)
		}
	}
	switch len(usable) {
	case 0:
		return nil
	case 1:
		return tx.SaveMatch(ctx, e.newMatch(ev, usable[0], domain.RuleAmountWindow, domain.Amount{}))
	default:
		// Guessing between equal candidates could pair the wrong
		// transfers. Leave the event open: Sweep reports it.
		e.log.WarnContext(ctx, "ambiguous amount match left open", "event", ev.ID, "candidates", len(usable))
		return nil
	}
}

// Sweep reports open events older than the grace period as
// missing_counterpart breaks. Call it periodically. It returns how many
// breaks it raised.
func (e *Engine) Sweep(ctx context.Context) (int, error) {
	raised := 0
	err := e.store.WithTx(ctx, func(ctx context.Context, tx port.Tx) error {
		now := e.now().UTC()
		stale, err := tx.OpenOlderThan(ctx, now.Add(-e.cfg.Grace), e.cfg.SweepBatch)
		if err != nil {
			return fmt.Errorf("open events: %w", err)
		}
		for _, ev := range stale {
			b := domain.Break{
				ID:         "missing:" + ev.ID,
				Kind:       domain.BreakMissingCounterpart,
				EventIDs:   []string{ev.ID},
				Asset:      ev.Asset,
				Diff:       ev.Amount,
				Detail:     fmt.Sprintf("%s event has no counterpart in %v", ev.Source, ev.CounterpartSources()),
				DetectedAt: now,
			}
			if err := tx.SaveBreak(ctx, b); err != nil {
				return fmt.Errorf("save break %s: %w", b.ID, err)
			}
			raised++
		}
		return nil
	})
	return raised, err
}

func (e *Engine) newMatch(a, b domain.Event, rule domain.Rule, diff domain.Amount) domain.Match {
	ledger, external := order(a, b)
	return domain.Match{
		ID:         ledger.ID + "|" + external.ID,
		LedgerID:   ledger.ID,
		ExternalID: external.ID,
		Rule:       rule,
		Diff:       diff,
		MatchedAt:  e.now().UTC(),
	}
}

// order returns the pair as (ledger event, external event).
func order(a, b domain.Event) (ledger, external domain.Event) {
	if a.Source == domain.SourceLedger {
		return a, b
	}
	return b, a
}

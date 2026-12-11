// Package balance compares what the provider holds of an asset with what
// it owes its clients, once per cut-off, and raises a break when the two
// differ (docs/adr/0007). Like matching, it talks to the outside world
// only through internal/port.
package balance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

// Requirement names a source that must report before the sides are
// compared. Network is set for chain holdings and empty otherwise.
type Requirement struct {
	Side    domain.BalanceSide
	Source  domain.Source
	Network string
}

func (r Requirement) String() string {
	s := string(r.Side) + " from " + string(r.Source)
	if r.Network != "" {
		s += " on " + r.Network
	}
	return s
}

// Config tunes the comparison of one asset.
type Config struct {
	// Require lists every source the asset's balance consists of. A
	// comparison of partial sums proves nothing, so a missing source
	// makes the snapshot incomplete instead of balanced or mismatched.
	Require []Requirement
	// MaxSkew is how far the moment of a reading may be from the
	// cut-off. Balances that were read at different moments differ by
	// whatever moved in between.
	MaxSkew time.Duration
	// Tolerance is the accepted shortfall, in minor units.
	Tolerance domain.Amount
	// SurplusLimit is the accepted surplus. Nil accepts any surplus: the
	// provider's own funds usually sit in the same wallets.
	SurplusLimit *domain.Amount
}

// Compare builds the snapshot of an asset from its readings and, when
// the sides differ beyond the limits, the break to raise. It does not
// touch the store. Readings of other assets are ignored.
func Compare(asset string, asOf time.Time, readings []domain.BalanceReading, inTransit domain.Amount,
	cfg Config, now time.Time) (domain.BalanceSnapshot, *domain.Break, error) {
	asOf, now = asOf.UTC(), now.UTC()
	if asset == "" || asOf.IsZero() {
		return domain.BalanceSnapshot{}, nil, errors.New("balance: asset and cut-off are required")
	}
	if len(cfg.Require) == 0 {
		return domain.BalanceSnapshot{}, nil, errors.New("balance: no required sources configured")
	}
	snap := domain.BalanceSnapshot{
		ID:        domain.SnapshotID(asset, asOf),
		Asset:     asset,
		AsOf:      asOf,
		InTransit: inTransit,
		CreatedAt: now,
	}

	type key struct {
		side             domain.BalanceSide
		source           domain.Source
		network, account string
	}
	seen := map[key]bool{}
	reported := map[Requirement]bool{}
	skewed := map[Requirement]bool{}
	var problems []string
	for _, r := range readings {
		if r.Asset != asset {
			continue
		}
		r.Normalize()
		if err := r.Validate(); err != nil {
			return domain.BalanceSnapshot{}, nil, err
		}
		// The same balance twice would be counted twice.
		k := key{r.Side, r.Source, r.Network, r.Account}
		if seen[k] {
			return domain.BalanceSnapshot{}, nil, fmt.Errorf(
				"balance of %s: two readings of %s from %s (network %q) for the same account", asset, r.Side, r.Source, r.Network)
		}
		seen[k] = true
		snap.Components = append(snap.Components, r)

		req := Requirement{r.Side, r.Source, r.Network}
		if r.Side == domain.SideLiabilities {
			req.Network = "" // one ledger, whatever breakdown it exports
		}
		if skew := r.AsOf.Sub(asOf).Abs(); skew > cfg.MaxSkew {
			// One line per source, however many accounts it has.
			if !skewed[req] {
				problems = append(problems, fmt.Sprintf("%s was read at %s, %s from the cut-off",
					req, r.AsOf.Format(time.RFC3339), skew.Round(time.Second)))
			}
			skewed[req] = true
			continue
		}
		reported[req] = true
		switch r.Side {
		case domain.SideHoldings:
			snap.Holdings = snap.Holdings.Add(r.Amount)
		case domain.SideLiabilities:
			snap.Liabilities = snap.Liabilities.Add(r.Amount)
		}
	}
	for _, req := range cfg.Require {
		if !reported[req] && !skewed[req] {
			problems = append(problems, "no reading of "+req.String())
		}
	}
	sort.Strings(problems)
	snap.Diff = snap.Holdings.Sub(snap.Liabilities)

	if len(problems) > 0 {
		snap.Status = domain.SnapshotIncomplete
		snap.Detail = strings.Join(problems, "; ")
		return snap, nil, nil
	}

	var verdict string
	switch {
	case snap.Diff.Sign() < 0 && snap.Diff.Abs().Cmp(cfg.Tolerance) > 0:
		verdict = "shortfall"
	case snap.Diff.Sign() > 0 && cfg.SurplusLimit != nil && snap.Diff.Cmp(*cfg.SurplusLimit) > 0:
		verdict = "surplus"
	}
	if verdict == "" {
		snap.Status = domain.SnapshotBalanced
		snap.Detail = fmt.Sprintf("within limits (shortfall tolerance %s, surplus limit %s)", cfg.Tolerance, limitText(cfg.SurplusLimit))
		return snap, nil, nil
	}
	snap.Status = domain.SnapshotMismatch
	snap.Detail = fmt.Sprintf("%s of %s: holdings %s, liabilities %s; open events would explain %s",
		verdict, snap.Diff.Abs(), snap.Holdings, snap.Liabilities, inTransit)
	return snap, &domain.Break{
		ID:         "balance:" + snap.ID,
		Kind:       domain.BreakBalanceMismatch,
		EventIDs:   []string{},
		Asset:      asset,
		Diff:       snap.Diff.Abs(),
		Detail:     snap.Detail,
		DetectedAt: now,
	}, nil
}

func limitText(limit *domain.Amount) string {
	if limit == nil {
		return "none"
	}
	return limit.String()
}

// InTransit turns the totals of open events into the difference between
// holdings and liabilities they would explain. An event on the chain or
// in the bank has already changed the holdings; a ledger entry has
// already changed the liabilities. So an uncredited deposit counts
// plus, an unsent withdrawal that the ledger already debited counts
// plus, and their opposites count minus.
func InTransit(totals []domain.OpenTotal) domain.Amount {
	var sum domain.Amount
	for _, t := range totals {
		plus := (t.Source != domain.SourceLedger) == (t.Direction == domain.DirectionIn)
		if plus {
			sum = sum.Add(t.Amount)
		} else {
			sum = sum.Sub(t.Amount)
		}
	}
	return sum
}

// Job runs the balance reconciliation of one asset for one cut-off.
type Job struct {
	Store port.BalanceStore
	Now   func() time.Time // nil means time.Now
	Log   *slog.Logger
}

// Run compares, stores the snapshot and raises or resolves breaks. It is
// idempotent per asset and day: when the snapshot exists already, Run
// changes nothing and returns saved == false with the snapshot it would
// have written.
func (j Job) Run(ctx context.Context, asset string, asOf time.Time, readings []domain.BalanceReading, cfg Config) (domain.BalanceSnapshot, bool, error) {
	now, log := j.Now, j.Log
	if now == nil {
		now = time.Now
	}
	if log == nil {
		log = slog.Default()
	}
	totals, err := j.Store.OpenTotals(ctx, asset, asOf)
	if err != nil {
		return domain.BalanceSnapshot{}, false, fmt.Errorf("open events of %s: %w", asset, err)
	}
	snap, brk, err := Compare(asset, asOf, readings, InTransit(totals), cfg, now())
	if err != nil {
		return domain.BalanceSnapshot{}, false, err
	}
	saved, err := j.Store.SaveSnapshot(ctx, snap, brk)
	if err != nil {
		return domain.BalanceSnapshot{}, false, fmt.Errorf("save snapshot %s: %w", snap.ID, err)
	}
	attrs := []any{"snapshot", snap.ID, "status", snap.Status, "holdings", snap.Holdings.String(),
		"liabilities", snap.Liabilities.String(), "diff", snap.Diff.String(), "detail", snap.Detail}
	switch {
	case !saved:
		log.WarnContext(ctx, "balance snapshot exists already, nothing changed", "snapshot", snap.ID)
	case snap.Status == domain.SnapshotBalanced:
		log.InfoContext(ctx, "balance snapshot", attrs...)
	default:
		log.WarnContext(ctx, "balance snapshot", attrs...)
	}
	return snap, saved, nil
}

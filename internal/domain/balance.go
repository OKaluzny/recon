package domain

import (
	"errors"
	"fmt"
	"time"
)

// BalanceSide says which side of the balance reconciliation a reading
// belongs to (docs/adr/0007).
type BalanceSide string

const (
	SideHoldings    BalanceSide = "holdings"    // what the provider holds: wallets, bank accounts
	SideLiabilities BalanceSide = "liabilities" // what it owes its clients, by the ledger
)

// BalanceReadingVersion is the version of the reading format
// (docs/data-model.md). It is independent of SchemaVersion: readings do
// not travel on the event bus.
const BalanceReadingVersion = 1

// BalanceReading is one balance as one source reported it: a wallet, a
// bank account, or a total of client balances.
type BalanceReading struct {
	Version int         `json:"v"`
	Side    BalanceSide `json:"side"`
	Source  Source      `json:"source"`
	Asset   string      `json:"asset"`
	Network string      `json:"network,omitempty"` // empty for fiat and for ledger totals
	Account string      `json:"account,omitempty"` // address, bank account; empty for a total
	Amount  Amount      `json:"amount"`            // minor units, not negative
	AsOf    time.Time   `json:"as_of"`             // the moment the balance held in the source
	Ref     string      `json:"ref,omitempty"`     // block number, export id
}

// Normalize fills derived fields.
func (r *BalanceReading) Normalize() {
	if r.Version == 0 {
		r.Version = BalanceReadingVersion
	}
	r.AsOf = r.AsOf.UTC()
}

// Validate reports the first problem that makes a reading unusable.
func (r BalanceReading) Validate() error {
	switch {
	case r.Version != BalanceReadingVersion:
		return fmt.Errorf("balance reading: unsupported version %d", r.Version)
	case r.Asset == "":
		return errors.New("balance reading: asset is empty")
	case r.Amount.Sign() < 0:
		return fmt.Errorf("balance reading of %s: amount is negative", r.Asset)
	case r.AsOf.IsZero():
		return fmt.Errorf("balance reading of %s: as_of is empty", r.Asset)
	}
	switch r.Side {
	case SideLiabilities:
		if r.Source != SourceLedger {
			return fmt.Errorf("balance reading of %s: liabilities come from the ledger, not from %q", r.Asset, r.Source)
		}
	case SideHoldings:
		switch r.Source {
		case SourceChain:
			if r.Network == "" {
				return fmt.Errorf("balance reading of %s: chain holdings without network", r.Asset)
			}
		case SourceBank:
			if r.Network != "" {
				return fmt.Errorf("balance reading of %s: bank holdings with network", r.Asset)
			}
		default:
			return fmt.Errorf("balance reading of %s: holdings come from the chain or the bank, not from %q", r.Asset, r.Source)
		}
	default:
		return fmt.Errorf("balance reading of %s: unknown side %q", r.Asset, r.Side)
	}
	return nil
}

// SnapshotStatus is the outcome of one balance reconciliation.
type SnapshotStatus string

const (
	SnapshotBalanced   SnapshotStatus = "balanced"   // the sides agree within the configured limits
	SnapshotMismatch   SnapshotStatus = "mismatch"   // they do not; a balance_mismatch break exists
	SnapshotIncomplete SnapshotStatus = "incomplete" // a source did not report in time; nothing was concluded
)

// BalanceSnapshot is the balance reconciliation of one asset at one
// cut-off. It is written once and never changed.
type BalanceSnapshot struct {
	ID          string    `json:"id"` // "<asset>:<YYYY-MM-DD>" of the cut-off, UTC
	Asset       string    `json:"asset"`
	AsOf        time.Time `json:"as_of"`
	Holdings    Amount    `json:"holdings"`
	Liabilities Amount    `json:"liabilities"`
	Diff        Amount    `json:"diff"` // holdings - liabilities; negative is a shortfall
	// InTransit is how much of Diff the events still open at the time of
	// the snapshot would explain (a deposit on the chain that is not
	// credited yet raises holdings before liabilities). Information for
	// the person who reads the snapshot; the status does not depend on it.
	InTransit  Amount           `json:"in_transit"`
	Status     SnapshotStatus   `json:"status"`
	Detail     string           `json:"detail"`
	CreatedAt  time.Time        `json:"created_at"`
	Components []BalanceReading `json:"components"`
}

// SnapshotID builds the ID of the snapshot of an asset for the day of
// the cut-off.
func SnapshotID(asset string, asOf time.Time) string {
	return asset + ":" + asOf.UTC().Format(time.DateOnly)
}

// OpenTotal is the sum of the events of one source and direction that
// are still open.
type OpenTotal struct {
	Source    Source
	Direction Direction
	Amount    Amount
}

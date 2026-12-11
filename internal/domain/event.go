// Package domain holds the business types of the reconciliation service.
// It depends on the standard library only.
package domain

import (
	"errors"
	"fmt"
	"time"
)

// Source says which system reported an event.
type Source string

const (
	SourceChain  Source = "chain"  // a blockchain node or indexer
	SourceLedger Source = "ledger" // the provider's internal ledger (system of record)
	SourceBank   Source = "bank"   // a bank statement or bank API
)

// Direction is always from the provider's point of view:
// "in" is money arriving at the provider, "out" is money leaving it.
type Direction string

const (
	DirectionIn  Direction = "in"
	DirectionOut Direction = "out"
)

// SchemaVersion is the version of the Event wire format (docs/data-model.md).
const SchemaVersion = 1

// Event is one movement of funds as reported by one source, in the
// canonical format every adapter produces.
type Event struct {
	Version    int       `json:"v"`
	ID         string    `json:"id"` // idempotency key: "<source>:<external_id>"
	Source     Source    `json:"source"`
	ExternalID string    `json:"external_id"` // id inside the source system
	Account    string    `json:"account,omitempty"`
	Asset      string    `json:"asset"`             // "USDT", "UAH"
	Network    string    `json:"network,omitempty"` // "tron", "ethereum"; empty for fiat
	Amount     Amount    `json:"amount"`            // minor units, always positive
	Direction  Direction `json:"direction"`
	Ref        string    `json:"ref,omitempty"` // shared reference: tx hash, payment reference
	OccurredAt time.Time `json:"occurred_at"`
}

// EventID builds the idempotency key of an event.
func EventID(source Source, externalID string) string {
	return string(source) + ":" + externalID
}

// Normalize fills derived fields. Adapters call it before publishing.
func (e *Event) Normalize() {
	if e.Version == 0 {
		e.Version = SchemaVersion
	}
	if e.ID == "" && e.ExternalID != "" {
		e.ID = EventID(e.Source, e.ExternalID)
	}
	e.OccurredAt = e.OccurredAt.UTC()
}

// Validate reports the first problem that makes an event unusable.
func (e Event) Validate() error {
	switch {
	case e.Version != SchemaVersion:
		return fmt.Errorf("event %q: unsupported schema version %d", e.ID, e.Version)
	case e.ExternalID == "":
		return errors.New("event: external_id is empty")
	case e.ID != EventID(e.Source, e.ExternalID):
		return fmt.Errorf("event %q: id must be %q", e.ID, EventID(e.Source, e.ExternalID))
	case e.Source != SourceChain && e.Source != SourceLedger && e.Source != SourceBank:
		return fmt.Errorf("event %q: unknown source %q", e.ID, e.Source)
	case e.Direction != DirectionIn && e.Direction != DirectionOut:
		return fmt.Errorf("event %q: unknown direction %q", e.ID, e.Direction)
	case e.Asset == "":
		return fmt.Errorf("event %q: asset is empty", e.ID)
	case e.Amount.Sign() <= 0:
		return fmt.Errorf("event %q: amount must be positive", e.ID)
	case e.OccurredAt.IsZero():
		return fmt.Errorf("event %q: occurred_at is empty", e.ID)
	case e.Source == SourceChain && e.Network == "":
		return fmt.Errorf("event %q: chain event without network", e.ID)
	case e.Source == SourceBank && e.Network != "":
		return fmt.Errorf("event %q: bank event with network", e.ID)
	}
	return nil
}

// CounterpartSources lists the sources an event is reconciled against.
// The ledger is the hub: crypto ledger entries pair with the chain, fiat
// ledger entries pair with the bank, and both pair back with the ledger.
func (e Event) CounterpartSources() []Source {
	if e.Source != SourceLedger {
		return []Source{SourceLedger}
	}
	if e.Network != "" {
		return []Source{SourceChain}
	}
	return []Source{SourceBank}
}

// PartitionKey is the message key on the bus. All events that can ever be
// matched with each other share it, so one partition sees them in order
// (docs/adr/0005).
func (e Event) PartitionKey() string { return e.Asset + "|" + e.Network }

package domain

import "time"

// EventStatus is the reconciliation state of a stored event.
type EventStatus string

const (
	StatusOpen       EventStatus = "open"       // no counterpart yet
	StatusMatched    EventStatus = "matched"    // paired, amounts agree within tolerance
	StatusMismatched EventStatus = "mismatched" // paired by reference, amounts disagree
)

// Rule names the matching rule that produced a match.
type Rule string

const (
	RuleExactRef     Rule = "exact_ref"     // same reference, asset and direction
	RuleAmountWindow Rule = "amount_window" // same amount, asset, direction inside a time window
)

// Match pairs a ledger event with its counterpart from the chain or bank.
type Match struct {
	ID         string    `json:"id"`
	LedgerID   string    `json:"ledger_event_id"`
	ExternalID string    `json:"external_event_id"`
	Rule       Rule      `json:"rule"`
	Diff       Amount    `json:"diff"` // |ledger - external|, within tolerance
	MatchedAt  time.Time `json:"matched_at"`
}

// BreakKind classifies a discrepancy.
type BreakKind string

const (
	BreakAmountMismatch     BreakKind = "amount_mismatch"     // same reference, different amounts
	BreakMissingCounterpart BreakKind = "missing_counterpart" // one side never showed up
	BreakBalanceMismatch    BreakKind = "balance_mismatch"    // holdings and liabilities of an asset differ
)

// Break is a discrepancy a person has to look at.
type Break struct {
	ID         string     `json:"id"`
	Kind       BreakKind  `json:"kind"`
	EventIDs   []string   `json:"event_ids"` // one id for missing_counterpart, two for amount_mismatch, none for balance_mismatch
	Asset      string     `json:"asset"`
	Diff       Amount     `json:"diff"`
	Detail     string     `json:"detail"`
	DetectedAt time.Time  `json:"detected_at"`
	ResolvedAt *time.Time `json:"resolved_at,omitempty"`
}

// Stats is a snapshot of the store for dashboards and the demo.
type Stats struct {
	Events     map[EventStatus]int `json:"events"`
	Matches    int                 `json:"matches"`
	OpenBreaks map[BreakKind]int   `json:"open_breaks"`
}

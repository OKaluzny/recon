package domain

import (
	"testing"
	"time"
)

func validEvent() Event {
	e := Event{
		Source: SourceChain, ExternalID: "tx:0", Asset: "USDT", Network: "tron",
		Amount: NewAmount(1), Direction: DirectionIn, OccurredAt: time.Unix(1, 0),
	}
	e.Normalize()
	return e
}

func TestValidate(t *testing.T) {
	if err := validEvent().Validate(); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}
	bad := map[string]func(*Event){
		"wrong id":           func(e *Event) { e.ID = "x" },
		"no external id":     func(e *Event) { e.ExternalID = "" },
		"unknown source":     func(e *Event) { e.Source = "x"; e.ID = EventID("x", e.ExternalID) },
		"unknown direction":  func(e *Event) { e.Direction = "x" },
		"no asset":           func(e *Event) { e.Asset = "" },
		"zero amount":        func(e *Event) { e.Amount = Amount{} },
		"negative amount":    func(e *Event) { e.Amount = NewAmount(-1) },
		"no time":            func(e *Event) { e.OccurredAt = time.Time{} },
		"chain w/o network":  func(e *Event) { e.Network = "" },
		"unsupported schema": func(e *Event) { e.Version = 2 },
	}
	for name, mutate := range bad {
		e := validEvent()
		mutate(&e)
		if err := e.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestCounterpartSources(t *testing.T) {
	tests := []struct {
		e    Event
		want Source
	}{
		{Event{Source: SourceChain, Network: "tron"}, SourceLedger},
		{Event{Source: SourceBank}, SourceLedger},
		{Event{Source: SourceLedger, Network: "tron"}, SourceChain},
		{Event{Source: SourceLedger}, SourceBank},
	}
	for _, tt := range tests {
		got := tt.e.CounterpartSources()
		if len(got) != 1 || got[0] != tt.want {
			t.Errorf("%s/%q -> %v, want %s", tt.e.Source, tt.e.Network, got, tt.want)
		}
	}
}

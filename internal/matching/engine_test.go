package matching_test

import (
	"context"
	"testing"
	"time"

	"github.com/OKaluzny/recon/internal/adapter/memory"
	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/matching"
	"github.com/OKaluzny/recon/internal/port"
)

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func ev(source domain.Source, id, asset, network string, amount int64, dir domain.Direction, ref string, at time.Time) domain.Event {
	e := domain.Event{Source: source, ExternalID: id, Asset: asset, Network: network,
		Amount: domain.NewAmount(amount), Direction: dir, Ref: ref, OccurredAt: at}
	e.Normalize()
	return e
}

type fixture struct {
	t      *testing.T
	store  *memory.Store
	engine *matching.Engine
	now    time.Time
}

func newFixture(t *testing.T, cfg matching.Config) *fixture {
	f := &fixture{t: t, store: memory.NewStore(), now: t0}
	f.engine = matching.New(f.store, cfg, func() time.Time { return f.now }, nil)
	return f
}

func (f *fixture) handle(events ...domain.Event) {
	f.t.Helper()
	for _, e := range events {
		if err := f.engine.Handle(context.Background(), e); err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f *fixture) stats() domain.Stats {
	f.t.Helper()
	st, err := f.store.Stats(context.Background())
	if err != nil {
		f.t.Fatal(err)
	}
	return st
}

func (f *fixture) openBreaks() []domain.Break {
	f.t.Helper()
	b, err := f.store.ListBreaks(context.Background(), port.BreakFilter{})
	if err != nil {
		f.t.Fatal(err)
	}
	return b
}

func TestExactRefMatchEitherOrder(t *testing.T) {
	ledger := ev(domain.SourceLedger, "L1", "USDT", "tron", 100, domain.DirectionIn, "tx_a", t0)
	chain := ev(domain.SourceChain, "tx_a:0", "USDT", "tron", 100, domain.DirectionIn, "tx_a", t0)
	for name, order := range map[string][]domain.Event{"ledger first": {ledger, chain}, "chain first": {chain, ledger}} {
		f := newFixture(t, matching.DefaultConfig())
		f.handle(order...)
		if st := f.stats(); st.Matches != 1 || st.Events[domain.StatusMatched] != 2 {
			t.Errorf("%s: %+v", name, st)
		}
	}
}

func TestRedeliveryIsIgnored(t *testing.T) {
	f := newFixture(t, matching.DefaultConfig())
	ledger := ev(domain.SourceLedger, "L1", "USDT", "tron", 100, domain.DirectionIn, "tx_a", t0)
	chain := ev(domain.SourceChain, "tx_a:0", "USDT", "tron", 100, domain.DirectionIn, "tx_a", t0)
	f.handle(ledger, chain, chain, ledger)
	if st := f.stats(); st.Matches != 1 || st.Events[domain.StatusMatched] != 2 {
		t.Errorf("%+v", st)
	}
}

func TestAmountMismatchRaisesBreak(t *testing.T) {
	f := newFixture(t, matching.DefaultConfig())
	f.handle(
		ev(domain.SourceLedger, "L1", "USDT", "tron", 25_000_000, domain.DirectionIn, "tx_c", t0),
		ev(domain.SourceChain, "tx_c:0", "USDT", "tron", 24_500_000, domain.DirectionIn, "tx_c", t0),
	)
	breaks := f.openBreaks()
	if len(breaks) != 1 || breaks[0].Kind != domain.BreakAmountMismatch || breaks[0].Diff.String() != "500000" {
		t.Fatalf("%+v", breaks)
	}
	if st := f.stats(); st.Events[domain.StatusMismatched] != 2 || st.Matches != 0 {
		t.Errorf("%+v", st)
	}
}

func TestToleranceAcceptsSmallDiff(t *testing.T) {
	cfg := matching.DefaultConfig()
	cfg.Tolerance = map[string]domain.Amount{"USDT": domain.NewAmount(1_000_000)}
	f := newFixture(t, cfg)
	f.handle(
		ev(domain.SourceLedger, "L1", "USDT", "tron", 25_000_000, domain.DirectionOut, "tx_c", t0),
		ev(domain.SourceChain, "tx_c:0", "USDT", "tron", 24_500_000, domain.DirectionOut, "tx_c", t0),
	)
	if st := f.stats(); st.Matches != 1 || len(f.openBreaks()) != 0 {
		t.Errorf("%+v", st)
	}
}

func TestDirectionAndAssetMustAgree(t *testing.T) {
	f := newFixture(t, matching.DefaultConfig())
	f.handle(
		ev(domain.SourceLedger, "L1", "USDT", "tron", 100, domain.DirectionIn, "tx_a", t0),
		ev(domain.SourceChain, "tx_a:0", "USDT", "tron", 100, domain.DirectionOut, "tx_a", t0),
		ev(domain.SourceChain, "tx_a:1", "USDC", "tron", 100, domain.DirectionIn, "tx_a", t0),
	)
	if st := f.stats(); st.Matches != 0 || st.Events[domain.StatusOpen] != 3 {
		t.Errorf("%+v", st)
	}
}

func TestAmountWindow(t *testing.T) {
	f := newFixture(t, matching.DefaultConfig()) // window 30m
	f.handle(
		ev(domain.SourceLedger, "L4", "UAH", "", 100_000, domain.DirectionIn, "", t0),
		ev(domain.SourceBank, "B1", "UAH", "", 100_000, domain.DirectionIn, "PAY-1", t0.Add(2*time.Minute)),
		// Same amount but outside the window: stays open.
		ev(domain.SourceLedger, "L9", "UAH", "", 70_000, domain.DirectionIn, "", t0),
		ev(domain.SourceBank, "B9", "UAH", "", 70_000, domain.DirectionIn, "PAY-9", t0.Add(31*time.Minute)),
	)
	st := f.stats()
	if st.Matches != 1 || st.Events[domain.StatusOpen] != 2 {
		t.Errorf("%+v", st)
	}
}

func TestDifferentRefsNeverPairByAmount(t *testing.T) {
	f := newFixture(t, matching.DefaultConfig())
	f.handle(
		ev(domain.SourceLedger, "L1", "USDT", "tron", 100, domain.DirectionIn, "tx_a", t0),
		ev(domain.SourceChain, "tx_b:0", "USDT", "tron", 100, domain.DirectionIn, "tx_b", t0),
	)
	if st := f.stats(); st.Matches != 0 {
		t.Errorf("events with different refs were paired: %+v", st)
	}
}

func TestAmbiguousAmountStaysOpen(t *testing.T) {
	f := newFixture(t, matching.DefaultConfig())
	f.handle(
		ev(domain.SourceLedger, "L1", "UAH", "", 100_000, domain.DirectionIn, "", t0),
		ev(domain.SourceLedger, "L2", "UAH", "", 100_000, domain.DirectionIn, "", t0.Add(time.Minute)),
		ev(domain.SourceBank, "B1", "UAH", "", 100_000, domain.DirectionIn, "PAY-1", t0.Add(2*time.Minute)),
	)
	if st := f.stats(); st.Matches != 0 || st.Events[domain.StatusOpen] != 3 {
		t.Errorf("%+v", st)
	}
}

func TestSweepRaisesMissingOnceAndLateMatchResolvesIt(t *testing.T) {
	f := newFixture(t, matching.DefaultConfig()) // grace 1h
	f.handle(ev(domain.SourceChain, "tx_d:0", "USDT", "tron", 10, domain.DirectionIn, "tx_d", t0))

	f.now = t0.Add(30 * time.Minute)
	if n, err := f.engine.Sweep(context.Background()); err != nil || n != 0 {
		t.Fatalf("inside grace: raised %d, err %v", n, err)
	}
	f.now = t0.Add(2 * time.Hour)
	if n, err := f.engine.Sweep(context.Background()); err != nil || n != 1 {
		t.Fatalf("after grace: raised %d, err %v", n, err)
	}
	if n, err := f.engine.Sweep(context.Background()); err != nil || n != 0 {
		t.Fatalf("second sweep: raised %d, err %v", n, err)
	}
	if b := f.openBreaks(); len(b) != 1 || b[0].Kind != domain.BreakMissingCounterpart {
		t.Fatalf("%+v", b)
	}

	// The ledger entry arrives late: the break is resolved, not deleted.
	f.handle(ev(domain.SourceLedger, "L7", "USDT", "tron", 10, domain.DirectionIn, "tx_d", f.now))
	if b := f.openBreaks(); len(b) != 0 {
		t.Errorf("break still open: %+v", b)
	}
	resolved, _ := f.store.ListBreaks(context.Background(), port.BreakFilter{Status: "resolved"})
	if len(resolved) != 1 || resolved[0].ResolvedAt == nil {
		t.Errorf("resolved = %+v", resolved)
	}
}

func TestInvalidEventIsDropped(t *testing.T) {
	f := newFixture(t, matching.DefaultConfig())
	bad := ev(domain.SourceChain, "tx:0", "USDT", "", 1, domain.DirectionIn, "tx", t0) // chain without network
	f.handle(bad)
	if st := f.stats(); len(st.Events) != 0 {
		t.Errorf("%+v", st)
	}
}

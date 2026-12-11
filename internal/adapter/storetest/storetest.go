// Package storetest is the contract of port.Store as executable tests.
// Every implementation runs it, so the memory store used by unit tests
// and the PostgreSQL store used in production cannot drift apart.
package storetest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

// uint256Max is the largest amount a token contract can report.
const uint256Max = "115792089237316195423570985008687907853269984665640564039457584007913129639935"

// Run executes the contract. newStore must return an empty store on
// every call and release it with t.Cleanup.
func Run(t *testing.T, newStore func(t *testing.T) port.Store) {
	tests := []struct {
		name string
		fn   func(*testing.T, port.Store)
	}{
		{"InsertEventIsIdempotent", testInsertIdempotent},
		{"EventRoundTrip", testRoundTrip},
		{"OpenByRefFilters", testOpenByRef},
		{"OpenByAmountFilters", testOpenByAmount},
		{"OpenOlderThan", testOpenOlderThan},
		{"SaveMatch", testSaveMatch},
		{"SaveMatchRejectsEventsThatAreNotOpen", testSaveMatchNotOpen},
		{"SaveBreak", testSaveBreak},
		{"ListBreaks", testListBreaks},
		{"WithTxReturnsError", testWithTxError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.fn(t, newStore(t)) })
	}
}

func event(source domain.Source, id, asset, network string, amount int64, dir domain.Direction, ref string, at time.Time) domain.Event {
	e := domain.Event{Source: source, ExternalID: id, Asset: asset, Network: network,
		Amount: domain.NewAmount(amount), Direction: dir, Ref: ref, OccurredAt: at}
	e.Normalize()
	return e
}

func inTx(t *testing.T, s port.Store, fn func(ctx context.Context, tx port.Tx) error) {
	t.Helper()
	if err := s.WithTx(context.Background(), fn); err != nil {
		t.Fatal(err)
	}
}

func insert(t *testing.T, s port.Store, events ...domain.Event) {
	t.Helper()
	inTx(t, s, func(ctx context.Context, tx port.Tx) error {
		for _, e := range events {
			ok, err := tx.InsertEvent(ctx, e)
			if err != nil {
				return err
			}
			if !ok {
				t.Errorf("event %s: not inserted", e.ID)
			}
		}
		return nil
	})
}

func byRef(t *testing.T, s port.Store, sources []domain.Source, asset, ref string, dir domain.Direction) []domain.Event {
	t.Helper()
	var out []domain.Event
	inTx(t, s, func(ctx context.Context, tx port.Tx) (err error) {
		out, err = tx.OpenByRef(ctx, sources, asset, ref, dir)
		return err
	})
	return out
}

func stats(t *testing.T, s port.Store) domain.Stats {
	t.Helper()
	st, err := s.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func breaks(t *testing.T, s port.Store, f port.BreakFilter) []domain.Break {
	t.Helper()
	b, err := s.ListBreaks(context.Background(), f)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func ids(events []domain.Event) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.ID
	}
	return out
}

func breakIDs(bs []domain.Break) []string {
	out := make([]string, len(bs))
	for i, b := range bs {
		out[i] = b.ID
	}
	return out
}

func wantIDs(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s = %v, want %v", what, got, want)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s = %v, want %v", what, got, want)
			return
		}
	}
}

func match(ledger, external domain.Event, at time.Time) domain.Match {
	return domain.Match{ID: ledger.ID + "|" + external.ID, LedgerID: ledger.ID, ExternalID: external.ID,
		Rule: domain.RuleExactRef, MatchedAt: at}
}

func testInsertIdempotent(t *testing.T, s port.Store) {
	e := event(domain.SourceChain, "tx:0", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	insert(t, s, e)

	// A redelivery must not overwrite what is stored, whatever it carries.
	again := e
	again.Amount = domain.NewAmount(999)
	inTx(t, s, func(ctx context.Context, tx port.Tx) error {
		ok, err := tx.InsertEvent(ctx, again)
		if err != nil {
			return err
		}
		if ok {
			t.Error("second insert of the same id reported inserted")
		}
		return nil
	})

	got := byRef(t, s, []domain.Source{domain.SourceChain}, "USDT", "tx", domain.DirectionIn)
	if len(got) != 1 || got[0].Amount.Cmp(domain.NewAmount(100)) != 0 {
		t.Errorf("stored events after redelivery = %+v, want one with amount 100", got)
	}
	if n := stats(t, s).Events[domain.StatusOpen]; n != 1 {
		t.Errorf("open events = %d, want 1", n)
	}
}

func testRoundTrip(t *testing.T, s port.Store) {
	amount, err := domain.ParseAmount(uint256Max)
	if err != nil {
		t.Fatal(err)
	}
	// A non-UTC time must come back as the same instant in UTC.
	at := time.Date(2026, 12, 1, 12, 30, 15, 0, time.FixedZone("EET", 2*60*60))
	want := domain.Event{Source: domain.SourceLedger, ExternalID: "L1", Account: "acc-1", Asset: "USDT",
		Network: "ethereum", Amount: amount, Direction: domain.DirectionOut, Ref: "0xabc", OccurredAt: at}
	want.Normalize()
	insert(t, s, want)

	got := byRef(t, s, []domain.Source{domain.SourceLedger}, "USDT", "0xabc", domain.DirectionOut)
	if len(got) != 1 {
		t.Fatalf("got %d events, want 1", len(got))
	}
	g := got[0]
	if g.Amount.String() != uint256Max {
		t.Errorf("amount = %s, want %s", g.Amount, uint256Max)
	}
	if !g.OccurredAt.Equal(at) || g.OccurredAt.Location() != time.UTC {
		t.Errorf("occurred_at = %v, want %v in UTC", g.OccurredAt, at.UTC())
	}
	g.Amount, g.OccurredAt = want.Amount, want.OccurredAt
	if g != want {
		t.Errorf("event = %+v, want %+v", g, want)
	}
}

func testOpenByRef(t *testing.T, s port.Store) {
	chain := []domain.Source{domain.SourceChain}
	target := event(domain.SourceChain, "a", "USDT", "tron", 100, domain.DirectionIn, "ref", t0.Add(time.Minute))
	older := event(domain.SourceChain, "b", "USDT", "tron", 100, domain.DirectionIn, "ref", t0)
	sameTime := event(domain.SourceChain, "0", "USDT", "tron", 100, domain.DirectionIn, "ref", t0.Add(time.Minute))
	insert(t, s, target, older, sameTime,
		event(domain.SourceLedger, "wrong-source", "USDT", "tron", 100, domain.DirectionIn, "ref", t0),
		event(domain.SourceChain, "wrong-asset", "USDC", "tron", 100, domain.DirectionIn, "ref", t0),
		event(domain.SourceChain, "wrong-ref", "USDT", "tron", 100, domain.DirectionIn, "other", t0),
		event(domain.SourceChain, "wrong-dir", "USDT", "tron", 100, domain.DirectionOut, "ref", t0),
	)

	// Oldest first, then by id.
	got := byRef(t, s, chain, "USDT", "ref", domain.DirectionIn)
	wantIDs(t, "candidates", ids(got), older.ID, sameTime.ID, target.ID)

	both := byRef(t, s, []domain.Source{domain.SourceChain, domain.SourceLedger}, "USDT", "ref", domain.DirectionIn)
	if len(both) != 4 {
		t.Errorf("two sources: got %v, want 4 events", ids(both))
	}
	if none := byRef(t, s, chain, "USDT", "nobody", domain.DirectionIn); len(none) != 0 {
		t.Errorf("unknown ref: got %v", ids(none))
	}
}

func testOpenByAmount(t *testing.T, s port.Store) {
	window := 30 * time.Minute
	q := port.CandidateQuery{Sources: []domain.Source{domain.SourceChain}, Asset: "USDT", Network: "tron",
		Direction: domain.DirectionIn, Amount: domain.NewAmount(100), From: t0.Add(-window), To: t0.Add(window)}

	atFrom := event(domain.SourceChain, "at-from", "USDT", "tron", 100, domain.DirectionIn, "", q.From)
	middle := event(domain.SourceChain, "middle", "USDT", "tron", 100, domain.DirectionIn, "r", t0)
	atTo := event(domain.SourceChain, "at-to", "USDT", "tron", 100, domain.DirectionIn, "", q.To)
	insert(t, s, atTo, middle, atFrom,
		event(domain.SourceChain, "too-early", "USDT", "tron", 100, domain.DirectionIn, "", q.From.Add(-time.Second)),
		event(domain.SourceChain, "too-late", "USDT", "tron", 100, domain.DirectionIn, "", q.To.Add(time.Second)),
		event(domain.SourceChain, "wrong-amount", "USDT", "tron", 101, domain.DirectionIn, "", t0),
		event(domain.SourceChain, "wrong-network", "USDT", "ethereum", 100, domain.DirectionIn, "", t0),
		event(domain.SourceChain, "wrong-asset", "USDC", "tron", 100, domain.DirectionIn, "", t0),
		event(domain.SourceChain, "wrong-dir", "USDT", "tron", 100, domain.DirectionOut, "", t0),
		event(domain.SourceLedger, "wrong-source", "USDT", "tron", 100, domain.DirectionIn, "", t0),
	)

	var got []domain.Event
	inTx(t, s, func(ctx context.Context, tx port.Tx) (err error) {
		got, err = tx.OpenByAmount(ctx, q)
		return err
	})
	// Both ends of the window are inside it.
	wantIDs(t, "candidates", ids(got), atFrom.ID, middle.ID, atTo.ID)

	// Fiat: the network is empty on both sides and must still compare equal.
	fiat := event(domain.SourceBank, "B1", "UAH", "", 5000, domain.DirectionIn, "", t0)
	insert(t, s, fiat)
	inTx(t, s, func(ctx context.Context, tx port.Tx) (err error) {
		got, err = tx.OpenByAmount(ctx, port.CandidateQuery{Sources: []domain.Source{domain.SourceBank}, Asset: "UAH",
			Direction: domain.DirectionIn, Amount: domain.NewAmount(5000), From: q.From, To: q.To})
		return err
	})
	wantIDs(t, "fiat candidates", ids(got), fiat.ID)
}

func testOpenOlderThan(t *testing.T, s port.Store) {
	cutoff := t0
	old1 := event(domain.SourceChain, "old1", "USDT", "tron", 1, domain.DirectionIn, "", t0.Add(-3*time.Hour))
	old2 := event(domain.SourceLedger, "old2", "UAH", "", 2, domain.DirectionOut, "", t0.Add(-2*time.Hour))
	old3 := event(domain.SourceBank, "old3", "UAH", "", 3, domain.DirectionIn, "", t0.Add(-time.Hour))
	reported := event(domain.SourceChain, "reported", "USDT", "tron", 4, domain.DirectionIn, "", t0.Add(-4*time.Hour))
	matchedL := event(domain.SourceLedger, "mL", "USDT", "tron", 5, domain.DirectionIn, "m", t0.Add(-5*time.Hour))
	matchedC := event(domain.SourceChain, "mC", "USDT", "tron", 5, domain.DirectionIn, "m", t0.Add(-5*time.Hour))
	insert(t, s, old3, old1, old2, reported, matchedL, matchedC,
		event(domain.SourceChain, "at-cutoff", "USDT", "tron", 6, domain.DirectionIn, "", cutoff),
		event(domain.SourceChain, "fresh", "USDT", "tron", 7, domain.DirectionIn, "", cutoff.Add(time.Minute)),
	)
	inTx(t, s, func(ctx context.Context, tx port.Tx) error {
		if err := tx.SaveMatch(ctx, match(matchedL, matchedC, t0)); err != nil {
			return err
		}
		return tx.SaveBreak(ctx, domain.Break{ID: "missing:" + reported.ID, Kind: domain.BreakMissingCounterpart,
			EventIDs: []string{reported.ID}, Asset: "USDT", Diff: reported.Amount, DetectedAt: t0})
	})

	older := func(limit int) []domain.Event {
		var out []domain.Event
		inTx(t, s, func(ctx context.Context, tx port.Tx) (err error) {
			out, err = tx.OpenOlderThan(ctx, cutoff, limit)
			return err
		})
		return out
	}
	// Strictly before the cutoff, oldest first, without events that are
	// matched or already reported.
	wantIDs(t, "stale", ids(older(10)), old1.ID, old2.ID, old3.ID)
	wantIDs(t, "stale with limit", ids(older(2)), old1.ID, old2.ID)
}

func testSaveMatch(t *testing.T, s port.Store) {
	ledger := event(domain.SourceLedger, "L1", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	chain := event(domain.SourceChain, "tx:0", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	bystander := event(domain.SourceChain, "tx:1", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	insert(t, s, ledger, chain, bystander)

	missing := func(e domain.Event) domain.Break {
		return domain.Break{ID: "missing:" + e.ID, Kind: domain.BreakMissingCounterpart,
			EventIDs: []string{e.ID}, Asset: e.Asset, Diff: e.Amount, DetectedAt: t0}
	}
	matchedAt := t0.Add(2 * time.Hour)
	inTx(t, s, func(ctx context.Context, tx port.Tx) error {
		for _, e := range []domain.Event{ledger, chain, bystander} {
			if err := tx.SaveBreak(ctx, missing(e)); err != nil {
				return err
			}
		}
		m := match(ledger, chain, matchedAt)
		m.Diff = domain.NewAmount(3)
		return tx.SaveMatch(ctx, m)
	})

	st := stats(t, s)
	if st.Matches != 1 || st.Events[domain.StatusMatched] != 2 || st.Events[domain.StatusOpen] != 1 {
		t.Errorf("stats = %+v, want 1 match, 2 matched events, 1 open", st)
	}
	// Matched events are no longer candidates.
	all := []domain.Source{domain.SourceLedger, domain.SourceChain}
	wantIDs(t, "still open", ids(byRef(t, s, all, "USDT", "tx", domain.DirectionIn)), bystander.ID)

	// The breaks of both events are resolved at the time of the match and
	// kept; the break of an unrelated event stays open.
	wantIDs(t, "open breaks", breakIDs(breaks(t, s, port.BreakFilter{})), "missing:"+bystander.ID)
	resolved := breaks(t, s, port.BreakFilter{Status: "resolved"})
	if len(resolved) != 2 {
		t.Fatalf("resolved breaks = %v, want 2", breakIDs(resolved))
	}
	for _, b := range resolved {
		if b.ResolvedAt == nil || !b.ResolvedAt.Equal(matchedAt) {
			t.Errorf("break %s resolved_at = %v, want %v", b.ID, b.ResolvedAt, matchedAt)
		}
	}
	if st.OpenBreaks[domain.BreakMissingCounterpart] != 1 {
		t.Errorf("open breaks in stats = %v, want 1", st.OpenBreaks)
	}
}

func testSaveMatchNotOpen(t *testing.T, s port.Store) {
	ledger := event(domain.SourceLedger, "L1", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	chain := event(domain.SourceChain, "tx:0", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	other := event(domain.SourceChain, "tx:1", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	insert(t, s, ledger, chain, other)
	inTx(t, s, func(ctx context.Context, tx port.Tx) error {
		return tx.SaveMatch(ctx, match(ledger, chain, t0))
	})

	try := func(name string, m domain.Match) {
		t.Helper()
		err := s.WithTx(context.Background(), func(ctx context.Context, tx port.Tx) error {
			return tx.SaveMatch(ctx, m)
		})
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// An event is in at most one match: pairing a matched ledger entry
	// with a second chain event would hide that event for ever.
	try("ledger event already matched", match(ledger, other, t0))
	try("same match twice", match(ledger, chain, t0))
	ghost := event(domain.SourceLedger, "ghost", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	try("ledger event that was never stored", match(ghost, other, t0))
}

func testSaveBreak(t *testing.T, s port.Store) {
	ledger := event(domain.SourceLedger, "L1", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	chain := event(domain.SourceChain, "tx:0", "USDT", "tron", 90, domain.DirectionIn, "tx", t0)
	lone := event(domain.SourceChain, "tx:9", "USDT", "tron", 7, domain.DirectionIn, "", t0)
	insert(t, s, ledger, chain, lone)

	mismatch := domain.Break{ID: "mismatch:" + ledger.ID + "|" + chain.ID, Kind: domain.BreakAmountMismatch,
		EventIDs: []string{ledger.ID, chain.ID}, Asset: "USDT", Diff: domain.NewAmount(10),
		Detail: "first", DetectedAt: t0}
	missing := domain.Break{ID: "missing:" + lone.ID, Kind: domain.BreakMissingCounterpart,
		EventIDs: []string{lone.ID}, Asset: "USDT", Diff: lone.Amount, Detail: "alone", DetectedAt: t0.Add(time.Minute)}
	again := mismatch
	again.Detail, again.Diff = "second", domain.NewAmount(999)
	inTx(t, s, func(ctx context.Context, tx port.Tx) error {
		for _, b := range []domain.Break{mismatch, missing, again} {
			if err := tx.SaveBreak(ctx, b); err != nil {
				return err
			}
		}
		return nil
	})

	st := stats(t, s)
	// amount_mismatch closes both events; missing_counterpart leaves its
	// event open, so a late counterpart can still pair with it.
	if st.Events[domain.StatusMismatched] != 2 || st.Events[domain.StatusOpen] != 1 {
		t.Errorf("events = %v, want 2 mismatched and 1 open", st.Events)
	}
	if st.OpenBreaks[domain.BreakAmountMismatch] != 1 || st.OpenBreaks[domain.BreakMissingCounterpart] != 1 {
		t.Errorf("open breaks = %v, want one of each kind", st.OpenBreaks)
	}

	got := breaks(t, s, port.BreakFilter{})
	if len(got) != 2 {
		t.Fatalf("breaks = %v, want 2", breakIDs(got))
	}
	b := got[0]
	// Saving the same id again changed nothing.
	if b.ID != mismatch.ID || b.Kind != mismatch.Kind || b.Asset != "USDT" || b.Detail != "first" ||
		b.Diff.Cmp(domain.NewAmount(10)) != 0 || !b.DetectedAt.Equal(t0) || b.ResolvedAt != nil {
		t.Errorf("stored break = %+v, want %+v", b, mismatch)
	}
	wantIDs(t, "event ids", b.EventIDs, ledger.ID, chain.ID)
}

func testListBreaks(t *testing.T, s port.Store) {
	ledger := event(domain.SourceLedger, "L1", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	chain := event(domain.SourceChain, "tx:0", "USDT", "tron", 100, domain.DirectionIn, "tx", t0)
	insert(t, s, ledger, chain)
	for i := 1; i <= 3; i++ {
		insert(t, s, event(domain.SourceBank, string(rune('0'+i)), "UAH", "", int64(i), domain.DirectionIn, "", t0))
	}
	brk := func(id string, eventID string, at time.Time) domain.Break {
		return domain.Break{ID: id, Kind: domain.BreakMissingCounterpart, EventIDs: []string{eventID},
			Asset: "UAH", Diff: domain.NewAmount(1), DetectedAt: at}
	}
	inTx(t, s, func(ctx context.Context, tx port.Tx) error {
		for _, b := range []domain.Break{
			brk("missing:"+ledger.ID, ledger.ID, t0),
			brk("missing:bank:1", "bank:1", t0.Add(1*time.Minute)),
			brk("missing:bank:2", "bank:2", t0.Add(2*time.Minute)),
			brk("missing:bank:3", "bank:3", t0.Add(3*time.Minute)),
		} {
			if err := tx.SaveBreak(ctx, b); err != nil {
				return err
			}
		}
		return tx.SaveMatch(ctx, match(ledger, chain, t0.Add(time.Hour)))
	})

	open := []string{"missing:bank:1", "missing:bank:2", "missing:bank:3"}
	wantIDs(t, "default", breakIDs(breaks(t, s, port.BreakFilter{})), open...)
	wantIDs(t, "open", breakIDs(breaks(t, s, port.BreakFilter{Status: "open"})), open...)
	wantIDs(t, "resolved", breakIDs(breaks(t, s, port.BreakFilter{Status: "resolved"})), "missing:"+ledger.ID)
	wantIDs(t, "all", breakIDs(breaks(t, s, port.BreakFilter{Status: "all"})), append([]string{"missing:" + ledger.ID}, open...)...)
	wantIDs(t, "limit", breakIDs(breaks(t, s, port.BreakFilter{Limit: 2})), open[:2]...)
}

func testWithTxError(t *testing.T, s port.Store) {
	boom := errors.New("boom")
	err := s.WithTx(context.Background(), func(context.Context, port.Tx) error { return boom })
	if !errors.Is(err, boom) {
		t.Errorf("WithTx error = %v, want it to wrap %v", err, boom)
	}
	if err := s.Ping(context.Background()); err != nil {
		t.Errorf("ping after a failed transaction: %v", err)
	}
}

// RunCursors executes the contract of port.CursorStore. newStore must
// return an empty store on every call.
func RunCursors(t *testing.T, newStore func(t *testing.T) port.CursorStore) {
	ctx := context.Background()
	s := newStore(t)
	get := func(name string) (int64, bool) {
		t.Helper()
		pos, ok, err := s.Cursor(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		return pos, ok
	}
	save := func(name string, pos int64) {
		t.Helper()
		if err := s.SaveCursor(ctx, name, pos); err != nil {
			t.Fatal(err)
		}
	}

	if pos, ok := get("tron"); ok {
		t.Errorf("unknown cursor = %d, true", pos)
	}
	// Zero is a position like any other, not "unset".
	save("zero", 0)
	if pos, ok := get("zero"); !ok || pos != 0 {
		t.Errorf("cursor saved at 0 = %d, %v", pos, ok)
	}
	save("tron", 100)
	save("tron", 250)
	save("other", 7)
	if pos, ok := get("tron"); !ok || pos != 250 {
		t.Errorf("cursor = %d, %v; want 250", pos, ok)
	}
	// A cursor never moves backwards.
	save("tron", 249)
	save("tron", 250)
	if pos, _ := get("tron"); pos != 250 {
		t.Errorf("cursor after a lower save = %d, want 250", pos)
	}
	if pos, _ := get("other"); pos != 7 {
		t.Errorf("cursors are not independent: other = %d", pos)
	}
	if err := s.SaveCursor(ctx, "tron", -1); err == nil {
		t.Error("a negative position was accepted")
	}
}

// BalanceStore is what the balance contract needs: the balance port and
// enough of the event store to create open events and read breaks.
type BalanceStore interface {
	port.Store
	port.BalanceStore
}

// RunBalances executes the contract of port.BalanceStore. newStore must
// return an empty store on every call.
func RunBalances(t *testing.T, newStore func(t *testing.T) BalanceStore) {
	tests := []struct {
		name string
		fn   func(*testing.T, BalanceStore)
	}{
		{"SnapshotRoundTrip", testSnapshotRoundTrip},
		{"SnapshotIsWrittenOnce", testSnapshotWrittenOnce},
		{"BalanceBreakLifecycle", testBalanceBreakLifecycle},
		{"ListSnapshots", testListSnapshots},
		{"OpenTotals", testOpenTotals},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.fn(t, newStore(t)) })
	}
}

func day(n int) time.Time { return time.Date(2026, 12, n, 0, 0, 0, 0, time.UTC) }

func snapshot(asset string, asOf time.Time, holdings, liabilities int64, status domain.SnapshotStatus) domain.BalanceSnapshot {
	h, l := domain.NewAmount(holdings), domain.NewAmount(liabilities)
	return domain.BalanceSnapshot{ID: domain.SnapshotID(asset, asOf), Asset: asset, AsOf: asOf,
		Holdings: h, Liabilities: l, Diff: h.Sub(l), Status: status, CreatedAt: asOf.Add(3 * time.Minute)}
}

func balanceBreak(s domain.BalanceSnapshot) *domain.Break {
	return &domain.Break{ID: "balance:" + s.ID, Kind: domain.BreakBalanceMismatch, EventIDs: []string{},
		Asset: s.Asset, Diff: s.Diff.Abs(), Detail: "shortfall", DetectedAt: s.CreatedAt}
}

func saveSnapshot(t *testing.T, s BalanceStore, snap domain.BalanceSnapshot, brk *domain.Break) bool {
	t.Helper()
	saved, err := s.SaveSnapshot(context.Background(), snap, brk)
	if err != nil {
		t.Fatal(err)
	}
	return saved
}

func snapshots(t *testing.T, s BalanceStore, f port.SnapshotFilter) []domain.BalanceSnapshot {
	t.Helper()
	out, err := s.ListSnapshots(context.Background(), f)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func snapshotIDs(list []domain.BalanceSnapshot) []string {
	out := make([]string, len(list))
	for i, s := range list {
		out[i] = s.ID
	}
	return out
}

func testSnapshotRoundTrip(t *testing.T, s BalanceStore) {
	huge, err := domain.ParseAmount(uint256Max)
	if err != nil {
		t.Fatal(err)
	}
	asOf := day(8)
	want := domain.BalanceSnapshot{
		ID: domain.SnapshotID("USDT", asOf), Asset: "USDT", AsOf: asOf,
		Holdings: domain.NewAmount(700), Liabilities: huge, Diff: domain.NewAmount(700).Sub(huge),
		InTransit: domain.NewAmount(-25), Status: domain.SnapshotMismatch, Detail: "shortfall",
		CreatedAt: asOf.Add(2 * time.Minute),
		Components: []domain.BalanceReading{
			{Version: 1, Side: domain.SideLiabilities, Source: domain.SourceLedger, Asset: "USDT",
				Amount: huge, AsOf: asOf, Ref: "export-1"},
			{Version: 1, Side: domain.SideHoldings, Source: domain.SourceChain, Asset: "USDT", Network: "tron",
				Account: "TWalletB", Amount: domain.NewAmount(200), AsOf: asOf.Add(time.Minute), Ref: "88657259"},
			{Version: 1, Side: domain.SideHoldings, Source: domain.SourceChain, Asset: "USDT", Network: "tron",
				Account: "TWalletA", Amount: domain.NewAmount(500), AsOf: asOf.Add(time.Minute), Ref: "88657259"},
		},
	}
	if !saveSnapshot(t, s, want, nil) {
		t.Fatal("a new snapshot was not saved")
	}
	list := snapshots(t, s, port.SnapshotFilter{})
	if len(list) != 1 {
		t.Fatalf("got %d snapshots, want 1", len(list))
	}
	got := list[0]
	if got.ID != want.ID || got.Asset != want.Asset || !got.AsOf.Equal(want.AsOf) || !got.CreatedAt.Equal(want.CreatedAt) ||
		got.Status != want.Status || got.Detail != want.Detail ||
		got.Holdings.Cmp(want.Holdings) != 0 || got.Liabilities.Cmp(want.Liabilities) != 0 ||
		got.Diff.Cmp(want.Diff) != 0 || got.InTransit.Cmp(want.InTransit) != 0 {
		t.Errorf("snapshot = %+v, want %+v", got, want)
	}
	if got.Diff.Sign() >= 0 {
		t.Errorf("a shortfall came back as %s", got.Diff)
	}
	// Components come back in a fixed order: side, source, network, account.
	order := []int{1 + 1, 1, 0} // TWalletA, TWalletB, ledger
	if len(got.Components) != len(order) {
		t.Fatalf("got %d components, want %d", len(got.Components), len(order))
	}
	for i, w := range order {
		g, w := got.Components[i], want.Components[w]
		if g.Amount.Cmp(w.Amount) != 0 || !g.AsOf.Equal(w.AsOf) {
			t.Errorf("component %d: amount %s at %v, want %s at %v", i, g.Amount, g.AsOf, w.Amount, w.AsOf)
		}
		g.Amount, g.AsOf = w.Amount, w.AsOf
		if g != w {
			t.Errorf("component %d = %+v, want %+v", i, g, w)
		}
	}
}

func testSnapshotWrittenOnce(t *testing.T, s BalanceStore) {
	first := snapshot("USDT", day(8), 100, 100, domain.SnapshotBalanced)
	saveSnapshot(t, s, first, nil)

	// A second run for the same day, with other numbers and a break,
	// changes nothing: neither the snapshot nor the breaks.
	second := snapshot("USDT", day(8), 10, 100, domain.SnapshotMismatch)
	second.Components = []domain.BalanceReading{{Version: 1, Side: domain.SideLiabilities, Source: domain.SourceLedger,
		Asset: "USDT", Amount: domain.NewAmount(100), AsOf: day(8)}}
	if saveSnapshot(t, s, second, balanceBreak(second)) {
		t.Error("a second snapshot with the same id was reported saved")
	}
	list := snapshots(t, s, port.SnapshotFilter{})
	if len(list) != 1 || list[0].Status != domain.SnapshotBalanced || list[0].Holdings.Cmp(domain.NewAmount(100)) != 0 ||
		len(list[0].Components) != 0 {
		t.Errorf("stored snapshot after the second run = %+v, want the first one untouched", list)
	}
	if b := breaks(t, s, port.BreakFilter{Status: "all"}); len(b) != 0 {
		t.Errorf("the rejected run left breaks: %v", breakIDs(b))
	}
}

func testBalanceBreakLifecycle(t *testing.T, s BalanceStore) {
	short8 := snapshot("USDT", day(8), 90, 100, domain.SnapshotMismatch)
	short9 := snapshot("USDT", day(9), 95, 100, domain.SnapshotMismatch)
	otherAsset := snapshot("UAH", day(8), 1, 2, domain.SnapshotMismatch)
	saveSnapshot(t, s, short8, balanceBreak(short8))
	saveSnapshot(t, s, short9, balanceBreak(short9))
	saveSnapshot(t, s, otherAsset, balanceBreak(otherAsset))

	open := breaks(t, s, port.BreakFilter{})
	wantIDs(t, "open breaks", breakIDs(open), "balance:UAH:2026-12-08", "balance:USDT:2026-12-08", "balance:USDT:2026-12-09")
	b := open[1]
	if b.Kind != domain.BreakBalanceMismatch || len(b.EventIDs) != 0 || b.Diff.Cmp(domain.NewAmount(10)) != 0 {
		t.Errorf("balance break = %+v", b)
	}
	if n := stats(t, s).OpenBreaks[domain.BreakBalanceMismatch]; n != 3 {
		t.Errorf("open balance breaks in stats = %d, want 3", n)
	}

	// An incomplete snapshot concludes nothing, so it resolves nothing.
	saveSnapshot(t, s, snapshot("USDT", day(10), 0, 100, domain.SnapshotIncomplete), nil)
	if n := len(breaks(t, s, port.BreakFilter{})); n != 3 {
		t.Errorf("open breaks after an incomplete snapshot = %d, want 3", n)
	}

	// A balanced snapshot resolves the earlier breaks of its asset only.
	ok11 := snapshot("USDT", day(11), 100, 100, domain.SnapshotBalanced)
	saveSnapshot(t, s, ok11, nil)
	wantIDs(t, "open after balance", breakIDs(breaks(t, s, port.BreakFilter{})), "balance:UAH:2026-12-08")
	resolved := breaks(t, s, port.BreakFilter{Status: "resolved"})
	if len(resolved) != 2 {
		t.Fatalf("resolved = %v, want 2", breakIDs(resolved))
	}
	for _, b := range resolved {
		if b.ResolvedAt == nil || !b.ResolvedAt.Equal(ok11.CreatedAt) {
			t.Errorf("break %s resolved_at = %v, want %v", b.ID, b.ResolvedAt, ok11.CreatedAt)
		}
	}

	// A balanced snapshot of an earlier day (a backfill) does not resolve
	// a later break.
	short12 := snapshot("USDT", day(12), 1, 100, domain.SnapshotMismatch)
	saveSnapshot(t, s, short12, balanceBreak(short12))
	saveSnapshot(t, s, snapshot("USDT", day(7), 100, 100, domain.SnapshotBalanced), nil)
	wantIDs(t, "open after backfill", breakIDs(breaks(t, s, port.BreakFilter{})),
		"balance:UAH:2026-12-08", "balance:USDT:2026-12-12")
}

func testListSnapshots(t *testing.T, s BalanceStore) {
	if list := snapshots(t, s, port.SnapshotFilter{}); len(list) != 0 {
		t.Errorf("empty store returned %v", snapshotIDs(list))
	}
	for _, snap := range []domain.BalanceSnapshot{
		snapshot("USDT", day(8), 1, 1, domain.SnapshotBalanced),
		snapshot("UAH", day(9), 1, 1, domain.SnapshotBalanced),
		snapshot("USDT", day(10), 1, 1, domain.SnapshotBalanced),
		snapshot("UAH", day(10), 1, 1, domain.SnapshotBalanced),
	} {
		saveSnapshot(t, s, snap, nil)
	}
	// Newest cut-off first, then by id.
	wantIDs(t, "all", snapshotIDs(snapshots(t, s, port.SnapshotFilter{})),
		"UAH:2026-12-10", "USDT:2026-12-10", "UAH:2026-12-09", "USDT:2026-12-08")
	wantIDs(t, "one asset", snapshotIDs(snapshots(t, s, port.SnapshotFilter{Asset: "USDT"})),
		"USDT:2026-12-10", "USDT:2026-12-08")
	wantIDs(t, "limit", snapshotIDs(snapshots(t, s, port.SnapshotFilter{Limit: 2})),
		"UAH:2026-12-10", "USDT:2026-12-10")
	if list := snapshots(t, s, port.SnapshotFilter{Asset: "BTC"}); len(list) != 0 {
		t.Errorf("unknown asset returned %v", snapshotIDs(list))
	}
}

func testOpenTotals(t *testing.T, s BalanceStore) {
	until := t0.Add(time.Hour)
	matchedL := event(domain.SourceLedger, "mL", "USDT", "tron", 1000, domain.DirectionIn, "m", t0)
	matchedC := event(domain.SourceChain, "mC", "USDT", "tron", 1000, domain.DirectionIn, "m", t0)
	insert(t, s, matchedL, matchedC,
		event(domain.SourceChain, "c1", "USDT", "tron", 30, domain.DirectionIn, "", t0),
		event(domain.SourceChain, "c2", "USDT", "ethereum", 12, domain.DirectionIn, "", until), // the bound is inside
		event(domain.SourceChain, "c3", "USDT", "tron", 5, domain.DirectionOut, "", t0),
		event(domain.SourceLedger, "l1", "USDT", "tron", 7, domain.DirectionOut, "", t0),
		event(domain.SourceChain, "late", "USDT", "tron", 100, domain.DirectionIn, "", until.Add(time.Second)),
		event(domain.SourceBank, "b1", "UAH", "", 900, domain.DirectionIn, "", t0),
	)
	inTx(t, s, func(ctx context.Context, tx port.Tx) error {
		return tx.SaveMatch(ctx, match(matchedL, matchedC, t0))
	})

	got, err := s.OpenTotals(context.Background(), "USDT", until)
	if err != nil {
		t.Fatal(err)
	}
	// Per source and direction, over all networks, ordered by both.
	want := []domain.OpenTotal{
		{Source: domain.SourceChain, Direction: domain.DirectionIn, Amount: domain.NewAmount(42)},
		{Source: domain.SourceChain, Direction: domain.DirectionOut, Amount: domain.NewAmount(5)},
		{Source: domain.SourceLedger, Direction: domain.DirectionOut, Amount: domain.NewAmount(7)},
	}
	if len(got) != len(want) {
		t.Fatalf("totals = %+v, want %+v", got, want)
	}
	for i, w := range want {
		if got[i].Source != w.Source || got[i].Direction != w.Direction || got[i].Amount.Cmp(w.Amount) != 0 {
			t.Errorf("total %d = %s %s %s, want %s %s %s", i, got[i].Source, got[i].Direction, got[i].Amount,
				w.Source, w.Direction, w.Amount)
		}
	}
	if none, err := s.OpenTotals(context.Background(), "BTC", until); err != nil || len(none) != 0 {
		t.Errorf("unknown asset: %+v, %v", none, err)
	}
}

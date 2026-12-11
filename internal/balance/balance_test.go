package balance_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/OKaluzny/recon/internal/adapter/memory"
	"github.com/OKaluzny/recon/internal/balance"
	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

var cutoff = time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)

func holding(network, account string, amount int64, at time.Time) domain.BalanceReading {
	return domain.BalanceReading{Side: domain.SideHoldings, Source: domain.SourceChain, Asset: "USDT",
		Network: network, Account: account, Amount: domain.NewAmount(amount), AsOf: at}
}

func liability(amount int64, at time.Time) domain.BalanceReading {
	return domain.BalanceReading{Side: domain.SideLiabilities, Source: domain.SourceLedger, Asset: "USDT",
		Amount: domain.NewAmount(amount), AsOf: at}
}

var (
	tronHoldings = balance.Requirement{Side: domain.SideHoldings, Source: domain.SourceChain, Network: "tron"}
	ethHoldings  = balance.Requirement{Side: domain.SideHoldings, Source: domain.SourceChain, Network: "ethereum"}
	ledgerTotal  = balance.Requirement{Side: domain.SideLiabilities, Source: domain.SourceLedger}
)

func config() balance.Config {
	return balance.Config{Require: []balance.Requirement{tronHoldings, ledgerTotal}, MaxSkew: 5 * time.Minute}
}

func amount(n int64) *domain.Amount {
	a := domain.NewAmount(n)
	return &a
}

func TestCompare(t *testing.T) {
	tests := []struct {
		name       string
		readings   []domain.BalanceReading
		cfg        func(*balance.Config)
		wantStatus domain.SnapshotStatus
		wantDiff   int64
		wantBreak  int64  // 0: no break
		wantDetail string // substring
	}{
		{
			name:       "equal",
			readings:   []domain.BalanceReading{holding("tron", "A", 100, cutoff), liability(100, cutoff)},
			wantStatus: domain.SnapshotBalanced,
		},
		{
			name: "several wallets and several ledger lines are summed",
			readings: []domain.BalanceReading{
				holding("tron", "A", 60, cutoff), holding("tron", "B", 40, cutoff),
				liability(70, cutoff),
				{Side: domain.SideLiabilities, Source: domain.SourceLedger, Asset: "USDT", Account: "client-2",
					Amount: domain.NewAmount(30), AsOf: cutoff},
			},
			wantStatus: domain.SnapshotBalanced,
		},
		{
			name:       "any shortfall is a break without tolerance",
			readings:   []domain.BalanceReading{holding("tron", "A", 99, cutoff), liability(100, cutoff)},
			wantStatus: domain.SnapshotMismatch, wantDiff: -1, wantBreak: 1, wantDetail: "shortfall of 1",
		},
		{
			name:       "shortfall equal to the tolerance passes",
			readings:   []domain.BalanceReading{holding("tron", "A", 95, cutoff), liability(100, cutoff)},
			cfg:        func(c *balance.Config) { c.Tolerance = domain.NewAmount(5) },
			wantStatus: domain.SnapshotBalanced, wantDiff: -5,
		},
		{
			name:       "shortfall above the tolerance",
			readings:   []domain.BalanceReading{holding("tron", "A", 94, cutoff), liability(100, cutoff)},
			cfg:        func(c *balance.Config) { c.Tolerance = domain.NewAmount(5) },
			wantStatus: domain.SnapshotMismatch, wantDiff: -6, wantBreak: 6, wantDetail: "shortfall",
		},
		{
			name:       "a surplus is accepted when no limit is set",
			readings:   []domain.BalanceReading{holding("tron", "A", 1_000_000, cutoff), liability(100, cutoff)},
			wantStatus: domain.SnapshotBalanced, wantDiff: 999_900,
		},
		{
			name:       "surplus equal to the limit passes",
			readings:   []domain.BalanceReading{holding("tron", "A", 150, cutoff), liability(100, cutoff)},
			cfg:        func(c *balance.Config) { c.SurplusLimit = amount(50) },
			wantStatus: domain.SnapshotBalanced, wantDiff: 50,
		},
		{
			name:       "surplus above the limit",
			readings:   []domain.BalanceReading{holding("tron", "A", 151, cutoff), liability(100, cutoff)},
			cfg:        func(c *balance.Config) { c.SurplusLimit = amount(50) },
			wantStatus: domain.SnapshotMismatch, wantDiff: 51, wantBreak: 51, wantDetail: "surplus of 51",
		},
		{
			name:       "a surplus limit of zero makes any surplus a break",
			readings:   []domain.BalanceReading{holding("tron", "A", 101, cutoff), liability(100, cutoff)},
			cfg:        func(c *balance.Config) { c.SurplusLimit = amount(0) },
			wantStatus: domain.SnapshotMismatch, wantDiff: 1, wantBreak: 1, wantDetail: "surplus",
		},
		{
			name:       "the tolerance does not excuse a surplus above its limit",
			readings:   []domain.BalanceReading{holding("tron", "A", 103, cutoff), liability(100, cutoff)},
			cfg:        func(c *balance.Config) { c.Tolerance = domain.NewAmount(10); c.SurplusLimit = amount(2) },
			wantStatus: domain.SnapshotMismatch, wantDiff: 3, wantBreak: 3,
		},
		{
			name:       "no liabilities: incomplete, not a huge surplus",
			readings:   []domain.BalanceReading{holding("tron", "A", 100, cutoff)},
			cfg:        func(c *balance.Config) { c.SurplusLimit = amount(0) },
			wantStatus: domain.SnapshotIncomplete, wantDiff: 100, wantDetail: "no reading of liabilities from ledger",
		},
		{
			name:       "no holdings: incomplete, not a shortfall",
			readings:   []domain.BalanceReading{liability(100, cutoff)},
			wantStatus: domain.SnapshotIncomplete, wantDiff: -100, wantDetail: "no reading of holdings from chain on tron",
		},
		{
			name:     "one of two networks missing: incomplete, not a shortfall",
			readings: []domain.BalanceReading{holding("tron", "A", 60, cutoff), liability(100, cutoff)},
			cfg: func(c *balance.Config) {
				c.Require = []balance.Requirement{tronHoldings, ethHoldings, ledgerTotal}
			},
			wantStatus: domain.SnapshotIncomplete, wantDiff: -40, wantDetail: "holdings from chain on ethereum",
		},
		{
			name: "two networks, both reported",
			readings: []domain.BalanceReading{holding("tron", "A", 60, cutoff), holding("ethereum", "0xA", 40, cutoff),
				liability(100, cutoff)},
			cfg: func(c *balance.Config) {
				c.Require = []balance.Requirement{tronHoldings, ethHoldings, ledgerTotal}
			},
			wantStatus: domain.SnapshotBalanced,
		},
		{
			name: "a reading at the edge of the skew counts",
			readings: []domain.BalanceReading{holding("tron", "A", 100, cutoff.Add(5*time.Minute)),
				liability(100, cutoff.Add(-5*time.Minute))},
			wantStatus: domain.SnapshotBalanced,
		},
		{
			name: "a ledger export from another moment: incomplete",
			readings: []domain.BalanceReading{holding("tron", "A", 100, cutoff),
				liability(100, cutoff.Add(-5*time.Minute-time.Second))},
			wantStatus: domain.SnapshotIncomplete, wantDiff: 100, wantDetail: "liabilities from ledger was read at 2026-12-07T23:54:59Z",
		},
		{
			name: "wallets read too late: incomplete",
			readings: []domain.BalanceReading{holding("tron", "A", 90, cutoff.Add(2*time.Hour)),
				liability(100, cutoff)},
			wantStatus: domain.SnapshotIncomplete, wantDiff: -100, wantDetail: "2h0m0s from the cut-off",
		},
		{
			name: "readings of other assets are ignored",
			readings: []domain.BalanceReading{holding("tron", "A", 100, cutoff), liability(100, cutoff),
				{Side: domain.SideLiabilities, Source: domain.SourceLedger, Asset: "UAH", Amount: domain.NewAmount(5), AsOf: cutoff}},
			wantStatus: domain.SnapshotBalanced,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config()
			if tt.cfg != nil {
				tt.cfg(&cfg)
			}
			now := cutoff.Add(time.Minute)
			snap, brk, err := balance.Compare("USDT", cutoff, tt.readings, domain.NewAmount(7), cfg, now)
			if err != nil {
				t.Fatal(err)
			}
			if snap.Status != tt.wantStatus || snap.Diff.Cmp(domain.NewAmount(tt.wantDiff)) != 0 {
				t.Errorf("status %s, diff %s; want %s, %d (detail: %s)", snap.Status, snap.Diff, tt.wantStatus, tt.wantDiff, snap.Detail)
			}
			if !strings.Contains(snap.Detail, tt.wantDetail) {
				t.Errorf("detail %q lacks %q", snap.Detail, tt.wantDetail)
			}
			if snap.ID != "USDT:2026-12-08" || !snap.CreatedAt.Equal(now) || snap.InTransit.Cmp(domain.NewAmount(7)) != 0 ||
				snap.Diff.Cmp(snap.Holdings.Sub(snap.Liabilities)) != 0 {
				t.Errorf("snapshot = %+v", snap)
			}
			switch {
			case tt.wantBreak == 0 && brk != nil:
				t.Errorf("unexpected break %+v", brk)
			case tt.wantBreak != 0 && brk == nil:
				t.Error("no break")
			case tt.wantBreak != 0:
				if brk.ID != "balance:USDT:2026-12-08" || brk.Kind != domain.BreakBalanceMismatch || brk.Asset != "USDT" ||
					brk.Diff.Cmp(domain.NewAmount(tt.wantBreak)) != 0 || brk.EventIDs == nil || len(brk.EventIDs) != 0 ||
					!brk.DetectedAt.Equal(now) {
					t.Errorf("break = %+v", brk)
				}
			}
		})
	}
}

func TestCompareRejectsBadInput(t *testing.T) {
	now := cutoff
	good := []domain.BalanceReading{holding("tron", "A", 100, cutoff), liability(100, cutoff)}

	negative := liability(100, cutoff)
	negative.Amount = domain.NewAmount(-1)
	wrongSide := liability(100, cutoff)
	wrongSide.Source = domain.SourceChain
	bad := map[string][]domain.BalanceReading{
		// The same wallet twice would double the holdings.
		"duplicate wallet":        {holding("tron", "A", 100, cutoff), holding("tron", "A", 100, cutoff), liability(100, cutoff)},
		"duplicate ledger total":  {holding("tron", "A", 100, cutoff), liability(100, cutoff), liability(100, cutoff)},
		"negative amount":         {holding("tron", "A", 100, cutoff), negative},
		"liabilities from chain":  {holding("tron", "A", 100, cutoff), wrongSide},
		"chain without a network": {holding("", "A", 100, cutoff), liability(100, cutoff)},
		"no time":                 {holding("tron", "A", 100, time.Time{}), liability(100, cutoff)},
	}
	for name, readings := range bad {
		if snap, _, err := balance.Compare("USDT", cutoff, readings, domain.Amount{}, config(), now); err == nil {
			t.Errorf("%s: accepted as %s", name, snap.Status)
		}
	}
	if _, _, err := balance.Compare("", cutoff, good, domain.Amount{}, config(), now); err == nil {
		t.Error("empty asset: accepted")
	}
	if _, _, err := balance.Compare("USDT", cutoff, good, domain.Amount{}, balance.Config{MaxSkew: time.Minute}, now); err == nil {
		t.Error("no required sources: accepted; nothing would ever be incomplete")
	}
}

func TestInTransit(t *testing.T) {
	total := func(s domain.Source, d domain.Direction, n int64) domain.OpenTotal {
		return domain.OpenTotal{Source: s, Direction: d, Amount: domain.NewAmount(n)}
	}
	tests := []struct {
		name   string
		totals []domain.OpenTotal
		want   int64
	}{
		{"nothing open", nil, 0},
		{"deposit on chain, not credited: holdings are ahead", []domain.OpenTotal{total(domain.SourceChain, domain.DirectionIn, 100)}, 100},
		{"deposit in the bank, not credited", []domain.OpenTotal{total(domain.SourceBank, domain.DirectionIn, 100)}, 100},
		{"withdrawal debited, not sent: liabilities fell first", []domain.OpenTotal{total(domain.SourceLedger, domain.DirectionOut, 30)}, 30},
		{"credited, never arrived: liabilities are ahead", []domain.OpenTotal{total(domain.SourceLedger, domain.DirectionIn, 40)}, -40},
		{"left the wallet, not debited", []domain.OpenTotal{total(domain.SourceChain, domain.DirectionOut, 25)}, -25},
		{"all together", []domain.OpenTotal{
			total(domain.SourceChain, domain.DirectionIn, 100), total(domain.SourceLedger, domain.DirectionOut, 30),
			total(domain.SourceLedger, domain.DirectionIn, 40), total(domain.SourceChain, domain.DirectionOut, 25)}, 65},
	}
	for _, tt := range tests {
		if got := balance.InTransit(tt.totals); got.Cmp(domain.NewAmount(tt.want)) != 0 {
			t.Errorf("%s: %s, want %d", tt.name, got, tt.want)
		}
	}
}

func TestJob(t *testing.T) {
	ctx := context.Background()
	store := memory.NewStore()
	now := cutoff.Add(time.Minute)
	job := balance.Job{Store: store, Now: func() time.Time { return now }, Log: slog.New(slog.DiscardHandler)}

	// An uncredited deposit of 10 is open in the event store.
	deposit := domain.Event{Source: domain.SourceChain, ExternalID: "tx:0", Asset: "USDT", Network: "tron",
		Amount: domain.NewAmount(10), Direction: domain.DirectionIn, OccurredAt: cutoff.Add(-time.Hour)}
	deposit.Normalize()
	if err := store.WithTx(ctx, func(ctx context.Context, tx port.Tx) error {
		_, err := tx.InsertEvent(ctx, deposit)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	day := func(n int) time.Time { return cutoff.AddDate(0, 0, n) }
	run := func(asOf time.Time, holdings, liabilities int64) (domain.BalanceSnapshot, bool) {
		t.Helper()
		now = asOf.Add(time.Minute)
		snap, saved, err := job.Run(ctx, "USDT", asOf,
			[]domain.BalanceReading{holding("tron", "A", holdings, asOf), liability(liabilities, asOf)}, config())
		if err != nil {
			t.Fatal(err)
		}
		return snap, saved
	}
	openBreaks := func() []string {
		t.Helper()
		list, err := store.ListBreaks(ctx, port.BreakFilter{})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, b := range list {
			ids = append(ids, b.ID)
		}
		return ids
	}

	// Day 0: a shortfall raises a break and records what is in transit.
	snap, saved := run(day(0), 90, 100)
	if !saved || snap.Status != domain.SnapshotMismatch || snap.InTransit.Cmp(domain.NewAmount(10)) != 0 {
		t.Fatalf("day 0: saved %v, %+v", saved, snap)
	}
	if got := openBreaks(); len(got) != 1 || got[0] != "balance:USDT:2026-12-08" {
		t.Fatalf("day 0: open breaks %v", got)
	}

	// The same day again, with numbers that would balance: nothing changes.
	if _, saved := run(day(0), 100, 100); saved {
		t.Error("the second run of a day was saved")
	}
	if got := openBreaks(); len(got) != 1 {
		t.Errorf("after the second run: open breaks %v", got)
	}
	list, err := store.ListSnapshots(ctx, port.SnapshotFilter{})
	if err != nil || len(list) != 1 || list[0].Status != domain.SnapshotMismatch || len(list[0].Components) != 2 {
		t.Errorf("stored snapshots = %+v, %v", list, err)
	}

	// Day 1: balanced; the break of day 0 is resolved, not deleted.
	if snap, saved := run(day(1), 100, 100); !saved || snap.Status != domain.SnapshotBalanced {
		t.Fatalf("day 1: saved %v, %+v", saved, snap)
	}
	if got := openBreaks(); len(got) != 0 {
		t.Errorf("day 1: open breaks %v", got)
	}
	resolved, err := store.ListBreaks(ctx, port.BreakFilter{Status: "resolved"})
	if err != nil || len(resolved) != 1 || resolved[0].ResolvedAt == nil {
		t.Errorf("day 1: resolved breaks %+v, %v", resolved, err)
	}

	// Invalid input stores nothing.
	if _, _, err := job.Run(ctx, "USDT", day(2), []domain.BalanceReading{
		holding("tron", "A", 1, day(2)), holding("tron", "A", 1, day(2)), liability(1, day(2))}, config()); err == nil {
		t.Error("duplicate readings: accepted")
	}
	if list, _ := store.ListSnapshots(ctx, port.SnapshotFilter{}); len(list) != 2 {
		t.Errorf("after a rejected run: %d snapshots, want 2", len(list))
	}
}

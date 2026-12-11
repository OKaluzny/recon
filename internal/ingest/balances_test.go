package ingest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
)

func TestReadBalanceReadings(t *testing.T) {
	in := `
{"v":1,"side":"liabilities","source":"ledger","asset":"USDT","amount":"125000000000","as_of":"2026-12-08T02:00:00+02:00","ref":"export-1"}

{"side":"holdings","source":"chain","asset":"USDT","network":"ethereum","account":"0xabc","amount":"0","as_of":"2026-12-08T00:00:00Z"}
{"v":1,"side":"holdings","source":"bank","asset":"UAH","account":"UA00","amount":"115792089237316195423570985008687907853269984665640564039457584007913129639935","as_of":"2026-12-08T00:00:00Z"}
`
	got, err := ReadBalanceReadings(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d readings, want 3", len(got))
	}
	cutoff := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	r := got[0]
	if r.Side != domain.SideLiabilities || r.Source != domain.SourceLedger || r.Asset != "USDT" ||
		r.Amount.String() != "125000000000" || !r.AsOf.Equal(cutoff) || r.AsOf.Location() != time.UTC || r.Ref != "export-1" {
		t.Errorf("reading 0 = %+v", r)
	}
	// The version may be omitted; a balance of zero is a balance.
	if got[1].Version != 1 || got[1].Amount.Sign() != 0 || got[1].Network != "ethereum" || got[1].Account != "0xabc" {
		t.Errorf("reading 1 = %+v", got[1])
	}
	if got[2].Amount.String() != "115792089237316195423570985008687907853269984665640564039457584007913129639935" {
		t.Errorf("reading 2 lost precision: %s", got[2].Amount)
	}

	if empty, err := ReadBalanceReadings(strings.NewReader("\n\n")); err != nil || len(empty) != 0 {
		t.Errorf("empty file: %v, %v", empty, err)
	}
}

func TestReadBalanceReadingsRejectsBadLines(t *testing.T) {
	const good = `{"v":1,"side":"liabilities","source":"ledger","asset":"USDT","amount":"1","as_of":"2026-12-08T00:00:00Z"}`
	bad := map[string]string{
		"not json":                `side=liabilities`,
		"amount as a number":      `{"side":"liabilities","source":"ledger","asset":"USDT","amount":1,"as_of":"2026-12-08T00:00:00Z"}`,
		"amount as a float":       `{"side":"liabilities","source":"ledger","asset":"USDT","amount":"1.5","as_of":"2026-12-08T00:00:00Z"}`,
		"negative amount":         `{"side":"liabilities","source":"ledger","asset":"USDT","amount":"-1","as_of":"2026-12-08T00:00:00Z"}`,
		"no amount":               `{"side":"liabilities","source":"ledger","asset":"USDT","as_of":"2026-12-08T00:00:00Z"}`,
		"null amount":             `{"side":"liabilities","source":"ledger","asset":"USDT","amount":null,"as_of":"2026-12-08T00:00:00Z"}`,
		"misspelt field":          `{"side":"liabilities","source":"ledger","asset":"USDT","ammount":"5","amount":"1","as_of":"2026-12-08T00:00:00Z"}`,
		"no time":                 `{"side":"liabilities","source":"ledger","asset":"USDT","amount":"1"}`,
		"no asset":                `{"side":"liabilities","source":"ledger","amount":"1","as_of":"2026-12-08T00:00:00Z"}`,
		"unknown side":            `{"side":"assets","source":"ledger","asset":"USDT","amount":"1","as_of":"2026-12-08T00:00:00Z"}`,
		"liabilities from a bank": `{"side":"liabilities","source":"bank","asset":"USDT","amount":"1","as_of":"2026-12-08T00:00:00Z"}`,
		"holdings from a ledger":  `{"side":"holdings","source":"ledger","asset":"USDT","amount":"1","as_of":"2026-12-08T00:00:00Z"}`,
		"chain without network":   `{"side":"holdings","source":"chain","asset":"USDT","amount":"1","as_of":"2026-12-08T00:00:00Z"}`,
		"bank with network":       `{"side":"holdings","source":"bank","network":"tron","asset":"UAH","amount":"1","as_of":"2026-12-08T00:00:00Z"}`,
		"future version":          `{"v":2,"side":"liabilities","source":"ledger","asset":"USDT","amount":"1","as_of":"2026-12-08T00:00:00Z"}`,
	}
	for name, line := range bad {
		// A bad line fails the whole file, wherever it is.
		got, err := ReadBalanceReadings(strings.NewReader(good + "\n" + line + "\n"))
		if err == nil {
			t.Errorf("%s: accepted as %+v", name, got)
		} else if !strings.Contains(err.Error(), "line 2") {
			t.Errorf("%s: error %q does not name line 2", name, err)
		}
	}
}

// fakeBalances is a node whose irreversible block advances on a script.
type fakeBalances struct {
	blocks   []int64 // answers of SolidBlock, in order; the last repeats
	calls    int
	balances map[string]int64
	asked    []string
	err      error
}

func (f *fakeBalances) SolidBlock(context.Context) (int64, time.Time, error) {
	i := min(f.calls, len(f.blocks)-1)
	f.calls++
	return f.blocks[i], blockTime(f.blocks[i]), nil
}

func (f *fakeBalances) TokenBalance(_ context.Context, address string) (domain.Amount, error) {
	f.asked = append(f.asked, address)
	if f.err != nil {
		return domain.Amount{}, f.err
	}
	return domain.NewAmount(f.balances[address]), nil
}

func TestTronHoldings(t *testing.T) {
	node := &fakeBalances{blocks: []int64{500}, balances: map[string]int64{hot: 700, cold: 0}}
	got, err := TronHoldings(context.Background(), node, "USDT", "tron", []string{hot, cold})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d readings, want one per address", len(got))
	}
	for i, want := range []struct {
		account string
		amount  int64
	}{{hot, 700}, {cold, 0}} {
		r := got[i]
		if r.Account != want.account || r.Amount.Cmp(domain.NewAmount(want.amount)) != 0 ||
			r.Side != domain.SideHoldings || r.Source != domain.SourceChain || r.Asset != "USDT" || r.Network != "tron" ||
			!r.AsOf.Equal(blockTime(500)) || r.Ref != "500" {
			t.Errorf("reading %d = %+v", i, r)
		}
		if err := r.Validate(); err != nil {
			t.Errorf("reading %d is invalid: %v", i, err)
		}
	}
}

// Balances read across two blocks are thrown away and read again.
func TestTronHoldingsStartsOverWhenTheChainMoves(t *testing.T) {
	// before=500, after=501 -> again: before=501, after=501.
	node := &fakeBalances{blocks: []int64{500, 501, 501, 501}, balances: map[string]int64{hot: 1, cold: 2}}
	got, err := TronHoldings(context.Background(), node, "USDT", "tron", []string{hot, cold})
	if err != nil {
		t.Fatal(err)
	}
	if len(node.asked) != 4 {
		t.Errorf("balances asked %d times, want 4 (two rounds)", len(node.asked))
	}
	for _, r := range got {
		if r.Ref != "501" || !r.AsOf.Equal(blockTime(501)) {
			t.Errorf("reading %+v is not as of block 501", r)
		}
	}

	// A chain that never holds still is an error, not a guess.
	moving := &fakeBalances{blocks: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, balances: map[string]int64{hot: 1}}
	if got, err := TronHoldings(context.Background(), moving, "USDT", "tron", []string{hot}); err == nil {
		t.Errorf("moving chain: %+v, want an error", got)
	}
}

func TestTronHoldingsErrors(t *testing.T) {
	boom := errors.New("node unavailable")
	node := &fakeBalances{blocks: []int64{500}, err: boom}
	if _, err := TronHoldings(context.Background(), node, "USDT", "tron", []string{hot}); !errors.Is(err, boom) {
		t.Errorf("error = %v, want %v", err, boom)
	}
	if _, err := TronHoldings(context.Background(), node, "USDT", "tron", nil); err == nil {
		t.Error("no addresses: accepted; the holdings would read as zero")
	}
}

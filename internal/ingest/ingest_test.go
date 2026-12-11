package ingest

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/OKaluzny/recon/internal/adapter/memory"
	"github.com/OKaluzny/recon/internal/domain"
)

func TestBankCSV(t *testing.T) {
	r, err := NewBankCSV(strings.NewReader("id,booked_at,amount,currency,direction,reference\n" +
		"B1,2026-12-01T10:22:00+02:00,1000.00,uah,credit,PAY-1\n" +
		"B2,2026-12-01T11:00:00Z,0.5,UAH,debit,\n"))
	if err != nil {
		t.Fatal(err)
	}
	e1, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	e1.Normalize()
	if e1.ID != "bank:B1" || e1.Asset != "UAH" || e1.Amount.String() != "100000" ||
		e1.Direction != domain.DirectionIn || e1.Ref != "PAY-1" || e1.OccurredAt.Hour() != 8 {
		t.Errorf("%+v", e1)
	}
	if err := e1.Validate(); err != nil {
		t.Error(err)
	}
	e2, err := r.Next()
	if err != nil || e2.Amount.String() != "50" || e2.Direction != domain.DirectionOut {
		t.Errorf("%+v, %v", e2, err)
	}
	if _, err := r.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("want EOF, got %v", err)
	}
}

func TestBankCSVRejectsBadInput(t *testing.T) {
	if _, err := NewBankCSV(strings.NewReader("id,date,amount,currency,direction,reference\n")); err == nil {
		t.Error("wrong header accepted")
	}
	head := "id,booked_at,amount,currency,direction,reference\n"
	for name, row := range map[string]string{
		"three decimals": "B1,2026-12-01T10:22:00Z,10.001,UAH,credit,\n",
		"bad direction":  "B1,2026-12-01T10:22:00Z,10.00,UAH,incoming,\n",
		"bad time":       "B1,01.12.2026,10.00,UAH,credit,\n",
	} {
		r, err := NewBankCSV(strings.NewReader(head + row))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Next(); err == nil || errors.Is(err, io.EOF) {
			t.Errorf("%s: accepted (%v)", name, err)
		}
	}
}

func TestJSONLAndPump(t *testing.T) {
	in := `{"v":1,"source":"chain","external_id":"tx_a:0","asset":"USDT","network":"tron","amount":"100","direction":"in","ref":"tx_a","occurred_at":"2026-12-01T10:00:00Z"}

{"v":1,"source":"chain","external_id":"tx_b:0","asset":"USDT","network":"tron","amount":"5","direction":"out","ref":"tx_b","occurred_at":"2026-12-01T10:01:00Z"}
`
	bus := memory.NewBus(8)
	n, err := Pump(context.Background(), NewJSONL(strings.NewReader(in), domain.SourceChain), bus)
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	bus.Close()
	var ids []string
	if err := bus.Run(context.Background(), func(_ context.Context, e domain.Event) error {
		ids = append(ids, e.ID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 || ids[0] != "chain:tx_a:0" || ids[1] != "chain:tx_b:0" {
		t.Errorf("%v", ids)
	}

	// A ledger file fed to the chain reader is refused.
	if _, err := Pump(context.Background(), NewJSONL(strings.NewReader(in), domain.SourceLedger), memory.NewBus(8)); err == nil {
		t.Error("wrong source accepted")
	}
	// A float amount is refused.
	bad := `{"v":1,"source":"chain","external_id":"x","asset":"USDT","network":"tron","amount":1.5,"direction":"in","occurred_at":"2026-12-01T10:00:00Z"}`
	if _, err := Pump(context.Background(), NewJSONL(strings.NewReader(bad), domain.SourceChain), memory.NewBus(8)); err == nil {
		t.Error("float amount accepted")
	}
}

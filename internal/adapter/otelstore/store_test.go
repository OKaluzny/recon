package otelstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/OKaluzny/recon/internal/adapter/memory"
	"github.com/OKaluzny/recon/internal/adapter/otelstore"
	"github.com/OKaluzny/recon/internal/adapter/storetest"
	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/matching"
	"github.com/OKaluzny/recon/internal/port"
)

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func ev(source domain.Source, id string, amount int64, ref string, at time.Time) domain.Event {
	e := domain.Event{Source: source, ExternalID: id, Asset: "USDT", Network: "tron",
		Amount: domain.NewAmount(amount), Direction: domain.DirectionIn, Ref: ref, OccurredAt: at}
	e.Normalize()
	return e
}

type fixture struct {
	t      *testing.T
	store  *otelstore.Store
	reader *sdkmetric.ManualReader
	spans  *tracetest.SpanRecorder
}

func newFixture(t *testing.T) *fixture {
	reader := sdkmetric.NewManualReader()
	spans := tracetest.NewSpanRecorder()
	store, err := otelstore.Wrap(memory.NewStore(),
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
		sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, store: store, reader: reader, spans: spans}
}

func (f *fixture) metric(name string) metricdata.Aggregation {
	f.t.Helper()
	var rm metricdata.ResourceMetrics
	if err := f.reader.Collect(context.Background(), &rm); err != nil {
		f.t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m.Data
			}
		}
	}
	return nil
}

// events returns the recon.events counter as "source/status" -> count.
func (f *fixture) events() map[string]int64 {
	f.t.Helper()
	out := map[string]int64{}
	sum, ok := f.metric("recon.events").(metricdata.Sum[int64])
	if !ok {
		return out
	}
	for _, p := range sum.DataPoints {
		source, _ := p.Attributes.Value(attribute.Key("source"))
		status, _ := p.Attributes.Value(attribute.Key("status"))
		out[source.AsString()+"/"+status.AsString()] = p.Value
	}
	return out
}

func wantCounts(t *testing.T, got, want map[string]int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("recon.events = %v, want %v", got, want)
		return
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("recon.events = %v, want %v", got, want)
			return
		}
	}
}

// The decorator must not change what the store does.
func TestContractStillHolds(t *testing.T) {
	storetest.Run(t, func(t *testing.T) port.Store { return newFixture(t).store })
}

func TestEventCountersAndDelay(t *testing.T) {
	f := newFixture(t)
	now := t0.Add(10 * time.Minute)
	engine := matching.New(f.store, matching.DefaultConfig(), func() time.Time { return now }, nil)
	handle := func(e domain.Event) {
		t.Helper()
		if err := engine.Handle(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}

	// A pair that matches: the chain event occurred 10 minutes before
	// the match, the ledger entry 4.
	handle(ev(domain.SourceChain, "tx_a:0", 100, "tx_a", t0))
	handle(ev(domain.SourceLedger, "L1", 100, "tx_a", t0.Add(6*time.Minute)))
	// A redelivery.
	handle(ev(domain.SourceLedger, "L1", 100, "tx_a", t0.Add(6*time.Minute)))
	// A pair whose amounts differ.
	handle(ev(domain.SourceLedger, "L2", 100, "tx_b", t0))
	handle(ev(domain.SourceChain, "tx_b:0", 90, "tx_b", t0))
	// An event that stays alone.
	handle(ev(domain.SourceChain, "tx_c:0", 5, "tx_c", t0))

	wantCounts(t, f.events(), map[string]int64{
		"chain/stored": 3, "ledger/stored": 2, "ledger/duplicate": 1,
		"chain/matched": 1, "ledger/matched": 1,
		"chain/mismatched": 1, "ledger/mismatched": 1,
	})

	hist, ok := f.metric("recon.match.delay").(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("recon.match.delay = %T, want a histogram", f.metric("recon.match.delay"))
	}
	got := map[string]float64{}
	for _, p := range hist.DataPoints {
		source, _ := p.Attributes.Value(attribute.Key("source"))
		if p.Count != 1 {
			t.Errorf("%s: %d delays recorded, want 1", source.AsString(), p.Count)
		}
		got[source.AsString()] = p.Sum
	}
	if len(got) != 2 || got["chain"] != 600 || got["ledger"] != 240 {
		t.Errorf("match delay in seconds = %v, want chain 600, ledger 240", got)
	}
}

// What a failed transaction did is not reported: it changed nothing.
func TestFailedTransactionReportsNothing(t *testing.T) {
	f := newFixture(t)
	boom := errors.New("boom")
	err := f.store.WithTx(context.Background(), func(ctx context.Context, tx port.Tx) error {
		if _, err := tx.InsertEvent(ctx, ev(domain.SourceChain, "tx:0", 1, "tx", t0)); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTx = %v, want %v", err, boom)
	}
	wantCounts(t, f.events(), map[string]int64{})

	spans := f.spans.Ended()
	if len(spans) != 1 || spans[0].Name() != "store.transaction" || spans[0].Status().Code != codes.Error {
		t.Fatalf("spans = %+v, want one failed store.transaction", spans)
	}
}

func TestOneSpanPerTransaction(t *testing.T) {
	f := newFixture(t)
	engine := matching.New(f.store, matching.DefaultConfig(), nil, nil)
	for _, e := range []domain.Event{ev(domain.SourceChain, "tx:0", 1, "tx", t0), ev(domain.SourceLedger, "L1", 1, "tx", t0)} {
		if err := engine.Handle(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}
	spans := f.spans.Ended()
	if len(spans) != 2 {
		t.Fatalf("%d spans, want 2", len(spans))
	}
	for _, s := range spans {
		if s.Name() != "store.transaction" || s.Status().Code == codes.Error {
			t.Errorf("span %s, status %v", s.Name(), s.Status())
		}
	}
}

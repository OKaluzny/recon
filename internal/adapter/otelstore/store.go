// Package otelstore decorates a port.Store with OpenTelemetry metrics
// and a span per transaction. The matching engine does not know it is
// measured: it gets a port.Store like any other (docs/adr/0008).
package otelstore

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

const scope = "github.com/OKaluzny/recon/internal/adapter/otelstore"

// Statuses of the recon.events counter. The first two say what happened
// to a delivery; the last two say an event left the open state.
const (
	statusStored     = "stored"
	statusDuplicate  = "duplicate"
	statusMatched    = string(domain.StatusMatched)
	statusMismatched = string(domain.StatusMismatched)
)

// Store is a port.Store that reports what passes through it.
type Store struct {
	port.Store
	tracer trace.Tracer
	events metric.Int64Counter
	delay  metric.Float64Histogram
}

var _ port.Store = (*Store)(nil)

// Wrap decorates store. Nil providers mean the global ones.
func Wrap(store port.Store, mp metric.MeterProvider, tp trace.TracerProvider) (*Store, error) {
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	meter := mp.Meter(scope)
	events, err := meter.Int64Counter("recon.events",
		metric.WithUnit("{event}"),
		metric.WithDescription("Events by source and by what happened to them: stored, duplicate (a redelivery), matched, mismatched."))
	if err != nil {
		return nil, err
	}
	delay, err := meter.Float64Histogram("recon.match.delay",
		metric.WithUnit("s"),
		metric.WithDescription("Time from an event's occurred_at to the moment it was matched, by source."),
		// From seconds (both sides arrive together) to days (a late bank statement).
		metric.WithExplicitBucketBoundaries(1, 5, 15, 60, 300, 900, 3600, 4*3600, 24*3600, 3*24*3600))
	if err != nil {
		return nil, err
	}
	return &Store{Store: store, tracer: tp.Tracer(scope), events: events, delay: delay}, nil
}

// WithTx runs the transaction inside a span and reports its counts only
// when it committed: a rolled-back transaction changed nothing.
func (s *Store) WithTx(ctx context.Context, fn func(context.Context, port.Tx) error) error {
	ctx, span := s.tracer.Start(ctx, "store.transaction", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	rec := &recorder{seen: map[string]domain.Event{}}
	err := s.Store.WithTx(ctx, func(ctx context.Context, tx port.Tx) error {
		return fn(ctx, &measuredTx{Tx: tx, rec: rec})
	})
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "transaction failed")
		return err
	}
	for key, n := range rec.counts {
		s.events.Add(ctx, n, metric.WithAttributes(
			attribute.String("source", key.source), attribute.String("status", key.status)))
	}
	for _, d := range rec.delays {
		s.delay.Record(ctx, d.seconds, metric.WithAttributes(attribute.String("source", d.source)))
	}
	return nil
}

type countKey struct{ source, status string }

type delay struct {
	source  string
	seconds float64
}

// recorder collects what one transaction did, to be reported on commit.
type recorder struct {
	counts map[countKey]int64
	delays []delay
	// seen holds the events the transaction touched, so that SaveMatch,
	// which gets only IDs, can tell when its two events occurred.
	seen map[string]domain.Event
}

func (r *recorder) count(source, status string) {
	if r.counts == nil {
		r.counts = map[countKey]int64{}
	}
	r.counts[countKey{source, status}]++
}

func (r *recorder) remember(events ...domain.Event) {
	for _, e := range events {
		r.seen[e.ID] = e
	}
}

// sourceOf reads the source out of an event ID ("<source>:<external_id>").
func sourceOf(eventID string) string {
	source, _, _ := strings.Cut(eventID, ":")
	return source
}

type measuredTx struct {
	port.Tx
	rec *recorder
}

func (t *measuredTx) InsertEvent(ctx context.Context, e domain.Event) (bool, error) {
	inserted, err := t.Tx.InsertEvent(ctx, e)
	if err != nil {
		return inserted, err
	}
	if inserted {
		t.rec.count(string(e.Source), statusStored)
		t.rec.remember(e)
	} else {
		t.rec.count(string(e.Source), statusDuplicate)
	}
	return inserted, nil
}

func (t *measuredTx) OpenByRef(ctx context.Context, sources []domain.Source, asset, ref string, dir domain.Direction) ([]domain.Event, error) {
	out, err := t.Tx.OpenByRef(ctx, sources, asset, ref, dir)
	t.rec.remember(out...)
	return out, err
}

func (t *measuredTx) OpenByAmount(ctx context.Context, q port.CandidateQuery) ([]domain.Event, error) {
	out, err := t.Tx.OpenByAmount(ctx, q)
	t.rec.remember(out...)
	return out, err
}

func (t *measuredTx) SaveMatch(ctx context.Context, m domain.Match) error {
	if err := t.Tx.SaveMatch(ctx, m); err != nil {
		return err
	}
	for _, id := range []string{m.LedgerID, m.ExternalID} {
		t.rec.count(sourceOf(id), statusMatched)
		if e, ok := t.rec.seen[id]; ok {
			// An event dated after its match (clock skew between systems)
			// waited no time.
			t.rec.delays = append(t.rec.delays, delay{string(e.Source), max(m.MatchedAt.Sub(e.OccurredAt).Seconds(), 0)})
		}
	}
	return nil
}

func (t *measuredTx) SaveBreak(ctx context.Context, b domain.Break) error {
	if err := t.Tx.SaveBreak(ctx, b); err != nil {
		return err
	}
	if b.Kind == domain.BreakAmountMismatch {
		for _, id := range b.EventIDs {
			t.rec.count(sourceOf(id), statusMismatched)
		}
	}
	return nil
}

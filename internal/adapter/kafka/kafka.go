// Package kafka implements port.Publisher and port.Consumer on Apache
// Kafka with the franz-go client.
//
// Delivery is at least once: offsets are committed only after the handler
// has returned nil for every record of a poll. A crash or a rebalance in
// between redelivers records, which the matching engine ignores because
// event IDs are idempotency keys (docs/adr/0004).
package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

// Publisher produces canonical events to one topic.
type Publisher struct{ cl *kgo.Client }

var _ port.Publisher = (*Publisher)(nil)

// NewPublisher connects a producer. The client is idempotent by default
// and waits for all in-sync replicas.
func NewPublisher(brokers []string, topic string) (*Publisher, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka producer: %w", err)
	}
	return &Publisher{cl: cl}, nil
}

// Publish sends one event and waits for the broker to acknowledge it.
// The record key is the partition key of the event, so events that can
// match each other stay in one partition and in order (docs/adr/0005).
func (p *Publisher) Publish(ctx context.Context, e domain.Event) error {
	value, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode event %s: %w", e.ID, err)
	}
	rec := &kgo.Record{Key: []byte(e.PartitionKey()), Value: value}
	ctx, span := otel.Tracer(scope).Start(ctx, "publish event", trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), attribute.String("recon.event.id", e.ID)))
	defer span.End()
	// The trace continues in the matcher: the context travels in the
	// record headers.
	otel.GetTextMapPropagator().Inject(ctx, headers{rec})
	if err := p.cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
		return err
	}
	return nil
}

const scope = "github.com/OKaluzny/recon/internal/adapter/kafka"

// headers lets the trace propagator read and write record headers.
type headers struct{ rec *kgo.Record }

func (h headers) Get(key string) string {
	for _, kv := range h.rec.Headers {
		if kv.Key == key {
			return string(kv.Value)
		}
	}
	return ""
}

func (h headers) Set(key, value string) {
	for i, kv := range h.rec.Headers {
		if kv.Key == key {
			h.rec.Headers[i].Value = []byte(value)
			return
		}
	}
	h.rec.Headers = append(h.rec.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (h headers) Keys() []string {
	keys := make([]string, len(h.rec.Headers))
	for i, kv := range h.rec.Headers {
		keys[i] = kv.Key
	}
	return keys
}

// Close flushes and closes the client.
func (p *Publisher) Close() { p.cl.Close() }

// Consumer reads canonical events from one topic as a member of a
// consumer group.
type Consumer struct {
	cl    *kgo.Client
	log   *slog.Logger
	group string
}

var _ port.Consumer = (*Consumer)(nil)

// NewConsumer joins the group. A new group starts from the beginning of
// the topic, so no event is skipped.
func NewConsumer(brokers []string, topic, group string, log *slog.Logger) (*Consumer, error) {
	if log == nil {
		log = slog.Default()
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	return &Consumer{cl: cl, log: log, group: group}, nil
}

// commitTimeout bounds the commit of a finished poll during shutdown.
const commitTimeout = 10 * time.Second

// Run polls until ctx is cancelled or the handler fails. It returns nil
// on a clean shutdown. A shutdown in the middle of a poll stops before
// the next record without committing, so the rest is delivered again; a
// poll that was handled completely is committed even if ctx is cancelled
// meanwhile.
func (c *Consumer) Run(ctx context.Context, h port.Handler) error {
	for {
		fetches := c.cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		var fetchErr error
		fetches.EachError(func(topic string, partition int32, err error) {
			if fetchErr == nil {
				fetchErr = fmt.Errorf("fetch %s[%d]: %w", topic, partition, err)
			}
		})
		if fetchErr != nil {
			return fetchErr
		}
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			var ev domain.Event
			if err := json.Unmarshal(rec.Value, &ev); err != nil {
				// A record that is not valid JSON never will be.
				// Skip it instead of blocking the partition.
				c.log.ErrorContext(ctx, "undecodable record skipped",
					"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "err", err)
				continue
			}
			if ctx.Err() != nil {
				return nil
			}
			if err := c.handle(ctx, rec, ev, h); err != nil {
				if ctx.Err() != nil {
					return nil // the shutdown interrupted the handler
				}
				return fmt.Errorf("handle %s (%s[%d]@%d): %w", ev.ID, rec.Topic, rec.Partition, rec.Offset, err)
			}
		}
		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		err := c.cl.CommitUncommittedOffsets(commitCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("commit offsets: %w", err)
		}
	}
}

// handle runs the handler inside a span that continues the trace of
// the publisher. The span covers everything the handler does for the
// record, down to the commit of its database transaction.
func (c *Consumer) handle(ctx context.Context, rec *kgo.Record, ev domain.Event, h port.Handler) error {
	ctx = otel.GetTextMapPropagator().Extract(ctx, headers{rec})
	ctx, span := otel.Tracer(scope).Start(ctx, "process event", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.Int64("messaging.destination.partition.id", int64(rec.Partition)),
			attribute.Int64("messaging.kafka.offset", rec.Offset),
			attribute.String("recon.event.id", ev.ID),
		))
	defer span.End()
	if err := h(ctx, ev); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "handler failed")
		return err
	}
	return nil
}

// lagTimeout bounds one lag query, so that a slow broker cannot hold up
// the export of every other metric.
const lagTimeout = 5 * time.Second

// RegisterMetrics reports the lag of the consumer group per partition
// as recon.kafka.consumer.lag: how many records were published and not
// yet committed. It asks the broker on every collection, so the figure
// stays true when the consumer itself is stuck, which is when it
// matters. A nil provider means the global one.
func (c *Consumer) RegisterMetrics(mp metric.MeterProvider) error {
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	admin := kadm.NewClient(c.cl)
	_, err := mp.Meter(scope).Int64ObservableGauge("recon.kafka.consumer.lag",
		metric.WithUnit("{record}"),
		metric.WithDescription("Records published to a partition and not yet committed by the consumer group."),
		metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
			ctx, cancel := context.WithTimeout(ctx, lagTimeout)
			defer cancel()
			lags, err := admin.Lag(ctx, c.group)
			if err != nil {
				return fmt.Errorf("consumer lag: %w", err)
			}
			described, ok := lags[c.group]
			if !ok {
				return nil
			}
			if err := described.Error(); err != nil {
				return fmt.Errorf("consumer lag: %w", err)
			}
			for _, l := range described.Lag.Sorted() {
				if l.Err != nil {
					continue
				}
				o.Observe(l.Lag, metric.WithAttributes(
					attribute.String("group", c.group),
					attribute.String("topic", l.Topic),
					attribute.Int64("partition", int64(l.Partition))))
			}
			return nil
		}))
	return err
}

// Close leaves the group and closes the client.
func (c *Consumer) Close() { c.cl.Close() }

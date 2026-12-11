//go:build integration

// Integration tests: they start a Kafka broker in Docker
// (testcontainers-go). Run them with `make test-integration`.
package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/OKaluzny/recon/internal/adapter/kafka"
	"github.com/OKaluzny/recon/internal/domain"
)

// The image deploy/docker-compose.yml runs, configured the same way.
const image = "apache/kafka:4.3.2"

var (
	broker    *testcontainers.DockerContainer
	bootstrap []string
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// A broker tells clients where to reach it, so the host port has to
	// be known before the container starts.
	port, err := freePort()
	if err != nil {
		log.Printf("free port: %v", err)
		return 1
	}
	broker, err = testcontainers.Run(ctx, image,
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093",
			"KAFKA_ADVERTISED_LISTENERS":                     fmt.Sprintf("INTERNAL://localhost:19092,EXTERNAL://localhost:%d", port),
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "INTERNAL",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
		}),
		testcontainers.WithExposedPorts("9092/tcp"),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort("9092/tcp"): {{HostPort: strconv.Itoa(port)}},
			}
		}),
		testcontainers.WithWaitStrategy(wait.ForLog("Kafka Server started")),
	)
	defer func() {
		if err := testcontainers.TerminateContainer(broker); err != nil {
			log.Printf("terminate kafka: %v", err)
		}
	}()
	if err != nil {
		log.Printf("start kafka: %v", err)
		return 1
	}
	bootstrap = []string{fmt.Sprintf("localhost:%d", port)}
	return m.Run()
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// newTopic creates a topic named after the test, with the partition
// count of the real one, and returns its name.
func newTopic(t *testing.T) string {
	t.Helper()
	topic := "recon.test." + strings.NewReplacer("/", ".", "_", "-").Replace(t.Name())
	code, out, err := broker.Exec(context.Background(), []string{
		"/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server=localhost:19092",
		"--create", "--topic=" + topic, "--partitions=6", "--replication-factor=1",
	})
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if code != 0 {
		b, _ := io.ReadAll(out)
		t.Fatalf("create topic: exit %d: %s", code, b)
	}
	return topic
}

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func ev(id, asset, network string, amount int64) domain.Event {
	e := domain.Event{Source: domain.SourceChain, ExternalID: id, Asset: asset, Network: network,
		Amount: domain.NewAmount(amount), Direction: domain.DirectionIn, Ref: id, OccurredAt: t0}
	e.Normalize()
	return e
}

func publish(t *testing.T, topic string, events ...domain.Event) {
	t.Helper()
	pub, err := kafka.NewPublisher(bootstrap, topic)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	for _, e := range events {
		if err := pub.Publish(context.Background(), e); err != nil {
			t.Fatalf("publish %s: %v", e.ID, err)
		}
	}
}

// consume runs a consumer of the group until the handler has seen want
// events or the timeout passes, then shuts it down cleanly. It returns
// the IDs the handler saw and the error of Run. handle may be nil.
func consume(t *testing.T, topic, group string, want int, handle func(domain.Event) error) ([]string, error) {
	t.Helper()
	c, err := kafka.NewConsumer(bootstrap, topic, group, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var (
		mu   sync.Mutex
		seen []string
	)
	enough := make(chan struct{})
	runErr := make(chan error, 1)
	go func() {
		runErr <- c.Run(ctx, func(_ context.Context, e domain.Event) error {
			mu.Lock()
			seen = append(seen, e.ID)
			n := len(seen)
			mu.Unlock()
			if n == want {
				defer close(enough)
			}
			if handle != nil {
				return handle(e)
			}
			return nil
		})
	}()

	select {
	case err = <-runErr: // the handler failed, or the timeout passed
	case <-enough:
		// Let Run finish the poll and commit before asking it to stop.
		select {
		case err = <-runErr:
		case <-time.After(2 * time.Second):
			cancel()
			err = <-runErr
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) < want {
		t.Fatalf("handler saw %d events %v, want %d (Run: %v)", len(seen), seen, want, err)
	}
	return seen, err
}

// The handler sees exactly what was published, and a shutdown during
// handling is clean.
func TestPublishConsumeRoundTrip(t *testing.T) {
	topic := newTopic(t)
	amount, err := domain.ParseAmount("115792089237316195423570985008687907853269984665640564039457584007913129639935")
	if err != nil {
		t.Fatal(err)
	}
	want := domain.Event{Source: domain.SourceLedger, ExternalID: "L1", Account: "acc-1", Asset: "USDT",
		Network: "ethereum", Amount: amount, Direction: domain.DirectionOut, Ref: "0xabc", OccurredAt: t0}
	want.Normalize()
	publish(t, topic, want)

	c, err := kafka.NewConsumer(bootstrap, topic, "roundtrip", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var got domain.Event
	err = c.Run(ctx, func(_ context.Context, e domain.Event) error {
		got = e
		cancel()
		return nil
	})
	if err != nil {
		t.Errorf("Run after cancel = %v, want nil", err)
	}
	if got.Amount.Cmp(want.Amount) != 0 || !got.OccurredAt.Equal(want.OccurredAt) {
		t.Errorf("amount, time = %s, %v; want %s, %v", got.Amount, got.OccurredAt, want.Amount, want.OccurredAt)
	}
	got.Amount, got.OccurredAt = want.Amount, want.OccurredAt
	if got != want {
		t.Errorf("event = %+v, want %+v", got, want)
	}

	// The shutdown arrived while the event was being handled. It was
	// handled completely, so its offset is committed all the same: the
	// next consumer of the group starts after it.
	next := ev("next", "USDT", "ethereum", 1)
	publish(t, topic, next)
	seen, err := consume(t, topic, "roundtrip", 1, nil)
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if len(seen) != 1 || seen[0] != next.ID {
		t.Errorf("second run saw %v, want only %s", seen, next.ID)
	}
}

// Events that can pair share a key, so they arrive in the order they
// were published even though the topic has several partitions.
func TestOrderWithinPartitionKey(t *testing.T) {
	topic := newTopic(t)
	var events []domain.Event
	var want []string
	for i := range 40 {
		e := ev(fmt.Sprintf("tron-%02d", i), "USDT", "tron", 100)
		events = append(events, e, ev(fmt.Sprintf("eth-%02d", i), "USDT", "ethereum", 100),
			ev(fmt.Sprintf("btc-%02d", i), "BTC", "bitcoin", 100))
		want = append(want, e.ID)
	}
	publish(t, topic, events...)

	seen, err := consume(t, topic, "order", len(events), nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	var tron []string
	for _, id := range seen {
		if strings.HasPrefix(id, "chain:tron-") {
			tron = append(tron, id)
		}
	}
	if strings.Join(tron, ",") != strings.Join(want, ",") {
		t.Errorf("USDT|tron events arrived as %v, want %v", tron, want)
	}

	// The key itself, read without the adapter.
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	partitions := map[string]int32{}
	for n := 0; n < len(events) && ctx.Err() == nil; {
		cl.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			n++
			key := string(r.Key)
			if p, ok := partitions[key]; ok && p != r.Partition {
				t.Errorf("key %q is in partitions %d and %d", key, p, r.Partition)
			}
			partitions[key] = r.Partition
		})
	}
	for _, key := range []string{"USDT|tron", "USDT|ethereum", "BTC|bitcoin"} {
		if _, ok := partitions[key]; !ok {
			t.Errorf("no record with key %q; keys seen: %v", key, partitions)
		}
	}
}

// A record that is not an event is skipped, and what follows it in the
// same partition is still delivered.
func TestUndecodableRecordIsSkipped(t *testing.T) {
	topic := newTopic(t)
	good := ev("good", "USDT", "tron", 100)

	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap...), kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for _, value := range []string{`not json`, `{"amount": 12.5}`} {
		rec := &kgo.Record{Key: []byte(good.PartitionKey()), Value: []byte(value)}
		if err := cl.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	publish(t, topic, good)

	seen, err := consume(t, topic, "skip", 1, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(seen) != 1 || seen[0] != good.ID {
		t.Errorf("handler saw %v, want only %s", seen, good.ID)
	}
}

// At least once: when the handler fails, Run stops without committing
// and the next consumer of the group gets the same event again. After a
// success the offset is committed and the event is not delivered again.
func TestHandlerErrorRedelivers(t *testing.T) {
	topic := newTopic(t)
	first := ev("first", "USDT", "tron", 100)
	publish(t, topic, first)

	boom := errors.New("database is down")
	seen, err := consume(t, topic, "redeliver", 1, func(domain.Event) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want it to wrap %v", err, boom)
	}
	if seen[0] != first.ID {
		t.Fatalf("first run saw %v", seen)
	}

	seen, err = consume(t, topic, "redeliver", 1, nil)
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if seen[0] != first.ID {
		t.Fatalf("second run saw %v, want the redelivered %s", seen, first.ID)
	}

	second := ev("second", "USDT", "tron", 100)
	publish(t, topic, second)
	seen, err = consume(t, topic, "redeliver", 1, nil)
	if err != nil {
		t.Fatalf("third run: %v", err)
	}
	if len(seen) != 1 || seen[0] != second.ID {
		t.Errorf("third run saw %v, want only %s: the committed event came back", seen, second.ID)
	}
}

// The matcher continues the trace the publisher started: one trace from
// "publish event" to the handler.
func TestTraceCrossesTheBus(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})

	topic := newTopic(t)
	e := ev("traced", "USDT", "tron", 100)
	publish(t, topic, e)

	c, err := kafka.NewConsumer(bootstrap, topic, "trace", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var handlerSpan trace.SpanContext
	if err := c.Run(ctx, func(ctx context.Context, _ domain.Event) error {
		handlerSpan = trace.SpanContextFromContext(ctx)
		cancel()
		return nil
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	var produce, process sdktrace.ReadOnlySpan
	for _, s := range spans.Ended() {
		switch s.Name() {
		case "publish event":
			produce = s
		case "process event":
			process = s
		}
	}
	if produce == nil || process == nil {
		t.Fatalf("spans = %v, want publish event and process event", spans.Ended())
	}
	if process.SpanContext().TraceID() != produce.SpanContext().TraceID() {
		t.Error("the consumer started a new trace instead of continuing the publisher's")
	}
	if process.Parent().SpanID() != produce.SpanContext().SpanID() {
		t.Error("process event is not a child of publish event")
	}
	// The handler runs inside the span, so its database work joins the trace.
	if handlerSpan.SpanID() != process.SpanContext().SpanID() {
		t.Error("the handler did not receive the span of its record")
	}
	want := map[attribute.Key]string{"messaging.destination.name": topic, "recon.event.id": e.ID}
	for _, kv := range process.Attributes() {
		if w, ok := want[kv.Key]; ok && kv.Value.AsString() == w {
			delete(want, kv.Key)
		}
	}
	if len(want) != 0 {
		t.Errorf("process event lacks attributes %v; has %v", want, process.Attributes())
	}
}

// Lag is what was published and not committed. It is asked from the
// broker, so it is true for a group whose consumer is not polling.
func TestConsumerLagMetric(t *testing.T) {
	topic := newTopic(t)
	var events []domain.Event
	for i := range 5 {
		events = append(events, ev(fmt.Sprintf("lag-%d", i), "USDT", "tron", 100))
	}
	publish(t, topic, events...)
	if _, err := consume(t, topic, "lag", len(events), nil); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// A member of the group that does not poll: a stuck matcher.
	stuck, err := kafka.NewConsumer(bootstrap, topic, "lag", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stuck.Close()
	reader := sdkmetric.NewManualReader()
	if err := stuck.RegisterMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))); err != nil {
		t.Fatal(err)
	}
	lag := func() (total int64, points int) {
		t.Helper()
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name != "recon.kafka.consumer.lag" {
					continue
				}
				for _, p := range m.Data.(metricdata.Gauge[int64]).DataPoints {
					if v, _ := p.Attributes.Value("topic"); v.AsString() != topic {
						t.Errorf("lag reported for topic %q", v.AsString())
					}
					if v, _ := p.Attributes.Value("group"); v.AsString() != "lag" {
						t.Errorf("lag reported for group %q", v.AsString())
					}
					total += p.Value
					points++
				}
			}
		}
		return total, points
	}

	if total, points := lag(); total != 0 || points == 0 {
		t.Errorf("after everything was handled: lag %d over %d partitions, want 0 over at least one", total, points)
	}
	publish(t, topic, ev("lag-late-1", "USDT", "tron", 1), ev("lag-late-2", "USDT", "ethereum", 1))
	if total, _ := lag(); total != 2 {
		t.Errorf("after two more records: lag %d, want 2", total)
	}
}

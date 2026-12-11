//go:build integration

// Integration tests: they start PostgreSQL in Docker (testcontainers-go)
// and apply the real migrations. Run them with `make test-integration`.
package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/OKaluzny/recon/internal/adapter/postgres"
	"github.com/OKaluzny/recon/internal/adapter/storetest"
	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/matching"
	"github.com/OKaluzny/recon/internal/port"
)

// The image deploy/docker-compose.yml runs.
const image = "postgres:18"

var dsn string

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	ctr, err := testcontainers.Run(ctx, image,
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_USER": "recon", "POSTGRES_PASSWORD": "recon", "POSTGRES_DB": "recon",
		}),
		testcontainers.WithExposedPorts("5432/tcp"),
		// The image starts the server twice: once to initialise, once for real.
		testcontainers.WithWaitStrategy(wait.ForAll(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
			wait.ForListeningPort("5432/tcp"),
		)),
	)
	defer func() {
		if err := testcontainers.TerminateContainer(ctr); err != nil {
			log.Printf("terminate postgres: %v", err)
		}
	}()
	if err != nil {
		log.Printf("start postgres: %v", err)
		return 1
	}
	endpoint, err := ctr.PortEndpoint(ctx, "5432/tcp", "")
	if err != nil {
		log.Printf("postgres endpoint: %v", err)
		return 1
	}
	dsn = "postgres://recon:recon@" + endpoint + "/recon?sslmode=disable"
	if err := migrate(ctx, dsn); err != nil {
		log.Printf("migrate: %v", err)
		return 1
	}
	return m.Run()
}

// migrate applies the "Up" part of every file in /migrations, in order.
// The files are in goose format; the tests need only the forward half.
func migrate(ctx context.Context, dsn string) error {
	files, err := filepath.Glob(filepath.Join("..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return errors.New("no migration files found")
	}
	sort.Strings(files)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		up, _, _ := strings.Cut(string(b), "-- +goose Down")
		if _, err := conn.Exec(ctx, up); err != nil {
			return fmt.Errorf("%s: %w", filepath.Base(f), err)
		}
	}
	return nil
}

// newStore returns a store over empty tables.
func newStore(t *testing.T) port.Store { return newPostgres(t) }

func newPostgres(t *testing.T) *postgres.Store {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, `TRUNCATE events, matches, breaks, ingest_cursors, balance_snapshots, balance_components`); err != nil {
		t.Fatal(err)
	}
	s, err := postgres.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func ev(source domain.Source, id string, amount int64, ref string) domain.Event {
	e := domain.Event{Source: source, ExternalID: id, Asset: "USDT", Network: "tron",
		Amount: domain.NewAmount(amount), Direction: domain.DirectionIn, Ref: ref, OccurredAt: t0}
	e.Normalize()
	return e
}

func stats(t *testing.T, s port.Store) domain.Stats {
	t.Helper()
	st, err := s.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestStoreContract(t *testing.T) {
	storetest.Run(t, newStore)
}

func TestBalanceContract(t *testing.T) {
	storetest.RunBalances(t, func(t *testing.T) storetest.BalanceStore { return newPostgres(t) })
}

func TestCursorContract(t *testing.T) {
	storetest.RunCursors(t, func(t *testing.T) port.CursorStore { return newPostgres(t) })
}

// The memory store cannot roll back, so this is checked here only.
func TestWithTxRollsBackOnError(t *testing.T) {
	s := newStore(t)
	ledger, chain := ev(domain.SourceLedger, "L1", 100, "tx"), ev(domain.SourceChain, "tx:0", 100, "tx")
	boom := errors.New("boom")
	err := s.WithTx(context.Background(), func(ctx context.Context, tx port.Tx) error {
		for _, e := range []domain.Event{ledger, chain} {
			if _, err := tx.InsertEvent(ctx, e); err != nil {
				return err
			}
		}
		if err := tx.SaveMatch(ctx, domain.Match{ID: "m", LedgerID: ledger.ID, ExternalID: chain.ID,
			Rule: domain.RuleExactRef, MatchedAt: t0}); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTx error = %v, want %v", err, boom)
	}
	if st := stats(t, s); len(st.Events) != 0 || st.Matches != 0 {
		t.Errorf("after rollback: %+v, want nothing stored", st)
	}
}

// The schema is the last line of defence for the money rule of ADR 0003 and for
// "an event is in at most one match".
func TestSchemaConstraints(t *testing.T) {
	s := newStore(t)
	bad := ev(domain.SourceChain, "zero", 0, "")
	err := s.WithTx(context.Background(), func(ctx context.Context, tx port.Tx) error {
		_, err := tx.InsertEvent(ctx, bad)
		return err
	})
	if err == nil {
		t.Error("an event with amount 0 was stored")
	}
}

// Many deliveries of the same event at once, as after a consumer group
// rebalance: exactly one is stored, the others wait and become no-ops.
func TestConcurrentRedelivery(t *testing.T) {
	s := newStore(t)
	engine := matching.New(s, matching.DefaultConfig(), nil, nil)
	ledger, chain := ev(domain.SourceLedger, "L1", 100, "tx"), ev(domain.SourceChain, "tx:0", 100, "tx")
	if err := engine.Handle(context.Background(), ledger); err != nil {
		t.Fatal(err)
	}

	const deliveries = 16
	start := make(chan struct{})
	errs := make(chan error, deliveries)
	var wg sync.WaitGroup
	for range deliveries {
		wg.Go(func() {
			<-start
			errs <- engine.Handle(context.Background(), chain)
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("Handle: %v", err)
		}
	}
	st := stats(t, s)
	if st.Matches != 1 || st.Events[domain.StatusMatched] != 2 || len(st.Events) != 1 {
		t.Errorf("stats = %+v, want exactly one match of two events", st)
	}
}

// Two matcher instances handle the two halves of the same transfer at
// the same moment, which the shared partition key prevents in production
// (docs/adr/0005). The database alone guarantees the first half of that
// ADR: no event is lost and none is matched twice. It does not guarantee
// the pair is found: under read committed each transaction can miss the
// other's uncommitted insert and leave both events open.
func TestConcurrentHalvesOfOnePair(t *testing.T) {
	s := newStore(t)
	engine := matching.New(s, matching.DefaultConfig(), nil, nil)

	const pairs = 50
	start := make(chan struct{})
	errs := make(chan error, 2*pairs)
	var wg sync.WaitGroup
	for i := range pairs {
		ref := fmt.Sprintf("tx%d", i)
		for _, e := range []domain.Event{
			ev(domain.SourceLedger, fmt.Sprintf("L%d", i), 100, ref),
			ev(domain.SourceChain, ref+":0", 100, ref),
		} {
			wg.Go(func() {
				<-start
				errs <- engine.Handle(context.Background(), e)
			})
		}
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("Handle: %v", err)
		}
	}

	st := stats(t, s)
	matched, open := st.Events[domain.StatusMatched], st.Events[domain.StatusOpen]
	if matched+open != 2*pairs || matched != 2*st.Matches {
		t.Fatalf("stats = %+v: an event was lost or matched twice", st)
	}
	// Not an assertion: how often the race is lost without the shared key.
	// If the key is ever split, this number has to become zero first.
	t.Logf("%d of %d pairs stayed open on both sides", pairs-st.Matches, pairs)
}

// The gauges show the present state, zeros included.
func TestOpenGauges(t *testing.T) {
	s := newPostgres(t)
	reader := sdkmetric.NewManualReader()
	if err := s.RegisterMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))); err != nil {
		t.Fatal(err)
	}
	gauges := func() map[string]int64 {
		t.Helper()
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		out := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				for _, p := range m.Data.(metricdata.Gauge[int64]).DataPoints {
					for _, kv := range p.Attributes.ToSlice() {
						out[m.Name+"/"+kv.Value.AsString()] = p.Value
					}
				}
			}
		}
		return out
	}
	check := func(when string, want map[string]int64) {
		t.Helper()
		got := gauges()
		for k, v := range want {
			if n, ok := got[k]; !ok || n != v {
				t.Errorf("%s: %s = %d (reported: %v), want %d", when, k, n, ok, v)
			}
		}
	}

	check("empty store", map[string]int64{
		"recon.breaks.open/missing_counterpart": 0, "recon.breaks.open/amount_mismatch": 0,
		"recon.breaks.open/balance_mismatch": 0,
		"recon.events.open/chain":            0, "recon.events.open/ledger": 0, "recon.events.open/bank": 0,
	})

	now := t0.Add(2 * time.Hour)
	engine := matching.New(s, matching.DefaultConfig(), func() time.Time { return now }, nil)
	ctx := context.Background()
	for _, e := range []domain.Event{
		ev(domain.SourceChain, "alone:0", 5, "alone"),
		ev(domain.SourceLedger, "L1", 100, "tx"), ev(domain.SourceChain, "tx:0", 90, "tx"),
	} {
		if err := engine.Handle(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	check("one lone event, one mismatched pair", map[string]int64{
		"recon.breaks.open/missing_counterpart": 1, "recon.breaks.open/amount_mismatch": 1,
		"recon.events.open/chain": 1, "recon.events.open/ledger": 0,
	})

	// The counterpart arrives: the break is resolved and the gauge falls
	// back to zero instead of keeping its last value.
	if err := engine.Handle(ctx, ev(domain.SourceLedger, "L2", 5, "alone")); err != nil {
		t.Fatal(err)
	}
	check("after the late counterpart", map[string]int64{
		"recon.breaks.open/missing_counterpart": 0, "recon.breaks.open/amount_mismatch": 1,
		"recon.events.open/chain": 0,
	})
}

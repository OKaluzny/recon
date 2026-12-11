// Package postgres implements port.Store on PostgreSQL with pgx.
// The schema lives in /migrations.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

// Store is a port.Store backed by a connection pool.
type Store struct{ pool *pgxpool.Pool }

var (
	_ port.Store        = (*Store)(nil)
	_ port.CursorStore  = (*Store)(nil)
	_ port.BalanceStore = (*Store)(nil)
)

// New opens the pool and checks the connection.
func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }
func (s *Store) Close()                         { s.pool.Close() }

// WithTx runs fn in one database transaction: commit when fn returns nil,
// roll back otherwise.
func (s *Store) WithTx(ctx context.Context, fn func(context.Context, port.Tx) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(t pgx.Tx) error {
		return fn(ctx, &tx{t})
	})
}

const eventCols = `id, version, source, external_id, account, asset, network, amount::text, direction, ref, occurred_at`

func scanEvents(rows pgx.Rows) ([]domain.Event, error) {
	defer rows.Close()
	var out []domain.Event
	for rows.Next() {
		var (
			e                   domain.Event
			source, amount, dir string
		)
		if err := rows.Scan(&e.ID, &e.Version, &source, &e.ExternalID, &e.Account, &e.Asset,
			&e.Network, &amount, &dir, &e.Ref, &e.OccurredAt); err != nil {
			return nil, err
		}
		a, err := domain.ParseAmount(amount)
		if err != nil {
			return nil, err
		}
		e.Source, e.Direction, e.Amount = domain.Source(source), domain.Direction(dir), a
		e.OccurredAt = e.OccurredAt.UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}

func sourceNames(sources []domain.Source) []string {
	out := make([]string, len(sources))
	for i, s := range sources {
		out[i] = string(s)
	}
	return out
}

type tx struct{ t pgx.Tx }

func (x *tx) InsertEvent(ctx context.Context, e domain.Event) (bool, error) {
	tag, err := x.t.Exec(ctx, `
		INSERT INTO events (id, version, source, external_id, account, asset, network, amount, direction, ref, occurred_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::numeric, $9, $10, $11)
		ON CONFLICT (id) DO NOTHING`,
		e.ID, e.Version, string(e.Source), e.ExternalID, e.Account, e.Asset, e.Network,
		e.Amount.String(), string(e.Direction), e.Ref, e.OccurredAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// The candidate queries lock the rows they return (FOR UPDATE), so two
// matcher instances cannot pair the same event twice.

func (x *tx) OpenByRef(ctx context.Context, sources []domain.Source, asset, ref string, dir domain.Direction) ([]domain.Event, error) {
	rows, err := x.t.Query(ctx, `
		SELECT `+eventCols+` FROM events
		WHERE status = 'open' AND source = ANY($1) AND asset = $2 AND ref = $3 AND direction = $4
		ORDER BY occurred_at, id
		FOR UPDATE`,
		sourceNames(sources), asset, ref, string(dir))
	if err != nil {
		return nil, err
	}
	return scanEvents(rows)
}

func (x *tx) OpenByAmount(ctx context.Context, q port.CandidateQuery) ([]domain.Event, error) {
	rows, err := x.t.Query(ctx, `
		SELECT `+eventCols+` FROM events
		WHERE status = 'open' AND source = ANY($1) AND asset = $2 AND network = $3 AND direction = $4
		  AND amount = $5::numeric AND occurred_at BETWEEN $6 AND $7
		ORDER BY occurred_at, id
		FOR UPDATE`,
		sourceNames(q.Sources), q.Asset, q.Network, string(q.Direction), q.Amount.String(), q.From, q.To)
	if err != nil {
		return nil, err
	}
	return scanEvents(rows)
}

func (x *tx) OpenOlderThan(ctx context.Context, cutoff time.Time, limit int) ([]domain.Event, error) {
	rows, err := x.t.Query(ctx, `
		SELECT `+eventCols+` FROM events e
		WHERE status = 'open' AND occurred_at < $1
		  AND NOT EXISTS (SELECT 1 FROM breaks b WHERE b.id = 'missing:' || e.id)
		ORDER BY occurred_at, id
		LIMIT $2
		FOR UPDATE OF e SKIP LOCKED`,
		cutoff, limit)
	if err != nil {
		return nil, err
	}
	return scanEvents(rows)
}

func (x *tx) SaveMatch(ctx context.Context, m domain.Match) error {
	ids := []string{m.LedgerID, m.ExternalID}
	tag, err := x.t.Exec(ctx, `UPDATE events SET status = 'matched' WHERE id = ANY($1) AND status = 'open'`, ids)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 2 {
		return fmt.Errorf("match %s: %d of 2 events were open", m.ID, tag.RowsAffected())
	}
	if _, err := x.t.Exec(ctx, `
		INSERT INTO matches (id, ledger_event_id, external_event_id, rule, diff, matched_at)
		VALUES ($1, $2, $3, $4, $5::numeric, $6)`,
		m.ID, m.LedgerID, m.ExternalID, string(m.Rule), m.Diff.String(), m.MatchedAt); err != nil {
		return err
	}
	_, err = x.t.Exec(ctx, `UPDATE breaks SET resolved_at = $2 WHERE resolved_at IS NULL AND event_ids && $1`, ids, m.MatchedAt)
	return err
}

func (x *tx) SaveBreak(ctx context.Context, b domain.Break) error {
	tag, err := x.t.Exec(ctx, `
		INSERT INTO breaks (id, kind, event_ids, asset, diff, detail, detected_at)
		VALUES ($1, $2, $3, $4, $5::numeric, $6, $7)
		ON CONFLICT (id) DO NOTHING`,
		b.ID, string(b.Kind), b.EventIDs, b.Asset, b.Diff.String(), b.Detail, b.DetectedAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 && b.Kind == domain.BreakAmountMismatch {
		_, err = x.t.Exec(ctx, `UPDATE events SET status = 'mismatched' WHERE id = ANY($1)`, b.EventIDs)
	}
	return err
}

func (s *Store) ListBreaks(ctx context.Context, f port.BreakFilter) ([]domain.Break, error) {
	where := "resolved_at IS NULL"
	switch f.Status {
	case "resolved":
		where = "resolved_at IS NOT NULL"
	case "all":
		where = "TRUE"
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, kind, event_ids, asset, diff::text, detail, detected_at, resolved_at
		FROM breaks WHERE `+where+`
		ORDER BY detected_at, id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.Break
	for rows.Next() {
		var (
			b          domain.Break
			kind, diff string
		)
		if err := rows.Scan(&b.ID, &kind, &b.EventIDs, &b.Asset, &diff, &b.Detail, &b.DetectedAt, &b.ResolvedAt); err != nil {
			return nil, err
		}
		d, err := domain.ParseAmount(diff)
		if err != nil {
			return nil, err
		}
		b.Kind, b.Diff, b.DetectedAt = domain.BreakKind(kind), d, b.DetectedAt.UTC()
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) Stats(ctx context.Context) (domain.Stats, error) {
	st := domain.Stats{Events: map[domain.EventStatus]int{}, OpenBreaks: map[domain.BreakKind]int{}}

	rows, err := s.pool.Query(ctx, `SELECT status, count(*) FROM events GROUP BY status`)
	if err != nil {
		return st, err
	}
	var (
		key string
		n   int
	)
	if _, err := pgx.ForEachRow(rows, []any{&key, &n}, func() error {
		st.Events[domain.EventStatus(key)] = n
		return nil
	}); err != nil {
		return st, err
	}

	rows, err = s.pool.Query(ctx, `SELECT kind, count(*) FROM breaks WHERE resolved_at IS NULL GROUP BY kind`)
	if err != nil {
		return st, err
	}
	if _, err := pgx.ForEachRow(rows, []any{&key, &n}, func() error {
		st.OpenBreaks[domain.BreakKind(key)] = n
		return nil
	}); err != nil {
		return st, err
	}

	err = s.pool.QueryRow(ctx, `SELECT count(*) FROM matches`).Scan(&st.Matches)
	return st, err
}

func (s *Store) Cursor(ctx context.Context, name string) (int64, bool, error) {
	var pos int64
	err := s.pool.QueryRow(ctx, `SELECT position FROM ingest_cursors WHERE name = $1`, name).Scan(&pos)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return pos, true, nil
}

func (s *Store) SaveCursor(ctx context.Context, name string, position int64) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO ingest_cursors (name, position) VALUES ($1, $2)
		ON CONFLICT (name) DO UPDATE SET position = EXCLUDED.position, updated_at = now()
		WHERE ingest_cursors.position < EXCLUDED.position`,
		name, position)
	return err
}

func (s *Store) SaveSnapshot(ctx context.Context, snap domain.BalanceSnapshot, brk *domain.Break) (bool, error) {
	saved := false
	err := pgx.BeginFunc(ctx, s.pool, func(t pgx.Tx) error {
		tag, err := t.Exec(ctx, `
			INSERT INTO balance_snapshots (id, asset, as_of, holdings, liabilities, diff, in_transit, status, detail, created_at)
			VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6::numeric, $7::numeric, $8, $9, $10)
			ON CONFLICT (id) DO NOTHING`,
			snap.ID, snap.Asset, snap.AsOf, snap.Holdings.String(), snap.Liabilities.String(), snap.Diff.String(),
			snap.InTransit.String(), string(snap.Status), snap.Detail, snap.CreatedAt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil // written once: the existing snapshot stands
		}
		saved = true
		for _, c := range snap.Components {
			if _, err := t.Exec(ctx, `
				INSERT INTO balance_components (snapshot_id, side, source, network, account, amount, observed_at, ref)
				VALUES ($1, $2, $3, $4, $5, $6::numeric, $7, $8)`,
				snap.ID, string(c.Side), string(c.Source), c.Network, c.Account, c.Amount.String(), c.AsOf, c.Ref); err != nil {
				return err
			}
		}
		if brk != nil {
			if err := (&tx{t}).SaveBreak(ctx, *brk); err != nil {
				return err
			}
		}
		if snap.Status != domain.SnapshotBalanced {
			return nil
		}
		_, err = t.Exec(ctx, `
			UPDATE breaks b SET resolved_at = $3
			FROM balance_snapshots earlier
			WHERE b.id = 'balance:' || earlier.id AND b.kind = 'balance_mismatch' AND b.resolved_at IS NULL
			  AND earlier.asset = $1 AND earlier.as_of < $2`,
			snap.Asset, snap.AsOf, snap.CreatedAt)
		return err
	})
	return saved && err == nil, err
}

func (s *Store) ListSnapshots(ctx context.Context, f port.SnapshotFilter) ([]domain.BalanceSnapshot, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, asset, as_of, holdings::text, liabilities::text, diff::text, in_transit::text, status, detail, created_at
		FROM balance_snapshots
		WHERE $1 = '' OR asset = $1
		ORDER BY as_of DESC, id LIMIT $2`, f.Asset, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var (
		out   []domain.BalanceSnapshot
		ids   []string
		index = map[string]int{}
	)
	for rows.Next() {
		var (
			snap                                domain.BalanceSnapshot
			holdings, liabilities, diff, moving string
			status                              string
		)
		if err := rows.Scan(&snap.ID, &snap.Asset, &snap.AsOf, &holdings, &liabilities, &diff, &moving,
			&status, &snap.Detail, &snap.CreatedAt); err != nil {
			return nil, err
		}
		for _, f := range []struct {
			text string
			to   *domain.Amount
		}{{holdings, &snap.Holdings}, {liabilities, &snap.Liabilities}, {diff, &snap.Diff}, {moving, &snap.InTransit}} {
			if *f.to, err = domain.ParseAmount(f.text); err != nil {
				return nil, err
			}
		}
		snap.Status = domain.SnapshotStatus(status)
		snap.AsOf, snap.CreatedAt = snap.AsOf.UTC(), snap.CreatedAt.UTC()
		index[snap.ID] = len(out)
		ids = append(ids, snap.ID)
		out = append(out, snap)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, nil
	}

	comps, err := s.pool.Query(ctx, `
		SELECT snapshot_id, side, source, network, account, amount::text, observed_at, ref
		FROM balance_components WHERE snapshot_id = ANY($1)
		ORDER BY snapshot_id, side, source, network, account`, ids)
	if err != nil {
		return nil, err
	}
	defer comps.Close()
	for comps.Next() {
		var (
			c                            domain.BalanceReading
			snapID, side, source, amount string
		)
		if err := comps.Scan(&snapID, &side, &source, &c.Network, &c.Account, &amount, &c.AsOf, &c.Ref); err != nil {
			return nil, err
		}
		if c.Amount, err = domain.ParseAmount(amount); err != nil {
			return nil, err
		}
		c.Version, c.Side, c.Source = domain.BalanceReadingVersion, domain.BalanceSide(side), domain.Source(source)
		c.Asset, c.AsOf = out[index[snapID]].Asset, c.AsOf.UTC()
		out[index[snapID]].Components = append(out[index[snapID]].Components, c)
	}
	return out, comps.Err()
}

func (s *Store) OpenTotals(ctx context.Context, asset string, until time.Time) ([]domain.OpenTotal, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT source, direction, sum(amount)::text FROM events
		WHERE status = 'open' AND asset = $1 AND occurred_at <= $2
		GROUP BY source, direction ORDER BY source, direction`, asset, until)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []domain.OpenTotal
	for rows.Next() {
		var source, dir, amount string
		if err := rows.Scan(&source, &dir, &amount); err != nil {
			return nil, err
		}
		a, err := domain.ParseAmount(amount)
		if err != nil {
			return nil, err
		}
		out = append(out, domain.OpenTotal{Source: domain.Source(source), Direction: domain.Direction(dir), Amount: a})
	}
	return out, rows.Err()
}

// gaugeTimeout bounds the queries behind the gauges.
const gaugeTimeout = 5 * time.Second

// RegisterMetrics reports the current number of open breaks by kind
// (recon.breaks.open) and of open events by source (recon.events.open).
// Both are read from the database on every collection; both queries
// touch only open rows, through the partial indexes, so their cost does
// not grow with history. A nil provider means the global one.
func (s *Store) RegisterMetrics(mp metric.MeterProvider) error {
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	meter := mp.Meter("github.com/OKaluzny/recon/internal/adapter/postgres")
	gauge := func(name, description, unit, attr, query string, known []string) error {
		_, err := meter.Int64ObservableGauge(name, metric.WithUnit(unit), metric.WithDescription(description),
			metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
				ctx, cancel := context.WithTimeout(ctx, gaugeTimeout)
				defer cancel()
				rows, err := s.pool.Query(ctx, query)
				if err != nil {
					return fmt.Errorf("%s: %w", name, err)
				}
				// A value that fell to zero has no row. Report the zero,
				// or the dashboard keeps showing the last count.
				counts := map[string]int64{}
				for _, k := range known {
					counts[k] = 0
				}
				var (
					key string
					n   int64
				)
				if _, err := pgx.ForEachRow(rows, []any{&key, &n}, func() error {
					counts[key] = n
					return nil
				}); err != nil {
					return fmt.Errorf("%s: %w", name, err)
				}
				for k, n := range counts {
					o.Observe(n, metric.WithAttributes(attribute.String(attr, k)))
				}
				return nil
			}))
		return err
	}
	if err := gauge("recon.breaks.open", "Breaks that are not resolved, by kind.", "{break}", "kind",
		`SELECT kind, count(*) FROM breaks WHERE resolved_at IS NULL GROUP BY kind`,
		[]string{string(domain.BreakAmountMismatch), string(domain.BreakMissingCounterpart), string(domain.BreakBalanceMismatch)}); err != nil {
		return err
	}
	return gauge("recon.events.open", "Events without a counterpart so far, by source.", "{event}", "source",
		`SELECT source, count(*) FROM events WHERE status = 'open' GROUP BY source`,
		[]string{string(domain.SourceChain), string(domain.SourceLedger), string(domain.SourceBank)})
}

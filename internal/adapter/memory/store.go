// Package memory has in-process implementations of the ports. They back
// the unit tests and the demo binary; they are not for production: the
// store keeps everything in RAM and WithTx does not roll back on error.
package memory

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

type record struct {
	ev     domain.Event
	status domain.EventStatus
}

// Store implements port.Store in memory.
type Store struct {
	mu      sync.Mutex
	events  map[string]*record
	matches []domain.Match
	breaks  map[string]*domain.Break
	order   []string // break ids in insertion order
	cursors map[string]int64
	snaps   map[string]domain.BalanceSnapshot
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{events: map[string]*record{}, breaks: map[string]*domain.Break{}, cursors: map[string]int64{},
		snaps: map[string]domain.BalanceSnapshot{}}
}

var (
	_ port.Store        = (*Store)(nil)
	_ port.CursorStore  = (*Store)(nil)
	_ port.BalanceStore = (*Store)(nil)
)

// defaultLimit is what a list returns when the filter sets no limit.
const defaultLimit = 100

func (s *Store) SaveSnapshot(_ context.Context, snap domain.BalanceSnapshot, brk *domain.Break) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.snaps[snap.ID]; ok {
		return false, nil
	}
	snap.Components = slices.Clone(snap.Components)
	s.snaps[snap.ID] = snap
	if brk != nil {
		if _, ok := s.breaks[brk.ID]; !ok {
			b := *brk
			s.breaks[b.ID] = &b
			s.order = append(s.order, b.ID)
		}
	}
	if snap.Status == domain.SnapshotBalanced {
		for _, b := range s.breaks {
			earlier, ok := s.snaps[strings.TrimPrefix(b.ID, "balance:")]
			if b.Kind == domain.BreakBalanceMismatch && b.ResolvedAt == nil && ok &&
				earlier.Asset == snap.Asset && earlier.AsOf.Before(snap.AsOf) {
				at := snap.CreatedAt
				b.ResolvedAt = &at
			}
		}
	}
	return true, nil
}

func (s *Store) ListSnapshots(_ context.Context, f port.SnapshotFilter) ([]domain.BalanceSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.BalanceSnapshot
	for _, snap := range s.snaps {
		if f.Asset == "" || snap.Asset == f.Asset {
			snap.Components = slices.Clone(snap.Components)
			sortComponents(snap.Components)
			out = append(out, snap)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].AsOf.Equal(out[j].AsOf) {
			return out[i].AsOf.After(out[j].AsOf)
		}
		return out[i].ID < out[j].ID
	})
	limit := f.Limit
	if limit <= 0 {
		limit = defaultLimit
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func sortComponents(c []domain.BalanceReading) {
	key := func(r domain.BalanceReading) string {
		return strings.Join([]string{string(r.Side), string(r.Source), r.Network, r.Account}, "\x00")
	}
	sort.Slice(c, func(i, j int) bool { return key(c[i]) < key(c[j]) })
}

func (s *Store) OpenTotals(_ context.Context, asset string, until time.Time) ([]domain.OpenTotal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	type key struct {
		source domain.Source
		dir    domain.Direction
	}
	sums := map[key]domain.Amount{}
	for _, r := range s.events {
		if r.status == domain.StatusOpen && r.ev.Asset == asset && !r.ev.OccurredAt.After(until) {
			k := key{r.ev.Source, r.ev.Direction}
			sums[k] = sums[k].Add(r.ev.Amount)
		}
	}
	out := make([]domain.OpenTotal, 0, len(sums))
	for k, sum := range sums {
		out = append(out, domain.OpenTotal{Source: k.source, Direction: k.dir, Amount: sum})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].Direction < out[j].Direction
	})
	return out, nil
}

func (s *Store) Cursor(_ context.Context, name string) (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pos, ok := s.cursors[name]
	return pos, ok, nil
}

func (s *Store) SaveCursor(_ context.Context, name string, position int64) error {
	if position < 0 {
		return fmt.Errorf("cursor %s: negative position %d", name, position)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.cursors[name]; !ok || position > old {
		s.cursors[name] = position
	}
	return nil
}

// WithTx serialises all writers with one mutex.
func (s *Store) WithTx(ctx context.Context, fn func(context.Context, port.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return fn(ctx, (*tx)(s))
}

func (s *Store) Ping(context.Context) error { return nil }
func (s *Store) Close()                     {}

func (s *Store) ListBreaks(_ context.Context, f port.BreakFilter) ([]domain.Break, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// The order of the PostgreSQL store: by detection time, then by id.
	ids := slices.Clone(s.order)
	sort.SliceStable(ids, func(i, j int) bool {
		a, b := s.breaks[ids[i]], s.breaks[ids[j]]
		if !a.DetectedAt.Equal(b.DetectedAt) {
			return a.DetectedAt.Before(b.DetectedAt)
		}
		return a.ID < b.ID
	})
	var out []domain.Break
	for _, id := range ids {
		b := s.breaks[id]
		switch f.Status {
		case "", "open":
			if b.ResolvedAt != nil {
				continue
			}
		case "resolved":
			if b.ResolvedAt == nil {
				continue
			}
		}
		out = append(out, *b)
		if f.Limit > 0 && len(out) == f.Limit {
			break
		}
	}
	return out, nil
}

func (s *Store) Stats(context.Context) (domain.Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := domain.Stats{Events: map[domain.EventStatus]int{}, OpenBreaks: map[domain.BreakKind]int{}, Matches: len(s.matches)}
	for _, r := range s.events {
		st.Events[r.status]++
	}
	for _, b := range s.breaks {
		if b.ResolvedAt == nil {
			st.OpenBreaks[b.Kind]++
		}
	}
	return st, nil
}

// tx is the Store seen from inside WithTx (the mutex is already held).
type tx Store

func (t *tx) InsertEvent(_ context.Context, e domain.Event) (bool, error) {
	if _, ok := t.events[e.ID]; ok {
		return false, nil
	}
	t.events[e.ID] = &record{ev: e, status: domain.StatusOpen}
	return true, nil
}

func (t *tx) open(keep func(domain.Event) bool) []domain.Event {
	var out []domain.Event
	for _, r := range t.events {
		if r.status == domain.StatusOpen && keep(r.ev) {
			out = append(out, r.ev)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].OccurredAt.Equal(out[j].OccurredAt) {
			return out[i].OccurredAt.Before(out[j].OccurredAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func (t *tx) OpenByRef(_ context.Context, sources []domain.Source, asset, ref string, dir domain.Direction) ([]domain.Event, error) {
	return t.open(func(e domain.Event) bool {
		return slices.Contains(sources, e.Source) && e.Asset == asset && e.Ref == ref && e.Direction == dir
	}), nil
}

func (t *tx) OpenByAmount(_ context.Context, q port.CandidateQuery) ([]domain.Event, error) {
	return t.open(func(e domain.Event) bool {
		return slices.Contains(q.Sources, e.Source) && e.Asset == q.Asset && e.Network == q.Network &&
			e.Direction == q.Direction && e.Amount.Cmp(q.Amount) == 0 &&
			!e.OccurredAt.Before(q.From) && !e.OccurredAt.After(q.To)
	}), nil
}

func (t *tx) OpenOlderThan(_ context.Context, cutoff time.Time, limit int) ([]domain.Event, error) {
	out := t.open(func(e domain.Event) bool {
		_, reported := t.breaks["missing:"+e.ID]
		return e.OccurredAt.Before(cutoff) && !reported
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (t *tx) SaveMatch(_ context.Context, m domain.Match) error {
	pair := []string{m.LedgerID, m.ExternalID}
	for _, id := range pair {
		if r, ok := t.events[id]; !ok || r.status != domain.StatusOpen {
			return fmt.Errorf("match %s: event %s is not open", m.ID, id)
		}
	}
	for _, id := range pair {
		t.events[id].status = domain.StatusMatched
		for _, b := range t.breaks {
			if b.ResolvedAt == nil && slices.Contains(b.EventIDs, id) {
				at := m.MatchedAt
				b.ResolvedAt = &at
			}
		}
	}
	t.matches = append(t.matches, m)
	return nil
}

func (t *tx) SaveBreak(_ context.Context, b domain.Break) error {
	if _, ok := t.breaks[b.ID]; ok {
		return nil
	}
	t.breaks[b.ID] = &b
	t.order = append(t.order, b.ID)
	if b.Kind == domain.BreakAmountMismatch {
		for _, id := range b.EventIDs {
			t.events[id].status = domain.StatusMismatched
		}
	}
	return nil
}

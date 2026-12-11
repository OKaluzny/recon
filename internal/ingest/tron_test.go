package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OKaluzny/recon/internal/adapter/memory"
	"github.com/OKaluzny/recon/internal/domain"
)

// Synthetic addresses: the reader compares them as opaque strings.
const (
	hot    = "THotWallet"
	cold   = "TColdWallet"
	client = "TClient"
	other  = "TStranger"
)

// fakeNode is a chain held in memory. Blocks above head do not exist.
type fakeNode struct {
	mu      sync.Mutex
	head    int64
	blocks  map[int64][]TronTransfer
	asked   []int64         // blocks requested, in order
	failAt  map[int64]error // one-shot errors per block
	headErr error
}

func (n *fakeNode) Head(context.Context) (int64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.head, n.headErr
}

func (n *fakeNode) Transfers(_ context.Context, block int64) ([]TronTransfer, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.asked = append(n.asked, block)
	if block > n.head {
		return nil, fmt.Errorf("block %d does not exist", block)
	}
	if err := n.failAt[block]; err != nil {
		delete(n.failAt, block)
		return nil, err
	}
	return n.blocks[block], nil
}

func (n *fakeNode) setHead(h int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.head = h
}

func blockTime(block int64) time.Time {
	return time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).Add(time.Duration(block) * 3 * time.Second)
}

func transfer(block int64, tx string, index int, from, to string, amount int64) TronTransfer {
	return TronTransfer{TxID: tx, LogIndex: index, From: from, To: to,
		Amount: domain.NewAmount(amount), Time: blockTime(block)}
}

func tronConfig() TronConfig {
	return TronConfig{Asset: "USDT", Network: "tron", Addresses: []string{hot, cold},
		Confirmations: 20, MaxBlocks: 100}
}

func readAll(t *testing.T, r Reader) []domain.Event {
	t.Helper()
	var out []domain.Event
	for {
		ev, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		ev.Normalize()
		if err := ev.Validate(); err != nil {
			t.Fatalf("reader produced an invalid event: %v", err)
		}
		out = append(out, ev)
	}
}

func eventIDs(events []domain.Event) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.ID
	}
	return out
}

func TestTronEvents(t *testing.T) {
	node := &fakeNode{head: 130, blocks: map[int64][]TronTransfer{
		100: {
			transfer(100, "aa", 0, client, hot, 100_000_000), // deposit
			transfer(100, "aa", 1, other, client, 5),         // not ours
			transfer(100, "bb", 0, hot, client, 50_000_000),  // withdrawal
		},
		101: {
			transfer(101, "cc", 2, hot, cold, 7_000_000), // between own addresses
			transfer(101, "dd", 0, client, hot, 0),       // zero-value spam
		},
	}}
	pass, err := NewTron(context.Background(), node, tronConfig(), 100)
	if err != nil {
		t.Fatal(err)
	}
	got := readAll(t, pass)

	type want struct {
		id, account, ref, amount string
		dir                      domain.Direction
		at                       time.Time
	}
	wants := []want{
		{"chain:aa:0", hot, "aa", "100000000", domain.DirectionIn, blockTime(100)},
		{"chain:bb:0", hot, "bb", "50000000", domain.DirectionOut, blockTime(100)},
		{"chain:cc:2:out", hot, "cc", "7000000", domain.DirectionOut, blockTime(101)},
		{"chain:cc:2:in", cold, "cc", "7000000", domain.DirectionIn, blockTime(101)},
	}
	if len(got) != len(wants) {
		t.Fatalf("events = %v, want %d", eventIDs(got), len(wants))
	}
	for i, w := range wants {
		e := got[i]
		if e.ID != w.id || e.Account != w.account || e.Ref != w.ref || e.Amount.String() != w.amount ||
			e.Direction != w.dir || !e.OccurredAt.Equal(w.at) ||
			e.Source != domain.SourceChain || e.Asset != "USDT" || e.Network != "tron" {
			t.Errorf("event %d = %+v, want %+v", i, e, w)
		}
	}
}

func TestTronConfirmations(t *testing.T) {
	tests := []struct {
		name          string
		head, from    int64
		confirmations int64
		maxBlocks     int64
		wantAsked     []int64
		wantPosition  int64
	}{
		{"reads up to head minus confirmations", 130, 100, 20, 100, seq(100, 110), 111},
		{"a block one short of final is not read", 119, 100, 20, 100, nil, 100},
		{"exactly final", 120, 100, 20, 100, seq(100, 100), 101},
		{"zero confirmations reads the head", 105, 100, 0, 100, seq(100, 105), 106},
		{"a pass is bounded", 1000, 100, 20, 10, seq(100, 109), 110},
		{"node behind the cursor", 90, 100, 20, 100, nil, 100},
		{"young chain", 5, 0, 20, 100, nil, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := &fakeNode{head: tt.head}
			cfg := tronConfig()
			cfg.Confirmations, cfg.MaxBlocks = tt.confirmations, tt.maxBlocks
			pass, err := NewTron(context.Background(), node, cfg, tt.from)
			if err != nil {
				t.Fatal(err)
			}
			readAll(t, pass)
			if !slices.Equal(node.asked, tt.wantAsked) {
				t.Errorf("blocks read = %v, want %v", node.asked, tt.wantAsked)
			}
			if pass.Position() != tt.wantPosition {
				t.Errorf("position = %d, want %d", pass.Position(), tt.wantPosition)
			}
			// A drained pass stays drained: it must not look at the chain again.
			node.setHead(tt.head + 1000)
			if _, err := pass.Next(); !errors.Is(err, io.EOF) {
				t.Errorf("Next after EOF = %v", err)
			}
		})
	}
}

func seq(from, to int64) []int64 {
	var out []int64
	for i := from; i <= to; i++ {
		out = append(out, i)
	}
	return out
}

func TestTronNodeErrors(t *testing.T) {
	boom := errors.New("node unavailable")

	node := &fakeNode{head: 130, headErr: boom}
	pass, err := NewTron(context.Background(), node, tronConfig(), 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pass.Next(); !errors.Is(err, boom) {
		t.Errorf("head error: Next = %v", err)
	}

	node = &fakeNode{head: 130, failAt: map[int64]error{102: boom}, blocks: map[int64][]TronTransfer{
		101: {transfer(101, "aa", 0, client, hot, 1)},
		103: {transfer(103, "bb", 0, client, hot, 2)},
	}}
	pass, err = NewTron(context.Background(), node, tronConfig(), 100)
	if err != nil {
		t.Fatal(err)
	}
	if ev, err := pass.Next(); err != nil || ev.ExternalID != "aa:0" {
		t.Fatalf("first event = %+v, %v", ev, err)
	}
	_, err = pass.Next()
	if !errors.Is(err, boom) || !strings.Contains(err.Error(), "102") {
		t.Fatalf("Next = %v, want the error of block 102", err)
	}
	// The failed block was not passed over: the position still points at it.
	if pass.Position() != 102 {
		t.Errorf("position after a failed block = %d, want 102", pass.Position())
	}
}

func TestNewTronRejectsBadConfig(t *testing.T) {
	bad := map[string]func(*TronConfig){
		"no asset":               func(c *TronConfig) { c.Asset = "" },
		"no network":             func(c *TronConfig) { c.Network = "" },
		"no addresses":           func(c *TronConfig) { c.Addresses = nil },
		"empty address":          func(c *TronConfig) { c.Addresses = []string{hot, ""} },
		"negative confirmations": func(c *TronConfig) { c.Confirmations = -1 },
		"zero max blocks":        func(c *TronConfig) { c.MaxBlocks = 0 },
	}
	for name, mutate := range bad {
		cfg := tronConfig()
		mutate(&cfg)
		if _, err := NewTron(context.Background(), &fakeNode{}, cfg, 0); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := NewTron(context.Background(), &fakeNode{}, tronConfig(), -1); err == nil {
		t.Error("negative start block: accepted")
	}
}

// recorder is a publisher that can fail on the n-th event and can call
// back when it has seen enough.
type recorder struct {
	mu      sync.Mutex
	ids     []string
	failOn  int // 1-based index of the Publish call that fails once; 0 = never
	calls   int
	onEvent func(total int)
}

func (r *recorder) Publish(_ context.Context, e domain.Event) error {
	r.mu.Lock()
	r.calls++
	if r.calls == r.failOn {
		r.mu.Unlock()
		return errors.New("broker unavailable")
	}
	r.ids = append(r.ids, e.ID)
	n := len(r.ids)
	cb := r.onEvent
	r.mu.Unlock()
	if cb != nil {
		cb(n)
	}
	return nil
}

func (r *recorder) Close() {}

func (r *recorder) published() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.ids)
}

func follower(node *fakeNode, cursors *memory.Store, pub *recorder) Follower {
	cfg := tronConfig()
	cfg.MaxBlocks = 5
	return Follower{
		Name:      "tron:test",
		Cursors:   cursors,
		Publisher: pub,
		Start: func(ctx context.Context) (int64, error) {
			return TronFinalBlock(ctx, node, cfg.Confirmations)
		},
		NewPass: func(ctx context.Context, from int64) (Pass, error) {
			return NewTron(ctx, node, cfg, from)
		},
		Idle: time.Millisecond,
		Log:  slog.New(slog.DiscardHandler),
	}
}

// chain returns a node with one deposit in every block from..to.
func chain(from, to int64) *fakeNode {
	n := &fakeNode{head: to, blocks: map[int64][]TronTransfer{}}
	for b := from; b <= to; b++ {
		n.blocks[b] = []TronTransfer{transfer(b, fmt.Sprintf("tx%d", b), 0, client, hot, b)}
	}
	return n
}

func wantDeposits(from, to int64) []string {
	var out []string
	for b := from; b <= to; b++ {
		out = append(out, fmt.Sprintf("chain:tx%d:0", b))
	}
	return out
}

func cursor(t *testing.T, s *memory.Store) int64 {
	t.Helper()
	pos, ok, err := s.Cursor(context.Background(), "tron:test")
	if err != nil || !ok {
		t.Fatalf("cursor = %d, %v, %v", pos, ok, err)
	}
	return pos
}

// runUntil runs the follower until the publisher has seen total events,
// then shuts it down.
func runUntil(t *testing.T, f Follower, pub *recorder, total int) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pub.mu.Lock()
	pub.onEvent = func(n int) {
		if n >= total {
			cancel()
		}
	}
	pub.mu.Unlock()
	err := f.Run(ctx)
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("timed out; published %v", pub.published())
	}
	return err
}

func TestFollowerResumesWithoutGapsOrDuplicates(t *testing.T) {
	node := chain(100, 150) // final block: 130
	cursors := memory.NewStore()
	if err := cursors.SaveCursor(context.Background(), "tron:test", 100); err != nil {
		t.Fatal(err)
	}

	// First process: several bounded passes, stopped after block 112.
	pub := &recorder{}
	if err := runUntil(t, follower(node, cursors, pub), pub, 13); err != nil {
		t.Fatalf("Run: %v", err)
	}
	first := pub.published()
	saved := cursor(t, cursors)
	// Everything below the cursor was published.
	if want := wantDeposits(100, saved-1); !slices.Equal(first[:len(want)], want) {
		t.Fatalf("published %v, want it to start with %v", first, want)
	}

	// Second process: continues exactly at the cursor.
	node.setHead(160) // final block: 140
	pub2 := &recorder{}
	if err := runUntil(t, follower(node, cursors, pub2), pub2, int(140-saved+1)); err != nil {
		t.Fatalf("Run: %v", err)
	}
	second := pub2.published()
	if want := wantDeposits(saved, 140); !slices.Equal(second, want) {
		t.Errorf("after restart published %v, want %v", second, want)
	}
	// No gaps: every final block was published by one of the two runs.
	all := map[string]bool{}
	for _, id := range append(first, second...) {
		all[id] = true
	}
	for _, id := range wantDeposits(100, 140) {
		if !all[id] {
			t.Errorf("%s was never published", id)
		}
	}
}

// A failure in the middle of a pass repeats the pass from its start:
// events published before the failure go out again (the matcher drops
// them by ID), and none is skipped.
func TestFollowerRepeatsAFailedPass(t *testing.T) {
	node := chain(100, 150)
	cursors := memory.NewStore()
	if err := cursors.SaveCursor(context.Background(), "tron:test", 100); err != nil {
		t.Fatal(err)
	}

	// Passes are 5 blocks. The 8th publish fails: blocks 100-104 are
	// saved, 105 and 106 are published, 107 is not.
	pub := &recorder{failOn: 8}
	err := follower(node, cursors, pub).Run(context.Background())
	if err == nil {
		t.Fatal("Run: nil error after a failed publish")
	}
	if got := cursor(t, cursors); got != 105 {
		t.Fatalf("cursor after the failure = %d, want 105", got)
	}
	if want := wantDeposits(100, 106); !slices.Equal(pub.published(), want) {
		t.Fatalf("published before the failure: %v, want %v", pub.published(), want)
	}

	pub2 := &recorder{}
	if err := runUntil(t, follower(node, cursors, pub2), pub2, 130-105+1); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := wantDeposits(105, 130); !slices.Equal(pub2.published(), want) {
		t.Errorf("after restart published %v, want %v", pub2.published(), want)
	}
}

// With no cursor the follower starts at the newest final block and
// saves that choice before reading. Otherwise a crash before the first
// pass finished would make the next start later and skip blocks.
func TestFollowerSavesTheStartBeforeReading(t *testing.T) {
	node := chain(100, 150) // final block: 130
	node.failAt = map[int64]error{130: errors.New("node unavailable")}
	cursors := memory.NewStore()

	if err := follower(node, cursors, &recorder{}).Run(context.Background()); err == nil {
		t.Fatal("Run: nil error after a node failure")
	}
	if got := cursor(t, cursors); got != 130 {
		t.Fatalf("cursor after a failed first pass = %d, want 130", got)
	}

	node.setHead(200) // final block: 180
	pub := &recorder{}
	if err := runUntil(t, follower(node, cursors, pub), pub, 1); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := pub.published(); len(got) == 0 || got[0] != "chain:tx130:0" {
		t.Errorf("first event after restart = %v, want chain:tx130:0", got)
	}
}

// Caught up: the follower waits and picks up blocks as they become final.
func TestFollowerWaitsForNewBlocks(t *testing.T) {
	node := chain(100, 200)
	node.setHead(121) // final block: 101
	cursors := memory.NewStore()
	if err := cursors.SaveCursor(context.Background(), "tron:test", 100); err != nil {
		t.Fatal(err)
	}
	pub := &recorder{}
	f := follower(node, cursors, pub)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pub.onEvent = func(n int) {
		switch n {
		case 2:
			node.setHead(123) // two more blocks become final
		case 4:
			cancel()
		}
	}
	if err := f.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("timed out; published %v", pub.published())
	}
	if want := wantDeposits(100, 103); !slices.Equal(pub.published(), want) {
		t.Errorf("published %v, want %v", pub.published(), want)
	}
	if got := cursor(t, cursors); got != 104 {
		t.Errorf("cursor = %d, want 104", got)
	}
}

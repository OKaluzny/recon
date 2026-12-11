package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
)

// TronTransfer is one TRC-20 Transfer log of the watched token contract
// in a successful transaction.
type TronTransfer struct {
	TxID     string        // transaction hash, hex
	LogIndex int           // position of the log inside its transaction
	From, To string        // base58 addresses ("T…")
	Amount   domain.Amount // token minor units, as in the log
	Time     time.Time     // block time
}

// TronNode is the part of a Tron node the reader needs. The HTTP
// implementation is adapter/tron; tests use a fake.
type TronNode interface {
	// Head returns the number of the latest block the node knows.
	Head(ctx context.Context) (int64, error)
	// Transfers returns the transfers of the token in one block, in
	// block order. The block must exist.
	Transfers(ctx context.Context, block int64) ([]TronTransfer, error)
}

// TronConfig says what a Tron reader watches.
type TronConfig struct {
	Asset   string // asset ticker of the token, e.g. "USDT"
	Network string // network name in events, e.g. "tron"
	// Addresses are the provider's own addresses, base58, in the same
	// spelling the node adapter produces. Transfers that touch none of
	// them are ignored.
	Addresses []string
	// Confirmations is how many blocks must follow a block before it is
	// read. An event is published only when it is final
	// (docs/data-model.md).
	Confirmations int64
	// MaxBlocks bounds one pass, so that progress is saved regularly
	// while catching up.
	MaxBlocks int64
}

// Tron reads the transfers of one token to and from a set of addresses.
// One value is one pass: from the block it was given up to the newest
// block that has enough confirmations, at most MaxBlocks. After Next
// returned io.EOF, Position says where the following pass starts.
//
// A transfer becomes one event with external id "<txid>:<log index>".
// A transfer between two of the provider's own addresses is both an
// outgoing and an incoming movement and becomes two events, with the
// suffixes ":out" and ":in".
type Tron struct {
	ctx  context.Context
	node TronNode
	cfg  TronConfig
	own  map[string]bool

	started bool
	next    int64 // next block to fetch
	last    int64 // last block of this pass
	queue   []domain.Event
}

var _ Pass = (*Tron)(nil)

// NewTron returns a pass that starts at block from. ctx bounds every
// call to the node.
func NewTron(ctx context.Context, node TronNode, cfg TronConfig, from int64) (*Tron, error) {
	switch {
	case cfg.Asset == "" || cfg.Network == "":
		return nil, errors.New("tron reader: asset and network are required")
	case len(cfg.Addresses) == 0:
		return nil, errors.New("tron reader: no addresses to watch")
	case cfg.Confirmations < 0:
		return nil, fmt.Errorf("tron reader: confirmations %d: must not be negative", cfg.Confirmations)
	case cfg.MaxBlocks <= 0:
		return nil, fmt.Errorf("tron reader: max blocks %d: must be positive", cfg.MaxBlocks)
	case from < 0:
		return nil, fmt.Errorf("tron reader: start block %d: must not be negative", from)
	}
	own := make(map[string]bool, len(cfg.Addresses))
	for _, a := range cfg.Addresses {
		if a == "" {
			return nil, errors.New("tron reader: empty address")
		}
		own[a] = true
	}
	return &Tron{ctx: ctx, node: node, cfg: cfg, own: own, next: from}, nil
}

// TronFinalBlock returns the newest block that has the given number of
// confirmations, or 0 on a chain younger than that: the place to start
// when nothing was read before.
func TronFinalBlock(ctx context.Context, node TronNode, confirmations int64) (int64, error) {
	head, err := node.Head(ctx)
	if err != nil {
		return 0, fmt.Errorf("tron head: %w", err)
	}
	return max(head-confirmations, 0), nil
}

func (t *Tron) Next() (domain.Event, error) {
	if !t.started {
		head, err := t.node.Head(t.ctx)
		if err != nil {
			return domain.Event{}, fmt.Errorf("tron head: %w", err)
		}
		// Negative on a chain younger than the confirmations: nothing
		// is final yet.
		t.last = min(head-t.cfg.Confirmations, t.next+t.cfg.MaxBlocks-1)
		t.started = true
	}
	for len(t.queue) == 0 {
		if t.next > t.last {
			return domain.Event{}, io.EOF
		}
		transfers, err := t.node.Transfers(t.ctx, t.next)
		if err != nil {
			return domain.Event{}, fmt.Errorf("tron block %d: %w", t.next, err)
		}
		for _, tr := range transfers {
			t.queue = append(t.queue, t.events(tr)...)
		}
		t.next++
	}
	ev := t.queue[0]
	t.queue = t.queue[1:]
	return ev, nil
}

// Position is the first block this pass did not read. It is meaningful
// once Next returned io.EOF.
func (t *Tron) Position() int64 { return t.next }

func (t *Tron) events(tr TronTransfer) []domain.Event {
	// A token contract accepts a transfer of zero, and such transfers are
	// sent in bulk to plant look-alike addresses in wallet histories.
	// Nothing moved, so there is nothing to reconcile.
	if tr.Amount.Sign() <= 0 {
		return nil
	}
	id := tr.TxID + ":" + strconv.Itoa(tr.LogIndex)
	event := func(externalID, account string, dir domain.Direction) domain.Event {
		return domain.Event{
			Source:     domain.SourceChain,
			ExternalID: externalID,
			Account:    account,
			Asset:      t.cfg.Asset,
			Network:    t.cfg.Network,
			Amount:     tr.Amount,
			Direction:  dir,
			Ref:        tr.TxID,
			OccurredAt: tr.Time,
		}
	}
	out, in := t.own[tr.From], t.own[tr.To]
	switch {
	case out && in:
		return []domain.Event{
			event(id+":out", tr.From, domain.DirectionOut),
			event(id+":in", tr.To, domain.DirectionIn),
		}
	case out:
		return []domain.Event{event(id, tr.From, domain.DirectionOut)}
	case in:
		return []domain.Event{event(id, tr.To, domain.DirectionIn)}
	}
	return nil
}

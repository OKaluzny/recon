package ingest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
)

// ReadBalanceReadings reads a file of balance readings, one JSON object
// per line (docs/data-model.md): the ledger's export of client balance
// totals, and holdings on networks no reader covers yet. Any invalid
// line is an error: a balance that was silently left out would make the
// sums wrong.
func ReadBalanceReadings(r io.Reader) ([]domain.BalanceReading, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var out []domain.BalanceReading
	for line := 1; sc.Scan(); line++ {
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(text))
		dec.DisallowUnknownFields() // "ammount" must not read as a balance of zero
		var reading domain.BalanceReading
		if err := dec.Decode(&reading); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if !strings.Contains(text, `"amount"`) {
			return nil, fmt.Errorf("line %d: no amount", line)
		}
		reading.Normalize()
		if err := reading.Validate(); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		out = append(out, reading)
	}
	return out, sc.Err()
}

// TronBalanceNode is the part of a Tron node the holdings reader needs.
// The HTTP implementation is adapter/tron.
type TronBalanceNode interface {
	// SolidBlock returns the number and time of the newest irreversible
	// block.
	SolidBlock(ctx context.Context) (number int64, at time.Time, err error)
	// TokenBalance returns the token balance of an address in the
	// irreversible state.
	TokenBalance(ctx context.Context, address string) (domain.Amount, error)
}

// tronHoldingsAttempts is how often the reader starts over when the
// chain moved while it was reading.
const tronHoldingsAttempts = 5

// TronHoldings reads the token balance of every address and returns one
// holdings reading per address, all as of the same irreversible block.
//
// The node answers for "the newest irreversible block", which advances
// every few seconds. Balances taken across two blocks are not a
// consistent set: a transfer between two of the addresses in between
// would be counted twice or not at all. So the reader checks the block
// before and after, and starts over when it changed.
func TronHoldings(ctx context.Context, node TronBalanceNode, asset, network string, addresses []string) ([]domain.BalanceReading, error) {
	if len(addresses) == 0 {
		return nil, errors.New("tron holdings: no addresses")
	}
	for attempt := 1; ; attempt++ {
		block, at, err := node.SolidBlock(ctx)
		if err != nil {
			return nil, fmt.Errorf("tron solid block: %w", err)
		}
		readings := make([]domain.BalanceReading, 0, len(addresses))
		for _, addr := range addresses {
			amount, err := node.TokenBalance(ctx, addr)
			if err != nil {
				return nil, fmt.Errorf("tron balance: %w", err)
			}
			readings = append(readings, domain.BalanceReading{
				Version: domain.BalanceReadingVersion,
				Side:    domain.SideHoldings,
				Source:  domain.SourceChain,
				Asset:   asset,
				Network: network,
				Account: addr,
				Amount:  amount,
				AsOf:    at,
				Ref:     strconv.FormatInt(block, 10),
			})
		}
		after, _, err := node.SolidBlock(ctx)
		if err != nil {
			return nil, fmt.Errorf("tron solid block: %w", err)
		}
		if after == block {
			return readings, nil
		}
		if attempt == tronHoldingsAttempts {
			return nil, fmt.Errorf("tron holdings: the chain moved during each of %d readings of %d addresses",
				attempt, len(addresses))
		}
	}
}

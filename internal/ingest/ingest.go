// Package ingest turns source-specific input into canonical events.
// Each source format is one Reader; a Reader knows nothing about the bus.
package ingest

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

// Reader yields canonical events. Next returns io.EOF after the last one.
type Reader interface {
	Next() (domain.Event, error)
}

// Pump reads every event from r and publishes it. It returns how many
// events it published.
func Pump(ctx context.Context, r Reader, p port.Publisher) (int, error) {
	n := 0
	for {
		ev, err := r.Next()
		if errors.Is(err, io.EOF) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		ev.Normalize()
		if err := ev.Validate(); err != nil {
			return n, err
		}
		if err := p.Publish(ctx, ev); err != nil {
			return n, fmt.Errorf("publish %s: %w", ev.ID, err)
		}
		n++
	}
}

// JSONL reads one canonical event (docs/data-model.md) per line. Chain
// indexers and ledger exports that already speak the canonical format
// use it; the source argument guards against mixed-up files.
type JSONL struct {
	sc     *bufio.Scanner
	source domain.Source
	line   int
}

// NewJSONL returns a Reader over r that accepts only events of source.
func NewJSONL(r io.Reader, source domain.Source) *JSONL {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	return &JSONL{sc: sc, source: source}
}

func (j *JSONL) Next() (domain.Event, error) {
	for j.sc.Scan() {
		j.line++
		text := strings.TrimSpace(j.sc.Text())
		if text == "" {
			continue
		}
		var ev domain.Event
		if err := json.Unmarshal([]byte(text), &ev); err != nil {
			return domain.Event{}, fmt.Errorf("line %d: %w", j.line, err)
		}
		if ev.Source != j.source {
			return domain.Event{}, fmt.Errorf("line %d: source %q, want %q", j.line, ev.Source, j.source)
		}
		return ev, nil
	}
	if err := j.sc.Err(); err != nil {
		return domain.Event{}, err
	}
	return domain.Event{}, io.EOF
}

// BankCSV reads the canonical bank statement CSV:
//
//	id,booked_at,amount,currency,direction,reference
//	B1,2026-12-01T10:22:00Z,1000.00,UAH,credit,PAY-1
//
// amount is a decimal with at most two decimals; direction is credit
// (money arrives at the provider) or debit. Bank-specific exports are
// converted to this format by a per-bank adapter (not in the skeleton).
type BankCSV struct {
	r   *csv.Reader
	row int
}

var bankHeader = []string{"id", "booked_at", "amount", "currency", "direction", "reference"}

// NewBankCSV checks the header row and returns a Reader over the rest.
func NewBankCSV(r io.Reader) (*BankCSV, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = len(bankHeader)
	cr.TrimLeadingSpace = true
	head, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("bank csv header: %w", err)
	}
	for i, want := range bankHeader {
		if strings.TrimSpace(strings.ToLower(head[i])) != want {
			return nil, fmt.Errorf("bank csv header: column %d is %q, want %q", i+1, head[i], want)
		}
	}
	return &BankCSV{r: cr, row: 1}, nil
}

func (b *BankCSV) Next() (domain.Event, error) {
	rec, err := b.r.Read()
	if err != nil {
		return domain.Event{}, err // io.EOF included
	}
	b.row++
	fail := func(err error) (domain.Event, error) {
		return domain.Event{}, fmt.Errorf("bank csv row %d: %w", b.row, err)
	}
	at, err := time.Parse(time.RFC3339, rec[1])
	if err != nil {
		return fail(err)
	}
	amount, err := domain.ParseDecimal(rec[2], 2)
	if err != nil {
		return fail(err)
	}
	var dir domain.Direction
	switch strings.ToLower(rec[4]) {
	case "credit":
		dir = domain.DirectionIn
	case "debit":
		dir = domain.DirectionOut
	default:
		return fail(fmt.Errorf("direction %q: want credit or debit", rec[4]))
	}
	return domain.Event{
		Source:     domain.SourceBank,
		ExternalID: rec[0],
		Asset:      strings.ToUpper(rec[3]),
		Amount:     amount,
		Direction:  dir,
		Ref:        rec[5],
		OccurredAt: at,
	}, nil
}

// Command recon-demo runs the whole pipeline in one process with the
// in-memory bus and store, over the sample files in testdata/demo.
// It needs no Kafka and no PostgreSQL:
//
//	go run ./cmd/recon-demo
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/OKaluzny/recon/internal/adapter/memory"
	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/ingest"
	"github.com/OKaluzny/recon/internal/matching"
	"github.com/OKaluzny/recon/internal/port"
)

func main() {
	dir := flag.String("dir", "testdata/demo", "directory with ledger.jsonl, chain.jsonl and bank.csv")
	flag.Parse()
	if err := run(context.Background(), *dir, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "recon-demo:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, dir string, out io.Writer) error {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	bus := memory.NewBus(1024)
	store := memory.NewStore()
	// A fixed clock makes the demo output the same on every run.
	clock := func() time.Time { return time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC) }
	engine := matching.New(store, matching.DefaultConfig(), clock, log)

	published := 0
	for _, src := range []struct {
		file   string
		reader func(io.Reader) (ingest.Reader, error)
	}{
		{"ledger.jsonl", func(r io.Reader) (ingest.Reader, error) { return ingest.NewJSONL(r, domain.SourceLedger), nil }},
		{"chain.jsonl", func(r io.Reader) (ingest.Reader, error) { return ingest.NewJSONL(r, domain.SourceChain), nil }},
		{"bank.csv", func(r io.Reader) (ingest.Reader, error) { return ingest.NewBankCSV(r) }},
	} {
		n, err := pumpFile(ctx, filepath.Join(dir, src.file), src.reader, bus)
		if err != nil {
			return fmt.Errorf("%s: %w", src.file, err)
		}
		published += n
	}
	bus.Close()

	if err := bus.Run(ctx, engine.Handle); err != nil {
		return err
	}
	if _, err := engine.Sweep(ctx); err != nil {
		return err
	}

	st, err := store.Stats(ctx)
	if err != nil {
		return err
	}
	breaks, err := store.ListBreaks(ctx, port.BreakFilter{Status: "open"})
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "events: %d published, %d matched, %d mismatched, %d open\n",
		published, st.Events[domain.StatusMatched], st.Events[domain.StatusMismatched], st.Events[domain.StatusOpen])
	fmt.Fprintf(out, "matches: %d\n", st.Matches)
	fmt.Fprintf(out, "open breaks: %d\n", len(breaks))
	for _, b := range breaks {
		fmt.Fprintf(out, "  %-20s %-5s diff=%-10s %v  %s\n", b.Kind, b.Asset, b.Diff, b.EventIDs, b.Detail)
	}
	return nil
}

func pumpFile(ctx context.Context, path string, open func(io.Reader) (ingest.Reader, error), p port.Publisher) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	r, err := open(f)
	if err != nil {
		return 0, err
	}
	return ingest.Pump(ctx, r, p)
}

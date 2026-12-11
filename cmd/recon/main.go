// Command recon is the production binary. One image; every role is
// scaled or scheduled on its own:
//
//	recon ingest  -source bank   -file statement.csv   read a file, publish events to Kafka
//	recon ingest-tron [-from-block N]                   follow TRC-20 transfers on Tron, publish events
//	recon balance-snapshot -asset USDT -tron -readings f   compare holdings with liabilities for one day
//	recon matcher                                       consume events, match, store in PostgreSQL
//	recon api                                           serve breaks and stats over HTTP
//
// Configuration comes from RECON_* environment variables
// (docs/development.md).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/OKaluzny/recon/internal/adapter/kafka"
	"github.com/OKaluzny/recon/internal/adapter/otelstore"
	"github.com/OKaluzny/recon/internal/adapter/postgres"
	"github.com/OKaluzny/recon/internal/adapter/tron"
	"github.com/OKaluzny/recon/internal/api"
	"github.com/OKaluzny/recon/internal/balance"
	"github.com/OKaluzny/recon/internal/config"
	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/ingest"
	"github.com/OKaluzny/recon/internal/matching"
	"github.com/OKaluzny/recon/internal/telemetry"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(log)
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: recon <ingest|ingest-tron|balance-snapshot|matcher|api> [flags]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Metrics and traces, when OTEL_EXPORTER_OTLP_ENDPOINT is set.
	stopTelemetry, err := telemetry.Setup(ctx, "recon-"+os.Args[1])
	if err != nil {
		log.Error("recon stopped", "command", os.Args[1], "err", err)
		os.Exit(1)
	}
	if telemetry.Enabled() {
		// A telemetry failure is logged, never fatal: the backend being
		// down must not stop reconciliation.
		otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { log.Warn("telemetry", "err", err) }))
	}

	cfg, err := config.Load()
	if err == nil {
		switch os.Args[1] {
		case "ingest":
			err = runIngest(ctx, cfg, log, os.Args[2:])
		case "ingest-tron":
			err = runIngestTron(ctx, cfg, log, os.Args[2:])
		case "balance-snapshot":
			err = runBalanceSnapshot(ctx, cfg, log, os.Args[2:])
		case "matcher":
			err = runMatcher(ctx, cfg, log)
		case "api":
			err = runAPI(ctx, cfg, log)
		default:
			err = fmt.Errorf("unknown command %q", os.Args[1])
		}
	}
	if stopErr := stopTelemetry(context.Background()); stopErr != nil {
		log.Warn("telemetry shutdown", "err", stopErr)
	}
	if err != nil {
		log.Error("recon stopped", "command", os.Args[1], "err", err)
		os.Exit(1)
	}
}

func runIngest(ctx context.Context, cfg config.Config, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
	source := fs.String("source", "", "chain, ledger or bank")
	file := fs.String("file", "", "input file; bank reads CSV, chain and ledger read JSON lines")
	if err := fs.Parse(args); err != nil {
		return err
	}
	f, err := os.Open(*file)
	if err != nil {
		return err
	}
	defer f.Close()

	var reader ingest.Reader
	switch src := domain.Source(*source); src {
	case domain.SourceBank:
		reader, err = ingest.NewBankCSV(f)
	case domain.SourceChain, domain.SourceLedger:
		reader = ingest.NewJSONL(io.Reader(f), src)
	default:
		err = fmt.Errorf("-source %q: want chain, ledger or bank", *source)
	}
	if err != nil {
		return err
	}

	pub, err := kafka.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
	if err != nil {
		return err
	}
	defer pub.Close()
	n, err := ingest.Pump(ctx, reader, pub)
	log.Info("ingest finished", "source", *source, "file", *file, "published", n)
	return err
}

// tronMaxBlocks is the size of one pass while catching up: the cursor is
// saved at least this often.
const tronMaxBlocks = 100

func runIngestTron(ctx context.Context, cfg config.Config, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("ingest-tron", flag.ContinueOnError)
	fromBlock := fs.Int64("from-block", -1,
		"first block to read when no position is saved yet; default: the newest final block")
	if err := fs.Parse(args); err != nil {
		return err
	}
	node, addresses, err := tronNode(cfg)
	if err != nil {
		return err
	}
	contract, err := tron.NormalizeAddress(cfg.TronContract)
	if err != nil {
		return err
	}
	rcfg := ingest.TronConfig{
		Asset:         cfg.TronAsset,
		Network:       "tron",
		Addresses:     addresses,
		Confirmations: cfg.TronConfirmations,
		MaxBlocks:     tronMaxBlocks,
	}

	store, err := postgres.New(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer store.Close()
	pub, err := kafka.NewPublisher(cfg.KafkaBrokers, cfg.KafkaTopic)
	if err != nil {
		return err
	}
	defer pub.Close()

	log.Info("tron ingest started", "contract", contract, "addresses", len(addresses),
		"confirmations", cfg.TronConfirmations)
	return ingest.Follower{
		// One cursor per token contract: two contracts are two readers.
		Name:      "tron:" + contract,
		Cursors:   store,
		Publisher: pub,
		Start: func(ctx context.Context) (int64, error) {
			if *fromBlock >= 0 {
				return *fromBlock, nil
			}
			return ingest.TronFinalBlock(ctx, node, cfg.TronConfirmations)
		},
		NewPass: func(ctx context.Context, from int64) (ingest.Pass, error) {
			return ingest.NewTron(ctx, node, rcfg, from)
		},
		Idle: cfg.TronPoll,
		Log:  log,
	}.Run(ctx)
}

// runBalanceSnapshot is one balance reconciliation of one asset
// (docs/adr/0007). It is meant to be started by a scheduler at the daily
// cut-off. A mismatch or an incomplete snapshot is a result, not a
// failure: the exit code is zero and the break is in the store.
func runBalanceSnapshot(ctx context.Context, cfg config.Config, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("balance-snapshot", flag.ContinueOnError)
	asset := fs.String("asset", "", "asset to reconcile, e.g. USDT")
	asOfFlag := fs.String("as-of", "", "cut-off, RFC 3339; default: 00:00 UTC of today")
	file := fs.String("readings", "", "JSON lines file of balance readings: the ledger export and holdings no reader covers")
	useTron := fs.Bool("tron", false, "read the holdings on Tron from the node (RECON_TRON_*)")
	holdings := fs.String("holdings", "", "every place the asset is held, comma separated: chain:<network> or bank; default with -tron: chain:tron")
	toleranceFlag := fs.String("tolerance", "0", "accepted shortfall, minor units")
	surplusFlag := fs.String("surplus-limit", "", "accepted surplus, minor units; empty: any surplus is accepted")
	maxSkew := fs.Duration("max-skew", 5*time.Minute, "how far a reading may be from the cut-off")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *asset == "" {
		return errors.New("-asset is required")
	}
	asOf := time.Now().UTC().Truncate(24 * time.Hour)
	if *asOfFlag != "" {
		var err error
		if asOf, err = time.Parse(time.RFC3339, *asOfFlag); err != nil {
			return fmt.Errorf("-as-of: %w", err)
		}
	}
	bcfg := balance.Config{
		MaxSkew: *maxSkew,
		Require: []balance.Requirement{{Side: domain.SideLiabilities, Source: domain.SourceLedger}},
	}
	var err error
	if bcfg.Tolerance, err = domain.ParseAmount(*toleranceFlag); err != nil || bcfg.Tolerance.Sign() < 0 {
		return fmt.Errorf("-tolerance %q: want a non-negative integer of minor units", *toleranceFlag)
	}
	if *surplusFlag != "" {
		limit, err := domain.ParseAmount(*surplusFlag)
		if err != nil || limit.Sign() < 0 {
			return fmt.Errorf("-surplus-limit %q: want a non-negative integer of minor units", *surplusFlag)
		}
		bcfg.SurplusLimit = &limit
	}
	if *holdings == "" && *useTron {
		*holdings = "chain:tron"
	}
	for _, place := range strings.Split(*holdings, ",") {
		source, network, _ := strings.Cut(strings.TrimSpace(place), ":")
		switch {
		case source == string(domain.SourceChain) && network != "":
		case source == string(domain.SourceBank) && network == "":
		default:
			return fmt.Errorf("-holdings %q: want chain:<network> or bank, comma separated", *holdings)
		}
		bcfg.Require = append(bcfg.Require, balance.Requirement{
			Side: domain.SideHoldings, Source: domain.Source(source), Network: network})
	}

	var readings []domain.BalanceReading
	if *file != "" {
		f, err := os.Open(*file)
		if err != nil {
			return err
		}
		readings, err = ingest.ReadBalanceReadings(f)
		f.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", *file, err)
		}
	}
	if *useTron {
		if *asset != cfg.TronAsset {
			return fmt.Errorf("-tron reads %s (RECON_TRON_ASSET), not %s", cfg.TronAsset, *asset)
		}
		node, addresses, err := tronNode(cfg)
		if err != nil {
			return err
		}
		// A node that cannot be reached fails the run and stores nothing,
		// so the scheduler can try again while the cut-off is still near.
		onChain, err := ingest.TronHoldings(ctx, node, cfg.TronAsset, "tron", addresses)
		if err != nil {
			return err
		}
		readings = append(readings, onChain...)
	}

	store, err := postgres.New(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer store.Close()
	_, _, err = balance.Job{Store: store, Log: log}.Run(ctx, *asset, asOf, readings, bcfg)
	return err
}

// tronNode builds the node client and the validated list of own
// addresses from the RECON_TRON_* settings.
func tronNode(cfg config.Config) (*tron.Client, []string, error) {
	if len(cfg.TronAddresses) == 0 {
		return nil, nil, errors.New("RECON_TRON_ADDRESSES is empty: no addresses to watch")
	}
	addresses := make([]string, len(cfg.TronAddresses))
	for i, a := range cfg.TronAddresses {
		var err error
		if addresses[i], err = tron.NormalizeAddress(a); err != nil {
			return nil, nil, fmt.Errorf("RECON_TRON_ADDRESSES: %w", err)
		}
	}
	contract, err := tron.NormalizeAddress(cfg.TronContract)
	if err != nil {
		return nil, nil, fmt.Errorf("RECON_TRON_CONTRACT: %w", err)
	}
	node, err := tron.New(cfg.TronURL, cfg.TronAPIKey, contract)
	return node, addresses, err
}

func runMatcher(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	store, err := postgres.New(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer store.Close()
	consumer, err := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaGroup, log)
	if err != nil {
		return err
	}
	defer consumer.Close()

	// The engine works through a store that counts and traces what
	// passes; the adapters report what only they can see.
	measured, err := otelstore.Wrap(store, nil, nil)
	if err != nil {
		return err
	}
	if err := store.RegisterMetrics(nil); err != nil {
		return err
	}
	if err := consumer.RegisterMetrics(nil); err != nil {
		return err
	}

	mcfg := matching.DefaultConfig()
	mcfg.Window, mcfg.Grace = cfg.MatchWindow, cfg.MatchGrace
	engine := matching.New(measured, mcfg, nil, log)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		ticker := time.NewTicker(cfg.SweepEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if n, err := engine.Sweep(ctx); err != nil && ctx.Err() == nil {
					log.Error("sweep failed", "err", err)
				} else if n > 0 {
					log.Info("sweep raised breaks", "count", n)
				}
			}
		}
	}()

	log.Info("matcher started", "topic", cfg.KafkaTopic, "group", cfg.KafkaGroup)
	err = consumer.Run(ctx, engine.Handle)
	cancel()
	<-sweepDone
	return err
}

func runAPI(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	store, err := postgres.New(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer store.Close()

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewHandler(store, store, log),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("api started", "addr", cfg.HTTPAddr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

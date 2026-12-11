# recon

A reconciliation service for crypto providers. It takes events from three
sources (a blockchain, the provider's internal ledger, a bank), pairs
them, and reports what does not pair: a deposit on chain that was never
credited, a withdrawal in the ledger that never left, an amount that
differs between two systems.

This repository is a skeleton: the core works end to end and is tested,
the edges are thin and meant to be extended.

## Quick start

No infrastructure needed:

```sh
make demo
```

```
events: 10 published, 6 matched, 2 mismatched, 2 open
matches: 3
open breaks: 3
  amount_mismatch      USDT  diff=500000     [ledger:L3 chain:tx_c:0]  ref tx_c: ledger 25000000, chain 24500000
  missing_counterpart  USDT  diff=10000000   [chain:tx_d:0]  chain event has no counterpart in [ledger]
  missing_counterpart  UAH   diff=50000      [ledger:L5]  ledger event has no counterpart in [bank]
```

With Kafka and PostgreSQL:

```sh
make up migrate                             # Kafka 4.3 (KRaft) + PostgreSQL 18, schema
go run ./cmd/recon matcher &                # consume, match, store
go run ./cmd/recon api &                    # http://localhost:8080
go run ./cmd/recon ingest -source ledger -file testdata/demo/ledger.jsonl
go run ./cmd/recon ingest -source chain  -file testdata/demo/chain.jsonl
go run ./cmd/recon ingest -source bank   -file testdata/demo/bank.csv
curl localhost:8080/v1/stats
```

To follow USDT transfers on Tron instead of reading a chain file:

```sh
RECON_TRON_ADDRESSES=T...,T... RECON_TRON_API_KEY=... go run ./cmd/recon ingest-tron
```

Breaks for one-sided events appear after the grace period
(`RECON_MATCH_GRACE`, one hour by default) at the next sweep.

## Layout

```
cmd/recon            production binary: ingest | ingest-tron | balance-snapshot | matcher | api
cmd/recon-demo       the same pipeline in one process, in memory
internal/domain      Event, Amount, Match, Break, BalanceSnapshot (standard library only)
internal/matching    the matching rules and the sweep
internal/balance     holdings against liabilities, once a day
internal/port        interfaces between the core and the outside
internal/ingest      source formats -> canonical events
internal/adapter     memory | kafka | postgres implementations of the ports; tron node client; otelstore metrics decorator
internal/api         read-only HTTP API
internal/telemetry   OpenTelemetry setup (OTLP), on when OTEL_EXPORTER_OTLP_ENDPOINT is set
internal/config      RECON_* environment variables
migrations           SQL schema (goose format)
deploy               docker-compose for local infrastructure, Grafana dashboard
docs                 architecture, data model, development guide, ADRs
```

## Documentation

| Document | What it answers |
| --- | --- |
| [docs/architecture.md](docs/architecture.md) | How the parts fit, how matching works, how it scales |
| [docs/data-model.md](docs/data-model.md) | The event wire format and the database schema |
| [docs/development.md](docs/development.md) | Configuration, commands, how to add a source or a rule |
| [docs/adr/](docs/adr/) | Why the stack and the main design choices are what they are |

## Verification status

What was checked when the skeleton was written, and what was not:

| Part | Status |
| --- | --- |
| `domain`, `matching`, `ingest`, `api`, `adapter/memory`, `cmd/recon-demo` | Compiled, `go vet` clean, tests pass with the race detector. Run with the Go 1.24.7 toolchain; `go.mod` asks for 1.26, the oldest supported release |
| `migrations/00001_init.sql` and every SQL statement in `adapter/postgres` | Executed against PostgreSQL 16; a uint256-max amount round-trips |
| `adapter/kafka`, `adapter/postgres`, `cmd/recon` | Compiled against franz-go 1.22.4 and pgx 5.13.0 with Go 1.26.0. Run end to end on Kafka 4.3.2 and PostgreSQL 18 with `testdata/demo`: same result as `make demo`, and ingesting the files a second time changes nothing. Integration tests (`make test-integration`) cover the store contract, rollback, concurrent delivery, and the consumer's ordering, redelivery and shutdown |
| `deploy/docker-compose.yml`, `Dockerfile` | Run: compose starts healthy and creates the topic; the image builds and its `api` command serves from the database |
| `ingest-tron`, `adapter/tron` | Unit tests against a fake chain and a scripted HTTP node. Run once against a public mainnet node: for three blocks, the 83 events of a busy address equalled the raw logs in ID, direction, amount and time. Not run for hours, not run with an API key |
| `balance-snapshot`, `internal/balance` | Unit tests; store contract on memory and PostgreSQL. Run on the local stand with a synthetic ledger file and a live node: the wallet balance read equalled the figure of an independent API; mismatch, incomplete and repeated runs behaved as specified. Never run against a real ledger export |
| Metrics, traces, dashboard | Unit and integration tests of every metric and of the trace across Kafka. Run on the local stand with `grafana/otel-lgtm` 0.42.0: all five metrics arrived in Prometheus, one trace spanned ingest, matcher and the database transaction, and every panel of the dashboard returned data. Not run against a production collector |
| CI workflow | **Not run**: the repository has not been pushed to GitHub yet |

After cloning: `make lint test build`.

## Status and limits

- Two matching rules: exact reference, and amount inside a time window.
  No one-to-many matching (batch payouts, split deposits) yet.
- One chain reader: TRC-20 transfers of one token on Tron. No native
  TRX, no other chains. No bank-specific parsers: ledger events arrive
  as canonical JSON lines, bank statements as canonical CSV.
- Balance reconciliation (wallets against liabilities, ADR 0007) reads
  wallets on Tron only; every other holding and the ledger totals come
  from a file the client's systems have to export. Its assumptions about
  the ledger are not confirmed with a real one.
- No authentication on the HTTP API. Do not expose it.
- Metrics and traces (OpenTelemetry, ADR 0008) cover the matcher. The
  chain reader, the balance job and the HTTP API have no metrics of
  their own yet, and there are no alert rules.

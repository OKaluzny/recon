# Development guide

## Requirements

- Go 1.26 or newer (the supported releases at the time of writing are
  1.26 and 1.27).
- Docker with Compose, for Kafka and PostgreSQL.

## First run

```sh
make rename MODULE=github.com/<you>/recon
make lint test build
make demo
```

## Commands

`make help` lists them. The ones used daily: `make demo`, `make test`,
`make test-integration`, `make lint`, `make up`, `make up-obs`, `make migrate`,
`make down`.

## Configuration

| Variable | Default | Used by |
| --- | --- | --- |
| `RECON_KAFKA_BROKERS` | `localhost:9092` | ingest, matcher |
| `RECON_KAFKA_TOPIC` | `recon.events.v1` | ingest, matcher |
| `RECON_KAFKA_GROUP` | `recon-matcher` | matcher |
| `RECON_POSTGRES_DSN` | `postgres://recon:recon@localhost:5432/recon?sslmode=disable` | matcher, api |
| `RECON_HTTP_ADDR` | `:8080` | api |
| `RECON_MATCH_WINDOW` | `30m` | matcher: time window of the `amount_window` rule |
| `RECON_MATCH_GRACE` | `1h` | matcher: age at which a lone event becomes a break |
| `RECON_SWEEP_EVERY` | `1m` | matcher: sweep interval |
| `RECON_TRON_ADDRESSES` | none, required | ingest-tron: the provider's own addresses, comma separated, base58 or hex |
| `RECON_TRON_URL` | `https://api.trongrid.io` | ingest-tron: HTTP API of a Tron node |
| `RECON_TRON_API_KEY` | empty | ingest-tron: sent as `TRON-PRO-API-KEY`. Public gateways throttle anonymous clients within seconds |
| `RECON_TRON_CONTRACT` | USDT (`TR7NHqje…Lj6t`) | ingest-tron: the token contract |
| `RECON_TRON_ASSET` | `USDT` | ingest-tron: the asset ticker of that contract in events |
| `RECON_TRON_CONFIRMATIONS` | `20` | ingest-tron: blocks that must follow a block before it is read |
| `RECON_TRON_POLL` | `3s` | ingest-tron: pause when there is no new final block |

`ingest-tron` also uses `RECON_KAFKA_*` and `RECON_POSTGRES_DSN` (its
cursor lives in the database).

```sh
export RECON_TRON_ADDRESSES=T...,T...
go run ./cmd/recon ingest-tron                    # first run: starts at the newest final block
go run ./cmd/recon ingest-tron -from-block 88000000   # first run: backfill from a block
```

`-from-block` counts only while no cursor is saved; afterwards the
reader continues from the cursor. The API key is a credential: keep it
in the environment, never in the repository.

When the default host ports are taken, move the local infrastructure
with `RECON_KAFKA_PORT` and `RECON_POSTGRES_PORT` and point the
services at the same ports:

```sh
RECON_KAFKA_PORT=29092 RECON_POSTGRES_PORT=25432 make up
make migrate DSN='postgres://recon:recon@localhost:25432/recon?sslmode=disable'
export RECON_KAFKA_BROKERS=localhost:29092
export RECON_POSTGRES_DSN='postgres://recon:recon@localhost:25432/recon?sslmode=disable'
```

`make down` needs no variables: the compose project is always `recon`.

Per-asset tolerance (`matching.Config.Tolerance`) is not configurable
from the environment yet; it is zero for every asset.

## Balance reconciliation

One run compares one asset for one cut-off and exits (ADR 0007). Start
it from a scheduler at the daily cut-off, 00:00 UTC, as soon as the
ledger export for that moment exists:

```sh
recon balance-snapshot -asset USDT -tron -readings /exports/ledger-2026-12-08.jsonl
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `-asset` | required | The asset to reconcile |
| `-as-of` | 00:00 UTC of today | The cut-off, RFC 3339 |
| `-readings` | none | JSON lines file of balance readings (docs/data-model.md). Readings of other assets are ignored, so one export serves every asset |
| `-tron` | off | Read the holdings on Tron from the node, for the addresses and contract of `RECON_TRON_*` |
| `-holdings` | `chain:tron` with `-tron` | Every place the asset is held: `chain:<network>` or `bank`, comma separated. A place without a reading makes the snapshot incomplete |
| `-tolerance` | `0` | Accepted shortfall, minor units |
| `-surplus-limit` | none | Accepted surplus, minor units. Without it any surplus is accepted |
| `-max-skew` | `5m` | How far a reading may be from the cut-off |

The exit code is zero for `balanced`, `mismatch` and `incomplete`
alike: those are results, stored and visible in the API. It is non-zero
when the run could not be made (node unreachable, invalid file,
database down); nothing is stored then, and a retry is safe. A retry
after a stored result changes nothing: one snapshot per asset and day.

The node is read "now", so run the job at the cut-off. Started hours
late it stores an honest `incomplete`.

## Metrics and traces

Telemetry starts when the standard OpenTelemetry variable is set, and
uses the other standard `OTEL_*` variables as well:

| Variable | Meaning |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP/HTTP endpoint, e.g. `http://localhost:4318`. Unset: no telemetry |
| `OTEL_METRIC_EXPORT_INTERVAL` | Milliseconds between metric exports, default 60000 |
| `OTEL_SERVICE_NAME` | Overrides the service name, by default `recon-<command>` |
| `OTEL_EXPORTER_OTLP_HEADERS` | Headers for the collector, e.g. an authorisation token. A credential: environment only |

Locally:

```sh
make up-obs                                   # adds the collector and Grafana
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
go run ./cmd/recon matcher &
go run ./cmd/recon ingest -source ledger -file testdata/demo/ledger.jsonl
open http://localhost:3000/d/recon            # the dashboard; traces under Explore -> Tempo
```

`RECON_GRAFANA_PORT` and `RECON_OTLP_PORT` move the host ports, like
the other `RECON_*_PORT` variables.

| Metric (name in Prometheus) | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `recon.events` (`recon_events_total`) | counter | `source`, `status` | Events by outcome: `stored`, `duplicate` (a redelivery), `matched`, `mismatched` |
| `recon.events.open` (`recon_events_open`) | gauge | `source` | Events without a counterpart now |
| `recon.breaks.open` (`recon_breaks_open`) | gauge | `kind` | Unresolved breaks now |
| `recon.match.delay` (`recon_match_delay_seconds`) | histogram | `source` | Seconds from `occurred_at` to the match |
| `recon.kafka.consumer.lag` (`recon_kafka_consumer_lag`) | gauge | `group`, `topic`, `partition` | Records published and not committed |

All of them come from the matcher. The dashboard is
`deploy/grafana/recon-dashboard.json`; a change made in the Grafana UI
is lost on restart unless it is exported back into that file.

What to alert on first: `recon_breaks_open{kind="balance_mismatch"} > 0`,
a rising `recon_breaks_open`, and a `recon_kafka_consumer_lag` that
does not return to zero.

## HTTP API

| Request | Response |
| --- | --- |
| `GET /healthz` | `200 {"status":"ok"}`, or `503` when the store is unreachable |
| `GET /v1/breaks?status=open\|resolved\|all&limit=1..1000` | `{"breaks":[…]}`; default `status=open`, `limit=100` |
| `GET /v1/balances?asset=…&limit=1..1000` | `{"snapshots":[…]}` with their components, newest cut-off first; default `limit=30` |
| `GET /v1/stats` | Event counts by status, match count, open breaks by kind |

Amounts in responses are strings of minor units.

## How to add a source format

1. Implement `ingest.Reader` in `internal/ingest`. `Next` returns one
   `domain.Event` per call and `io.EOF` at the end.
2. Set `Source`, `ExternalID`, `Asset`, `Amount`, `Direction`,
   `OccurredAt`; set `Network` for chain events, `Ref` when the source
   has one. `Pump` fills `ID` and validates.
3. `ExternalID` must be the same every time the same record is read,
   or redeliveries become duplicates.
4. Add tests with malformed input, then wire the reader into
   `runIngest` in `cmd/recon/main.go`.

A source without an end (a chain) is an `ingest.Pass` run by
`ingest.Follower`; `ingest/tron.go` is the example. Put the network
client behind an interface in `ingest`, implement it in
`internal/adapter/<chain>`, and test the reader against a fake.

## How to add a matching rule

1. Add a `domain.Rule` constant.
2. Add a method on `matching.Engine` and call it from `Handle` after the
   stricter rules.
3. If it needs a new query, add it to `port.Tx` and implement it in
   both `adapter/memory` and `adapter/postgres`.
4. Add table tests in `engine_test.go`, with both arrival orders.
5. Describe the rule in `docs/architecture.md`.

## Testing

- Unit tests sit next to the code and use the memory adapters.
- `cmd/recon-demo/main_test.go` is the end-to-end test of the core.
- `internal/adapter/storetest` is the contract of `port.Store` as tests.
  It runs on the memory store in `make test` and on PostgreSQL in
  `make test-integration`, so the two cannot drift apart. A new `port.Tx`
  method gets its cases there.
- `make test-integration` runs the adapter tests behind the
  `integration` build tag. They start `postgres:18` and
  `apache/kafka:4.3.2` with testcontainers-go, apply the files in
  `migrations/`, and need only a running Docker. They take about half a
  minute, which is why they are not part of `make test`.

## Migrations

Files in `migrations/` are in goose format. Add a new numbered file for
every change; never edit one that has been applied anywhere.

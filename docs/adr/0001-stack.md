# ADR 0001: Technology stack

Status: accepted, 2026-12-07

## Decision

| Concern | Choice | Why |
| --- | --- | --- |
| Language | Go (supported releases: 1.26, 1.27) | Static binaries, cheap concurrency, strong standard library; the team knows it |
| Bus | Apache Kafka 4.3 in KRaft mode | Ordered, replayable log; replay is how a matching bug gets fixed after the fact. ZooKeeper is gone since 4.0 |
| Kafka client | `github.com/twmb/franz-go` | Pure Go (no cgo, static builds), full protocol coverage, actively maintained |
| Database | PostgreSQL 18 | Transactions and row locks are what matching correctness rests on; `numeric` holds a uint256 exactly |
| PostgreSQL driver | `github.com/jackc/pgx/v5` | The standard native driver and pool for Go |
| Migrations | goose, plain SQL files | SQL stays readable and reviewable; no ORM |
| HTTP | `net/http` with method-and-path patterns | The standard library router is enough for a small read API |
| Logging | `log/slog`, JSON | Standard library, structured |
| Configuration | Environment variables | Twelve-factor; no config library |

The core has no third-party dependencies. The binaries have these,
all confined to `internal/adapter/*`, `internal/telemetry` and `cmd`:

| Module | Why |
| --- | --- |
| `github.com/twmb/franz-go` | Kafka client, see above |
| `github.com/twmb/franz-go/pkg/kadm` | Kafka admin requests from the same client: the consumer group lag is asked from the broker (ADR 0008) |
| `github.com/jackc/pgx/v5` | PostgreSQL driver, see above |
| `go.opentelemetry.io/otel`, `/sdk`, `/sdk/metric` | The vendor-neutral standard for metrics and traces; the API is stable and the backend stays a deployment choice (ADR 0008) |
| `go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp`, `/otlpmetric/otlpmetrichttp` | OTLP over HTTP: one port and it passes ordinary HTTP proxies. The gRPC library is still compiled in, as a dependency of the OTLP protocol package |

Test-only, behind the `integration` build tag:

| Module | Why |
| --- | --- |
| `github.com/testcontainers/testcontainers-go` | Starts the real Kafka and PostgreSQL images for the adapter tests and removes them afterwards, with no setup beyond Docker. Only the core module is used: its Kafka module supports the Confluent image only, and the tests run the image of `deploy/docker-compose.yml` |
| `github.com/moby/moby/api` | Already required by testcontainers-go; imported directly for the type of a fixed host port binding, which a Kafka broker needs to advertise itself |

## Considered and not chosen

- **PostgreSQL 19.** Released on 2026-11-19, less than three weeks before
  this decision. Version 18 has a year of point releases behind it. Move
  to 19 after its first few minor releases.
- **CockroachDB.** Horizontal write scaling is not needed at prototype
  volumes, and it costs operational weight. The store is behind a port;
  revisit when one PostgreSQL primary is the measured limit.
- **An ORM (GORM, ent).** The queries are few and their locking
  behaviour matters; hand-written SQL makes it visible.
- **A decimal library for money.** Integers in minor units are exact and
  need no dependency (ADR 0003).
- **A web framework.** Nothing in the API needs one.

## Planned additions

- A dead-letter topic for undecodable records.

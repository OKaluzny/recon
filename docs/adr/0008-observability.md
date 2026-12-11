# ADR 0008: Observability

Status: accepted, 2026-12-07

## Decision

Metrics and traces go out through OpenTelemetry over OTLP/HTTP. The
core (`domain`, `matching`, `balance`) is not instrumented and does not
import OpenTelemetry: everything is measured at its edges.

| Signal | Where it is produced | Why there |
| --- | --- | --- |
| `recon.events` counter by `source` and `status` (`stored`, `duplicate`, `matched`, `mismatched`) | `adapter/otelstore`, a decorator of `port.Store` | The engine reaches the store only through the port, so a decorator sees every outcome without the engine knowing |
| `recon.match.delay` histogram by `source`, seconds from `occurred_at` to the match | `adapter/otelstore` | Same. The decorator remembers the events a transaction touched, because `SaveMatch` carries only IDs |
| `recon.breaks.open` gauge by `kind`, `recon.events.open` gauge by `source` | `adapter/postgres` | A current count is a property of the database, not of what one process saw |
| `recon.kafka.consumer.lag` gauge by `partition` | `adapter/kafka` | Asked from the broker |
| Trace: `publish event` -> `process event` -> `store.transaction` | `adapter/kafka` and `adapter/otelstore` | The context travels in Kafka record headers (W3C trace context) |

Rules behind the table:

1. **Counters report on commit.** What a rolled-back transaction did is
   not counted; it changed nothing.
2. **Gauges read open rows only**, through the partial indexes. Their
   cost does not grow with history. That is also why there is no gauge
   of matched events: it would count the whole table on every
   collection. The rate of matching is in the counter.
3. **Gauges report zero.** A kind with no open breaks has no row in the
   query; the gauge still sends 0, or a dashboard keeps the last value
   for ever.
4. **Lag comes from the broker**, not from the consumer's own polls. A
   matcher that is stuck does not poll, and that is exactly when lag has
   to be right.
5. **Telemetry is optional and never fatal.** It starts when
   `OTEL_EXPORTER_OTLP_ENDPOINT` is set. An export that fails is logged
   as a warning; reconciliation goes on.
6. **No account identifiers** in attributes. An event ID
   (`<source>:<external_id>`) is on spans, not on metrics: it would be
   one time series per event.

Configuration is the standard `OTEL_*` variables, not `RECON_*` ones:
the SDK and every collector already understand them.

## Local stack

`make up-obs` adds one container, `grafana/otel-lgtm`: a Collector,
Prometheus, Tempo and Grafana preconfigured together, with the
dashboard of `deploy/grafana/` loaded. It is a development image. In
production the services send to the organisation's own collector and
nothing in this repository changes but the endpoint.

## Consequences

- A sweep is a transaction without a Kafka record, so each sweep is a
  one-span trace of its own.
- `recon.events` counts per process since its start, as counters do; use
  rates. The gauges are the source for current totals.
- The lag gauge and the open gauges cost one broker request and two
  small queries per export interval (60 s by default).
- Logs are not exported over OTLP. They stay JSON on stderr with
  `log/slog`, for the platform's log collection.
- `ingest-tron`, `balance-snapshot` and `api` start the SDK and emit the
  publish spans, but have no metrics of their own yet (blocks behind the
  chain head, HTTP request duration).

## Alternatives

- **Instrument the engine directly.** Fewer moving parts, but the core
  would import a telemetry library and every test of a matching rule
  would run through it. ADR 0002 says no.
- **Prometheus client and a scrape endpoint.** Simpler for metrics, but
  a second mechanism would be needed for traces, and short-lived
  commands (`ingest`, `balance-snapshot`) cannot be scraped.
- **franz-go's `kotel` plugin.** Ready-made Kafka spans and metrics, one
  more module. The hand-written part is forty lines and names things
  the way this service does.
- **Separate containers for Collector, Prometheus, Tempo and Grafana.**
  Closer to production, four services and three configuration files for
  something that only has to work on a laptop.

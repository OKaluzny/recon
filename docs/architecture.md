# Architecture

## Purpose

A provider of crypto services keeps the same movement of funds in up to
three places: the blockchain, its own ledger, and a bank. The service
checks continuously that these records agree and shows a person the
ones that do not.

## The pipeline

```
 chain  ──┐                                             ┌──> breaks (API)
 ledger ──┼──> ingest ──> Kafka ──> matcher ──> PostgreSQL ──┼──> stats  (API)
 bank   ──┘   (Readers)  (events)   (Engine)   (events,       └──> reports (planned)
                                                matches, breaks)
```

1. **Ingest.** A `Reader` per source format turns input into canonical
   `domain.Event` values. `ingest.Pump` validates and publishes them.
   Files are read once; a chain is followed for ever (see "Following a
   chain" below).
2. **Bus.** One Kafka topic, `recon.events.v1`, carries all events. The
   record key is `asset|network`.
3. **Matcher.** `matching.Engine.Handle` stores each event and tries to
   pair it, inside one database transaction. `Engine.Sweep` runs on a
   timer and reports events that stayed alone too long.
4. **Store.** PostgreSQL holds events, matches and breaks.
5. **API.** Read-only HTTP over the store.

## Ports and adapters

The core (`domain`, `matching`, `balance`) knows only the interfaces in
`internal/port`:

| Port | Production adapter | Test and demo adapter |
| --- | --- | --- |
| `Publisher`, `Consumer` | `adapter/kafka` (franz-go) | `adapter/memory.Bus` |
| `Store`, `Tx` | `adapter/postgres` (pgx) | `adapter/memory.Store` |
| `CursorStore` | `adapter/postgres` | `adapter/memory.Store` |
| `BalanceStore` | `adapter/postgres` | `adapter/memory.Store` |

`ingest.TronNode` is the same idea one level out: the Tron reader knows
the interface, `adapter/tron` implements it over HTTP, tests use a fake
chain.

Dependencies point inward: adapters import the core, never the reverse.
This is why the whole pipeline runs and is tested without Kafka or
PostgreSQL (`cmd/recon-demo`).

## How matching works

The ledger is the hub. A crypto ledger entry (it has a network) pairs
with a chain event; a fiat ledger entry pairs with a bank event. Chain
and bank events never pair with each other.

Direction is always from the provider's point of view: `in` is money
arriving at the provider. A client deposit is `in` in all three sources.

For each new event, in one transaction:

1. **Insert.** If the ID already exists, stop: it is a redelivery.
2. **Rule `exact_ref`.** Look for an open counterpart with the same
   reference (transaction hash, payment reference), asset and direction.
   - Amounts equal within the asset's tolerance: a **match**.
   - Otherwise: an **`amount_mismatch` break**; both events become
     `mismatched`.
3. **Rule `amount_window`.** If nothing paired by reference, look for
   open counterparts with the same asset, network, direction and exact
   amount within `Window` of the event time. Used only when at least one
   side has no reference: two events with different references are
   different transfers.
   - Exactly one candidate: a **match**.
   - Several: the event stays open. Picking one could pair the wrong
     transfers, and a wrong match hides a real problem.
4. Otherwise the event stays `open`.

`Sweep` turns open events older than `Grace` into
**`missing_counterpart` breaks**. If the counterpart arrives later, the
match resolves the break (`resolved_at` is set; the break is kept).

Event states: `open` -> `matched`, or `open` -> `mismatched`.

## Following a chain

`recon ingest-tron` publishes the TRC-20 transfers of one token (USDT by
default) to and from the provider's addresses.

- It reads block by block through the node's HTTP API and keeps only
  `Transfer` logs of the token contract in successful transactions.
- A block is read when 20 blocks follow it (`RECON_TRON_CONFIRMATIONS`),
  so every published event is final.
- The event's `external_id` is `<transaction hash>:<log index>` and its
  `ref` is the transaction hash, which is what the ledger records for a
  deposit or withdrawal: the pair matches by `exact_ref`.
- A transfer from one own address to another is an outgoing and an
  incoming movement: two events, `…:out` and `…:in`.
- Transfers of zero are dropped: nothing moved.
- The reader works in passes of at most 100 blocks and saves its
  position in PostgreSQL after each pass was published. A restart
  repeats at most one pass, and the matcher drops the repeated events by
  ID. ADR 0006 has the reasoning.
- An empty answer for a block is accepted only if the node also returns
  the block itself; a node that lags behind cannot make the reader skip.

## Balance reconciliation

Matching proves that every movement has a counterpart. It does not
prove the totals: a wrong opening balance or a transfer both sides
missed leaves no unmatched event. `recon balance-snapshot` closes that
gap once a day per asset (ADR 0007):

```
 node (balanceOf per own address) ──┐
 readings file (ledger totals,      ├──> balance.Compare ──> balance_snapshots
   holdings on other networks)    ──┘                    └──> break balance_mismatch
```

- **holdings** are the wallets (and bank accounts); **liabilities** are
  the client balances by the ledger. `diff = holdings - liabilities`;
  negative is a shortfall.
- A shortfall beyond the tolerance is a `balance_mismatch` break. A
  surplus is one only above a configured limit: the provider's own
  funds usually sit in the same wallets.
- Every place the asset is held is listed up front. If one of them did
  not report, or reported for a moment more than five minutes from the
  cut-off, the snapshot is `incomplete`: nothing is concluded and no
  break is raised. A partial sum compared with a full one would be a
  false alarm, or a false calm.
- A snapshot is written once per asset and day. The break is resolved,
  not deleted, when a later snapshot of the asset balances.
- The snapshot also records what the open events would explain
  (`in_transit`): a deposit seen on the chain and not yet credited is a
  legitimate difference. The status does not depend on it.
- The job is a one-shot command. The schedule belongs to the
  orchestrator.

## Observability

Metrics and traces leave through OpenTelemetry (ADR 0008). The core is
not instrumented; the measuring happens around it:

```
 ingest ──publish event──> Kafka ──process event──> otelstore ──> PostgreSQL
            (span)        (context in        (span)   (span store.transaction,
                           record headers)             counters, match delay)
```

- `adapter/otelstore` wraps the store the engine works through. It
  counts events by source and outcome and measures how long an event
  waited for its match, and reports only what was committed.
- `adapter/postgres` reports the current number of open breaks and open
  events; `adapter/kafka` reports the consumer group lag.
- One trace follows an event from the publisher through Kafka to the
  commit of its database transaction.

Without `OTEL_EXPORTER_OTLP_ENDPOINT` nothing is exported.

## Delivery guarantees

- Kafka delivery is at least once. Offsets are committed after the
  handler succeeded for every record of a poll.
- The event ID (`<source>:<external_id>`) is the idempotency key, so a
  redelivery is a no-op. Together this gives effectively-once results.
- Storing an event and pairing it happen in one transaction: there is no
  state in which an event is stored but its match was lost.
- A record that cannot be decoded, or an event that fails validation, is
  logged and skipped: it can never succeed, and blocking the partition
  would stop reconciliation for everything behind it. A dead-letter
  topic for such records is a planned addition.
- An infrastructure error (database down) stops the matcher without
  committing; the orchestrator restarts it and the records are read
  again.

## Scaling

- **Ingest** of files is stateless: run one process per source or per
  file. A chain reader keeps a cursor: run one per token contract.
- **Matcher** scales with the partitions of the topic: run up to one
  instance per partition in the same consumer group. All events that can
  pair share a key (`asset|network`), so one partition sees them in
  order and two instances never race for the same pair. Candidate
  queries also lock rows (`FOR UPDATE`), so an event is never matched
  twice even without the partitioning. The locks do not stop two
  instances from missing each other's insert and leaving a pair open;
  only the shared key does (ADR 0005).
- **Hot assets.** One key per asset and network means one busy asset is
  handled by one instance. When that becomes the limit, split the key
  (for example by a hash of the reference for events that have one) and
  close the missed-pair race first (ADR 0005). Measure first.
- **Store.** Candidate lookups use partial indexes over open events
  only, so they stay small as history grows. The next steps, when
  needed: partition `events` by month, move old matched events to cold
  storage, add a read replica for the API.
- **API** is stateless: run as many instances as needed.

## What the service must never do

It reads. It holds no private keys, signs nothing, moves no funds, and
does not change the client's ledger. Access to client systems should be
read-only credentials.

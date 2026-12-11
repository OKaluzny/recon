# ADR 0006: Continuous readers and their cursors

Status: accepted, 2026-12-07

## Context

A file is read once from start to end. A blockchain has no end: the
reader has to run for ever and, after a restart, continue where it
stopped. If it starts too late it skips transfers, and a skipped
transfer is a false `missing_counterpart` break or, worse, a deposit
nobody notices. If it starts too early it publishes events twice.

## Decision

1. A continuous source is read in **passes** (`ingest.Pass`): a bounded
   stretch, at most 100 blocks for Tron. A pass is an ordinary `Reader`
   that also reports the position after it.
2. The position is a **cursor** in PostgreSQL (`ingest_cursors`, one row
   per source), behind `port.CursorStore`. For a chain it is the number
   of the next block to read.
3. `ingest.Follower` saves the cursor **after** every event of the pass
   was published. A crash in between repeats the pass. The repeated
   events have the same IDs, and the matcher drops them (ADR 0004). So:
   no gaps, and duplicates on the bus without effect.
4. With no cursor yet, the start position is chosen (the newest final
   block, or `-from-block`) and **saved before reading**. Otherwise a
   crash during the first pass would make the next start later.
5. A cursor never moves backwards: a save with a lower position is
   ignored.
6. A block is read only when `Confirmations` blocks follow it (20 for
   Tron by default; the network finalises after about 19). The reader
   does not handle reorganisations below that depth: by the data model a
   later correction is a new event.

## Consequences

- The Tron ingest process needs PostgreSQL as well as Kafka. File ingest
  still needs only Kafka.
- Two instances with the same cursor are safe but pointless: both
  publish the same events. Run one per token contract.
- Changing the set of watched addresses does not re-read history. To
  cover the past of a new address, run a second reader from an old
  block; the IDs of events already published stay the same.
- An event that fails validation stops the reader at its block instead
  of being skipped. Known harmless cases (transfers of zero) are
  filtered in the reader. This is deliberate: a silent skip on the chain
  side is exactly the kind of error this service exists to find.

## Alternatives

- **A local file.** No dependency on the database, but the position is
  lost when the process moves to another host.
- **A compacted Kafka topic.** Keeps ingest free of PostgreSQL, at the
  cost of a consumer inside the producer and no atomic "never
  backwards" check.
- **Saving the cursor before publishing.** No duplicates on the bus, but
  a crash loses the pass: at-most-once, the wrong trade for
  reconciliation.
- **Kafka transactions for cursor and events together.** Exactly-once on
  the bus. Unnecessary while event IDs make redelivery harmless.

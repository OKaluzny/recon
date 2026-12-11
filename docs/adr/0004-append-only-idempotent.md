# ADR 0004: Append-only events and idempotent handling

Status: accepted, 2026-12-07

## Decision

- An event is identified by `<source>:<external_id>`. Inserting an
  existing ID does nothing.
- Events are never edited or deleted; only `status` changes. A
  correction in a source (a reversed posting, a chain reorganisation) is
  a new event.
- Breaks are never deleted. A resolved break keeps its row and gets
  `resolved_at`.
- Match and break IDs are derived from event IDs, so creating them twice
  is also a no-op.

## Why

- Kafka delivers at least once. Idempotent handling turns that into
  correct results without distributed transactions.
- The history of what was known and when is the audit trail a regulated
  client will be asked for.
- Replaying the topic into an empty database rebuilds the same state,
  which is how a fixed matching rule is applied to old data.

## Consequences

- Adapters must produce stable external IDs. An ID that changes between
  reads creates duplicates that no later step can detect.
- Reversals are not modelled yet: a compensating event currently shows
  up as an unmatched event. Linking it to the original is future work.

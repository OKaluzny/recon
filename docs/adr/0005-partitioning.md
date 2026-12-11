# ADR 0005: Partition key and concurrency

Status: accepted, 2026-12-07

## Context

Two matcher instances that handle the two halves of one pair at the same
moment can each miss the other's insert and leave both events open.

## Decision

1. The record key is `asset|network`. Every pair shares it (both rules
   require equal asset and network), so both halves go to one partition
   and are handled one after the other.
2. Candidate queries take row locks (`SELECT … FOR UPDATE`) and
   `SaveMatch` checks that both events were still open. If the key
   scheme changes, a double match is still impossible.

Note that a fiat ledger entry and a bank event both have an empty
network, so they share the key `UAH|`.

## Consequences

- Parallelism is bounded by the number of distinct asset and network
  pairs, and one busy asset is handled by one instance.
- Row locks do not close the "both miss each other" race under
  read-committed isolation; only the shared key does. If the key is ever
  split, add a retry of open events (the sweep is the natural place) or
  an advisory lock per pairing key.

## Alternatives

- **Key by reference.** Better spread, but the `amount_window` rule
  pairs events that have no common reference.
- **Serializable transactions.** Correct without key discipline, at the
  cost of retries under load. A reasonable next step if the key must be
  split.

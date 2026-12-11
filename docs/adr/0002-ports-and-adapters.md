# ADR 0002: Ports and adapters

Status: accepted, 2026-12-07

## Context

Matching rules are the product. They must be testable in milliseconds
and must survive a change of bus or database.

## Decision

`internal/domain` and `internal/matching` depend on the standard library
and on the interfaces in `internal/port`. Kafka, PostgreSQL and HTTP are
adapters that implement or use those interfaces. Every port has an
in-memory implementation.

## Consequences

- The full pipeline runs in one process without infrastructure
  (`cmd/recon-demo`), which is also the end-to-end test.
- A port method must be implemented twice (memory and PostgreSQL). The
  two can drift; adapter integration tests are the guard (planned).
- The memory store does not roll back a failed transaction. It is for
  tests and the demo only.

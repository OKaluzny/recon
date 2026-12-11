# ADR 0007: Balance reconciliation

Status: accepted, 2026-12-07. The open questions at the end were
answered with their recommendations; three of them (1, 4, 6) rest on
assumptions about the client's ledger that have to be confirmed with the
ledger's owner before the first production run.

## Context

The service reconciles movements: every ledger entry has a counterpart
on the chain or in the bank. That does not prove the totals are right.
An opening balance that was wrong, a movement from before the service
was switched on, a transfer the ledger and the chain reader both missed:
none of these produces an unmatched event.

The check that catches them is on balances: once a day, for each asset,
what the provider holds is compared with what it owes its clients.

## Decision

### What is compared

For one asset at one moment (the cut-off):

- **holdings**: the sum of the balances of the provider's wallets, over
  all networks the asset lives on (and, for fiat, of its bank accounts);
- **liabilities**: the sum of the clients' balances in the ledger.

`diff = holdings - liabilities`, signed. Negative is a shortfall: the
provider owes more than it holds.

The result is a **snapshot**. A snapshot whose difference is outside the
asset's tolerance raises a break of the new kind `balance_mismatch`.

### Where the numbers come from

Neither number can be derived from the events the service already has:
events start when the service was switched on and carry no opening
balance. Both sides are read as **balance readings**:

| Side | Source | How |
| --- | --- | --- |
| holdings | chain | `balanceOf` of every own address on the token contract, through the node, at a final block. First implementation: TRC-20 on Tron, reusing `adapter/tron` and `RECON_TRON_ADDRESSES` |
| holdings | other networks, bank | A canonical file of readings, until a reader exists |
| liabilities | ledger | A canonical file of readings exported by the ledger |

A reading, as a JSON line:

```json
{"v":1,"side":"liabilities","source":"ledger","asset":"USDT",
 "network":"","account":"","amount":"125000000000",
 "as_of":"2026-12-08T00:00:00Z","ref":"export-2026-12-08"}
```

Amounts follow ADR 0003. `account` is an address or a bank account for
holdings and may be empty for a ledger total. Readings do not travel
over Kafka: they are few, daily, and nothing consumes them but the
snapshot. The Event wire format does not change.

### Data model

New migration, three changes.

**`balance_snapshots`**, one row per asset and day, never updated:

| Column | Type | Note |
| --- | --- | --- |
| `id` | `text` primary key | `<asset>:<YYYY-MM-DD>` of the cut-off, UTC. Makes a re-run a no-op |
| `asset` | `text` | |
| `as_of` | `timestamptz` | The cut-off |
| `holdings` | `numeric(78,0)` | Sum of the holdings components |
| `liabilities` | `numeric(78,0)` | Sum of the liabilities components |
| `diff` | `numeric(78,0)` | `holdings - liabilities`, signed |
| `in_transit` | `numeric(78,0)` | Signed. How much of `diff` the events still open would explain. Information only |
| `status` | `text` | `balanced`, `mismatch` or `incomplete` |
| `detail` | `text` | Why it is incomplete, or the tolerance applied |
| `created_at` | `timestamptz` | |

**`balance_components`**, what the sums were made of, never updated:

| Column | Type | Note |
| --- | --- | --- |
| `snapshot_id` | `text` references `balance_snapshots` | |
| `side` | `text` | `holdings` or `liabilities` |
| `source` | `text` | `chain`, `ledger` or `bank` |
| `network` | `text` | Empty for fiat and for a ledger total |
| `account` | `text` | Address, bank account, or empty |
| `amount` | `numeric(78,0)` | Not negative |
| `observed_at` | `timestamptz` | When the source says the balance held |
| `ref` | `text` | Block number, export id |

Primary key: `(snapshot_id, side, source, network, account)`.

**`breaks`**: the `kind` check also allows `balance_mismatch`. Such a
break has ID `balance:<snapshot id>`, no `event_ids`, the absolute
difference in `diff`, and the direction (shortfall or surplus) in
`detail`.

### Rules

0. **Sums.** `holdings` and `liabilities` are the sums of the readings
   that were taken within the allowed skew of the cut-off. A reading
   from another moment is kept as a component, for the record, and not
   added.
1. **Incomplete is not balanced.** A snapshot is compared only when
   every configured source reported. A missing reading gives status
   `incomplete` and no balance break: comparing a partial sum would
   raise a false alarm every day a file is late. An incomplete snapshot
   is itself visible in the API and in a metric.
2. **Idempotent.** The snapshot ID is the asset and the day. Running the
   job twice changes nothing; the first result stands, an incomplete one
   included. A correction is a matter for the next day's snapshot, in
   line with ADR 0004. A source that cannot be reached at all (the node
   is down, the file is unreadable) fails the run and stores nothing, so
   the scheduler can retry while the cut-off is still near.
6. **One consistent set of wallets.** All addresses are read against the
   same irreversible block. If the block advances during the reading,
   the reading starts over: a transfer between two own addresses in
   between would be counted twice or not at all.
7. **Invalid input is an error, not a reading.** A duplicate balance, a
   negative amount, an unknown field in the file: the run fails. A
   balance that is silently dropped or doubled makes the sums wrong in a
   way nobody sees.
3. **Resolution.** A `balance_mismatch` break is resolved when a later
   snapshot of the same asset is `balanced`. It is never deleted.
4. **Tolerance** is per asset, in minor units, zero by default. It is
   separate from the matching tolerance.
5. **Read only.** `balanceOf` is a constant call. Nothing is signed.

### Code layout

- `internal/domain`: `BalanceReading`, `BalanceSnapshot`,
  `BreakBalanceMismatch`.
- `internal/balance`: the comparison. Standard library and
  `internal/port` only, like `matching`.
- `internal/port`: `BalanceStore` (save a snapshot with its components
  and its break in one transaction; resolve earlier breaks; list
  snapshots; sum the open events), implemented in memory and PostgreSQL,
  with contract cases in `storetest`.
- `internal/ingest`: a reader of the readings file; a holdings reader
  over `TronNode`, extended with a balance call.
- `cmd/recon balance-snapshot`: one run, one day. Scheduling belongs to
  the orchestrator (cron, a Kubernetes CronJob), not to a timer inside
  the process: a daily job that lives in a long-running process is lost
  with every restart at the wrong minute.
- `internal/api`: `GET /v1/balances?asset=&limit=`.

## Consequences

- The ledger has to export client balance totals. That is a requirement
  on the client's system, not something this service can work around.
- The check is only as good as its coverage: an asset held on a network
  nobody reads is `incomplete` for ever. That is the honest result.
- A balance break says that something is wrong, not what. Finding the
  cause still goes through the event breaks.

## Alternatives

- **Derive balances from stored events.** No new inputs, but it proves
  only that the events are consistent with themselves, which matching
  already shows.
- **Compare per client.** Finds which client's balance is off, but the
  chain knows nothing about clients once deposits are swept to shared
  wallets. Possible only for the liabilities side, as a later breakdown.
- **Send readings through Kafka as events.** Reuses the pipeline, but
  bumps the wire format (rule 5) for a daily trickle with one consumer.

## Questions and answers

All six were answered "as recommended" on 2026-12-07. The first
implementation follows the recommendations.

1. **The cut-off.** A Tron node answers `balanceOf` for the present, not
   for a past moment. So either the ledger exports "now" on request, or
   it exports at a fixed time and the job runs at that time.
   *Recommendation:* fixed daily cut-off (00:00 UTC). The job reads the
   wallets at that time; the ledger export carries the same `as_of`. If
   the two moments differ by more than a configured skew (5 minutes),
   the snapshot is `incomplete`.
2. **In-transit funds.** A deposit seen on the chain and not yet
   credited, or a withdrawal debited and not yet sent, makes the two
   sides differ legitimately at any cut-off.
   *Recommendation:* the first version compares raw sums and stores, for
   information, the sum of events still open at the cut-off. No
   automatic adjustment: an adjustment that is wrong hides a shortfall.
3. **Surplus.** Wallets usually hold the provider's own money too (fees
   earned, working float), so holdings above liabilities are normal.
   *Recommendation:* a shortfall beyond tolerance is always a break. A
   surplus is a break only above a per-asset limit; without a configured
   limit it is recorded in the snapshot and raises nothing.
4. **Asset or asset and network.** Are client balances in the ledger
   kept per asset (one USDT balance, whatever the network) or per asset
   and network?
   *Recommendation:* assume per asset, which is the common model.
   Holdings are then summed over networks, and the snapshot is
   `incomplete` until every network the asset is held on has a reading.
5. **Scope of the first version.**
   *Recommendation:* USDT on Tron read from the node; every other
   holding and all liabilities from readings files. Fiat is supported by
   the model through files and gets no bank reader yet.
6. **Liabilities export.** Can the ledger produce the totals file, and
   does it include client balances only, or also the provider's own
   accounts (fees, reserves)?
   *Recommendation:* client balances only. If the provider's own
   accounts are included, the surplus question (3) changes: holdings and
   liabilities should then be equal, and any surplus is a break.

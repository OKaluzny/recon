# Data model

## Event wire format, version 1

Every event on the bus and every line of a JSON-lines input file is one
JSON object:

```json
{
  "v": 1,
  "id": "chain:0xabc…:3",
  "source": "chain",
  "external_id": "0xabc…:3",
  "account": "",
  "asset": "USDT",
  "network": "tron",
  "amount": "100000000",
  "direction": "in",
  "ref": "0xabc…",
  "occurred_at": "2026-12-01T10:00:00Z"
}
```

| Field | Required | Meaning |
| --- | --- | --- |
| `v` | yes | Schema version. Readers reject versions they do not know. |
| `id` | derived | `<source>:<external_id>`. May be omitted in input files; it is computed. |
| `source` | yes | `chain`, `ledger` or `bank`. |
| `external_id` | yes | Identifier inside the source, unique there and stable across re-reads. Chain: `<transaction hash>:<log index>`, with the suffix `:out` or `:in` when both sides of the transfer are the provider's own addresses. Ledger: posting ID. Bank: statement line ID. |
| `account` | no | The provider's client or account identifier, when the source knows it. Chain: the provider's own address the transfer touched. |
| `asset` | yes | Ticker or ISO currency code, upper case. |
| `network` | chain: yes; bank: must be empty | Blockchain network. A ledger entry has it for crypto and not for fiat; this decides whether it pairs with the chain or the bank. |
| `amount` | yes | Positive integer in minor units, as a JSON **string**. |
| `direction` | yes | `in` or `out`, from the provider's point of view. |
| `ref` | no | Reference shared between systems: transaction hash, payment reference. |
| `occurred_at` | yes | RFC 3339 time of the movement in the source. Stored in UTC. |

Rules:

- Amounts are strings so that no JSON parser turns them into floats. A
  JSON number is rejected.
- A chain adapter publishes an event only when it is final (enough
  confirmations). A reorganisation after that is a new, compensating
  event, not an edit.
- Minor units per asset (6 for USDT on Tron, 2 for UAH) are the
  adapter's knowledge. The core never converts.

### Changing the format

A change readers of version 1 cannot ignore gets a new version number
and a new topic (`recon.events.v2`). Run old and new matchers side by
side until the old topic is drained.

## Bank statement CSV

```
id,booked_at,amount,currency,direction,reference
B1,2026-12-01T10:22:00Z,1000.00,UAH,credit,PAY-1
```

`amount` is a decimal with at most two decimals; more is an error, not
rounded. `direction` is `credit` (money arrives at the provider) or
`debit`. A bank's own export format is converted to this one by a
per-bank adapter.

## Balance readings

Input of the balance reconciliation (ADR 0007): the ledger's export of
client balances, and holdings in places no reader covers. One JSON
object per line. Readings do not travel on the event bus.

```json
{"v":1,"side":"liabilities","source":"ledger","asset":"USDT","amount":"125000000000","as_of":"2026-12-08T00:00:00Z","ref":"export-2026-12-08"}
{"v":1,"side":"holdings","source":"chain","asset":"USDT","network":"ethereum","account":"0x…","amount":"40000000000","as_of":"2026-12-08T00:00:00Z"}
```

| Field | Required | Meaning |
| --- | --- | --- |
| `v` | no | Format version, 1. Independent of the event format. |
| `side` | yes | `holdings` (what the provider holds) or `liabilities` (what it owes clients). |
| `source` | yes | `ledger` for liabilities; `chain` or `bank` for holdings. |
| `asset` | yes | As in events. |
| `network` | chain: yes; bank: must be empty | |
| `account` | no | Address or bank account for holdings; a client or empty for a ledger total. Two readings with the same side, source, network and account are an error. |
| `amount` | yes | Integer in minor units as a JSON string, not negative. Zero is a balance. |
| `as_of` | yes | The moment the balance held. Must be within the allowed skew of the cut-off, or the reading is not counted. |
| `ref` | no | Export id, block number. |

A line with an unknown field or without `amount` fails the whole file.

## Database schema

Defined in the files of `migrations/`.

**`events`**: one row per canonical event. Append-only except `status`.

| Column | Type | Note |
| --- | --- | --- |
| `id` | `text` primary key | The idempotency key |
| `amount` | `numeric(78,0)` | 78 digits hold a uint256 |
| `status` | `text` | `open`, `matched`, `mismatched` |
| `received_at` | `timestamptz` | When this service stored it |
| other columns | | Mirror the wire format |

Partial indexes cover open events only: by `(asset, ref, direction)`,
by `(asset, network, direction, amount, occurred_at)`, and by
`occurred_at` for the sweep.

**`matches`**: one row per pair. `ledger_event_id` and
`external_event_id` are each unique: an event is in at most one match.
`diff` is the accepted difference.

**`breaks`**: one row per discrepancy. `event_ids` holds one ID
(`missing_counterpart`), two (`amount_mismatch`) or none
(`balance_mismatch`, whose ID is `balance:<snapshot id>`). `resolved_at` is set
when a late match closes the break. Break IDs are deterministic
(`missing:<event id>`, `mismatch:<ledger id>|<external id>`), which
makes raising a break idempotent.

**`ingest_cursors`**: one row per continuous reader (ADR 0006).
`position` is the next unit to read, for a chain the block number. It
only grows. The Tron reader's row is named `tron:<token contract>`.

**`balance_snapshots`**: one row per asset and day, written once.
`id` is `<asset>:<YYYY-MM-DD>` of the cut-off. `diff` is `holdings -
liabilities` and may be negative (a shortfall); the database checks the
arithmetic. `status` is `balanced`, `mismatch` or `incomplete`.
`in_transit` is what the open events would explain, signed.

**`balance_components`**: the readings a snapshot was made from, one
row per side, source, network and account. Written once with their
snapshot.

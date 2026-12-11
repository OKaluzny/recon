# ADR 0003: Money as integers in minor units

Status: accepted, 2026-12-07

## Decision

An amount is an arbitrary-precision integer number of minor units
(`domain.Amount`, a wrapper over `math/big.Int`). It is a string in
JSON and `numeric(78,0)` in PostgreSQL.

## Why

- Floats cannot represent most decimal fractions; a reconciliation tool
  that introduces its own rounding differences is useless.
- Token amounts are uint256 on EVM chains and do not fit in 64 bits.
- A JSON number passes through parsers that silently convert to float64;
  a string does not.

## Consequences

- The number of decimals of an asset is knowledge of the adapter that
  reads the source. The core compares integers and never converts.
- Parsing a decimal with more fractional digits than the asset has is an
  error, not a rounding.
- Display formatting (minor units to "100.50 USDT") belongs to the
  presentation layer and is not implemented yet.

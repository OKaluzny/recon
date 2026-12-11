package domain

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
)

// Amount is a non-negative-or-negative integer number of minor units
// (wei, satoshi, kopecks). It is never a float: see docs/adr/0003.
// The zero value is a valid zero amount.
type Amount struct{ v *big.Int }

// NewAmount builds an Amount from minor units.
func NewAmount(minor int64) Amount { return Amount{v: big.NewInt(minor)} }

// ParseAmount parses an integer number of minor units, e.g. "100000000".
func ParseAmount(s string) (Amount, error) {
	v, ok := new(big.Int).SetString(strings.TrimSpace(s), 10)
	if !ok {
		return Amount{}, fmt.Errorf("amount %q: not an integer", s)
	}
	return Amount{v: v}, nil
}

// ParseDecimal parses a decimal string such as "1000.50" into minor units
// using the given number of decimals. It rejects input that has more
// significant fractional digits than decimals, instead of rounding.
func ParseDecimal(s string, decimals int) (Amount, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Amount{}, fmt.Errorf("amount: empty")
	}
	neg := false
	switch s[0] {
	case '-':
		neg, s = true, s[1:]
	case '+':
		s = s[1:]
	}
	whole, frac, _ := strings.Cut(s, ".")
	if whole == "" && frac == "" {
		return Amount{}, fmt.Errorf("amount %q: no digits", s)
	}
	if trimmed := strings.TrimRight(frac, "0"); len(trimmed) > decimals {
		return Amount{}, fmt.Errorf("amount %q: more than %d decimals", s, decimals)
	}
	if len(frac) > decimals {
		frac = frac[:decimals]
	}
	frac += strings.Repeat("0", decimals-len(frac))
	digits := whole + frac
	for _, r := range digits {
		if r < '0' || r > '9' {
			return Amount{}, fmt.Errorf("amount %q: invalid character %q", s, r)
		}
	}
	v, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		return Amount{}, fmt.Errorf("amount %q: invalid", s)
	}
	if neg {
		v.Neg(v)
	}
	return Amount{v: v}, nil
}

func (a Amount) big() *big.Int {
	if a.v == nil {
		return new(big.Int)
	}
	return a.v
}

// String returns the integer number of minor units.
func (a Amount) String() string { return a.big().String() }

// Cmp compares a and b: -1, 0 or +1.
func (a Amount) Cmp(b Amount) int { return a.big().Cmp(b.big()) }

// Add returns a + b.
func (a Amount) Add(b Amount) Amount { return Amount{v: new(big.Int).Add(a.big(), b.big())} }

// Neg returns -a.
func (a Amount) Neg() Amount { return Amount{v: new(big.Int).Neg(a.big())} }

// Sub returns a - b.
func (a Amount) Sub(b Amount) Amount { return Amount{v: new(big.Int).Sub(a.big(), b.big())} }

// Abs returns |a|.
func (a Amount) Abs() Amount { return Amount{v: new(big.Int).Abs(a.big())} }

// Sign returns -1, 0 or +1.
func (a Amount) Sign() int { return a.big().Sign() }

// MarshalJSON encodes the amount as a JSON string, so that no JSON parser
// on the way turns it into a float.
func (a Amount) MarshalJSON() ([]byte, error) { return json.Marshal(a.String()) }

// UnmarshalJSON accepts a JSON string of minor units.
func (a *Amount) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("amount must be a JSON string of minor units: %w", err)
	}
	v, err := ParseAmount(s)
	if err != nil {
		return err
	}
	*a = v
	return nil
}

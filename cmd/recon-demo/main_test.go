package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

// TestDemo is the end-to-end test of the stdlib-only pipeline:
// readers -> bus -> matching engine -> store.
func TestDemo(t *testing.T) {
	var out bytes.Buffer
	if err := run(context.Background(), "../../testdata/demo", &out); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	for _, want := range []string{
		"events: 10 published, 6 matched, 2 mismatched, 2 open",
		"matches: 3",
		"open breaks: 3",
		"amount_mismatch",
		"[ledger:L3 chain:tx_c:0]",
		"[ledger:L5]",
		"[chain:tx_d:0]",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q\n%s", want, got)
		}
	}
}

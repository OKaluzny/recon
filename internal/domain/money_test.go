package domain

import (
	"encoding/json"
	"testing"
)

func TestParseDecimal(t *testing.T) {
	tests := []struct {
		in       string
		decimals int
		want     string
		wantErr  bool
	}{
		{"1000.00", 2, "100000", false},
		{"1000", 2, "100000", false},
		{"0.5", 2, "50", false},
		{".5", 2, "50", false},
		{"-12.34", 2, "-1234", false},
		{"1.230000", 2, "123", false}, // trailing zeros are not precision
		{"100.000001", 6, "100000001", false},
		{"123456789012345678901234567890.000000000000000001", 18, "123456789012345678901234567890000000000000000001", false},
		{"1.234", 2, "", true}, // would need rounding
		{"1,5", 2, "", true},
		{"", 2, "", true},
		{".", 2, "", true},
		{"1e3", 2, "", true},
	}
	for _, tt := range tests {
		got, err := ParseDecimal(tt.in, tt.decimals)
		if (err != nil) != tt.wantErr {
			t.Errorf("ParseDecimal(%q, %d) error = %v, wantErr %v", tt.in, tt.decimals, err, tt.wantErr)
			continue
		}
		if err == nil && got.String() != tt.want {
			t.Errorf("ParseDecimal(%q, %d) = %s, want %s", tt.in, tt.decimals, got, tt.want)
		}
	}
}

func TestAmountJSON(t *testing.T) {
	b, err := json.Marshal(NewAmount(42))
	if err != nil || string(b) != `"42"` {
		t.Fatalf("marshal = %s, %v", b, err)
	}
	var a Amount
	if err := json.Unmarshal([]byte(`"340282366920938463463374607431768211456"`), &a); err != nil {
		t.Fatal(err)
	}
	if a.String() != "340282366920938463463374607431768211456" {
		t.Errorf("round trip lost precision: %s", a)
	}
	if err := json.Unmarshal([]byte(`42.5`), &a); err == nil {
		t.Error("a JSON number must be rejected")
	}
}

func TestAmountZeroValue(t *testing.T) {
	var a Amount
	if a.String() != "0" || a.Sign() != 0 || a.Cmp(NewAmount(0)) != 0 {
		t.Errorf("zero value misbehaves: %s", a)
	}
	if got := NewAmount(5).Sub(NewAmount(8)).Abs(); got.Cmp(NewAmount(3)) != 0 {
		t.Errorf("|5-8| = %s", got)
	}
}

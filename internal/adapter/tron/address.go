package tron

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// A Tron address is 21 bytes: the prefix 0x41 and the 20-byte account
// hash. People write it in base58 with a checksum ("T…", 34 characters);
// the node's HTTP API also uses hex ("41…"), and event logs carry only
// the 20 bytes.
const (
	addressPrefix = 0x41
	alphabet      = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
)

var base58 = big.NewInt(58)

// NormalizeAddress accepts an address in base58 or in hex (with the 41
// prefix) and returns it in base58, the spelling used in events and in
// configuration. It verifies the checksum, so a mistyped address is
// rejected instead of silently watching nothing.
func NormalizeAddress(s string) (string, error) {
	s = strings.TrimSpace(s)
	if len(s) == 42 {
		raw, err := hex.DecodeString(s)
		if err != nil {
			return "", fmt.Errorf("address %q: %w", s, err)
		}
		if raw[0] != addressPrefix {
			return "", fmt.Errorf("address %q: hex form must start with 41", s)
		}
		return encodeAddress(raw[1:]), nil
	}
	if _, err := decodeAddress(s); err != nil {
		return "", err
	}
	return s, nil
}

// encodeAddress returns the base58 form of a 20-byte account hash.
func encodeAddress(hash []byte) string {
	payload := append([]byte{addressPrefix}, hash...)
	payload = append(payload, checksum(payload)...)
	n := new(big.Int).SetBytes(payload)
	var out []byte
	mod := new(big.Int)
	for n.Sign() > 0 {
		n.DivMod(n, base58, mod)
		out = append(out, alphabet[mod.Int64()])
	}
	// The prefix 0x41 is never zero, so there are no leading zero bytes
	// to represent.
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return string(out)
}

// decodeAddress returns the 20-byte account hash of a base58 address.
func decodeAddress(s string) ([]byte, error) {
	n := new(big.Int)
	for _, r := range s {
		i := strings.IndexRune(alphabet, r)
		if i < 0 {
			return nil, fmt.Errorf("address %q: character %q is not base58", s, r)
		}
		n.Mul(n, base58)
		n.Add(n, big.NewInt(int64(i)))
	}
	raw := n.Bytes()
	if len(raw) != 25 || raw[0] != addressPrefix {
		return nil, fmt.Errorf("address %q: not a Tron address", s)
	}
	if !bytes.Equal(checksum(raw[:21]), raw[21:]) {
		return nil, fmt.Errorf("address %q: wrong checksum", s)
	}
	return raw[1:21], nil
}

func checksum(payload []byte) []byte {
	first := sha256.Sum256(payload)
	second := sha256.Sum256(first[:])
	return second[:4]
}

// topicAddress turns an indexed address of an event log (32 bytes, the
// account hash in the last 20) into base58.
func topicAddress(topic string) (string, error) {
	raw, err := hex.DecodeString(topic)
	if err != nil {
		return "", err
	}
	if len(raw) != 32 {
		return "", errors.New("topic is not 32 bytes")
	}
	return encodeAddress(raw[12:]), nil
}

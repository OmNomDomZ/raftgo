package kv

import (
	"bytes"
	"encoding/json"
	"math/big"
	"strings"
)

func equalJSON(a, b json.RawMessage) bool {
	if bytes.Equal(a, b) {
		return true
	}
	var x, y any
	for _, input := range []struct {
		raw json.RawMessage
		dst *any
	}{{a, &x}, {b, &y}} {
		d := json.NewDecoder(bytes.NewReader(input.raw))
		d.UseNumber()
		if err := d.Decode(input.dst); err != nil {
			return false
		}
	}
	return equalValue(x, y)
}

func equalValue(x, y any) bool {
	switch a := x.(type) {
	case []any:
		b, ok := y.([]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for i, v := range a {
			if !equalValue(v, b[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		b, ok := y.(map[string]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for k, v := range a {
			other, exists := b[k]
			if !exists || !equalValue(v, other) {
				return false
			}
		}
		return true
	case json.Number:
		b, ok := y.(json.Number)
		if !ok {
			return false
		}
		digitsA, expA := decimal(a)
		digitsB, expB := decimal(b)
		return digitsA == digitsB && expA.Cmp(expB) == 0
	default:
		return x == y
	}
}

// decimal оставляет значащие цифры и степень десяти, не разворачивая экспоненту.
func decimal(n json.Number) (string, *big.Int) {
	mantissa, exponent, _ := strings.Cut(strings.ToLower(n.String()), "e")
	integer, fraction, _ := strings.Cut(mantissa, ".")
	digits := strings.TrimLeft(strings.TrimPrefix(integer, "-")+fraction, "0")
	power := new(big.Int)
	if digits == "" {
		return "", power
	}
	if exponent != "" {
		power.SetString(exponent, 10)
	}
	significant := strings.TrimRight(digits, "0")
	power.Add(power, big.NewInt(int64(len(digits)-len(significant)-len(fraction))))
	if strings.HasPrefix(integer, "-") {
		significant = "-" + significant
	}
	return significant, power
}

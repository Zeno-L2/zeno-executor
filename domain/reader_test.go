package domain

import (
	"encoding/json"
	"math"
	"testing"
)

func TestU64(t *testing.T) {
	type wire struct {
		Value U64  `json:"value"`
		Ptr   *U64 `json:"ptr"`
	}

	t.Run("marshal", func(t *testing.T) {
		b, err := json.Marshal(wire{Value: U64(math.MaxUint64)})
		if err != nil {
			t.Fatal(err)
		}
		if want := `{"value":"18446744073709551615","ptr":null}`; string(b) != want {
			t.Fatalf("Marshal = %s, want %s", b, want)
		}
		z := U64(0)
		b, err = json.Marshal(wire{Ptr: &z})
		if err != nil {
			t.Fatal(err)
		}
		if want := `{"value":"0","ptr":"0"}`; string(b) != want {
			t.Fatalf("Marshal = %s, want %s", b, want)
		}
	})

	t.Run("round trip", func(t *testing.T) {
		for _, c := range []struct {
			in   string
			want U64
		}{
			{`"18446744073709551615"`, math.MaxUint64},
			{`"0"`, 0},
			{`"9007199254740993"`, 1<<53 + 1},
		} {
			var u U64
			if err := json.Unmarshal([]byte(c.in), &u); err != nil || u != c.want {
				t.Fatalf("Unmarshal(%s) = %d, %v, want %d", c.in, u, err, c.want)
			}
		}
	})

	t.Run("refuses", func(t *testing.T) {
		for _, in := range []string{`1`, `0`, `1.5`, `"01"`, `"00"`, `"+1"`, `"-1"`, `"1e3"`, `""`, `" 1"`, `"1 "`, `"0x1"`, `"18446744073709551616"`, `null1`, `true`} {
			var u U64
			if err := json.Unmarshal([]byte(in), &u); err == nil {
				t.Fatalf("Unmarshal(%s) = %d, want an error", in, u)
			}
		}
	})
}

func TestParseU64(t *testing.T) {
	if v, err := ParseU64("18446744073709551615"); err != nil || v != math.MaxUint64 {
		t.Fatalf("ParseU64(max) = %d, %v", v, err)
	}
	for _, s := range []string{"", "00", "01", "+1", "-0", "1e3", "18446744073709551616", "１"} {
		if v, err := ParseU64(s); err == nil {
			t.Fatalf("ParseU64(%q) = %d, want an error", s, v)
		}
	}
}

package module

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestFrameSlots pins the operand-height rules of frameSlots on
// literal bodies. Each row pushes enough after the instruction under
// test that the height right after it becomes the maximum, so a rule
// that leaves one value too many or too few changes the frame.
func TestFrameSlots(t *testing.T) {
	types := []funcSig{
		{params: []byte{0x7F, 0x7F}, results: []byte{0x7E}},
		{},
		{params: []byte{0x7F, 0x7F, 0x7F}, results: []byte{0x7E}},
		{params: bytes.Repeat([]byte{0x7F}, 1000), results: []byte{0x7E}},
	}
	funcTypes := []uint32{0, 2, 3}
	cat := func(parts ...[]byte) []byte {
		var out []byte
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	// p3 pushes three values and drops them.
	p3 := []byte{0x42, 0x00, 0x42, 0x00, 0x42, 0x00, 0x1A, 0x1A, 0x1A}

	rows := []struct {
		name     string
		typeIdx  uint32
		declared uint64
		body     []byte
		want     uint64
	}{
		{"const", 0, 0, []byte{0x42, 0x00, 0x0B}, 3},
		{"empty", 1, 0, []byte{0x0B}, 0},
		{"declared locals", 0, 5, []byte{0x42, 0x00, 0x0B}, 8},
		{"call", 0, 0, cat([]byte{0x41, 0x00, 0x41, 0x00, 0x41, 0x00, 0x10, 0x01}, p3, []byte{0x0B}), 6},
		{"call_indirect", 0, 0, cat([]byte{0x41, 0x00, 0x41, 0x00, 0x41, 0x00, 0x41, 0x00, 0x11, 0x02, 0x00}, p3, []byte{0x0B}), 6},
		{"pushes after unreachable", 0, 0, []byte{0x00, 0x42, 0x00, 0x42, 0x00, 0x42, 0x00, 0x1A, 0x1A, 0x1A, 0x42, 0x00, 0x0B}, 5},
		{"pops after unreachable", 0, 0, cat([]byte{0x00, 0x6A}, p3, []byte{0x1A, 0x42, 0x00, 0x0B}), 6},
		{"block end after unreachable", 0, 0, cat([]byte{0x02, 0x7E, 0x00, 0x0B}, p3, []byte{0x0B}), 6},
		{"if, else", 0, 0, []byte{0x20, 0x00, 0x04, 0x7E, 0x42, 0x01, 0x05, 0x42, 0x02, 0x42, 0x03, 0x7C, 0x0B, 0x0B}, 4},
		{"return in a block", 0, 0, []byte{0x42, 0x07, 0x02, 0x40, 0x42, 0x01, 0x0F, 0x42, 0x02, 0x42, 0x03, 0x1A, 0x1A, 0x0B, 0x0B}, 5},
		{"br in a block", 0, 0, []byte{0x42, 0x07, 0x02, 0x40, 0x42, 0x01, 0x0C, 0x00, 0x42, 0x02, 0x42, 0x03, 0x1A, 0x1A, 0x0B, 0x0B}, 5},
		{"br_table", 0, 0, cat([]byte{0x42, 0x00, 0x41, 0x00, 0x0E, 0x00, 0x00}, p3, []byte{0x0B}), 5},
		{"select", 0, 0, cat([]byte{0x42, 0x01, 0x42, 0x02, 0x41, 0x00, 0x1B}, p3, []byte{0x0B}), 6},
		{"store", 0, 0, cat([]byte{0x41, 0x00, 0x42, 0x00, 0x37, 0x03, 0x00}, p3, []byte{0x42, 0x00, 0x0B}), 5},
		{"br_if, reachable", 0, 0, cat([]byte{0x02, 0x7E, 0x42, 0x05, 0x41, 0x01, 0x0D, 0x00}, p3, []byte{0x0B, 0x0B}), 6},
		{"br_if into a block, unreachable", 0, 0, cat([]byte{0x02, 0x7E, 0x00, 0x0D, 0x00}, p3, []byte{0x0B, 0x0B}), 6},
		{"br_if into a loop, unreachable", 0, 0, cat([]byte{0x03, 0x7E, 0x00, 0x0D, 0x00}, p3, []byte{0x42, 0x00, 0x0B, 0x0B}), 5},
		{"local.tee", 0, 0, cat([]byte{0x20, 0x00, 0x22, 0x00}, p3, []byte{0x1A, 0x42, 0x00, 0x0B}), 6},
		{"memory.grow", 0, 0, cat([]byte{0x41, 0x01, 0x40, 0x00}, p3, []byte{0x1A, 0x42, 0x00, 0x0B}), 6},
		{"load", 0, 0, cat([]byte{0x41, 0x00, 0x29, 0x03, 0x00}, p3, []byte{0x0B}), 6},
		{"unary, conversion", 0, 0, cat([]byte{0x41, 0x00, 0x67, 0xAD}, p3, []byte{0x0B}), 6},
		{"binary", 0, 0, cat([]byte{0x42, 0x01, 0x42, 0x02, 0x7C}, p3, []byte{0x0B}), 6},
		{"unreachable call to a 1,000-parameter callee", 0, 0, cat([]byte{0x00, 0x41, 0x00, 0x41, 0x00, 0x10, 0x02}, p3, []byte{0x0B}), 6},
	}
	for _, r := range rows {
		r := r
		t.Run(r.name, func(t *testing.T) {
			_, instrBytes, instrs, _, _, err := decodeBody(append([]byte{0x00}, r.body...))
			if err != nil {
				t.Fatalf("decodeBody = %v", err)
			}
			got, err := frameSlots(instrBytes, instrs, types[r.typeIdx], r.declared, types, funcTypes)
			if err != nil {
				t.Fatalf("frameSlots = %v", err)
			}
			if got != r.want {
				t.Errorf("frameSlots = %d, want %d", got, r.want)
			}
		})
	}

	errRows := []struct {
		name string
		body []byte
	}{
		{"drop at height 0", []byte{0x1A, 0x42, 0x00, 0x0B}},
		{"function index out of range", []byte{0x10, 0x05, 0x0B}},
	}
	for _, r := range errRows {
		r := r
		t.Run(r.name, func(t *testing.T) {
			_, instrBytes, instrs, _, _, err := decodeBody(append([]byte{0x00}, r.body...))
			if err != nil {
				t.Fatalf("decodeBody = %v", err)
			}
			_, err = frameSlots(instrBytes, instrs, types[0], 0, types, funcTypes)
			if !errors.Is(err, ErrNotValidated) {
				t.Errorf("frameSlots = %v, want ErrNotValidated", err)
			}
		})
	}
}

// frameSlotsOf decodes body (a locals vector of zero entries is
// prepended) and returns frameSlots of it under a type table of
// (i32,i32)->i64, ()->() and (i32,i32,i32)->i64, with funcTypes
// [0, 2].
func frameSlotsOf(t *testing.T, typeIdx uint32, body []byte) (uint64, error) {
	t.Helper()
	types := []funcSig{
		{params: []byte{0x7F, 0x7F}, results: []byte{0x7E}},
		{},
		{params: []byte{0x7F, 0x7F, 0x7F}, results: []byte{0x7E}},
	}
	_, instrBytes, instrs, _, _, err := decodeBody(append([]byte{0x00}, body...))
	if err != nil {
		t.Fatalf("decodeBody = %v", err)
	}
	return frameSlots(instrBytes, instrs, types[typeIdx], 0, types, []uint32{0, 2})
}

// TestFrameSlotsEveryOpcode checks the operand effect of every
// non-control opcode in the gas table. Each body pushes in values,
// runs the opcode, then pushes five more, so the maximum height is
// out + 5 whatever the opcode pops.
func TestFrameSlotsEveryOpcode(t *testing.T) {
	control := map[string]bool{
		"unreachable": true, "nop": true, "block": true, "loop": true,
		"if": true, "else": true, "end": true, "br": true, "br_if": true,
		"br_table": true, "return": true, "call": true, "call_indirect": true,
	}
	covered := 0
	for _, e := range table.Opcodes {
		if control[e.Mnemonic] {
			continue
		}
		op, err := strconv.ParseUint(e.Opcode, 0, 8)
		if err != nil {
			t.Fatalf("opcode %q: %v", e.Opcode, err)
		}
		var in, out int
		var imm []byte
		m := e.Mnemonic
		switch {
		case m == "drop" || m == "local.set" || m == "global.set":
			in, out = 1, 0
			if m != "drop" {
				imm = []byte{0x00}
			}
		case m == "select":
			in, out = 3, 1
		case m == "local.get" || m == "global.get" || m == "memory.size" ||
			strings.HasSuffix(m, ".const"):
			in, out = 0, 1
			imm = []byte{0x00}
		case m == "local.tee" || m == "memory.grow":
			in, out = 1, 1
			imm = []byte{0x00}
		case strings.Contains(m, ".store"):
			in, out = 2, 0
			imm = []byte{0x03, 0x00}
		case strings.Contains(m, ".load"):
			in, out = 1, 1
			imm = []byte{0x03, 0x00}
		case strings.HasSuffix(m, ".eqz") || strings.HasSuffix(m, ".clz") ||
			strings.HasSuffix(m, ".ctz") || strings.HasSuffix(m, ".popcnt") ||
			strings.Contains(m, ".wrap_") || strings.Contains(m, ".extend_"):
			in, out = 1, 1
		case strings.HasPrefix(m, "i32.") || strings.HasPrefix(m, "i64."):
			in, out = 2, 1
		default:
			t.Fatalf("opcode %s has no expected effect in this test", m)
		}
		var body []byte
		for i := 0; i < in; i++ {
			body = append(body, 0x42, 0x00)
		}
		body = append(body, byte(op))
		body = append(body, imm...)
		for i := 0; i < 5; i++ {
			body = append(body, 0x42, 0x00)
		}
		body = append(body, 0x0B)
		got, err := frameSlotsOf(t, 1, body)
		if err != nil {
			t.Errorf("%s: frameSlots = %v", m, err)
			continue
		}
		if want := uint64(out + 5); got != want {
			t.Errorf("%s: frameSlots = %d, want %d", m, got, want)
		}
		covered++
	}
	if covered != len(table.Opcodes)-len(control) {
		t.Errorf("covered %d opcodes, want %d", covered, len(table.Opcodes)-len(control))
	}
}

func TestFrameSlotsControlEdges(t *testing.T) {
	cat := func(parts ...[]byte) []byte {
		var out []byte
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	p3 := []byte{0x42, 0x00, 0x42, 0x00, 0x42, 0x00, 0x1A, 0x1A, 0x1A}

	rows := []struct {
		name string
		body []byte
		want uint64
	}{
		{"height before unreachable counts", []byte{0x42, 0x00, 0x42, 0x00, 0x42, 0x00, 0x00, 0x0B}, 5},
		{"if without else pops its condition", cat([]byte{0x41, 0x00, 0x04, 0x40}, []byte{0x42, 0x01, 0x42, 0x02, 0x42, 0x03, 0x1A, 0x1A, 0x1A}, []byte{0x0B, 0x42, 0x00, 0x0B}), 5},
		{"br_if to an outer block takes its arity", cat([]byte{0x02, 0x7E, 0x02, 0x40, 0x00, 0x0D, 0x01}, p3, []byte{0x0B, 0x42, 0x00, 0x0B, 0x1A, 0x42, 0x00, 0x0B}), 6},
		{"br_if to the function label", cat([]byte{0x42, 0x00, 0x41, 0x00, 0x0D, 0x00}, p3, []byte{0x0B}), 6},
		{"unreachable ends with its block", cat([]byte{0x02, 0x40, 0x00, 0x0B}, p3, []byte{0x42, 0x00, 0x0B}), 5},
		{"br_table in unreachable code", cat([]byte{0x00, 0x0E, 0x00, 0x00}, p3, []byte{0x42, 0x00, 0x0B}), 5},
	}
	for _, r := range rows {
		r := r
		t.Run(r.name, func(t *testing.T) {
			got, err := frameSlotsOf(t, 0, r.body)
			if err != nil {
				t.Fatalf("frameSlots = %v", err)
			}
			if got != r.want {
				t.Errorf("frameSlots = %d, want %d", got, r.want)
			}
		})
	}

	errRows := []struct {
		name string
		body []byte
	}{
		{"drop after else of an unreachable arm", []byte{0x41, 0x00, 0x04, 0x40, 0x00, 0x05, 0x1A, 0x0B, 0x42, 0x00, 0x0B}},
		{"drop after a block that ended unreachable", []byte{0x02, 0x40, 0x00, 0x0B, 0x1A, 0x42, 0x00, 0x0B}},
		{"drop at a block's base height", []byte{0x42, 0x00, 0x02, 0x40, 0x1A, 0x0B, 0x42, 0x00, 0x0B}},
		{"br_if depth past the function label", []byte{0x41, 0x00, 0x0D, 0x01, 0x42, 0x00, 0x0B}},
		{"call_indirect type out of range", []byte{0x41, 0x00, 0x11, 0x09, 0x00, 0x42, 0x00, 0x0B}},
		{"block type outside i32, i64 and empty", []byte{0x02, 0x7D, 0x0B, 0x42, 0x00, 0x0B}},
	}
	for _, r := range errRows {
		r := r
		t.Run(r.name, func(t *testing.T) {
			_, err := frameSlotsOf(t, 0, r.body)
			if !errors.Is(err, ErrNotValidated) {
				t.Errorf("frameSlots = %v, want ErrNotValidated", err)
			}
		})
	}

	t.Run("opcode with no stack rule", func(t *testing.T) {
		instrs := []instrRecord{{op: 0xC0, start: 0, end: 1}}
		_, err := frameSlots([]byte{0xC0}, instrs, funcSig{}, 0, nil, nil)
		if !errors.Is(err, ErrNotValidated) {
			t.Errorf("frameSlots = %v, want ErrNotValidated", err)
		}
	})
}

// TestFrameSlotsPopCost pins that a call's pop costs the same whatever
// its parameter count: 100,000 unreachable calls to a callee of 1,000
// parameters run within 20 times of 100,000 drops.
func TestFrameSlotsPopCost(t *testing.T) {
	types := []funcSig{
		{params: []byte{0x7F, 0x7F}, results: []byte{0x7E}},
		{params: bytes.Repeat([]byte{0x7F}, 1000), results: []byte{0x7E}},
	}
	funcTypes := []uint32{0, 1}
	const n = 100_000
	// Each body is a zero-entry locals vector, then unreachable, so no
	// pop underflows.
	call := append([]byte{0x00, 0x00}, bytes.Repeat([]byte{0x10, 0x01}, n)...)
	drop := append([]byte{0x00, 0x00}, bytes.Repeat([]byte{0x1A}, n)...)
	fastest := func(body []byte) (time.Duration, uint64) {
		_, instrBytes, instrs, _, _, err := decodeBody(append(body, 0x0B))
		if err != nil {
			t.Fatalf("decodeBody = %v", err)
		}
		best := time.Duration(1<<63 - 1)
		var frame uint64
		for i := 0; i < 5; i++ {
			start := time.Now()
			f, err := frameSlots(instrBytes, instrs, types[0], 0, types, funcTypes)
			if err != nil {
				t.Fatalf("frameSlots = %v", err)
			}
			best = min(best, time.Since(start))
			frame = f
		}
		return best, frame
	}
	callTime, callFrame := fastest(call)
	dropTime, dropFrame := fastest(drop)
	if callFrame != 3 || dropFrame != 3 {
		t.Fatalf("frames = %d and %d, want 3 and 3", callFrame, dropFrame)
	}
	if callTime >= 20*dropTime {
		t.Errorf("100,000 calls took %v, want under 20 times 100,000 drops (%v)", callTime, dropTime)
	}
}

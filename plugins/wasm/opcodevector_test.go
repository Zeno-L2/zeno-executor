package wasm

import (
	"math/bits"

	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// opcodeCase is one function of the CV-OPCODES-1 module: a ()->i64 that
// shows what one opcode does. Its value is written down here and not
// taken from the engine.
type opcodeCase struct {
	op    byte
	body  []byte      // without the closing end
	trace []meterStep // what a call executes, from the first opcode to the closing end
	value uint64
	dead  bool // the opcode never returns, so run does not call the function
}

const (
	// opcodeLocals is the one i64 each function declares.
	opcodeLocals = 1
	// opcodeData holds the bytes 81 to 88 that the loads read, and the
	// stores write to opcodeScratch.
	opcodeData    = 4096
	opcodeScratch = 4112
)

// integerOps applies the 25 binary operators to a and b in the order of
// their opcodes: eq to ge_u, then add to rotr.
func integerOps[U uint32 | uint64, S int32 | int64](a, b U, size int) []uint64 {
	s, r := S(a), S(b)
	truth := func(holds bool) U {
		if holds {
			return 1
		}
		return 0
	}
	rotl := func(by int) U {
		if size == 32 {
			return U(bits.RotateLeft32(uint32(a), by))
		}
		return U(bits.RotateLeft64(uint64(a), by))
	}
	var out []uint64
	for _, v := range []U{
		truth(a == b), truth(a != b), truth(s < r), truth(a < b), truth(s > r), truth(a > b),
		truth(s <= r), truth(a <= b), truth(s >= r), truth(a >= b),
		a + b, a - b, a * b, U(s / r), a / b, U(s % r), a % b, a & b, a | b, a ^ b,
		a << b, U(s >> b), a >> b, rotl(int(b)), rotl(-int(b)),
	} {
		out = append(out, uint64(v))
	}
	return out
}

// opcodeCases returns a case for each opcode of the gas table but end and
// else, which every function or the case of if has.
func opcodeCases() []opcodeCase {
	var cases []opcodeCase
	add := func(op byte, value uint64, body []byte, trace ...meterStep) {
		// Three operands on top of the value make it the frame's highest
		// point, so the CodeHash shows what the opcode does to the height.
		body = cat(body, constI64(0), constI64(0), constI64(0), []byte{0x1A, 0x1A, 0x1A})
		steps := append([]meterStep{enter(opcodeLocals)}, trace...)
		steps = append(steps, ops(0x42, 0x42, 0x42, 0x1A, 0x1A, 0x1A, 0x0B)...)
		cases = append(cases, opcodeCase{op: op, body: body, trace: steps, value: value})
	}
	const widen = 0xAD // i64.extend_i32_u

	// The first one is what call and call_indirect call.
	add(0x42, 5, constI64(5), ops(0x42)...)
	add(0x41, 5, cat(constI32(5), []byte{widen}), ops(0x41, widen)...)

	const minusSeven = -7
	narrow := integerOps[uint32, int32](0xFFFFFFF9, 3, 32)
	wide := integerOps[uint64, int64](0xFFFFFFFFFFFFFFF9, 3, 64)
	for i := range narrow {
		op32, op64 := byte(0x46+i), byte(0x51+i)
		if i >= 10 {
			op32, op64 = byte(0x6A+i-10), byte(0x7C+i-10)
		}
		add(op32, narrow[i], cat(constI32(minusSeven), constI32(3), []byte{op32, widen}), ops(0x41, 0x41, op32, widen)...)
		if i < 10 {
			add(op64, wide[i], cat(constI64(minusSeven), constI64(3), []byte{op64, widen}), ops(0x42, 0x42, op64, widen)...)
		} else {
			add(op64, wide[i], cat(constI64(minusSeven), constI64(3), []byte{op64}), ops(0x42, 0x42, op64)...)
		}
	}
	// eqz of 0, and clz, ctz and popcnt of 0xF0.
	add(0x45, 1, cat(constI32(0), []byte{0x45, widen}), ops(0x41, 0x45, widen)...)
	add(0x50, 1, cat(constI64(0), []byte{0x50, widen}), ops(0x42, 0x50, widen)...)
	for i, value := range []uint64{24, 4, 4} {
		op := byte(0x67 + i)
		add(op, value, cat(constI32(0xF0), []byte{op, widen}), ops(0x41, op, widen)...)
	}
	for i, value := range []uint64{56, 4, 4} {
		op := byte(0x79 + i)
		add(op, value, cat(constI64(0xF0), []byte{op}), ops(0x42, op)...)
	}
	add(0xA7, 0xFFFFFFF9, cat(constI64(0x1_FFFF_FFF9), []byte{0xA7, widen}), ops(0x42, 0xA7, widen)...)
	add(0xAC, 0xFFFFFFFFFFFFFFF9, cat(constI32(minusSeven), []byte{0xAC}), ops(0x41, 0xAC)...)
	add(0xAD, 0xFFFFFFF9, cat(constI32(minusSeven), []byte{0xAD}), ops(0x41, 0xAD)...)

	for _, l := range []struct {
		op, align byte
		value     uint64
	}{
		{0x28, 2, 0x84838281}, {0x29, 3, 0x8887868584838281},
		{0x2C, 0, 0xFFFFFF81}, {0x2D, 0, 0x81}, {0x2E, 1, 0xFFFF8281}, {0x2F, 1, 0x8281},
		{0x30, 0, 0xFFFFFFFFFFFFFF81}, {0x31, 0, 0x81}, {0x32, 1, 0xFFFFFFFFFFFF8281}, {0x33, 1, 0x8281},
		{0x34, 2, 0xFFFFFFFF84838281}, {0x35, 2, 0x84838281},
	} {
		body, trace := cat(constI32(opcodeData), []byte{l.op, l.align, 0x00}), []byte{0x41, l.op}
		if l.op == 0x28 || l.op >= 0x2C && l.op <= 0x2F {
			body, trace = append(body, widen), append(trace, widen)
		}
		add(l.op, l.value, body, ops(trace...)...)
	}
	for _, s := range []struct {
		op, align byte
		value     uint64
	}{
		{0x36, 2, 0x11223344}, {0x37, 3, 0x1122334455667788},
		{0x3A, 0, 0x44}, {0x3B, 1, 0x3344}, {0x3C, 0, 0x88}, {0x3D, 1, 0x7788}, {0x3E, 2, 0x55667788},
	} {
		operand, push := constI32(0x11223344), byte(0x41)
		if s.op == 0x37 || s.op >= 0x3C {
			operand, push = constI64(0x1122334455667788), 0x42
		}
		body := cat(constI32(opcodeScratch), constI64(0), []byte{0x37, 0x03, 0x00},
			constI32(opcodeScratch), operand, []byte{s.op, s.align, 0x00},
			constI32(opcodeScratch), []byte{0x29, 0x03, 0x00})
		add(s.op, s.value, body, ops(0x41, 0x42, 0x37, 0x41, push, s.op, 0x41, 0x29)...)
	}

	add(0x01, 9, cat([]byte{0x01}, constI64(9)), ops(0x01, 0x42)...)
	add(0x1A, 9, cat(constI64(9), constI64(8), []byte{0x1A}), ops(0x42, 0x42, 0x1A)...)
	add(0x1B, 8, cat(constI64(9), constI64(8), constI32(0), []byte{0x1B}), ops(0x42, 0x42, 0x41, 0x1B)...)
	add(0x20, 0, []byte{0x20, 0x00}, ops(0x20)...)
	add(0x21, 9, cat(constI64(9), []byte{0x21, 0x00, 0x20, 0x00}), ops(0x42, 0x21, 0x20)...)
	add(0x22, 18, cat(constI64(9), []byte{0x22, 0x00, 0x20, 0x00, 0x7C}), ops(0x42, 0x22, 0x20, 0x7C)...)
	add(0x23, 0, []byte{0x23, 0x01, widen}, ops(0x23, widen)...)
	add(0x24, 9, cat(constI32(9), []byte{0x24, 0x00, 0x23, 0x00, widen}), ops(0x41, 0x24, 0x23, widen)...)

	// The control instructions leave 9 where the right path runs.
	const result = 0x7E // a block type: one i64
	add(0x02, 9, cat([]byte{0x02, result}, constI64(9), []byte{0x0B}), ops(0x02, 0x42, 0x0B)...)
	add(0x03, 9, cat([]byte{0x03, result}, constI64(9), []byte{0x0B}), ops(0x03, 0x42, 0x0B)...)
	add(0x04, 9, cat(constI32(0), []byte{0x04, result}, constI64(8), []byte{0x05}, constI64(9), []byte{0x0B}), ops(0x41, 0x04, 0x42, 0x0B)...)
	add(0x0C, 9, cat([]byte{0x02, result}, constI64(9), []byte{0x0C, 0x00, 0x0B}), ops(0x02, 0x42, 0x0C)...)
	add(0x0D, 9, cat([]byte{0x02, result}, constI64(9), constI32(1), []byte{0x0D, 0x00, 0x1A}, constI64(8), []byte{0x0B}), ops(0x02, 0x42, 0x41, 0x0D)...)
	add(0x0E, 9, cat([]byte{0x02, result, 0x02, result}, constI64(9), constI32(1), []byte{0x0E, 0x01, 0x00, 0x01, 0x0B, 0x1A}, constI64(8), []byte{0x0B}),
		append(ops(0x02, 0x02, 0x42, 0x41), brTable(1))...)
	add(0x10, 5, []byte{0x10, 0x01}, append(ops(0x10), cases[0].trace...)...)
	add(0x11, 5, cat(constI32(0), []byte{0x11, 0x01, 0x00}), append(ops(0x41, 0x11), cases[0].trace...)...)

	add(0x3F, 1, []byte{0x3F, 0x00, widen}, ops(0x3F, widen)...)
	add(0x40, 1, cat(constI32(0), []byte{0x40, 0x00, widen}), ops(0x41, 0x40, widen)...)

	// These never reach the end of their function.
	cases = append(cases,
		opcodeCase{op: 0x0F, body: cat(constI64(9), []byte{0x0F}), trace: append([]meterStep{enter(opcodeLocals)}, ops(0x42, 0x0F)...), value: 9},
		opcodeCase{op: 0x00, body: []byte{0x00}, dead: true})
	return cases
}

// opcodeFunctions is how many functions the module has: the first one the
// instrumenter adds, which every charge calls, then has the index 127, the
// last that one byte of LEB128 holds.
const opcodeFunctions = 127

// opcodeModule returns the module of cases: run is function 0 and the
// cases follow it, then functions nothing calls. run stores the value of each case it calls, 8 bytes
// each, from at on, and returns blob.
func opcodeModule(cases []opcodeCase, blob []byte, at uint32) []byte {
	var body []byte
	n := uint32(0)
	for i, c := range cases {
		if c.dead {
			continue
		}
		body = append(append(body, constI32(int64(at+8*n))...), 0x10)
		body = append(appendVarU32(body, uint32(i+1)), 0x37, 0x03, 0x00)
		n++
	}
	body = append(body, returnBlobBody(blobOffset, len(blob))...)
	spec := runModuleSpec(nil, 1, []byte{0x00}, body, []dataSeg{
		{offset: opcodeData, bytes: []byte{0x81, 0x82, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88}},
		{offset: blobOffset, bytes: blob},
	})
	spec.Types = append(spec.Types, wasmFuncType{Results: []byte{0x7E}})
	for _, c := range cases {
		spec.Funcs = append(spec.Funcs, wasmFunc{TypeIdx: 1, Locals: []byte{0x01, opcodeLocals, 0x7E}, Body: append(c.body[:len(c.body):len(c.body)], 0x0B)})
	}
	for len(spec.Funcs) < opcodeFunctions {
		spec.Funcs = append(spec.Funcs, wasmFunc{TypeIdx: 1, Locals: []byte{0x00}, Body: []byte{0x42, 0x00, 0x0B}})
	}
	spec.Globals = 2
	spec.TableMin = 1
	spec.Elements = []wasmElem{{Offset: 0, Funcs: []uint32{1}}}
	return buildWasmModule(spec)
}

// opcodeTrace is what the call of a module of cases executes.
func opcodeTrace(cases []opcodeCase) []meterStep {
	var trace []meterStep
	for _, c := range cases {
		if !c.dead {
			trace = append(append(append(trace, ops(0x41, 0x10)...), c.trace...), meterStep{op: 0x37})
		}
	}
	return append(trace, ops(0x42, 0x0B)...)
}

// uncovered returns the opcodes of the gas table that no case shows.
func uncovered(cases []opcodeCase) []byte {
	shown := map[byte]bool{0x05: true, 0x0B: true}
	for _, c := range cases {
		shown[c.op] = true
	}
	var missing []byte
	for op := range 256 {
		if _, named := module.OpcodeCost(module.Opcode(op)); named && !shown[byte(op)] {
			missing = append(missing, byte(op))
		}
	}
	return missing
}

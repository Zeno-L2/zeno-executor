package module

import (
	"errors"
	"fmt"
)

// ErrFrameTooLarge is returned by Instrument when a function's frame
// size exceeds maxFrameSlots.
var ErrFrameTooLarge = errors.New("module: frame too large")

// ctrlEntry is one entry of frameSlots' control stack.
type ctrlEntry struct {
	height     uint64
	endArity   uint64
	labelArity uint64
	reachable  bool
}

// frameSlots returns a function's frame size: the parameters of sig,
// its declared locals and the maximum operand height of its body,
// where the height is the operand stack of Core 1.0's validation
// algorithm over every instruction. instrs is decodeBody's decode of
// instrBytes, types is the module's type section and funcTypes is the
// type index of every function in the function index space, imports
// first. A pop below the current block's height in reachable code,
// an opcode with no stack rule, a branch depth outside the control
// stack, or a function or type index outside those lists is
// ErrNotValidated.
func frameSlots(instrBytes []byte, instrs []instrRecord, sig funcSig, declared uint64, types []funcSig, funcTypes []uint32) (uint64, error) {
	var h, maxH uint64
	ctrl := []ctrlEntry{{
		endArity:   uint64(len(sig.results)),
		labelArity: uint64(len(sig.results)),
		reachable:  true,
	}}

	push := func(n uint64) {
		h += n
		if h > maxH {
			maxH = h
		}
	}
	// pop costs the same whatever n is, so unreachable calls to a
	// callee of many parameters stay linear in the body.
	pop := func(n uint64) error {
		top := &ctrl[len(ctrl)-1]
		if n <= h-top.height {
			h -= n
			return nil
		}
		if top.reachable {
			return fmt.Errorf("operand stack underflow: %w", ErrNotValidated)
		}
		h = top.height
		return nil
	}
	reset := func() {
		top := &ctrl[len(ctrl)-1]
		h = top.height
		top.reachable = false
	}
	blockArity := func(rec instrRecord) (uint64, error) {
		switch bt := instrBytes[rec.start+1]; bt {
		case 0x40:
			return 0, nil
		case 0x7F, 0x7E:
			return 1, nil
		default:
			return 0, fmt.Errorf("block type 0x%02X: %w", bt, ErrNotValidated)
		}
	}
	// popPush applies a rule that pops in operands and pushes out
	// results.
	popPush := func(in, out uint64) error {
		if err := pop(in); err != nil {
			return err
		}
		push(out)
		return nil
	}

	for _, rec := range instrs {
		var err error
		op := rec.op
		switch {
		case op == 0x00 || op == 0x0C || op == 0x0F: // unreachable, br, return
			reset()
		case op == 0x0E: // br_table
			if err = pop(1); err == nil {
				reset()
			}
		case op == 0x0D: // br_if
			var n uint32
			n, _, err = readVarU32(instrBytes, rec.start+1)
			if err != nil {
				return 0, err
			}
			if uint64(n) >= uint64(len(ctrl)) {
				return 0, fmt.Errorf("br_if depth %d: %w", n, ErrNotValidated)
			}
			if err = pop(1); err != nil {
				return 0, err
			}
			a := ctrl[len(ctrl)-1-int(n)].labelArity
			err = popPush(a, a)
		case op == 0x01: // nop
		case op == 0x02 || op == 0x03 || op == 0x04: // block, loop, if
			if op == 0x04 {
				if err = pop(1); err != nil {
					return 0, err
				}
			}
			var a uint64
			a, err = blockArity(rec)
			if err != nil {
				return 0, err
			}
			e := ctrlEntry{height: h, endArity: a, labelArity: a, reachable: true}
			if op == 0x03 {
				e.labelArity = 0
			}
			ctrl = append(ctrl, e)
		case op == 0x05: // else
			top := &ctrl[len(ctrl)-1]
			h = top.height
			top.reachable = true
		case op == 0x0B: // end
			top := ctrl[len(ctrl)-1]
			ctrl = ctrl[:len(ctrl)-1]
			h = top.height
			push(top.endArity)
			if len(ctrl) == 0 && rec.end != len(instrBytes) {
				return 0, fmt.Errorf("end of the function block before the last instruction: %w", ErrNotValidated)
			}
		case op == 0x1A || op == 0x21 || op == 0x24: // drop, local.set, global.set
			err = pop(1)
		case op == 0x1B: // select
			err = popPush(3, 1)
		case op == 0x10: // call
			var f uint32
			f, _, err = readVarU32(instrBytes, rec.start+1)
			if err != nil {
				return 0, err
			}
			if uint64(f) >= uint64(len(funcTypes)) || uint64(funcTypes[f]) >= uint64(len(types)) {
				return 0, fmt.Errorf("call %d: %w", f, ErrNotValidated)
			}
			t := types[funcTypes[f]]
			err = popPush(uint64(len(t.params)), uint64(len(t.results)))
		case op == 0x11: // call_indirect
			var ti uint32
			ti, _, err = readVarU32(instrBytes, rec.start+1)
			if err != nil {
				return 0, err
			}
			if uint64(ti) >= uint64(len(types)) {
				return 0, fmt.Errorf("call_indirect type %d: %w", ti, ErrNotValidated)
			}
			if err = pop(1); err != nil {
				return 0, err
			}
			t := types[ti]
			err = popPush(uint64(len(t.params)), uint64(len(t.results)))
		case op == 0x20 || op == 0x23 || op == 0x3F || op == 0x41 || op == 0x42:
			push(1)
		case op == 0x22 || op == 0x28 || op == 0x29 || (op >= 0x2C && op <= 0x35) ||
			op == 0x40 || op == 0x45 || op == 0x50 || (op >= 0x67 && op <= 0x69) ||
			(op >= 0x79 && op <= 0x7B) || op == 0xA7 || op == 0xAC || op == 0xAD:
			err = popPush(1, 1)
		case op == 0x36 || op == 0x37 || (op >= 0x3A && op <= 0x3E): // stores
			err = pop(2)
		case (op >= 0x46 && op <= 0x4F) || (op >= 0x51 && op <= 0x5A) ||
			(op >= 0x6A && op <= 0x78) || (op >= 0x7C && op <= 0x8A):
			err = popPush(2, 1)
		default:
			return 0, fmt.Errorf("opcode 0x%02X has no stack rule: %w", op, ErrNotValidated)
		}
		if err != nil {
			return 0, err
		}
	}
	return uint64(len(sig.params)) + declared + maxH, nil
}

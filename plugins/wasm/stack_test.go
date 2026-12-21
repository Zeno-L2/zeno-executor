package wasm

import (
	"bytes"
	"errors"
	"runtime"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/engine"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// stackAllocBound is the most one worst-case input may allocate on
// the Go heap. The value stack holds at most MaxOperandStackValues
// 8-byte slots plus about one per frame, 8 MiB. wazero grows it with
// append, which above 256 elements grows by about 1.25x, so growing
// to a final capacity C allocates about 5C in all: 40 to 50 MiB. The
// bound does not cover goroutine stack, which MaxStackDepth bounds.
const stackAllocBound = 64 << 20

// allocDuring returns the bytes the Go runtime allocated while f ran,
// from runtime.MemStats.TotalAlloc.
func allocDuring(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// stackBombModule returns a module whose run calls f once and returns
// 0, and whose f, of type () -> (), pushes n i64.const 0, calls itself
// and discards the n values with br 0. f's frame is n slots.
func stackBombModule(n int) []byte {
	fBody := bytes.Repeat([]byte{0x42, 0x00}, n)
	fBody = append(fBody, 0x10, 0x01, 0x0C, 0x00, 0x0B) // call 1 (f); br 0; end
	return buildWasmModule(wasmModuleSpec{
		Types: []wasmFuncType{
			{Params: []byte{0x7F, 0x7F}, Results: []byte{0x7E}}, // run: (i32,i32) -> i64
			{}, // f: () -> ()
		},
		Funcs: []wasmFunc{
			{TypeIdx: 0, Locals: []byte{0x00}, Body: []byte{0x10, 0x01, 0x42, 0x00, 0x0B}},
			{TypeIdx: 1, Locals: []byte{0x00}, Body: fBody},
		},
		MemoryPages: 1,
		Exports: []wasmExport{
			{Name: "memory", Kind: 0x02, Index: 0},
			{Name: "run", Kind: 0x00, Index: 0},
		},
	})
}

// runStack derives raw through the deploy pipeline, runs it twice on
// one engine at callPlasmaLimit, and returns both outcomes and the
// bytes allocated during the second run.
func runStack(t *testing.T, raw []byte) (first, second engine.Outcome, alloc uint64) {
	t.Helper()
	inst, hash, err := deriveModuleErr(raw)
	if err != nil {
		t.Fatalf("deriveModuleErr: %v", err)
	}
	frame, err := buildFrame(types.Hash{}, domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, callArgs{}, types.Hash{}).Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	eng, err := engine.New()
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })

	run := func() engine.Outcome {
		out, err := eng.Run(engine.HostContext{MaxReturnData: codec.MaxReturnData, MaxResultBlob: MaxResultBlob, State: &mapState{}}, hash, inst, frame, callPlasmaLimit)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		return out
	}
	first = run()
	alloc = allocDuring(func() { second = run() })
	return first, second, alloc
}

// stackRulesRow is one function of the frame-rule module: its type
// index, its locals, its body and its hand-counted frame size.
type stackRulesRow struct {
	name    string
	typeIdx uint32
	locals  []byte
	body    []byte
	frame   uint32
}

// stackRulesRows returns the frame-rule module's functions in
// function-index order, one per edge rule of the operand height.
func stackRulesRows() []stackRulesRow {
	cat := func(parts ...[]byte) []byte {
		var out []byte
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	p3 := []byte{0x42, 0x00, 0x42, 0x00, 0x42, 0x00, 0x1A, 0x1A, 0x1A}
	none := []byte{0x00}

	return []stackRulesRow{
		{"run", 0, none, []byte{0x42, 0x00, 0x0B}, 3},
		{"call target", 2, none, []byte{0x42, 0x00, 0x0B}, 4},
		{"const", 0, none, []byte{0x42, 0x00, 0x0B}, 3},
		{"empty", 1, none, []byte{0x0B}, 0},
		{"declared locals", 0, localsDecl(5, 0x7E), []byte{0x42, 0x00, 0x0B}, 8},
		{"call", 0, none, cat([]byte{0x41, 0x00, 0x41, 0x00, 0x41, 0x00, 0x10, 0x01}, p3, []byte{0x0B}), 6},
		{"call_indirect", 0, none, cat([]byte{0x41, 0x00, 0x41, 0x00, 0x41, 0x00, 0x41, 0x00, 0x11, 0x02, 0x00}, p3, []byte{0x0B}), 6},
		{"pushes after unreachable", 0, none, []byte{0x00, 0x42, 0x00, 0x42, 0x00, 0x42, 0x00, 0x1A, 0x1A, 0x1A, 0x42, 0x00, 0x0B}, 5},
		{"pops after unreachable", 0, none, cat([]byte{0x00, 0x6A}, p3, []byte{0x1A, 0x42, 0x00, 0x0B}), 6},
		{"block end after unreachable", 0, none, cat([]byte{0x02, 0x7E, 0x00, 0x0B}, p3, []byte{0x0B}), 6},
		{"if, else", 0, none, []byte{0x20, 0x00, 0x04, 0x7E, 0x42, 0x01, 0x05, 0x42, 0x02, 0x42, 0x03, 0x7C, 0x0B, 0x0B}, 4},
		{"return in a block", 0, none, []byte{0x42, 0x07, 0x02, 0x40, 0x42, 0x01, 0x0F, 0x42, 0x02, 0x42, 0x03, 0x1A, 0x1A, 0x0B, 0x0B}, 5},
		{"br in a block", 0, none, []byte{0x42, 0x07, 0x02, 0x40, 0x42, 0x01, 0x0C, 0x00, 0x42, 0x02, 0x42, 0x03, 0x1A, 0x1A, 0x0B, 0x0B}, 5},
		{"br_table", 0, none, cat([]byte{0x42, 0x00, 0x41, 0x00, 0x0E, 0x00, 0x00}, p3, []byte{0x0B}), 5},
		{"select", 0, none, cat([]byte{0x42, 0x01, 0x42, 0x02, 0x41, 0x00, 0x1B}, p3, []byte{0x0B}), 6},
		{"store", 0, none, cat([]byte{0x41, 0x00, 0x42, 0x00, 0x37, 0x03, 0x00}, p3, []byte{0x42, 0x00, 0x0B}), 5},
		{"br_if, reachable", 0, none, cat([]byte{0x02, 0x7E, 0x42, 0x05, 0x41, 0x01, 0x0D, 0x00}, p3, []byte{0x0B, 0x0B}), 6},
		{"br_if into a block, unreachable", 0, none, cat([]byte{0x02, 0x7E, 0x00, 0x0D, 0x00}, p3, []byte{0x0B, 0x0B}), 6},
		{"br_if into a loop, unreachable", 0, none, cat([]byte{0x03, 0x7E, 0x00, 0x0D, 0x00}, p3, []byte{0x42, 0x00, 0x0B, 0x0B}), 5},
		{"local.tee", 0, none, cat([]byte{0x20, 0x00, 0x22, 0x00}, p3, []byte{0x1A, 0x42, 0x00, 0x0B}), 6},
		{"memory.grow", 0, none, cat([]byte{0x41, 0x01, 0x40, 0x00}, p3, []byte{0x1A, 0x42, 0x00, 0x0B}), 6},
		{"load", 0, none, cat([]byte{0x41, 0x00, 0x29, 0x03, 0x00}, p3, []byte{0x0B}), 6},
		{"unary, conversion", 0, none, cat([]byte{0x41, 0x00, 0x67, 0xAD}, p3, []byte{0x0B}), 6},
		{"binary", 0, none, cat([]byte{0x42, 0x01, 0x42, 0x02, 0x7C}, p3, []byte{0x0B}), 6},
	}
}

// stackRulesModule returns a one-page module of stackRulesRows, with
// types (i32,i32)->i64, ()->() and (i32,i32,i32)->i64, a table of one
// entry holding function 1, and the memory and run exports.
func stackRulesModule() []byte {
	var funcs []wasmFunc
	for _, r := range stackRulesRows() {
		funcs = append(funcs, wasmFunc{TypeIdx: r.typeIdx, Locals: r.locals, Body: r.body})
	}
	return buildWasmModule(wasmModuleSpec{
		Types: []wasmFuncType{
			{Params: []byte{0x7F, 0x7F}, Results: []byte{0x7E}},
			{},
			{Params: []byte{0x7F, 0x7F, 0x7F}, Results: []byte{0x7E}},
		},
		Funcs:       funcs,
		MemoryPages: 1,
		TableMin:    1,
		Elements:    []wasmElem{{Offset: 0, Funcs: []uint32{1}}},
		Exports: []wasmExport{
			{Name: "memory", Kind: 0x02, Index: 0},
			{Name: "run", Kind: 0x00, Index: 0},
		},
	})
}

func TestStackBombFrameCap(t *testing.T) {
	raw := stackBombModule(127_000)
	if len(raw) > MaxCodeSize {
		t.Fatalf("module is %d bytes, want at most %d", len(raw), MaxCodeSize)
	}
	if _, _, err := deriveModuleErr(raw); !errors.Is(err, module.ErrFrameTooLarge) {
		t.Fatalf("deriveModuleErr = %v, want ErrFrameTooLarge", err)
	}
}

// TestStackBombFaultsWithinMemory measured 41.76 MB (41,764,936 bytes)
// of Go heap allocation for the capped stack bomb on darwin/arm64.
func TestStackBombFaultsWithinMemory(t *testing.T) {
	first, second, alloc := runStack(t, stackBombModule(32_768))
	if first.Kind != engine.Trapped || second.Kind != engine.Trapped {
		t.Fatalf("Kind = %v then %v, want Trapped both times", first.Kind, second.Kind)
	}
	if first.GasUsed != second.GasUsed {
		t.Errorf("GasUsed = %d then %d, want equal", first.GasUsed, second.GasUsed)
	}
	t.Logf("alloc = %d bytes (bound %d)", alloc, uint64(stackAllocBound))
	if alloc >= stackAllocBound {
		t.Errorf("alloc = %d bytes, want below %d", alloc, uint64(stackAllocBound))
	}
}

// TestOperandStackBoundary measured 41.76 MB (41,758,272 bytes) at the
// bound and 41.76 MB (41,760,424 bytes) one slot over it on
// darwin/arm64.
func TestOperandStackBoundary(t *testing.T) {
	blob := segBlob(t, 0)

	first, second, alloc := runStack(t, stackModule(29, blob))
	if first.Kind != engine.Returned || second.Kind != engine.Returned {
		t.Fatalf("at the bound: Kind = %v then %v, want Returned both times", first.Kind, second.Kind)
	}
	t.Logf("alloc at the bound = %d bytes (bound %d)", alloc, uint64(stackAllocBound))
	if alloc >= stackAllocBound {
		t.Errorf("alloc = %d bytes, want below %d", alloc, uint64(stackAllocBound))
	}

	first, second, alloc = runStack(t, stackModule(30, blob))
	if first.Kind != engine.Trapped || second.Kind != engine.Trapped {
		t.Fatalf("one slot over the bound: Kind = %v then %v, want Trapped both times", first.Kind, second.Kind)
	}
	t.Logf("alloc one slot over the bound = %d bytes (bound %d)", alloc, uint64(stackAllocBound))
	if alloc >= stackAllocBound {
		t.Errorf("alloc = %d bytes, want below %d", alloc, uint64(stackAllocBound))
	}
}

// instrumentedBodies returns the function bodies of an instrumented
// module's code section, each as its locals vector then its code.
func instrumentedBodies(t *testing.T, inst []byte) [][]byte {
	t.Helper()
	pos := 8
	for pos < len(inst) {
		id := inst[pos]
		pos++
		size, n := readTestULEB(t, inst[pos:])
		pos += n
		payload := inst[pos : pos+int(size)]
		pos += int(size)
		if id != 10 {
			continue
		}
		count, n := readTestULEB(t, payload)
		payload = payload[n:]
		var bodies [][]byte
		for i := uint64(0); i < count; i++ {
			l, n := readTestULEB(t, payload)
			payload = payload[n:]
			bodies = append(bodies, payload[:l])
			payload = payload[l:]
		}
		return bodies
	}
	t.Fatal("instrumented module has no code section")
	return nil
}

// readTestULEB reads an unsigned LEB128 from the front of b and
// returns it with the bytes it took.
func readTestULEB(t *testing.T, b []byte) (uint64, int) {
	t.Helper()
	var v uint64
	for i := 0; i < len(b) && i < 10; i++ {
		v |= uint64(b[i]&0x7F) << (7 * uint(i))
		if b[i]&0x80 == 0 {
			return v, i + 1
		}
	}
	t.Fatalf("unterminated LEB128 in %x", b)
	return 0, 0
}

func TestStackRulesFrames(t *testing.T) {
	inst, _, err := deriveModuleErr(stackRulesModule())
	if err != nil {
		t.Fatalf("deriveModuleErr: %v", err)
	}
	rows := stackRulesRows()
	bodies := instrumentedBodies(t, inst)
	if len(bodies) != len(rows)+6 {
		t.Fatalf("instrumented module has %d bodies, want %d rows + 6 helpers", len(bodies), len(rows))
	}
	enterIdx := uint32(len(rows) + 1) // __zenon_enter follows __zenon_charge after the rows
	for i, r := range rows {
		want := append([]byte{0x41}, appendVarS64(nil, int64(r.frame))...)
		want = append(want, 0x10)
		want = appendVarU32(want, enterIdx)
		body := bodies[i]
		if !bytes.HasPrefix(body, r.locals) {
			t.Fatalf("%s: body does not begin with its locals vector %x", r.name, r.locals)
		}
		if got := body[len(r.locals):]; !bytes.HasPrefix(got, want) {
			t.Errorf("%s: body after its locals begins % X, want % X (frame %d)", r.name, got[:len(want)], want, r.frame)
		}
	}
}

package wasm

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/engine"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// --- fixture builder, copied from plugins/wasm/internal/engine/engine_test.go's buildModule
// (type/import/function/memory/export/code/data sections); it already supports one active
// data segment. Duplicated here because the builder is internal/engine-private.

var wasmHeader = []byte{0x00, 'a', 's', 'm', 0x01, 0x00, 0x00, 0x00}

func section(id byte, payload []byte) []byte {
	out := []byte{id}
	out = appendVarU32(out, uint32(len(payload)))
	return append(out, payload...)
}

func appendVarU32(dst []byte, v uint32) []byte {
	for {
		b := byte(v & 0x7F)
		v >>= 7
		if v != 0 {
			dst = append(dst, b|0x80)
			continue
		}
		return append(dst, b)
	}
}

func appendVarS64(dst []byte, v int64) []byte {
	for {
		b := byte(v & 0x7F)
		v >>= 7
		signBitSet := b&0x40 != 0
		if (v == 0 && !signBitSet) || (v == -1 && signBitSet) {
			return append(dst, b)
		}
		dst = append(dst, b|0x80)
	}
}

func encodeFuncType(params, results []byte) []byte {
	var b []byte
	b = append(b, 0x60)
	b = appendVarU32(b, uint32(len(params)))
	b = append(b, params...)
	b = appendVarU32(b, uint32(len(results)))
	b = append(b, results...)
	return b
}

func appendName(dst []byte, s string) []byte {
	dst = appendVarU32(dst, uint32(len(s)))
	return append(dst, s...)
}

// dataSeg is one active data segment buildModule may append.
type dataSeg struct {
	offset uint32
	bytes  []byte
}

// buildModule builds a module.Validate-accepted module: a type section
// carrying run's (i32,i32)->i64; a function section (run only); a
// memory section {min pages}; an export section exporting memory and
// run; the code section (run's body only); and, when data != nil, an
// active data segment emitted after the code section. No env imports
// are needed for these fixtures.
func buildModule(data *dataSeg, locals, body []byte, pages uint32) []byte {
	var out []byte
	out = append(out, wasmHeader...)

	runType := encodeFuncType([]byte{0x7F, 0x7F}, []byte{0x7E})
	typeSec := appendVarU32(nil, 1)
	typeSec = append(typeSec, runType...)
	out = append(out, section(1, typeSec)...)

	funcSec := []byte{0x01, 0x00} // run: 1 function, type index 0
	out = append(out, section(3, funcSec)...)

	memSec := appendVarU32([]byte{0x01, 0x00}, pages) // 1 memory, flags 0, min pages
	out = append(out, section(5, memSec)...)

	exportSec := []byte{0x02}
	exportSec = appendName(exportSec, "memory")
	exportSec = append(exportSec, 0x02, 0x00)
	exportSec = appendName(exportSec, "run")
	exportSec = append(exportSec, 0x00, 0x00)
	out = append(out, section(7, exportSec)...)

	fbody := append(append([]byte{}, locals...), body...)
	codeSec := []byte{0x01}
	codeSec = appendVarU32(codeSec, uint32(len(fbody)))
	codeSec = append(codeSec, fbody...)
	out = append(out, section(10, codeSec)...)

	if data != nil {
		dataPayload := []byte{0x01, 0x00, 0x41}
		dataPayload = appendVarU32(dataPayload, data.offset)
		dataPayload = append(dataPayload, 0x0B)
		dataPayload = appendVarU32(dataPayload, uint32(len(data.bytes)))
		dataPayload = append(dataPayload, data.bytes...)
		out = append(out, section(11, dataPayload)...)
	}

	return out
}

// --- mapState: a domain.StateAccess fake over a plain map, recording every path it is asked
// to Read.

type mapState struct {
	values map[domain.Path][]byte
	reads  []domain.Path
	err    error
}

func (m *mapState) Read(p domain.Path) ([]byte, bool, error) {
	m.reads = append(m.reads, p)
	if m.err != nil {
		return nil, false, m.err
	}
	v, ok := m.values[p]
	return v, ok, nil
}

func (m *mapState) Len(p domain.Path) (int, bool, error) {
	if m.err != nil {
		return 0, false, m.err
	}
	v, ok := m.values[p]
	return len(v), ok, nil
}

// --- pure-function tests: callerHash, toCallArgs, buildFrame.

func TestCallerHashFixedVector(t *testing.T) {
	var addr types.Address
	for i := range addr {
		addr[i] = byte(i)
	}

	preimage := append([]byte("L1_CALLER:"), addr[:]...)
	if len(preimage) != 30 {
		t.Fatalf("len(preimage) = %d, want 30", len(preimage))
	}
	want := hashOf(crypto.Hash(preimage))
	got := callerHash(addr)
	if got != want {
		t.Fatalf("callerHash = %x, want %x", got, want)
	}

	bech32Form := hashOf(crypto.Hash([]byte("L1_CALLER:"), []byte(addr.String())))
	if got == bech32Form {
		t.Fatal("callerHash equals the bech32 string form; want the raw 20-byte address form")
	}

	other := addr
	other[5] ^= 0xFF
	if callerHash(addr) == callerHash(other) {
		t.Fatal("callerHash collides for two addresses differing in one byte")
	}
}

func TestToCallArgs(t *testing.T) {
	t.Run("CallL2", func(t *testing.T) {
		in := codec.CallL2Args{
			TargetContract: types.Hash{1},
			PlasmaLimit:    1000,
			DepositAsset:   codec.AssetID{},
			DepositAmount:  u256(5),
			Payload:        []byte("hello"),
		}
		got, ok := toCallArgs(in)
		if !ok {
			t.Fatal("toCallArgs: ok = false, want true")
		}
		want := callArgs{TargetContract: in.TargetContract, PlasmaLimit: in.PlasmaLimit, DepositAsset: in.DepositAsset, DepositAmount: in.DepositAmount, Payload: in.Payload}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("toCallArgs(CallL2) = %+v, want %+v", got, want)
		}
	})

	t.Run("Deposit", func(t *testing.T) {
		in := codec.DepositArgs{
			TargetContract: types.Hash{2},
			PlasmaLimit:    2000,
			DepositAsset:   codec.AssetID{},
			DepositAmount:  u256(7),
		}
		got, ok := toCallArgs(in)
		if !ok {
			t.Fatal("toCallArgs: ok = false, want true")
		}
		if got.Payload != nil {
			t.Fatalf("toCallArgs(Deposit).Payload = %v, want nil", got.Payload)
		}
		want := callArgs{TargetContract: in.TargetContract, PlasmaLimit: in.PlasmaLimit, DepositAsset: in.DepositAsset, DepositAmount: in.DepositAmount, Payload: nil}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("toCallArgs(Deposit) = %+v, want %+v", got, want)
		}
	})

	t.Run("OtherKinds", func(t *testing.T) {
		others := []codec.InputArgs{
			codec.BuyStorageArgs{},
			codec.ChunkedInputFinalizeArgs{},
		}
		for _, a := range others {
			if _, ok := toCallArgs(a); ok {
				t.Errorf("toCallArgs(%T): ok = true, want false", a)
			}
		}
	})
}

func TestBuildFrame(t *testing.T) {
	chainID := types.Hash{0x11, 0x22}

	cases := []struct {
		name    string
		payload []byte
	}{
		{"CallL2", []byte("call-payload")},
		{"Deposit", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(),
				GlobalInputIndex: 42,
				MomentumHeight:   100,
				MomentumTime:     200, // distinct from MomentumHeight so a swap is caught
				MomentumHash:     types.Hash{7, 7, 7},
				L1Sender:         types.Address{3, 3, 3},
			}
			args := callArgs{
				TargetContract: types.Hash{4, 4, 4},
				PlasmaLimit:    999, // absent from the frame; not asserted
				DepositAsset:   codec.AssetID{},
				DepositAmount:  u256(55),
				Payload:        tc.payload,
			}
			codeHash := types.Hash{6, 6, 6}

			f := buildFrame(chainID, ctx, args, codeHash)

			if f.ContextVersion != codec.RuntimeProfileVersion {
				t.Errorf("ContextVersion = %d, want %d", f.ContextVersion, codec.RuntimeProfileVersion)
			}
			if f.ChainID != chainID {
				t.Errorf("ChainID = %x, want %x", f.ChainID, chainID)
			}
			if f.Caller != callerHash(ctx.L1Sender) {
				t.Errorf("Caller = %x, want callerHash(L1Sender)", f.Caller)
			}
			if f.ContractID != args.TargetContract {
				t.Errorf("ContractID = %x, want %x", f.ContractID, args.TargetContract)
			}
			if f.CodeHash != codeHash {
				t.Errorf("CodeHash = %x, want %x", f.CodeHash, codeHash)
			}
			if f.MomentumHeight != ctx.MomentumHeight {
				t.Errorf("MomentumHeight = %d, want %d", f.MomentumHeight, ctx.MomentumHeight)
			}
			if f.MomentumTime != ctx.MomentumTime {
				t.Errorf("MomentumTime = %d, want %d", f.MomentumTime, ctx.MomentumTime)
			}
			if f.MomentumHash != ctx.MomentumHash {
				t.Errorf("MomentumHash = %x, want %x", f.MomentumHash, ctx.MomentumHash)
			}
			if f.InputIndex != ctx.GlobalInputIndex {
				t.Errorf("InputIndex = %d, want %d", f.InputIndex, ctx.GlobalInputIndex)
			}
			if f.DepositAsset != args.DepositAsset {
				t.Errorf("DepositAsset = %x, want %x", f.DepositAsset, args.DepositAsset)
			}
			if f.DepositAmount != args.DepositAmount {
				t.Errorf("DepositAmount = %x, want %x", f.DepositAmount, args.DepositAmount)
			}
			if !reflect.DeepEqual(f.Payload, args.Payload) {
				t.Errorf("Payload = %v, want %v", f.Payload, args.Payload)
			}

			encoded, err := f.Encode()
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			decoded, err := codec.DecodeExecutionInputFrame(encoded)
			if err != nil {
				t.Fatalf("DecodeExecutionInputFrame: %v", err)
			}
			// Bytes decodes a zero-length payload as a non-nil empty slice; a round-trip
			// comparison normalizes that against a nil payload (kind 1), which is not itself
			// a wire distinction.
			want := f
			if want.Payload == nil {
				want.Payload = []byte{}
			}
			if !reflect.DeepEqual(decoded, want) {
				t.Fatalf("round-trip mismatch: got %+v, want %+v", decoded, want)
			}
		})
	}
}

// --- end-to-end tests through Apply.

func TestApplyUndeployedTarget(t *testing.T) {
	p := newTestPlugin(t)
	target := types.Hash{8, 8, 8}
	state := &mapState{values: map[domain.Path][]byte{}} // no 0x0001 leaf: undeployed

	cases := []struct {
		name string
		args codec.InputArgs
	}{
		{"CallL2", codec.CallL2Args{TargetContract: target, PlasmaLimit: 1000, DepositAsset: codec.AssetID{}, DepositAmount: u256(500)}},
		{"Deposit", codec.DepositArgs{TargetContract: target, PlasmaLimit: 1000, DepositAsset: codec.AssetID{}, DepositAmount: u256(500)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eff, err := p.Apply(state, Input{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: types.Address{1}}, Args: tc.args})
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if eff.Status != codec.StatusValidationFailed {
				t.Fatalf("Status = %v, want StatusValidationFailed", eff.Status)
			}
			if eff.GasUsed != 0 {
				t.Fatalf("GasUsed = %d, want 0", eff.GasUsed)
			}
			if eff.CodeHash != (types.Hash{}) {
				t.Fatalf("CodeHash = %x, want zero", eff.CodeHash)
			}
			if eff.ContractID != target {
				t.Fatalf("ContractID = %x, want %x", eff.ContractID, target)
			}
			if len(eff.OutboxMessages) != 1 {
				t.Fatalf("OutboxMessages = %+v, want exactly one refund", eff.OutboxMessages)
			}
			refund := eff.OutboxMessages[0]
			if refund.OutboxIndex != 0 {
				t.Fatalf("refund OutboxIndex = %d, want 0", refund.OutboxIndex)
			}
			withdrawal, ok := refund.Target.(codec.L1Withdrawal)
			if !ok {
				t.Fatalf("refund.Target = %T, want codec.L1Withdrawal", refund.Target)
			}
			if withdrawal.Amount != u256(500) {
				t.Fatalf("refund amount = %x, want %x (full deposit_amount)", withdrawal.Amount, u256(500))
			}
		})
	}
}

// successFixture is the shared build for the SUCCESS end-to-end and cold-instrumented-tier
// tests: a module whose active data segment holds a pre-encoded ContractEffects blob at
// offset 1024 and whose run body returns (offset<<32)|len.
type successFixture struct {
	contractID       types.Hash
	globalInputIndex uint64
	raw              []byte
	instrumented     []byte
	codeHash         types.Hash
	preCodeHash      types.Hash
	blob             []byte
	decoded          codec.ContractEffects
}

func buildSuccessFixture(t *testing.T) successFixture {
	t.Helper()

	contractID := types.Hash{7, 7, 7}
	globalInputIndex := uint64(3)

	decoded := codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: globalInputIndex,
		StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("k"), Value: []byte("v")}},
		Outbox: []codec.OutboxMessage{
			{SourceContract: contractID, InputIndex: globalInputIndex, OutboxIndex: 0, Target: codec.L2Delivery{TargetContract: types.Hash{9}}},
		},
		ReturnData:     []byte("ok"),
		ClaimedDeposit: u256(400),
	}
	blob := encodeEffects(t, decoded)

	offset := uint32(1024)
	body := appendVarS64([]byte{0x42}, (int64(offset)<<32)|int64(len(blob)))
	body = append(body, 0x0B)
	raw := buildModule(&dataSeg{offset: offset, bytes: blob}, []byte{0x00}, body, 1)

	if err := module.Validate(raw, moduleLimits()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	instrumented, err := module.Instrument(raw, moduleLimits())
	if err != nil {
		t.Fatalf("Instrument: %v", err)
	}

	return successFixture{
		contractID:       contractID,
		globalInputIndex: globalInputIndex,
		raw:              raw,
		instrumented:     instrumented,
		codeHash:         CodeHash(instrumented),
		preCodeHash:      CodeHash(raw),
		blob:             blob,
		decoded:          decoded,
	}
}

func (f successFixture) state() *mapState {
	return &mapState{values: map[domain.Path][]byte{
		derive(f.contractID, keyCodeHash):    f.codeHash[:],
		derive(f.contractID, keyPreCodeHash): f.preCodeHash[:],
		derive(f.contractID, keyQuota):       encodeQuota(1<<20, 0),
	}}
}

func (f successFixture) input(kind string) Input {
	ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: f.globalInputIndex, MomentumHeight: 5, MomentumTime: 6, L1Sender: types.Address{1, 2, 3}}
	depositAmount := u256(1000)
	if kind == "Deposit" {
		return Input{Ctx: ctx, Args: codec.DepositArgs{TargetContract: f.contractID, PlasmaLimit: 10_000_000, DepositAsset: codec.AssetID{}, DepositAmount: depositAmount}}
	}
	return Input{Ctx: ctx, Args: codec.CallL2Args{TargetContract: f.contractID, PlasmaLimit: 10_000_000, DepositAsset: codec.AssetID{}, DepositAmount: depositAmount, Payload: []byte("payload")}}
}

// Settlement rejects a plasma_limit above the input's max_input_gas
// at the receive, so an admitted input never carries one. Seeing one
// means this node's view differs from the network's, which is a halt:
// Apply returns an error rather than a committed status. The bound is
// the input's RuntimeConfig, so on one plugin a lowered bound halts an
// input the Phase 1 bound admits and a raised bound admits one it
// halts.
func TestApplyPlasmaLimitAboveMaxInputGasHalts(t *testing.T) {
	phase1 := codec.Phase1RuntimeConfig()
	lowered := phase1
	lowered.MaxInputGas = 10_000_000 - 1
	raised := phase1
	raised.MaxInputGas = phase1.MaxInputGas + 1

	rows := []struct {
		name      string
		cfg       codec.RuntimeConfig
		plasma    uint64 // 0 keeps the fixture's plasma_limit
		wantError bool
	}{
		{"above the bound", phase1, phase1.MaxInputGas + 1, true},
		{"lowered bound", lowered, 0, true},
		{"raised bound", raised, raised.MaxInputGas, false},
	}
	for _, kind := range []string{"CallL2", "Deposit"} {
		f := buildSuccessFixture(t)
		p := newTestPlugin(t)
		if err := p.store.put(entryAssembledModule, f.preCodeHash[:], f.raw); err != nil {
			t.Fatalf("store.put assembled: %v", err)
		}
		if err := p.store.put(entryInstrumentedModule, f.codeHash[:], f.instrumented); err != nil {
			t.Fatalf("store.put instrumented: %v", err)
		}
		for _, row := range rows {
			t.Run(kind+"/"+row.name, func(t *testing.T) {
				in := f.input(kind)
				in.Ctx.RuntimeConfig = row.cfg
				if row.plasma != 0 {
					switch args := in.Args.(type) {
					case codec.CallL2Args:
						args.PlasmaLimit = row.plasma
						in.Args = args
					case codec.DepositArgs:
						args.PlasmaLimit = row.plasma
						in.Args = args
					default:
						t.Fatalf("unexpected args type %T", in.Args)
					}
				}

				eff, err := p.Apply(f.state(), in)
				if row.wantError {
					if err == nil || !strings.Contains(err.Error(), "max_input_gas") {
						t.Fatalf("Apply error = %v, want a halt naming max_input_gas", err)
					}
					return
				}
				if err != nil {
					t.Fatalf("Apply: %v", err)
				}
				if eff.Status != codec.StatusSuccess {
					t.Fatalf("Status = %v, want StatusSuccess", eff.Status)
				}
			})
		}
	}
}

// TestApplyDoesNotCopyOverLimitResult checks that Apply hands the engine MaxResultBlob. A contract
// returning its whole 4 MiB memory settles as RESULT_TOO_LARGE with or without the engine's limit,
// because validate checks the length again, so only the copy tells the two apart.
func TestApplyDoesNotCopyOverLimitResult(t *testing.T) {
	const memSize = MaxMemoryPages << 16
	p := newTestPlugin(t)

	allocated := func(resultLen int64, want codec.Status) int64 {
		body := append(appendVarS64([]byte{0x42}, resultLen), 0x0B) // i64.const resultLen; end
		raw := buildModule(nil, []byte{0x00}, body, MaxMemoryPages)
		instrumented, err := module.Instrument(raw, moduleLimits())
		if err != nil {
			t.Fatalf("Instrument: %v", err)
		}
		f := successFixture{contractID: types.Hash{7}, globalInputIndex: 3, codeHash: CodeHash(instrumented), preCodeHash: CodeHash(raw)}
		if err := p.store.put(entryInstrumentedModule, f.codeHash[:], instrumented); err != nil {
			t.Fatalf("store.put instrumented: %v", err)
		}
		least := int64(math.MaxInt64)
		for range 4 { // the first Apply compiles the module; the minimum is a warm one
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			eff, err := p.Apply(f.state(), f.input("CallL2"))
			runtime.ReadMemStats(&after)
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if eff.Status != want {
				t.Fatalf("Status = %v, want %v", eff.Status, want)
			}
			least = min(least, int64(after.TotalAlloc-before.TotalAlloc))
		}
		return least
	}

	empty := allocated(0, codec.StatusRuntimeFault) // an empty blob does not decode
	whole := allocated(memSize, codec.StatusResultTooLarge)
	if extra := whole - empty; extra >= memSize/2 {
		t.Fatalf("an over-limit result allocated %d bytes more than an empty one, want < %d", extra, memSize/2)
	}
}

func TestApplySuccessEndToEnd(t *testing.T) {
	for _, kind := range []string{"CallL2", "Deposit"} {
		t.Run(kind, func(t *testing.T) {
			f := buildSuccessFixture(t)
			p := newTestPlugin(t)
			if err := p.store.put(entryAssembledModule, f.preCodeHash[:], f.raw); err != nil {
				t.Fatalf("store.put assembled: %v", err)
			}
			if err := p.store.put(entryInstrumentedModule, f.codeHash[:], f.instrumented); err != nil {
				t.Fatalf("store.put instrumented: %v", err)
			}

			in := f.input(kind)

			// Independent engine run for the expected metered gas, over a fresh state so
			// nothing about Apply's own bookkeeping leaks in.
			callArgs, ok := toCallArgs(in.Args)
			if !ok {
				t.Fatalf("toCallArgs: ok = false for %T", in.Args)
			}
			frame := buildFrame(p.chainID, in.Ctx, callArgs, f.codeHash)
			encodedFrame, err := frame.Encode()
			if err != nil {
				t.Fatalf("frame.Encode: %v", err)
			}
			wantOut, err := p.engine.Run(engine.HostContext{MaxReturnData: codec.MaxReturnData, MaxResultBlob: MaxResultBlob, State: f.state(), ContractID: f.contractID}, f.codeHash, f.instrumented, encodedFrame, 10_000_000)
			if err != nil {
				t.Fatalf("engine.Run: %v", err)
			}
			decodedForCharge, err := codec.DecodeContractEffects(wantOut.ResultBlob, codec.Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("DecodeContractEffects: %v", err)
			}
			shape, err := module.ShapeOf(f.instrumented)
			if err != nil {
				t.Fatalf("ShapeOf: %v", err)
			}
			// The blob writes "k", which the run never accessed, and grows state, so the
			// quota key is read: two witness charges beyond the load charge.
			wantGasUsed := module.LoadCost(shape) + wantOut.GasUsed + module.ResultBlobCost(len(wantOut.ResultBlob)) +
				effectCharge(decodedForCharge) + 2*module.WitnessKeyCost()

			eff, err := p.Apply(f.state(), in)
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if eff.Status != codec.StatusSuccess {
				t.Fatalf("Status = %v, want StatusSuccess", eff.Status)
			}
			if eff.GasUsed != wantGasUsed {
				t.Fatalf("GasUsed = %d, want %d", eff.GasUsed, wantGasUsed)
			}
			wantRefundOutboxIndex := uint32(len(f.decoded.Outbox))
			if len(eff.OutboxMessages) != len(f.decoded.Outbox)+1 {
				t.Fatalf("len(OutboxMessages) = %d, want %d", len(eff.OutboxMessages), len(f.decoded.Outbox)+1)
			}
			refund := eff.OutboxMessages[len(eff.OutboxMessages)-1]
			if refund.OutboxIndex != wantRefundOutboxIndex {
				t.Fatalf("refund OutboxIndex = %d, want %d", refund.OutboxIndex, wantRefundOutboxIndex)
			}
			withdrawal, ok := refund.Target.(codec.L1Withdrawal)
			if !ok {
				t.Fatalf("refund.Target = %T, want codec.L1Withdrawal", refund.Target)
			}
			if withdrawal.Amount != u256(600) { // 1000 deposit - 400 claimed
				t.Fatalf("refund amount = %x, want %x", withdrawal.Amount, u256(600))
			}
		})
	}
}

func TestApplyColdInstrumentedTier(t *testing.T) {
	f := buildSuccessFixture(t)

	warmPlugin := newTestPlugin(t)
	if err := warmPlugin.store.put(entryAssembledModule, f.preCodeHash[:], f.raw); err != nil {
		t.Fatalf("store.put assembled: %v", err)
	}
	if err := warmPlugin.store.put(entryInstrumentedModule, f.codeHash[:], f.instrumented); err != nil {
		t.Fatalf("store.put instrumented: %v", err)
	}
	warmState := f.state()
	warmEff, err := warmPlugin.Apply(warmState, f.input("CallL2"))
	if err != nil {
		t.Fatalf("Apply (warm): %v", err)
	}

	coldPlugin := newTestPlugin(t)
	if err := coldPlugin.store.put(entryAssembledModule, f.preCodeHash[:], f.raw); err != nil {
		t.Fatalf("store.put assembled: %v", err)
	}
	// entryInstrumentedModule is deliberately left absent.
	coldState := f.state()
	coldEff, err := coldPlugin.Apply(coldState, f.input("CallL2"))
	if err != nil {
		t.Fatalf("Apply (cold): %v", err)
	}

	if !reflect.DeepEqual(warmEff, coldEff) {
		t.Fatalf("cold-tier Effects differ from warm-tier Effects:\nwarm=%+v\ncold=%+v", warmEff, coldEff)
	}

	wantReads := []domain.Path{derive(f.contractID, keyCodeHash), derive(f.contractID, keyPreCodeHash)}
	if !reflect.DeepEqual(coldState.reads[:2], wantReads) {
		t.Fatalf("cold-tier reads = %v, want %v as the first two reads", coldState.reads, wantReads)
	}
	if !reflect.DeepEqual(warmState.reads, coldState.reads) {
		t.Fatalf("warm-tier reads = %v, cold-tier reads = %v, want identical witness sets", warmState.reads, coldState.reads)
	}
}

func TestApplyMissingAssembledModuleHalts(t *testing.T) {
	f := buildSuccessFixture(t)
	p := newTestPlugin(t)
	// Neither entryAssembledModule nor entryInstrumentedModule is seeded.
	state := f.state()

	if _, err := p.Apply(state, f.input("CallL2")); err == nil {
		t.Fatal("Apply: got nil error for a missing assembled module, want a halt error")
	}
}

func TestApplyStep1HaltPaths(t *testing.T) {
	target := types.Hash{8, 8, 8}
	args := codec.CallL2Args{TargetContract: target, PlasmaLimit: 1000, DepositAsset: codec.AssetID{}, DepositAmount: u256(0)}
	in := Input{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, Args: args}

	t.Run("ReadError", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{}, err: errors.New("wasm: test read failure")}
		if _, err := p.Apply(state, in); err == nil {
			t.Fatal("Apply: got nil error for a Read failure, want a halt error")
		}
	})

	t.Run("WrongWidthCodeHash", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{
			derive(target, keyCodeHash): make([]byte, 31),
		}}
		if _, err := p.Apply(state, in); err == nil {
			t.Fatal("Apply: got nil error for a 31-byte 0x0001 leaf, want a halt error")
		}
	})

	t.Run("WrongWidthPreCodeHash", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{
			derive(target, keyCodeHash):    make([]byte, 32),
			derive(target, keyPreCodeHash): make([]byte, 31),
		}}
		if _, err := p.Apply(state, in); err == nil {
			t.Fatal("Apply: got nil error for a 31-byte 0x0002 leaf, want a halt error")
		}
	})
}

// countingTier wraps a codeTier and counts get calls per entry kind.
type countingTier struct {
	codeTier
	gets map[entryKind]int
}

func (c *countingTier) get(kind entryKind, key []byte) ([]byte, bool, error) {
	c.gets[kind]++
	return c.codeTier.get(kind, key)
}

// callWithLimit is the fixture's CallL2 input with its plasma_limit replaced.
func (f successFixture) callWithLimit(limit uint64) Input {
	in := f.input("CallL2")
	args := in.Args.(codec.CallL2Args)
	args.PlasmaLimit = limit
	in.Args = args
	return in
}

// seedPreload stores the fixture's shape entry and, when withModules is set, its module tiers.
func seedPreload(t *testing.T, p *Plugin, f successFixture, withModules bool) uint64 {
	t.Helper()
	shape, err := p.storeShape(f.codeHash, f.instrumented)
	if err != nil {
		t.Fatalf("storeShape: %v", err)
	}
	if withModules {
		if err := p.store.put(entryAssembledModule, f.preCodeHash[:], f.raw); err != nil {
			t.Fatalf("store.put assembled: %v", err)
		}
		if err := p.store.put(entryInstrumentedModule, f.codeHash[:], f.instrumented); err != nil {
			t.Fatalf("store.put instrumented: %v", err)
		}
	}
	return module.LoadCost(shape)
}

func TestPreloadChargeShortBudgetSkipsModuleLoad(t *testing.T) {
	f := buildSuccessFixture(t)
	p := newTestPlugin(t)
	loadCost := seedPreload(t, p, f, true)
	tier := &countingTier{codeTier: p.store, gets: map[entryKind]int{}}
	p.store = tier

	for _, budget := range []uint64{1, loadCost - 1} {
		eff, err := p.Apply(f.state(), f.callWithLimit(budget))
		if err != nil {
			t.Fatalf("budget %d: Apply: %v", budget, err)
		}
		if eff.Status != codec.StatusOutOfGas || eff.GasUsed != budget {
			t.Fatalf("budget %d: Status/GasUsed = %v/%d, want OutOfGas/%d", budget, eff.Status, eff.GasUsed, budget)
		}
		if eff.CodeHash != f.codeHash {
			t.Fatalf("budget %d: CodeHash = %x, want %x", budget, eff.CodeHash, f.codeHash)
		}
		if len(eff.OutboxMessages) != 1 {
			t.Fatalf("budget %d: OutboxMessages = %+v, want exactly the deposit refund", budget, eff.OutboxMessages)
		}
		if w, ok := eff.OutboxMessages[0].Target.(codec.L1Withdrawal); !ok || w.Amount != u256(1000) {
			t.Fatalf("budget %d: refund = %+v, want the full 1000 deposit", budget, eff.OutboxMessages[0].Target)
		}
	}
	if n := tier.gets[entryInstrumentedModule] + tier.gets[entryAssembledModule]; n != 0 {
		t.Fatalf("module tier reads = %d, want 0", n)
	}
	if tier.gets[entryModuleShape] == 0 {
		t.Fatal("shape entry was never read")
	}
}

func TestApplyCacheHitSkipsModuleLoad(t *testing.T) {
	f := buildSuccessFixture(t)
	p := newTestPlugin(t)
	seedPreload(t, p, f, true)

	cold, err := p.Apply(f.state(), f.input("CallL2"))
	if err != nil {
		t.Fatalf("Apply (first): %v", err)
	}

	tier := &countingTier{codeTier: p.store, gets: map[entryKind]int{}}
	p.store = tier
	warm, err := p.Apply(f.state(), f.input("CallL2"))
	if err != nil {
		t.Fatalf("Apply (cache hit): %v", err)
	}
	if n := tier.gets[entryInstrumentedModule] + tier.gets[entryAssembledModule]; n != 0 {
		t.Fatalf("cache-hit module tier reads = %d, want 0", n)
	}
	if n := tier.gets[entryModuleShape]; n != 1 {
		t.Fatalf("cache-hit shape reads = %d, want 1", n)
	}
	if !reflect.DeepEqual(cold, warm) {
		t.Fatalf("cache-hit Effects differ from the first:\nfirst=%+v\nhit=%+v", cold, warm)
	}

	// A new engine holds no compiled module, so the same input loads
	// the instrumented module once.
	if err := p.engine.Close(); err != nil {
		t.Fatalf("engine Close: %v", err)
	}
	fresh, err := engine.New()
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}
	p.engine = fresh
	tier.gets = map[entryKind]int{}
	reloaded, err := p.Apply(f.state(), f.input("CallL2"))
	if err != nil {
		t.Fatalf("Apply (new engine): %v", err)
	}
	if n := tier.gets[entryInstrumentedModule]; n != 1 {
		t.Fatalf("new-engine instrumented reads = %d, want 1", n)
	}
	if !reflect.DeepEqual(cold, reloaded) {
		t.Fatalf("new-engine Effects differ from the first:\nfirst=%+v\nnew=%+v", cold, reloaded)
	}
}

func TestPreloadChargeWithoutModuleTiers(t *testing.T) {
	f := buildSuccessFixture(t)
	p := newTestPlugin(t)
	loadCost := seedPreload(t, p, f, false)

	eff, err := p.Apply(f.state(), f.callWithLimit(loadCost-1))
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if eff.Status != codec.StatusOutOfGas || eff.GasUsed != loadCost-1 {
		t.Fatalf("Status/GasUsed = %v/%d, want OutOfGas/%d", eff.Status, eff.GasUsed, loadCost-1)
	}
}

func TestPreloadChargeBoundary(t *testing.T) {
	f := buildSuccessFixture(t)
	p := newTestPlugin(t)
	loadCost := seedPreload(t, p, f, true)
	tier := &countingTier{codeTier: p.store, gets: map[entryKind]int{}}
	p.store = tier

	// The fixture declares one page, whose initial-memory charge the 0 gas left cannot pay.
	eff, err := p.Apply(f.state(), f.callWithLimit(loadCost))
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if eff.Status != codec.StatusOutOfGas || eff.GasUsed != loadCost {
		t.Fatalf("Status/GasUsed = %v/%d, want OutOfGas/%d", eff.Status, eff.GasUsed, loadCost)
	}
	if tier.gets[entryInstrumentedModule] != 1 {
		t.Fatalf("instrumented reads = %d, want 1", tier.gets[entryInstrumentedModule])
	}
}

func TestModuleShapeFallback(t *testing.T) {
	f := buildSuccessFixture(t)
	p := newTestPlugin(t)
	if err := p.store.put(entryAssembledModule, f.preCodeHash[:], f.raw); err != nil {
		t.Fatalf("store.put assembled: %v", err)
	}
	if err := p.store.put(entryInstrumentedModule, f.codeHash[:], f.instrumented); err != nil {
		t.Fatalf("store.put instrumented: %v", err)
	}

	first, err := p.Apply(f.state(), f.input("CallL2"))
	if err != nil {
		t.Fatalf("Apply (shape absent): %v", err)
	}
	record, ok, err := p.store.get(entryModuleShape, f.codeHash[:])
	if err != nil || !ok {
		t.Fatalf("shape entry after Apply: ok = %v, err = %v, want present", ok, err)
	}
	got, ok := decodeShape(record)
	want, err := module.ShapeOf(f.instrumented)
	if err != nil {
		t.Fatalf("ShapeOf: %v", err)
	}
	if !ok || got != want {
		t.Fatalf("stored shape = %+v (ok %v), want %+v", got, ok, want)
	}

	second, err := p.Apply(f.state(), f.input("CallL2"))
	if err != nil {
		t.Fatalf("Apply (shape present): %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("Effects differ between the fallback and the stored shape:\nfirst=%+v\nsecond=%+v", first, second)
	}

	// A malformed entry is treated as absent and rewritten.
	if err := p.store.put(entryModuleShape, f.codeHash[:], []byte{1, 2, 3}); err != nil {
		t.Fatalf("store.put shape: %v", err)
	}
	third, err := p.Apply(f.state(), f.input("CallL2"))
	if err != nil {
		t.Fatalf("Apply (shape malformed): %v", err)
	}
	if !reflect.DeepEqual(first, third) {
		t.Fatalf("Effects differ for a malformed shape entry:\nfirst=%+v\nthird=%+v", first, third)
	}
	if record, _, _ := p.store.get(entryModuleShape, f.codeHash[:]); !reflect.DeepEqual(record, encodeShape(want)) {
		t.Fatalf("shape entry = %x, want it rewritten to %x", record, encodeShape(want))
	}
}

func TestDecodeShapeRejects(t *testing.T) {
	good := encodeShape(module.Shape{InstrumentedBytes: 1, Globals: 2, Functions: 3, DataSegments: 4, ElementEntries: 5, TableEntries: 6})
	if shape, ok := decodeShape(good); !ok || shape.TableEntries != 6 || shape.InstrumentedBytes != 1 {
		t.Fatalf("decodeShape(good) = %+v, %v", shape, ok)
	}
	wrongVersion := append([]byte(nil), good...)
	wrongVersion[0] = 2
	for name, b := range map[string][]byte{
		"24 bytes":  good[:24],
		"26 bytes":  append(append([]byte(nil), good...), 0),
		"version 2": wrongVersion,
		"empty":     nil,
	} {
		if _, ok := decodeShape(b); ok {
			t.Errorf("%s: decodeShape ok = true, want false", name)
		}
	}
}

// chunkedFixture is a stored module whose run returns a fixed ContractEffects blob with no
// claimed deposit, so a kind-8 input, which carries none, runs to SUCCESS.
func chunkedFixture(t *testing.T) (*Plugin, successFixture) {
	t.Helper()
	contractID := types.Hash{7, 7, 7}
	decoded := codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: 3,
		StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("k"), Value: []byte("v")}},
		ReturnData:       []byte("ok"),
	}
	blob := encodeEffects(t, decoded)
	// Past the largest frame a test writes at memory offset 0.
	offset := uint32(32768)
	body := appendVarS64([]byte{0x42}, (int64(offset)<<32)|int64(len(blob)))
	body = append(body, 0x0B)
	raw := buildModule(&dataSeg{offset: offset, bytes: blob}, []byte{0x00}, body, 1)
	instrumented, err := module.Instrument(raw, moduleLimits())
	if err != nil {
		t.Fatalf("Instrument: %v", err)
	}
	f := successFixture{
		contractID: contractID, globalInputIndex: 3, raw: raw, instrumented: instrumented,
		codeHash: CodeHash(instrumented), preCodeHash: CodeHash(raw), blob: blob, decoded: decoded,
	}
	p := newTestPlugin(t)
	if err := p.store.put(entryAssembledModule, f.preCodeHash[:], f.raw); err != nil {
		t.Fatalf("store.put assembled: %v", err)
	}
	if err := p.store.put(entryInstrumentedModule, f.codeHash[:], f.instrumented); err != nil {
		t.Fatalf("store.put instrumented: %v", err)
	}
	return p, f
}

// piecesHash is SHA3-256 over the SHA3-256 of each piece, in order:
// the chunks_hash Settlement computes from the chunks it accepted.
func piecesHash(pieces ...[]byte) types.Hash {
	var all []byte
	for _, piece := range pieces {
		h := crypto.Hash(piece)
		all = append(all, h...)
	}
	return types.NewHash(all)
}

func TestApplyChunkedFinalize(t *testing.T) {
	const plasma = 10_000_000
	ctxWith := func(data []byte) domain.InputContext {
		return domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 3, MomentumHeight: 5, MomentumTime: 6, L1Sender: types.Address{1, 2, 3}, SourceData: data}
	}
	finalize := func(f successFixture, payload []byte, totalSize uint64, hash types.Hash) Input {
		return Input{Ctx: ctxWith(payload), Args: codec.ChunkedInputFinalizeArgs{TargetContract: f.contractID, PlasmaLimit: plasma, PayloadHash: hash, TotalSize: totalSize, ChunksHash: codec.PayloadChunksHash(payload)}}
	}
	payloadOf := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(i * 7)
		}
		return b
	}

	t.Run("matching payload runs like the equivalent call", func(t *testing.T) {
		p, f := chunkedFixture(t)
		payload := payloadOf(300)
		got, err := p.Apply(f.state(), finalize(f, payload, uint64(len(payload)), hashOf(crypto.Hash(payload))))
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		call := Input{Ctx: ctxWith(nil), Args: codec.CallL2Args{TargetContract: f.contractID, PlasmaLimit: plasma, Payload: payload}}
		want, err := p.Apply(f.state(), call)
		if err != nil {
			t.Fatalf("Apply CallL2: %v", err)
		}
		if want.Status != codec.StatusSuccess {
			t.Fatalf("CallL2 status %d, want SUCCESS", want.Status)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Effects = %+v, want %+v", got, want)
		}
	})

	t.Run("payload above max_call_payload runs", func(t *testing.T) {
		p, f := chunkedFixture(t)
		payload := payloadOf(9000)
		eff, err := p.Apply(f.state(), finalize(f, payload, uint64(len(payload)), hashOf(crypto.Hash(payload))))
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if eff.Status != codec.StatusSuccess {
			t.Fatalf("Status = %d, want SUCCESS", eff.Status)
		}
	})

	// The assembled payload reaches the module as the frame payload: a frame that no longer
	// fits the module's one memory page is RUNTIME_FAULT, which only a payload carried in the
	// frame can cause.
	t.Run("payload is the frame payload", func(t *testing.T) {
		p, f := chunkedFixture(t)
		payload := payloadOf(70_000)
		eff, err := p.Apply(f.state(), finalize(f, payload, uint64(len(payload)), hashOf(crypto.Hash(payload))))
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if eff.Status != codec.StatusRuntimeFault {
			t.Fatalf("Status = %d, want RUNTIME_FAULT for a frame larger than the module's memory", eff.Status)
		}
	})

	for _, delta := range []int{-1, 1} {
		t.Run(fmt.Sprintf("total_size %+d off a payload that hashes to payload_hash is VALIDATION_FAILED", delta), func(t *testing.T) {
			p, f := chunkedFixture(t)
			payload := payloadOf(300)
			eff, err := p.Apply(f.state(), finalize(f, payload, uint64(len(payload)+delta), hashOf(crypto.Hash(payload))))
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if eff.Status != codec.StatusValidationFailed || eff.GasUsed != 0 {
				t.Fatalf("Status = %d, GasUsed = %d, want VALIDATION_FAILED with gas 0", eff.Status, eff.GasUsed)
			}
		})
	}

	mismatches := []struct {
		name    string
		payload func(good []byte) []byte
	}{
		{"payload one byte short", func(good []byte) []byte { return good[:len(good)-1] }},
		{"payload one byte longer", func(good []byte) []byte { return append(append([]byte(nil), good...), 0) }},
		{"payload with one byte changed", func(good []byte) []byte {
			b := append([]byte(nil), good...)
			b[17] ^= 1
			return b
		}},
	}
	// The accepted chunks are the supplied bytes, which do not hash to
	// payload_hash or are not total_size long: the sender's mismatch,
	// VALIDATION_FAILED.
	for _, row := range mismatches {
		t.Run(row.name+" is VALIDATION_FAILED", func(t *testing.T) {
			p, f := chunkedFixture(t)
			good := payloadOf(300)
			state := f.state()
			eff, err := p.Apply(state, finalize(f, row.payload(good), uint64(len(good)), hashOf(crypto.Hash(good))))
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if eff.Status != codec.StatusValidationFailed {
				t.Fatalf("Status = %d, want VALIDATION_FAILED", eff.Status)
			}
			if eff.GasUsed != 0 {
				t.Fatalf("GasUsed = %d, want 0", eff.GasUsed)
			}
			if eff.ContractID != f.contractID {
				t.Fatalf("ContractID = %x, want %x", eff.ContractID, f.contractID)
			}
			if len(eff.StateDiff) != 0 || len(eff.Events) != 0 || len(eff.OutboxMessages) != 0 {
				t.Fatalf("Effects carry a diff, events or outbox: %+v", eff)
			}
			if eff.CodeHash != f.codeHash {
				t.Fatalf("CodeHash = %x, want the target's %x", eff.CodeHash, f.codeHash)
			}
			wantReads := []domain.Path{derive(f.contractID, keyCodeHash), derive(f.contractID, keyPreCodeHash)}
			if !reflect.DeepEqual(state.reads, wantReads) {
				t.Fatalf("state reads = %v, want %v", state.reads, wantReads)
			}
		})
	}

	const piece = 15 * 1024

	runsOnPieces := func(name string, size int, split func(p []byte) [][]byte) {
		t.Run(name, func(t *testing.T) {
			p, f := chunkedFixture(t)
			payload := payloadOf(size)
			in := finalize(f, payload, uint64(len(payload)), hashOf(crypto.Hash(payload)))
			args := in.Args.(codec.ChunkedInputFinalizeArgs)
			args.ChunksHash = piecesHash(split(payload)...)
			in.Args = args
			eff, err := p.Apply(f.state(), in)
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if eff.Status != codec.StatusSuccess {
				t.Fatalf("Status = %d, want SUCCESS", eff.Status)
			}
		})
	}
	runsOnPieces("three pieces that hash to chunks_hash run", 2*piece+1, func(p []byte) [][]byte {
		return [][]byte{p[:piece], p[piece : 2*piece], p[2*piece:]}
	})
	runsOnPieces("two full pieces that hash to chunks_hash run", 2*piece, func(p []byte) [][]byte {
		return [][]byte{p[:piece], p[piece:]}
	})

	accepted := payloadOf(2*piece + 1)
	acceptedChunks := piecesHash(accepted[:piece], accepted[piece:2*piece], accepted[2*piece:])
	changed := func(i int) []byte {
		b := append([]byte(nil), accepted...)
		b[i] ^= 1
		return b
	}
	notAccepted := []struct {
		name   string
		source []byte
	}{
		{"a byte changed in the first piece", changed(17)},
		{"a byte changed in the last piece", changed(2 * piece)},
		{"the last byte removed", append([]byte(nil), accepted[:2*piece]...)},
		{"a byte appended", append(append([]byte(nil), accepted...), 0)},
	}
	// Each row's bytes also fail payload_hash or total_size, so these
	// rows pin that the chunks_hash check is not skipped when the
	// payload check fails.
	for _, row := range notAccepted {
		t.Run("bytes that are not the accepted chunks halt before any read: "+row.name, func(t *testing.T) {
			p, f := chunkedFixture(t)
			in := finalize(f, row.source, uint64(len(accepted)), hashOf(crypto.Hash(accepted)))
			args := in.Args.(codec.ChunkedInputFinalizeArgs)
			args.ChunksHash = acceptedChunks
			in.Args = args
			state := f.state()
			eff, err := p.Apply(state, in)
			if !errors.Is(err, ErrChunksHashMismatch) {
				t.Fatalf("Apply error = %v, want ErrChunksHashMismatch", err)
			}
			if !reflect.DeepEqual(eff, domain.Effects{}) {
				t.Fatalf("Effects = %+v, want none", eff)
			}
			if len(state.reads) != 0 {
				t.Fatalf("state reads = %v, want none", state.reads)
			}
		})
	}

	// The supplied bytes pass payload_hash and total_size and fail only
	// chunks_hash: a payload substituted for the one Settlement
	// accepted.
	t.Run("substituted bytes that pass the payload check halt before any read", func(t *testing.T) {
		p, f := chunkedFixture(t)
		supplied := changed(17)
		in := finalize(f, supplied, uint64(len(supplied)), hashOf(crypto.Hash(supplied)))
		args := in.Args.(codec.ChunkedInputFinalizeArgs)
		args.ChunksHash = acceptedChunks
		in.Args = args
		state := f.state()
		eff, err := p.Apply(state, in)
		if !errors.Is(err, ErrChunksHashMismatch) {
			t.Fatalf("Apply error = %v, want ErrChunksHashMismatch", err)
		}
		if !reflect.DeepEqual(eff, domain.Effects{}) {
			t.Fatalf("Effects = %+v, want none", eff)
		}
		if len(state.reads) != 0 {
			t.Fatalf("state reads = %v, want none", state.reads)
		}
	})

	t.Run("mismatch against an undeployed target has a zero code hash", func(t *testing.T) {
		p, f := chunkedFixture(t)
		good := payloadOf(300)
		undeployed := types.Hash{9, 9, 9}
		in := Input{Ctx: ctxWith(good[:len(good)-1]), Args: codec.ChunkedInputFinalizeArgs{TargetContract: undeployed, PlasmaLimit: plasma, PayloadHash: hashOf(crypto.Hash(good)), TotalSize: uint64(len(good)), ChunksHash: codec.PayloadChunksHash(good[:len(good)-1])}}
		state := f.state()
		eff, err := p.Apply(state, in)
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if eff.Status != codec.StatusValidationFailed || eff.GasUsed != 0 {
			t.Fatalf("Status = %d, GasUsed = %d, want VALIDATION_FAILED with gas 0", eff.Status, eff.GasUsed)
		}
		if eff.ContractID != undeployed || eff.CodeHash != (types.Hash{}) {
			t.Fatalf("ContractID = %x, CodeHash = %x, want the target and a zero code hash", eff.ContractID, eff.CodeHash)
		}
		wantReads := []domain.Path{derive(undeployed, keyCodeHash), derive(undeployed, keyPreCodeHash)}
		if !reflect.DeepEqual(state.reads, wantReads) {
			t.Fatalf("state reads = %v, want %v", state.reads, wantReads)
		}
	})
}

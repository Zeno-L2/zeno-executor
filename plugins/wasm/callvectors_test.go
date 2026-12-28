package wasm

import (
	"bytes"
	"errors"
	"math"
	"math/big"
	"sort"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// This file holds the call-path gap-coverage vectorSpecs, the fixture bodies they need and the
// small helpers those bodies share. All fixtures go through buildWasmModule/runModuleSpec
// (fixtures_test.go); no ad-hoc WASM bytes, no new builder.

// vectorQuota is the purchased quota seedQuota gives a state-writing vector's contract.
const vectorQuota = 1 << 16

// seedQuota returns a copy of leaves plus the quota leaf of cid: purchased as given, and used
// as the summed quota cost (StateLeafOverhead plus value length) of leaves. Every leaf passed
// must be a non-reserved leaf of cid.
func seedQuota(cid types.Hash, leaves map[domain.Path][]byte, purchased uint64) map[domain.Path][]byte {
	out := make(map[domain.Path][]byte, len(leaves)+1)
	var used uint64
	for path, value := range leaves {
		out[path] = value
		used += StateLeafOverhead + uint64(len(value))
	}
	out[derive(cid, keyQuota)] = encodeQuota(purchased, used)
	return out
}

// seedCustody returns a copy of leaves plus the custody-balance leaf of cid for each asset in
// balances. A balance of 0 adds no leaf, since an absent leaf is a balance of 0.
func seedCustody(t *testing.T, cid types.Hash, leaves map[domain.Path][]byte, balances map[codec.AssetID]*big.Int) map[domain.Path][]byte {
	t.Helper()
	out := make(map[domain.Path][]byte, len(leaves)+len(balances))
	for path, value := range leaves {
		out[path] = value
	}
	for asset, balance := range balances {
		if balance.Sign() != 0 {
			out[custodyPath(cid, asset)] = custodyLeaf(t, balance)
		}
	}
	return out
}

// coverBalances is the custody balances that let a blob's debits pass step 4a with nothing to
// spare beyond the claim: per asset, min(total, 2^256 - 1) less the blob's claimed_deposit when
// the asset is depositAsset, floored at 0. A blob that does not decode needs none.
func coverBalances(t *testing.T, blob []byte, depositAsset codec.AssetID) map[codec.AssetID]*big.Int {
	t.Helper()
	eff, err := codec.DecodeContractEffects(blob, codec.Phase1RuntimeConfig())
	if err != nil {
		return nil
	}
	maxU256 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	totals := map[codec.AssetID]*big.Int{}
	for _, m := range eff.Outbox {
		var asset codec.AssetID
		var amount codec.U256
		switch tgt := m.Target.(type) {
		case codec.L1Withdrawal:
			asset, amount = tgt.Asset, tgt.Amount
		case codec.L1Burn:
			asset, amount = tgt.Asset, tgt.Amount
		default:
			continue
		}
		if totals[asset] == nil {
			totals[asset] = new(big.Int)
		}
		totals[asset].Add(totals[asset], new(big.Int).SetBytes(amount[:]))
	}
	for asset, total := range totals {
		if total.Cmp(maxU256) > 0 {
			total = maxU256
		}
		balance := new(big.Int).Set(total)
		if asset == depositAsset {
			balance.Sub(balance, new(big.Int).SetBytes(eff.ClaimedDeposit[:]))
		}
		if balance.Sign() < 0 {
			balance.SetInt64(0)
		}
		totals[asset] = balance
	}
	return totals
}

// blobOffset is where a fixture's pre-encoded ContractEffects blob is
// placed when it is the module's only data segment. It is clear of the
// input frame, which the runtime writes at offset 0 after segment
// initialization.
const blobOffset = 1024

// frameMomentumHashOffset and frameInputIndexOffset are the byte
// offsets of momentum_hash and input_index in the input frame. They are
// literal numbers, never computed from internal/codec, so a vector that
// reads them pins the layout independently of the encoder.
const (
	frameMomentumHashOffset = 146
	frameInputIndexOffset   = 178
)

// frameCopy copies words 8-byte words from src to dst within memory.
// Each word is i32.const dst; i32.const src; i64.load; i64.store, both
// with alignment 0 and offset 0.
func frameCopy(dst, src uint32, words int) []byte {
	var b []byte
	for k := 0; k < words; k++ {
		b = append(b, 0x41)
		b = appendVarS64(b, int64(dst)+int64(8*k))
		b = append(b, 0x41)
		b = appendVarS64(b, int64(src)+int64(8*k))
		b = append(b, 0x29, 0x00, 0x00)
		b = append(b, 0x37, 0x00, 0x00)
	}
	return b
}

// returnBlobBody is the tail every returning fixture ends with: i64.const (offset<<32)|len; end.
func returnBlobBody(offset uint32, blobLen int) []byte {
	b := []byte{0x42}
	b = appendVarS64(b, (int64(offset)<<32)|int64(blobLen))
	b = append(b, 0x0B)
	return b
}

// blobModuleBody is the one-page, no-import shape with blob in a single data segment at
// blobOffset and body as run's body (which must end in 0x0B).
func blobModuleBody(blob, body []byte) []byte {
	return buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, body, []dataSeg{{offset: blobOffset, bytes: blob}}))
}

// blobModule is blobModuleBody with the ordinary body: return the blob's packed pointer.
func blobModule(blob []byte) []byte {
	return blobModuleBody(blob, returnBlobBody(blobOffset, len(blob)))
}

// bigBlobModule is blobModule sized for a blob larger than one WASM page (65536 bytes),
// computing enough initial memory pages to hold blobOffset + len(blob).
func bigBlobModule(blob []byte) []byte {
	const wasmPageSize = 65536
	pages := uint32((blobOffset + len(blob) + wasmPageSize - 1) / wasmPageSize)
	return buildWasmModule(runModuleSpec(nil, pages, []byte{0x00}, returnBlobBody(blobOffset, len(blob)), []dataSeg{{offset: blobOffset, bytes: blob}}))
}

// costOf sums the gas table's cost for each opcode in ops, the way
// internal/engine/instrument_exec_test.go's opsCost does. A plasma_limit placed exactly at a
// charge boundary is derived from the table, never hardcoded.
func costOf(t *testing.T, ops ...byte) uint64 {
	t.Helper()
	var total uint64
	for _, op := range ops {
		c, ok := module.OpcodeCost(module.Opcode(op))
		if !ok {
			t.Fatalf("costOf: no gas-table cost for opcode 0x%02X", op)
		}
		total += c
	}
	return total
}

// hostResultGuardBody proves at run time which branch of storage_read was taken, so a SUCCESS
// vector is evidence for the return value it claims to exercise.
func hostResultGuardBody(keyPtr uint32, keyLen int, outPtr, outLen uint32, want int64, resultOffset uint32, blobLen int) []byte {
	b := []byte{0x41}
	b = appendVarS64(b, int64(keyPtr))
	b = append(b, 0x41)
	b = appendVarS64(b, int64(keyLen))
	b = append(b, 0x41)
	b = appendVarS64(b, int64(outPtr))
	b = append(b, 0x41)
	b = appendVarS64(b, int64(outLen))
	b = append(b, 0x10, 0x00) // call 0 (env.storage_read)
	b = append(b, 0x42)
	b = appendVarS64(b, want)
	b = append(b, 0x52)       // i64.ne
	b = append(b, 0x04, 0x40) // if (void)
	b = append(b, 0x00)       // unreachable
	b = append(b, 0x0B)       // end
	b = append(b, returnBlobBody(resultOffset, blobLen)...)
	return b
}

// growGuardBody proves at run time that memory.grow past the limit returned -1 and grew
// nothing, so a SUCCESS vector is evidence the refusal happened.
func growGuardBody(blobLen int) []byte {
	b := []byte{0x41}
	b = appendVarS64(b, 64)   // i32.const 64
	b = append(b, 0x40, 0x00) // memory.grow
	b = append(b, 0x41)
	b = appendVarS64(b, -1)   // i32.const -1
	b = append(b, 0x47)       // i32.ne
	b = append(b, 0x04, 0x40) // if (void)
	b = append(b, 0x00)       // unreachable
	b = append(b, 0x0B)       // end
	b = append(b, returnBlobBody(blobOffset, blobLen)...)
	return b
}

// sortLocalStateDiffDescByDerivedKey returns entries sorted in strictly descending order by
// derive(cid, LocalKey) -- the reverse of the runtime's own canonical ordering. EXEC-006 emits
// its puts this way so the ascending order the ExecutionResult commits can only come from
// sortStateDiff, never from blob order.
func sortLocalStateDiffDescByDerivedKey(cid types.Hash, entries []codec.LocalStateDiffEntry) []codec.LocalStateDiffEntry {
	out := append([]codec.LocalStateDiffEntry(nil), entries...)
	sort.Slice(out, func(i, j int) bool {
		pi := derive(cid, out[i].LocalKey)
		pj := derive(cid, out[j].LocalKey)
		return bytes.Compare(pi[:], pj[:]) > 0
	})
	return out
}

// withdrawalPayloadBlob returns a ContractEffects encoding whose single L1Withdrawal carries a
// two-byte payload -- a blob the codec will not produce, since Encode rejects it, but which a
// contract can return. The splice offset holds only while eff's L1Withdrawal is the LAST message
// in Outbox and ReturnData is empty: the encoding's last 40 bytes are then that message's
// payload length (4), the return-data length (4) and claimed_deposit (32), so the payload length
// is the u32 at len(blob)-40. internal/codec/effects_test.go:212 splices the same field the same
// way for the decode-side rejection.
func withdrawalPayloadBlob(t *testing.T, eff codec.ContractEffects) []byte {
	t.Helper()
	blob, err := eff.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("withdrawalPayloadBlob: Encode: %v", err)
	}
	n := len(blob)
	out := make([]byte, 0, n+2)
	out = append(out, blob[:n-40]...)
	out = append(out, 0x00, 0x00, 0x00, 0x02)
	out = append(out, 0xAA, 0xBB)
	out = append(out, blob[n-36:]...)
	if _, err := codec.DecodeContractEffects(out, codec.Phase1RuntimeConfig()); !errors.Is(err, codec.ErrNonEmptyWithdrawalPayload) {
		t.Fatalf("withdrawalPayloadBlob: DecodeContractEffects err = %v, want errors.Is(..., ErrNonEmptyWithdrawalPayload)", err)
	}
	return out
}

// corruptBlob encodes eff with the codec, passes a copy of the encoding to edit, and fails
// the test unless codec.DecodeContractEffects rejects edit's result with an error matching
// wantErr (errors.Is). It returns edit's result.
func corruptBlob(t *testing.T, eff codec.ContractEffects, wantErr error, edit func(blob []byte) []byte) []byte {
	t.Helper()
	blob, err := eff.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("corruptBlob: Encode: %v", err)
	}
	out := edit(append([]byte(nil), blob...))
	if _, err := codec.DecodeContractEffects(out, codec.Phase1RuntimeConfig()); !errors.Is(err, wantErr) {
		t.Fatalf("corruptBlob: DecodeContractEffects err = %v, want errors.Is(..., %v)", err, wantErr)
	}
	return out
}

// segBlob returns the minimal blob CV-GROW-1 and the eight CV-SEG-*
// vectors share: ReturnData only, two bytes, no state diff, no
// messages, so their gas_used values differ only by the opcode cost of
// the path charged.
func segBlob(t *testing.T, idx uint64) []byte {
	return encodeEffects(t, codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: idx,
		ReturnData:       []byte{0xCC, 0xDD},
	})
}

// testAsset is a valid non-zero AssetID (bytes [0:22] zero), the same construction spineVectors
// uses for its own deposit fixtures.
func testAsset() codec.AssetID {
	var a codec.AssetID
	copy(a[32-types.ZenonTokenStandardSize:], []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a})
	return a
}

// stdCtx is the domain.InputContext every call-path vector in this
// file shares beyond its own GlobalInputIndex: the spine's
// momentum_height, momentum_time and momentum_hash, and l1_sender.
func stdCtx(idx uint64) domain.InputContext {
	return domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(),
		GlobalInputIndex: idx,
		MomentumHeight:   1000,
		MomentumTime:     1700000000,
		MomentumHash:     momentumHashAt(1000),
		L1Sender:         repeatedAddr(0x01),
	}
}

// loadCostOf is the per-input load charge of the raw (pre-instrumentation) module raw.
func loadCostOf(t *testing.T, raw []byte) uint64 {
	t.Helper()
	instrumented, err := module.Instrument(raw, moduleLimits())
	if err != nil {
		t.Fatalf("loadCostOf: Instrument: %v", err)
	}
	shape, err := module.ShapeOf(instrumented)
	if err != nil {
		t.Fatalf("loadCostOf: ShapeOf: %v", err)
	}
	return module.LoadCost(shape)
}

// callPlasmaLimit is the plasma_limit every call-path vector uses unless its whole point is a
// boundary plasma_limit (the four CV-OOG-* vectors).
const callPlasmaLimit = 10_000_000

// cid1 is the ContractID of the EXEC-00x group (batch_id 1); cid2 is
// the ContractID of every CV-*/EXEC-DEP-* vector (batch_id 2).
var (
	cid1 = repeatedHash(0x11)
	cid2 = repeatedHash(0x33)
)

// capsOfOne gives testAsset() a withdrawal cap of 1000.
func capsOfOne() capTable { return capTable{testAsset(): u256(1000)} }

// wideWithdrawal is cid2's L1Withdrawal to repeatedAddr(0xCC) at input idx, outbox index i.
func wideWithdrawal(idx uint64, i uint32, asset codec.AssetID, amount codec.U256) codec.OutboxMessage {
	return codec.OutboxMessage{SourceContract: cid2, InputIndex: idx, OutboxIndex: i, Target: codec.L1Withdrawal{RecipientL1: repeatedAddr(0xCC), Asset: asset, Amount: amount}}
}

// withdrawal is wideWithdrawal with a uint64 amount.
func withdrawal(idx uint64, i uint32, asset codec.AssetID, amount uint64) codec.OutboxMessage {
	return wideWithdrawal(idx, i, asset, u256(amount))
}

// burn is cid2's L1Burn at input idx, outbox index i.
func burn(idx uint64, i uint32, asset codec.AssetID, amount uint64) codec.OutboxMessage {
	return codec.OutboxMessage{SourceContract: cid2, InputIndex: idx, OutboxIndex: i, Target: codec.L1Burn{Asset: asset, Amount: u256(amount)}}
}

// seeded is cid2's quota leaf alone: purchased vectorQuota, used 0.
func seeded() map[domain.Path][]byte { return seedQuota(cid2, nil, vectorQuota) }

// leavesNothingForEffects is the plasma_limit orderVector replaces with the exact budget that
// pays the load, initial-memory, run and result-blob charges and leaves nothing for the step 6
// effect charge. The blob's length does not depend on idx, so it is read from build(0).
const leavesNothingForEffects = ^uint64(0)

// orderVector is the batch-2 CallL2 vectorSpec to cid2 at index idx whose module returns
// build(idx).
func orderVector(t *testing.T, idx uint64, id, purpose string, status codec.Status, plasmaLimit uint64, preState map[domain.Path][]byte, caps capTable, build func(idx uint64) []byte) vectorSpec {
	if plasmaLimit == leavesNothingForEffects {
		probe := build(0)
		plasmaLimit = loadCostOf(t, blobModule(probe)) + module.InitialMemoryCost(1) + costOf(t, 0x42, 0x0B) + module.ResultBlobCost(len(probe))
	}
	blob := build(idx)
	return vectorSpec{
		ID:             id,
		Purpose:        purpose,
		Shape:          "call",
		BatchID:        2,
		Ctx:            stdCtx(idx),
		Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: plasmaLimit},
		ContractID:     cid2,
		Module:         blobModule(blob),
		ExtraPreState:  seedCustody(t, cid2, preState, coverBalances(t, blob, codec.AssetID{})),
		WithdrawalCaps: caps,
		WantStatus:     status,
	}
}

// effectsBlob returns a build function that encodes a version-1 ContractEffects for idx
// after mutate edits it.
func effectsBlob(t *testing.T, mutate func(idx uint64, eff *codec.ContractEffects)) func(idx uint64) []byte {
	return func(idx uint64) []byte {
		eff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx}
		mutate(idx, &eff)
		return encodeEffects(t, eff)
	}
}

// callVectors returns every gap-coverage call-shape vectorSpec, in the
// file's table order. unsupportedVector (shape unsupported_kind) is
// generated separately.
func callVectors(t *testing.T) []vectorSpec {
	t.Helper()

	// The index block is [1000, 2000), append-only: a vector added later takes the next
	// nextIndex() and a vector already using a value is never renumbered. Each generator owns a
	// disjoint block, and assertUniqueIdentities in vectors_test.go checks the pairs.
	n := 0
	nextIndex := func() uint64 {
		idx := uint64(1000 + n)
		n++
		return idx
	}

	var specs []vectorSpec

	// --- regenerated EXEC-003..EXEC-012.

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("counter"), Value: []byte{0x00, 0x00, 0x00, 0x2b}}},
		})
		specs = append(specs, vectorSpec{
			ID:            "EXEC-003",
			Purpose:       "update an existing key",
			Shape:         "call",
			BatchID:       1,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid1,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid1, map[domain.Path][]byte{derive(cid1, []byte("counter")): {0x00, 0x00, 0x00, 0x2a}}, vectorQuota),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("counter"), Value: nil}},
		})
		specs = append(specs, vectorSpec{
			ID:         "EXEC-004",
			Purpose:    "delete an existing key via the EMPTY sentinel",
			Shape:      "call",
			BatchID:    1,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID: cid1,
			Module:     blobModule(blob),
			ExtraPreState: seedQuota(cid1, map[domain.Path][]byte{
				derive(cid1, []byte("counter")): {0x00, 0x00, 0x00, 0x2a},
				derive(cid1, []byte("other")):   {0xff},
			}, vectorQuota),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("flag"), Value: []byte{}}},
		})
		specs = append(specs, vectorSpec{
			ID:            "EXEC-005",
			Purpose:       "write a present-empty value",
			Shape:         "call",
			BatchID:       1,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid1,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid1, nil, vectorQuota),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		raw := []codec.LocalStateDiffEntry{
			{LocalKey: []byte("a"), Value: []byte{0x01}},
			{LocalKey: []byte("b"), Value: []byte{0x02}},
			{LocalKey: []byte("c"), Value: []byte{0x03}},
		}
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        sortLocalStateDiffDescByDerivedKey(cid1, raw),
		})
		specs = append(specs, vectorSpec{
			ID:            "EXEC-006",
			Purpose:       "multi-entry StateDiff, sorted by the runtime",
			Shape:         "call",
			BatchID:       1,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid1,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid1, nil, vectorQuota),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Events: []codec.Event{
				{ContractID: cid1, InputIndex: idx, EventIndex: 0, Topics: []types.Hash{repeatedHash(0xAA)}, Data: []byte("hello")},
			},
		})
		specs = append(specs, vectorSpec{
			ID:         "EXEC-007",
			Purpose:    "one event, no state change",
			Shape:      "call",
			BatchID:    1,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID: cid1,
			Module:     blobModule(blob),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox: []codec.OutboxMessage{
				{SourceContract: cid1, InputIndex: idx, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: repeatedAddr(0xBB), Asset: testAsset(), Amount: u256(1000)}, Payload: nil},
			},
		})
		specs = append(specs, vectorSpec{
			ID:             "EXEC-008",
			Purpose:        "one contract-emitted L1 withdrawal",
			Shape:          "call",
			BatchID:        1,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID:     cid1,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid1, nil, coverBalances(t, blob, codec.AssetID{})),
			WithdrawalCaps: capTable{testAsset(): u256(2000)},
			WantStatus:     codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("k"), Value: []byte{0x09}}},
			Events: []codec.Event{
				{ContractID: cid1, InputIndex: idx, EventIndex: 0, Data: []byte("evt")},
			},
			Outbox: []codec.OutboxMessage{
				{SourceContract: cid1, InputIndex: idx, OutboxIndex: 0, Target: codec.L2Delivery{TargetContract: repeatedHash(0x44)}, Payload: []byte("ping")},
			},
			ReturnData: []byte{0x01},
		})
		specs = append(specs, vectorSpec{
			ID:            "EXEC-009",
			Purpose:       "combined put + event + L2 delivery + return data",
			Shape:         "call",
			BatchID:       1,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid1,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid1, nil, vectorQuota),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		body := abortCallBody(7, 0, 0)
		mod := buildWasmModule(runModuleSpec([]string{"abort"}, 1, []byte{0x00}, body, nil))
		specs = append(specs, vectorSpec{
			ID:         "EXEC-010",
			Purpose:    "abort(7) with data_len 0",
			Shape:      "call",
			BatchID:    1,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID: cid1,
			Module:     mod,
			WantStatus: codec.StatusRevert,
		})
	}

	{
		idx := nextIndex()
		body := []byte{0x00, 0x0B} // unreachable; end
		mod := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, body, nil))
		specs = append(specs, vectorSpec{
			ID:         "EXEC-011",
			Purpose:    "unreachable",
			Shape:      "call",
			BatchID:    1,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID: cid1,
			Module:     mod,
			WantStatus: codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("new"), Value: []byte{0x01}}},
		})
		key := []byte("missing")
		body := hostResultGuardBody(1024, len(key), 2048, 32, -1, 1032, len(blob))
		mod := buildWasmModule(runModuleSpec([]string{"storage_read"}, 1, []byte{0x00}, body,
			[]dataSeg{{offset: 1024, bytes: key}, {offset: 1032, bytes: blob}}))
		specs = append(specs, vectorSpec{
			ID:            "EXEC-012",
			Purpose:       "absent-key storage_read, then write a different key",
			Shape:         "call",
			BatchID:       1,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid1, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid1,
			Module:        mod,
			ExtraPreState: seedQuota(cid1, nil, vectorQuota),
			WantStatus:    codec.StatusSuccess,
		})
	}

	// --- deposit/claim/refund.

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("d1"), Value: []byte{0x01}}},
			ClaimedDeposit:   u256(1000),
		})
		specs = append(specs, vectorSpec{
			ID:            "EXEC-DEP-1",
			Purpose:       "full claim, no refund",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, nil, vectorQuota),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox: []codec.OutboxMessage{
				{SourceContract: cid2, InputIndex: idx, OutboxIndex: 0, Target: codec.L2Delivery{TargetContract: repeatedHash(0x55)}, Payload: nil},
			},
			ClaimedDeposit: u256(400),
		})
		specs = append(specs, vectorSpec{
			ID:         "EXEC-DEP-2",
			Purpose:    "partial claim, refund after the contract's messages",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			ClaimedDeposit:   u256(1001),
		})
		specs = append(specs, vectorSpec{
			ID:         "EXEC-DEP-3",
			Purpose:    "claim above deposit_amount",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			ClaimedDeposit:   u256(1),
		})
		specs = append(specs, vectorSpec{
			ID:         "EXEC-DEP-4",
			Purpose:    "non-zero claim against a zero deposit",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusRuntimeFault,
		})
	}

	// --- blob-content rejections.

	{
		idx := nextIndex()
		eff := codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox: []codec.OutboxMessage{
				{SourceContract: cid2, InputIndex: idx, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: repeatedAddr(0xCC), Asset: testAsset(), Amount: u256(1)}, Payload: nil},
			},
		}
		blob := withdrawalPayloadBlob(t, eff)
		specs = append(specs, vectorSpec{
			ID:         "CV-OUTBOX-1",
			Purpose:    "a withdrawal carrying a payload is rejected at the runtime layer",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		er := codec.ExecutionResult{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			PreStateRoot:     repeatedHash(0xEE),
			PostStateRoot:    repeatedHash(0xEE),
			ClaimedDeposit:   codec.U256{},
		}
		blob, err := er.Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("CV-ROOTS-1: ExecutionResult.Encode: %v", err)
		}
		specs = append(specs, vectorSpec{
			ID:         "CV-ROOTS-1",
			Purpose:    "an ExecutionResult returned where a ContractEffects is expected does not decode as a ContractEffects and the input faults",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff: []codec.LocalStateDiffEntry{
				{LocalKey: []byte("dup"), Value: []byte("a")},
				{LocalKey: []byte("dup"), Value: []byte("b")},
			},
		})
		specs = append(specs, vectorSpec{
			ID:            "CV-DUPKEY-1",
			Purpose:       "two StateDiff entries deriving to one key",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, nil, vectorQuota),
			WantStatus:    codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff: []codec.LocalStateDiffEntry{
				{LocalKey: append([]byte(nil), keyCodeHash...), Value: []byte{0x01}},
				{LocalKey: []byte("ok"), Value: []byte{0x02}},
			},
			ReturnData: []byte{0x03},
		})
		specs = append(specs, vectorSpec{
			ID:            "CV-UNAUTH-1",
			Purpose:       "a write to a reserved local key",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, nil, vectorQuota),
			WantStatus:    codec.StatusUnauthorized,
		})
	}

	// --- size rejections.

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			ReturnData:       bytes.Repeat([]byte{0xAB}, codec.MaxReturnData+1),
		})
		specs = append(specs, vectorSpec{
			ID:         "CV-RTL-RETURN-1",
			Purpose:    "len(ReturnData) > MaxReturnData alone",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusResultTooLarge,
		})
	}

	{
		idx := nextIndex()
		// A contract-only ExecutionResult with N state entries, no events, no outbox, empty
		// ReturnData encodes to 122 + Σ(36+len(v)) bytes; k2's length is derived so k1+k2 land
		// exactly at MaxExecutionResult, the largest contract-only result that still passes step
		// 8, and the appended refund (133 bytes) pushes it over. The runtime's quota entry
		// (36 + 16 bytes) is part of that result, so k2 is shortened by it.
		k2Len := int(codec.Phase1RuntimeConfig().MaxExecutionResult) - 122 - 36 - codec.MaxStateValueSize - 36 - (36 + 16)
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff: []codec.LocalStateDiffEntry{
				{LocalKey: []byte("k1"), Value: make([]byte, codec.MaxStateValueSize)},
				{LocalKey: []byte("k2"), Value: make([]byte, k2Len)},
			},
		})
		specs = append(specs, vectorSpec{
			ID:            "CV-RTL-RESULT-1",
			Purpose:       "the refund pushes the ExecutionResult past MaxExecutionResult",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, nil, vectorQuota),
			WantStatus:    codec.StatusResultTooLarge,
		})
	}

	// --- OUT_OF_GAS, all four forms.

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		loadCost := loadCostOf(t, blobModule(blob))
		specs = append(specs, vectorSpec{
			ID:         "CV-OOG-1",
			Purpose:    "pre-execution initial-memory charge; nothing runs",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCost + module.InitialMemoryCost(1) - 1},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusOutOfGas,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		loadCost := loadCostOf(t, blobModule(blob))
		specs = append(specs, vectorSpec{
			ID:         "CV-OOG-2",
			Purpose:    "an injected segment charge",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCost + module.InitialMemoryCost(1)},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusOutOfGas,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		key := []byte("abcde")
		body := []byte{0x41}
		body = appendVarS64(body, 1024)
		body = append(body, 0x41)
		body = appendVarS64(body, 5)
		body = append(body, 0x10, 0x00) // call 0 (env.storage_len)
		body = append(body, 0x1A)       // drop
		body = append(body, returnBlobBody(1032, len(blob))...)
		mod := buildWasmModule(runModuleSpec([]string{"storage_len"}, 1, []byte{0x00}, body,
			[]dataSeg{{offset: 1024, bytes: key}, {offset: 1032, bytes: blob}}))
		loadCost := loadCostOf(t, mod)
		specs = append(specs, vectorSpec{
			ID:         "CV-OOG-3",
			Purpose:    "a host-function charge",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCost + module.InitialMemoryCost(1) + costOf(t, 0x41, 0x41, 0x10, 0x1A, 0x42, 0x0B)},
			ContractID: cid2,
			Module:     mod,
			WantStatus: codec.StatusOutOfGas,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("x"), Value: []byte{0x01}}},
			ReturnData:       []byte{0x02},
		})
		loadCost := loadCostOf(t, blobModule(blob))
		specs = append(specs, vectorSpec{
			ID:            "CV-OOG-4",
			Purpose:       "the §10.4 effect charge, step 6",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCost + module.InitialMemoryCost(1) + costOf(t, 0x42, 0x0B) + module.ResultBlobCost(len(blob))},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, nil, vectorQuota),
			WantStatus:    codec.StatusOutOfGas,
		})
	}

	// --- host and engine behaviour.

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		value8 := []byte{1, 2, 3, 4, 5, 6, 7, 8}
		key := []byte("value8")
		body := hostResultGuardBody(1024, len(key), 2048, 4, -2, 1032, len(blob))
		mod := buildWasmModule(runModuleSpec([]string{"storage_read"}, 1, []byte{0x00}, body,
			[]dataSeg{{offset: 1024, bytes: key}, {offset: 1032, bytes: blob}}))
		specs = append(specs, vectorSpec{
			ID:            "CV-READ-2",
			Purpose:       "storage_read returns -2 when the out buffer is too small",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid2,
			Module:        mod,
			ExtraPreState: map[domain.Path][]byte{derive(cid2, []byte("value8")): value8},
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		body := appendVarS64([]byte{0x42}, (int64(65530)<<32)|int64(100))
		body = append(body, 0x0B)
		mod := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, body, nil))
		specs = append(specs, vectorSpec{
			ID:         "CV-OOB-1",
			Purpose:    "result_ptr + result_len outside memory",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     mod,
			WantStatus: codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		blob := segBlob(t, idx)
		mod := blobModuleBody(blob, growGuardBody(len(blob)))
		specs = append(specs, vectorSpec{
			ID:         "CV-GROW-1",
			Purpose:    "memory.grow past MaxMemory returns -1, grows nothing, pays no per-page surcharge",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     mod,
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		runBody := []byte{0x41}
		runBody = appendVarS64(runBody, 511)
		runBody = append(runBody, 0x10, 0x01) // call 1 (f)
		runBody = append(runBody, returnBlobBody(blobOffset, len(blob))...)
		fBody := []byte{
			0x20, 0x00, // local.get 0
			0x04, 0x40, // if (void)
			0x20, 0x00, // local.get 0
			0x41, 0x01, // i32.const 1
			0x6B,       // i32.sub
			0x10, 0x01, // call 1 (f)
			0x0B, // end (if)
			0x0B, // end (function)
		}
		mod := buildWasmModule(wasmModuleSpec{
			Types: []wasmFuncType{
				{Params: []byte{0x7F, 0x7F}, Results: []byte{0x7E}}, // run: (i32,i32) -> i64
				{Params: []byte{0x7F}, Results: nil},                // f: (i32) -> ()
			},
			Funcs: []wasmFunc{
				{TypeIdx: 0, Locals: []byte{0x00}, Body: runBody},
				{TypeIdx: 1, Locals: []byte{0x00}, Body: fBody},
			},
			MemoryPages: 1,
			Exports: []wasmExport{
				{Name: "memory", Kind: 0x02, Index: 0},
				{Name: "run", Kind: 0x00, Index: 0},
			},
			Data: []dataSeg{{offset: blobOffset, bytes: blob}},
		})
		specs = append(specs, vectorSpec{
			ID:         "CV-DEPTH-1",
			Purpose:    "the 513th frame traps",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     mod,
			WantStatus: codec.StatusRuntimeFault,
		})
	}

	// --- segmentation.

	{
		idx := nextIndex()
		blob := segBlob(t, idx)
		body := []byte{
			0x02, 0x40, // block (void)
			0x41, 0x01, // i32.const 1
			0x0D, 0x00, // br_if 0
			0x01, // nop
			0x0B, // end (block)
		}
		body = append(body, returnBlobBody(blobOffset, len(blob))...)
		specs = append(specs, vectorSpec{
			ID:         "CV-SEG-BRIF-1",
			Purpose:    "a taken br_if skips the rest of its block",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModuleBody(blob, body),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := segBlob(t, idx)
		body := []byte{
			0x41, 0x00, // i32.const 0
			0x04, 0x40, // if (void)
			0x01, 0x01, // nop; nop
			0x0B, // end (if)
		}
		body = append(body, returnBlobBody(blobOffset, len(blob))...)
		specs = append(specs, vectorSpec{
			ID:         "CV-SEG-IF-1",
			Purpose:    "a false if skips its arm",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModuleBody(blob, body),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := segBlob(t, idx)
		body := []byte{
			0x02, 0x40, // block (outer, void)
			0x02, 0x40, // block (inner, void)
			0x0C, 0x01, // br 1
			0x0B, // end (inner)
			0x01, // nop
			0x0B, // end (outer)
		}
		body = append(body, returnBlobBody(blobOffset, len(blob))...)
		specs = append(specs, vectorSpec{
			ID:         "CV-SEG-AFTEREND-1",
			Purpose:    "a branch landing after an end",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModuleBody(blob, body),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := segBlob(t, idx)
		body := appendVarS64([]byte{0x42}, (int64(blobOffset)<<32)|int64(len(blob)))
		body = append(body, 0x0C, 0x00, 0x0B) // br 0; end
		specs = append(specs, vectorSpec{
			ID:         "CV-SEG-OUTER-1",
			Purpose:    "a branch to the function's outermost label",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModuleBody(blob, body),
			WantStatus: codec.StatusSuccess,
		})
	}

	// --- deposit refund exempt from the outbox cap; blob-length rejections ahead of decode.

	{
		idx := nextIndex()
		outbox := make([]codec.OutboxMessage, codec.MaxOutboxPerExecution)
		for i := range outbox {
			outbox[i] = codec.OutboxMessage{SourceContract: cid2, InputIndex: idx, OutboxIndex: uint32(i), Target: codec.L2Delivery{TargetContract: repeatedHash(0x55)}, Payload: nil}
		}
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox:           outbox,
			ClaimedDeposit:   u256(400),
		})
		specs = append(specs, vectorSpec{
			ID:         "EXEC-DEP-5",
			Purpose:    "a contract at MaxOutboxPerExecution with an unclaimed remainder: SUCCESS, outbox_count = 33, the refund at outbox_index = 32",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			ReturnData:       make([]byte, MaxResultBlob+1),
		})
		specs = append(specs, vectorSpec{
			ID:         "CV-RTL-BLOB-1",
			Purpose:    "a well-formed ContractEffects blob longer than MaxResultBlob: RESULT_TOO_LARGE, metered gas_used with no effect charge",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     bigBlobModule(blob),
			WantStatus: codec.StatusResultTooLarge,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			ReturnData:       make([]byte, MaxResultBlob+1),
		})
		blob[0] = 0xFF // corrupt the version field: malformed, still over MaxResultBlob
		specs = append(specs, vectorSpec{
			ID:         "CV-RTL-BLOB-2",
			Purpose:    "the same, with the over-long blob also malformed, proving step 0 precedes the decode",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     bigBlobModule(blob),
			WantStatus: codec.StatusResultTooLarge,
		})
	}

	// --- step 5a footprint: CV-ASSETS-1/2.

	{
		idx := nextIndex()
		outbox := make([]codec.OutboxMessage, 17)
		for i := range outbox {
			outbox[i] = codec.OutboxMessage{SourceContract: cid2, InputIndex: idx, OutboxIndex: uint32(i), Target: codec.L1Withdrawal{RecipientL1: repeatedAddr(0xCC), Asset: assetsTestAssetDistinct(byte(i + 1)), Amount: u256(1)}}
		}
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, Outbox: outbox})
		specs = append(specs, vectorSpec{
			ID:             "CV-ASSETS-1",
			Purpose:        "17 distinct-asset withdrawals in one input, every asset capped above its total, breach the per-input asset footprint, so only the footprint faults: RUNTIME_FAULT at the metered gas",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, codec.AssetID{})),
			WithdrawalCaps: capsOf(1000, assetsTestAssetRange(1, 17)...),
			WantStatus:     codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		outbox := make([]codec.OutboxMessage, 16)
		for i := range outbox {
			outbox[i] = codec.OutboxMessage{SourceContract: cid2, InputIndex: idx, OutboxIndex: uint32(i), Target: codec.L1Withdrawal{RecipientL1: repeatedAddr(0xCC), Asset: assetsTestAssetDistinct(byte(i + 1)), Amount: u256(1)}}
		}
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, Outbox: outbox, ClaimedDeposit: codec.U256{}})
		specs = append(specs, vectorSpec{
			ID:             "CV-ASSETS-2",
			Purpose:        "16 distinct-asset withdrawals plus a non-zero deposit in a 17th asset, every asset capped above its total, breach the footprint, so only the footprint faults: RUNTIME_FAULT, full refund",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, testAsset())),
			WithdrawalCaps: capsOf(1000, append(assetsTestAssetRange(1, 16), testAsset())...),
			WantStatus:     codec.StatusRuntimeFault,
		})
	}

	// --- storage quota (step 6a).

	v8 := bytes.Repeat([]byte{0x08}, 8)
	v4 := bytes.Repeat([]byte{0x04}, 4)
	q := func(name string) domain.Path { return derive(cid2, []byte(name)) }

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("q1"), Value: v8}},
		})
		specs = append(specs, vectorSpec{
			ID:            "CV-QUOTA-1",
			Purpose:       "a write that brings used exactly to purchased succeeds, and the committed StateDiff carries the updated 0x0005 leaf",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, map[domain.Path][]byte{q("q0"): v8}, 144),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("q1"), Value: v8}},
			ClaimedDeposit:   u256(1000),
		})
		specs = append(specs, vectorSpec{
			ID:            "CV-QUOTA-2",
			Purpose:       "net state growth one byte over the remaining quota is STORAGE_QUOTA_EXCEEDED at metered plus effect gas, with the full deposit refunded",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, map[domain.Path][]byte{q("q0"): v8}, 143),
			WantStatus:    codec.StatusStorageQuotaExceeded,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff: []codec.LocalStateDiffEntry{
				{LocalKey: []byte("q0"), Value: nil},
				{LocalKey: []byte("q2"), Value: v4},
			},
		})
		specs = append(specs, vectorSpec{
			ID:            "CV-QUOTA-3",
			Purpose:       "at a fully used quota, deleting a leaf frees its bytes and a smaller write reuses them without buying more",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, map[domain.Path][]byte{q("q0"): v8, q("q1"): v8}, 144),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff: []codec.LocalStateDiffEntry{
				{LocalKey: []byte("q0"), Value: nil},
				{LocalKey: []byte("q1"), Value: v8},
			},
		})
		specs = append(specs, vectorSpec{
			ID:            "CV-QUOTA-4",
			Purpose:       "writes that net to delta = 0 succeed at a fully used quota, commit no quota entry, and leave 0x0005 out of the witness set",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid2,
			Module:        blobModule(blob),
			ExtraPreState: seedQuota(cid2, map[domain.Path][]byte{q("q0"): v8}, 72),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: keyQuota, Value: encodeQuota(1<<20, 0)}},
		})
		specs = append(specs, vectorSpec{
			ID:         "CV-QUOTA-5",
			Purpose:    "a contract writing the reserved quota key 0x0005 is UNAUTHORIZED",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModule(blob),
			WantStatus: codec.StatusUnauthorized,
		})
	}

	// --- withdrawal caps (step 5a): CV-CAP-1..12.

	pow2 := func(n uint) *big.Int { return new(big.Int).Lsh(big.NewInt(1), n) }

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 600), withdrawal(idx, 1, testAsset(), 400)},
		})
		specs = append(specs, vectorSpec{
			ID:             "CV-CAP-1",
			Purpose:        "two withdrawals in one asset summing exactly to its MaxBatchWithdrawal pass step 5a",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, codec.AssetID{})),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("c"), Value: []byte{0x01}}},
			Events:           []codec.Event{{ContractID: cid2, InputIndex: idx, EventIndex: 0, Data: []byte("evt")}},
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 600), withdrawal(idx, 1, testAsset(), 401)},
		})
		specs = append(specs, vectorSpec{
			ID:             "CV-CAP-2",
			Purpose:        "two withdrawals in one asset summing to one above its MaxBatchWithdrawal: RUNTIME_FAULT at the metered gas, full rollback and the full deposit refunded",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, testAsset())),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("c"), Value: []byte{0x01}}},
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, assetsTestAssetDistinct(1), 1)},
		})
		specs = append(specs, vectorSpec{
			ID:             "CV-CAP-3",
			Purpose:        "a non-zero withdrawal in an asset with no AssetConfig (absent from withdrawal_caps, cap 0): RUNTIME_FAULT, full rollback and the full deposit refunded",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, testAsset())),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, assetsTestAssetDistinct(1), 0)},
		})
		specs = append(specs, vectorSpec{
			ID:             "CV-RELAY-1",
			Purpose:        "a zero-amount contract withdrawal is not relayable: RUNTIME_FAULT at step 2, so it never reaches step 5a",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:     cid2,
			Module:         blobModule(blob),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusRuntimeFault,
		})
	}

	// Three assets in canonical layout (bytes [0:22] zero), ascending in
	// the order d1, d2, testAsset(). Each pair differs within the ZTS
	// bytes [22:32]. d2 differs from testAsset() only in byte 31, so a
	// total keyed by the high ZTS bytes (id[22:30]) merges them. d1
	// differs from d2 only in byte 22, the first ZTS byte, so a total
	// keyed by the low 8 bytes (id[24:32]) merges them. A key taken from
	// bytes [0:22] merges all three. The caps are not monotonic in
	// ascending order: the first is the largest and the middle the
	// smallest.
	d2 := testAsset()
	d2[31] = 0x09
	d1 := d2
	d1[22] = 0x00
	threeCaps := capTable{d1: u256(300), d2: u256(100), testAsset(): u256(200)}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, d2, 25), withdrawal(idx, 1, d1, 100), withdrawal(idx, 2, d2, 75), withdrawal(idx, 3, testAsset(), 200), withdrawal(idx, 4, d1, 200)},
		})
		specs = append(specs, vectorSpec{
			ID:             "CV-CAP-5",
			Purpose:        "withdrawals in three assets with three different caps, each totalling exactly its own asset's MaxBatchWithdrawal, pass step 5a: each asset is checked against its own cap only",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, codec.AssetID{})),
			WithdrawalCaps: threeCaps,
			WantStatus:     codec.StatusSuccess,
		})
	}

	// --- CV-CAP-6/7.

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("c"), Value: []byte{0x01}}},
			Events:           []codec.Event{{ContractID: cid2, InputIndex: idx, EventIndex: 0, Data: []byte("evt")}},
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 25), withdrawal(idx, 1, testAsset(), 25), withdrawal(idx, 2, d2, 60), withdrawal(idx, 3, d1, 50), withdrawal(idx, 4, d2, 60), withdrawal(idx, 5, d1, 150)},
		})
		specs = append(specs, vectorSpec{
			ID:             "CV-CAP-6",
			Purpose:        "the middle of three assets in ascending and in first-appearance order over its own cap in total through two identical withdrawals, each alone within the cap, the other two assets within their own caps: RUNTIME_FAULT at the metered gas, full rollback and the full deposit refunded",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, testAsset())),
			WithdrawalCaps: threeCaps,
			WantStatus:     codec.StatusRuntimeFault,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("c"), Value: []byte{0x01}}},
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 1001)},
		})
		loadCost := loadCostOf(t, blobModule(blob))
		specs = append(specs, vectorSpec{
			ID:             "CV-CAP-7",
			Purpose:        "a withdrawal over its cap at a plasma_limit that leaves nothing for the §10.4 effect charge: RUNTIME_FAULT from step 5a, not OUT_OF_GAS from step 6",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCost + module.InitialMemoryCost(1) + costOf(t, 0x42, 0x0B) + module.ResultBlobCost(len(blob))},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, codec.AssetID{})),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusRuntimeFault,
		})
	}

	// 2^256 - 1, the largest representable cap.
	maxU256 := new(big.Int).Sub(pow2(256), big.NewInt(1))
	capVector := func(id, purpose string, amounts []*big.Int, capValue *big.Int, status codec.Status) {
		idx := nextIndex()
		outbox := make([]codec.OutboxMessage, len(amounts))
		for i, amount := range amounts {
			outbox[i] = wideWithdrawal(idx, uint32(i), testAsset(), u256FromBig(t, amount))
		}
		effects := codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox:           outbox,
		}
		args := codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit}
		var preState map[domain.Path][]byte
		if status == codec.StatusRuntimeFault {
			// A state write, an event and a deposit give the full rollback and the full
			// refund something to discard and return.
			effects.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: []byte("c"), Value: []byte{0x01}}}
			effects.Events = []codec.Event{{ContractID: cid2, InputIndex: idx, EventIndex: 0, Data: []byte("evt")}}
			args.DepositAsset = testAsset()
			args.DepositAmount = u256(1000)
			preState = seedQuota(cid2, nil, vectorQuota)
		}
		blob := encodeEffects(t, effects)
		specs = append(specs, vectorSpec{
			ID:             id,
			Purpose:        purpose,
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           args,
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, preState, coverBalances(t, blob, args.DepositAsset)),
			WithdrawalCaps: capTable{testAsset(): u256FromBig(t, capValue)},
			WantStatus:     status,
		})
	}

	capVector("CV-CAP-8",
		"two withdrawals of 2^255 in one asset capped at 2^256 - 1: each is within the cap and the exact total 2^256 exceeds every balance and every cap, though a u256 sum wraps to 0: RUNTIME_FAULT at the metered gas from step 4a; with a state write, an event and a deposit: full rollback and the full deposit refunded",
		[]*big.Int{pow2(255), pow2(255)}, maxU256, codec.StatusRuntimeFault)
	capVector("CV-CAP-9",
		"withdrawals of 2^64 + 1 and 2^128 + 1 in one asset capped at 2^129: the exact total is within the cap and step 5a passes",
		[]*big.Int{new(big.Int).Add(pow2(64), big.NewInt(1)), new(big.Int).Add(pow2(128), big.NewInt(1))}, pow2(129), codec.StatusSuccess)
	capVector("CV-CAP-10",
		"withdrawals of 2^128 and 2^128 + 2^64 in one asset capped at 2^128 + 2^64: each is within the cap and the exact total is over it, though the total truncated to 64 or 128 bits is within it: RUNTIME_FAULT at the metered gas; with a state write, an event and a deposit: full rollback and the full deposit refunded",
		[]*big.Int{pow2(128), new(big.Int).Add(pow2(128), pow2(64))}, new(big.Int).Add(pow2(128), pow2(64)), codec.StatusRuntimeFault)
	capVector("CV-CAP-11",
		"withdrawals of 2^192 - 1 and 1 in one asset capped at 2^192 - 1, with a state write, an event and a deposit: the exact total 2^192 carries across the 2^64, 2^128 and 2^192 limb boundaries and is over the cap: RUNTIME_FAULT at the metered gas, full rollback and the full deposit refunded",
		[]*big.Int{new(big.Int).Sub(pow2(192), big.NewInt(1)), big.NewInt(1)}, new(big.Int).Sub(pow2(192), big.NewInt(1)), codec.StatusRuntimeFault)

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 600), withdrawal(idx, 1, testAsset(), 400)},
		})
		specs = append(specs, vectorSpec{
			ID:             "CV-CAP-12",
			Purpose:        "withdrawals of 600 and 400 in the deposit asset, capped at 1000, with an unclaimed deposit of 1000: the deposit and its refund do not count toward the cap, so step 5a passes and the refund follows the two withdrawals",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, testAsset())),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusSuccess,
		})
	}

	// --- step 5a footprint boundary: CV-ASSETS-3..5.

	footprintOutbox := func(idx uint64) []codec.OutboxMessage {
		outbox := make([]codec.OutboxMessage, 16)
		for i := range outbox {
			outbox[i] = withdrawal(idx, uint32(i), assetsTestAssetDistinct(byte(i+1)), 1)
		}
		return outbox
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, Outbox: footprintOutbox(idx)})
		specs = append(specs, vectorSpec{
			ID:             "CV-ASSETS-3",
			Purpose:        "16 distinct-asset withdrawals, every asset capped above its total, fill the per-input asset footprint exactly and pass step 5a",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, codec.AssetID{})),
			WithdrawalCaps: capsOf(1000, assetsTestAssetRange(1, 16)...),
			WantStatus:     codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, Outbox: footprintOutbox(idx), ClaimedDeposit: u256(100)})
		specs = append(specs, vectorSpec{
			ID:             "CV-ASSETS-4",
			Purpose:        "16 distinct-asset withdrawals plus a non-zero deposit in one of those assets: the deposit asset is already in the footprint, which stays at 16, and step 5a passes",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: assetsTestAssetDistinct(1), DepositAmount: u256(100)},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, assetsTestAssetDistinct(1))),
			WithdrawalCaps: capsOf(1000, assetsTestAssetRange(1, 16)...),
			WantStatus:     codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		outbox := append(footprintOutbox(idx), withdrawal(idx, 16, assetsTestAssetDistinct(17), 1))
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, Outbox: outbox})
		specs = append(specs, vectorSpec{
			ID:             "CV-ASSETS-5",
			Purpose:        "16 distinct-asset withdrawals plus a withdrawal of 1 in a 17th asset, all capped above their totals, breach the footprint: RUNTIME_FAULT at the metered gas",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seedCustody(t, cid2, nil, coverBalances(t, blob, codec.AssetID{})),
			WithdrawalCaps: capsOf(1000, assetsTestAssetRange(1, 17)...),
			WantStatus:     codec.StatusRuntimeFault,
		})
	}

	// --- validation order: CV-ORDER-1..13. Each row trips two
	// conditions, so its status names the one the runtime checks first.

	reservedWrite := codec.LocalStateDiffEntry{LocalKey: append([]byte(nil), keyCodeHash...), Value: []byte{0x01}}
	plainWrite := codec.LocalStateDiffEntry{LocalKey: []byte("x"), Value: []byte{0x01}}
	dupA := codec.LocalStateDiffEntry{LocalKey: []byte("dup"), Value: []byte("a")}
	dupB := codec.LocalStateDiffEntry{LocalKey: []byte("dup"), Value: []byte("b")}
	zeroChargeLimit := leavesNothingForEffects
	oversizedReturn := bytes.Repeat([]byte{0xAB}, codec.MaxReturnData+1)

	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-1",
		"a wrong input index and a reserved-key write: step 2 precedes step 3, so RUNTIME_FAULT, not UNAUTHORIZED",
		codec.StatusRuntimeFault, callPlasmaLimit, seeded(), nil,
		effectsBlob(t, func(idx uint64, eff *codec.ContractEffects) {
			eff.GlobalInputIndex = idx + 1
			eff.StateDiff = []codec.LocalStateDiffEntry{reservedWrite}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-2",
		"an event attributed to another contract and a reserved-key write: step 2's attribution check precedes step 3, so RUNTIME_FAULT, not UNAUTHORIZED",
		codec.StatusRuntimeFault, callPlasmaLimit, seeded(), nil,
		effectsBlob(t, func(idx uint64, eff *codec.ContractEffects) {
			eff.Events = []codec.Event{{ContractID: repeatedHash(0x44), InputIndex: idx, EventIndex: 0, Data: []byte("evt")}}
			eff.StateDiff = []codec.LocalStateDiffEntry{reservedWrite}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-3",
		"a duplicated local key, then a reserved key: the step 3 scan runs in blob order and meets the duplicate first, so RUNTIME_FAULT, not UNAUTHORIZED",
		codec.StatusRuntimeFault, callPlasmaLimit, seeded(), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{dupA, dupB, reservedWrite}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-4",
		"a reserved key, then a duplicated local key: the step 3 scan runs in blob order and meets the reserved key first, so UNAUTHORIZED, not RUNTIME_FAULT",
		codec.StatusUnauthorized, callPlasmaLimit, seeded(), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{reservedWrite, dupA, dupB}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-5",
		"a reserved-key write followed by one trailing byte: step 1 decodes the whole blob before step 3 scans it, so RUNTIME_FAULT, not UNAUTHORIZED",
		codec.StatusRuntimeFault, callPlasmaLimit, seeded(), nil,
		func(idx uint64) []byte {
			blob := encodeEffects(t, codec.ContractEffects{
				Version:          codec.ExecutionResultVersion,
				GlobalInputIndex: idx,
				StateDiff:        []codec.LocalStateDiffEntry{reservedWrite},
			})
			return append(blob, 0x00)
		}))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-6",
		"a reserved-key write and a non-zero claim with no deposit: step 3 precedes step 4, so UNAUTHORIZED, not RUNTIME_FAULT",
		codec.StatusUnauthorized, callPlasmaLimit, seeded(), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{reservedWrite}
			eff.ClaimedDeposit = u256(1)
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-7",
		"a reserved-key write and a withdrawal over its cap: step 3 precedes step 5a, so UNAUTHORIZED, not RUNTIME_FAULT",
		codec.StatusUnauthorized, callPlasmaLimit, seeded(), capsOfOne(),
		effectsBlob(t, func(idx uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{reservedWrite}
			eff.Outbox = []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 1001)}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-8",
		"a wrong input index at a plasma_limit that leaves nothing for the effect charge: step 2 precedes step 6, so RUNTIME_FAULT, not OUT_OF_GAS",
		codec.StatusRuntimeFault, zeroChargeLimit, seeded(), nil,
		effectsBlob(t, func(idx uint64, eff *codec.ContractEffects) {
			eff.GlobalInputIndex = idx + 1
			eff.StateDiff = []codec.LocalStateDiffEntry{plainWrite}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-9",
		"a reserved-key write at a plasma_limit that leaves nothing for the effect charge: step 3 precedes step 6, so UNAUTHORIZED, not OUT_OF_GAS",
		codec.StatusUnauthorized, zeroChargeLimit, seeded(), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{reservedWrite}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-10",
		"a non-zero claim with no deposit at a plasma_limit that leaves nothing for the effect charge: step 4 precedes step 6, so RUNTIME_FAULT, not OUT_OF_GAS",
		codec.StatusRuntimeFault, zeroChargeLimit, seeded(), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{plainWrite}
			eff.ClaimedDeposit = u256(1)
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-11",
		"a write one byte over the remaining quota at a plasma_limit that leaves nothing for the effect charge: step 6 precedes step 6a, so OUT_OF_GAS, not STORAGE_QUOTA_EXCEEDED",
		codec.StatusOutOfGas, zeroChargeLimit, seedQuota(cid2, nil, 64), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{plainWrite}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-12",
		"a write one byte over the remaining quota and ReturnData over MaxReturnData: step 6a precedes step 7, so STORAGE_QUOTA_EXCEEDED at metered plus effect gas, not RESULT_TOO_LARGE",
		codec.StatusStorageQuotaExceeded, callPlasmaLimit, seedQuota(cid2, nil, 64), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{plainWrite}
			eff.ReturnData = oversizedReturn
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-13",
		"ReturnData over MaxReturnData at a plasma_limit that leaves nothing for the effect charge: step 6 precedes step 7, so OUT_OF_GAS, not RESULT_TOO_LARGE",
		codec.StatusOutOfGas, zeroChargeLimit, nil, nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.ReturnData = oversizedReturn
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-14",
		"an outbox message whose source_contract is another contract, and a reserved-key write: step 2's outbox attribution check precedes step 3, so RUNTIME_FAULT, not UNAUTHORIZED",
		codec.StatusRuntimeFault, callPlasmaLimit, seeded(), capsOfOne(),
		effectsBlob(t, func(idx uint64, eff *codec.ContractEffects) {
			foreign := withdrawal(idx, 0, testAsset(), 1)
			foreign.SourceContract = repeatedHash(0x44)
			eff.Outbox = []codec.OutboxMessage{foreign}
			eff.StateDiff = []codec.LocalStateDiffEntry{reservedWrite}
		})))
	footprintBreach := func(idx uint64) []codec.OutboxMessage {
		return append(footprintOutbox(idx), withdrawal(idx, 16, assetsTestAssetDistinct(17), 1))
	}
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-15",
		"withdrawals naming 17 distinct capped assets at a plasma_limit that leaves nothing for the effect charge: the step 5a footprint check precedes step 6, so RUNTIME_FAULT, not OUT_OF_GAS",
		codec.StatusRuntimeFault, zeroChargeLimit, nil, capsOf(1000, assetsTestAssetRange(1, 17)...),
		effectsBlob(t, func(idx uint64, eff *codec.ContractEffects) {
			eff.Outbox = footprintBreach(idx)
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-ORDER-16",
		"withdrawals naming 17 distinct capped assets and a reserved-key write: step 3 precedes the step 5a footprint check, so UNAUTHORIZED, not RUNTIME_FAULT",
		codec.StatusUnauthorized, callPlasmaLimit, seeded(), capsOf(1000, assetsTestAssetRange(1, 17)...),
		effectsBlob(t, func(idx uint64, eff *codec.ContractEffects) {
			eff.Outbox = footprintBreach(idx)
			eff.StateDiff = []codec.LocalStateDiffEntry{reservedWrite}
		})))

	specs = append(specs, blobVectors(t, nextIndex)...)

	// --- state, reserved-key, quota and deposit rows.

	specs = append(specs, orderVector(t, nextIndex(), "CV-STATE-1",
		"deleting a key absent from the pre-state: a well-formed no-op that commits its EMPTY entry, leaves the root unchanged and reads no quota leaf",
		codec.StatusSuccess, callPlasmaLimit, nil, nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: []byte("gone"), Value: nil}}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-STATE-2",
		"an EMPTY deletion sentinel followed by stray value bytes: EMPTY carries no value bytes, so RUNTIME_FAULT at the metered gas",
		codec.StatusRuntimeFault, callPlasmaLimit, nil, nil,
		func(idx uint64) []byte {
			eff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, StateDiff: []codec.LocalStateDiffEntry{{LocalKey: []byte("gone"), Value: nil}}}
			return corruptBlob(t, eff, codec.ErrOverflow, func(b []byte) []byte {
				return append(append(append([]byte{}, b[:26]...), 0x00, 0x00, 0x00, 0x01, 0xAB), b[26:]...)
			})
		}))
	specs = append(specs, orderVector(t, nextIndex(), "CV-STATE-3",
		"rewriting a key with its current value: the entry is committed, the root is unchanged, and the net quota change is 0, so no quota entry is committed",
		codec.StatusSuccess, callPlasmaLimit,
		seedQuota(cid2, map[domain.Path][]byte{derive(cid2, []byte("same")): {0x07}}, vectorQuota), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: []byte("same"), Value: []byte{0x07}}}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-RESERVED-1",
		"writes to 0x00, 0x0000, 0x0006 and 0x000100, each near a reserved key but none equal to one: reserved keys match exactly, never by prefix or range, so SUCCESS",
		codec.StatusSuccess, callPlasmaLimit, seeded(), nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{
				{LocalKey: []byte{0x00}, Value: []byte{0x01}},
				{LocalKey: []byte{0x00, 0x00}, Value: []byte{0x01}},
				{LocalKey: []byte{0x00, 0x06}, Value: []byte{0x01}},
				{LocalKey: []byte{0x00, 0x01, 0x00}, Value: []byte{0x01}},
			}
		})))
	specs = append(specs, orderVector(t, nextIndex(), "CV-QUOTA-9",
		"a write by a contract with no quota leaf: an absent leaf means purchased = used = 0, so STORAGE_QUOTA_EXCEEDED at metered plus effect gas",
		codec.StatusStorageQuotaExceeded, callPlasmaLimit, nil, nil,
		effectsBlob(t, func(_ uint64, eff *codec.ContractEffects) {
			eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: []byte("q"), Value: []byte{0x01}}}
		})))

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox:           []codec.OutboxMessage{{SourceContract: cid2, InputIndex: idx, OutboxIndex: 0, Target: codec.L2Delivery{TargetContract: repeatedHash(0x55)}}},
			ClaimedDeposit:   u256(400),
		})
		specs = append(specs, vectorSpec{
			ID:             "EXEC-DEP-6",
			Purpose:        "a payable CallL2 with a payload and a deposit of 1000 claims 400: SUCCESS, and the 600 refund follows the contract's message",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000), Payload: []byte{0xCA, 0xFE}},
			ContractID:     cid2,
			Module:         blobModule(blob),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		body := abortCallBody(7, 0, 0)
		specs = append(specs, vectorSpec{
			ID:             "EXEC-DEP-7",
			Purpose:        "abort(7) with data_len 0 on an input carrying a deposit: REVERT, and the full deposit is refunded",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         buildWasmModule(runModuleSpec([]string{"abort"}, 1, []byte{0x00}, body, nil)),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusRevert,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		loadCost := loadCostOf(t, blobModule(blob))
		specs = append(specs, vectorSpec{
			ID:             "EXEC-DEP-8",
			Purpose:        "the pre-execution initial-memory charge is unaffordable on an input carrying a deposit: OUT_OF_GAS, and the full deposit is refunded",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.DepositArgs{TargetContract: cid2, PlasmaLimit: loadCost + module.InitialMemoryCost(1) - 1, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         blobModule(blob),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusOutOfGas,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff: []codec.LocalStateDiffEntry{
				{LocalKey: append([]byte(nil), keyCodeHash...), Value: []byte{0x01}},
				{LocalKey: []byte("ok"), Value: []byte{0x02}},
			},
			ReturnData: []byte{0x03},
		})
		specs = append(specs, vectorSpec{
			ID:             "EXEC-DEP-9",
			Purpose:        "a reserved-key write on an input carrying a deposit: UNAUTHORIZED, and the full deposit is refunded",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         blobModule(blob),
			ExtraPreState:  seeded(),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusUnauthorized,
		})
	}

	{
		idx := nextIndex()
		specs = append(specs, vectorSpec{
			ID:             "EXEC-DEP-10",
			Purpose:        "a blob longer than MaxResultBlob on an input carrying a deposit: RESULT_TOO_LARGE from step 0, and the full deposit is refunded",
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(idx),
			Args:           codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			ContractID:     cid2,
			Module:         buildWasmModule(runModuleSpec(nil, 2, []byte{0x00}, returnBlobBody(blobOffset, MaxResultBlob+1), nil)),
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusResultTooLarge,
		})
	}

	specs = append(specs, blobOrderVectors(t, nextIndex)...)
	specs = append(specs, abortVectors(t, nextIndex)...)

	{
		idx := nextIndex()
		sentinel := bytes.Repeat([]byte{0xEE}, 32)
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, ReturnData: sentinel})
		if n := bytes.Count(blob, sentinel); n != 1 {
			t.Fatalf("CV-FRAME-1: the sentinel occurs %d times in the blob, want 1", n)
		}
		at := uint32(bytes.Index(blob, sentinel))
		body := frameCopy(blobOffset+2, frameInputIndexOffset, 1)
		body = append(body, frameCopy(blobOffset+at, frameMomentumHashOffset, 4)...)
		body = append(body, returnBlobBody(blobOffset, len(blob))...)
		specs = append(specs, vectorSpec{
			ID:         "CV-FRAME-1",
			Purpose:    "the contract returns the frame's `momentum_hash` as its `ReturnData` and takes its `input_index` from the frame: `SUCCESS`, and `return_hash` commits the momentum hash",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     blobModuleBody(blob, body),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := segBlob(t, idx)
		specs = append(specs, vectorSpec{
			ID:         "CV-LOCALS-1",
			Purpose:    "a function declaring `MaxLocalsPerFunction` (8,192) `i64` locals pays `gas_per_local × 8192` once at entry: `SUCCESS` at the metered gas",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     localsCallModule(localsDecl(MaxLocalsPerFunction, 0x7E), returnBlobBody(blobOffset, len(blob)), []dataSeg{{offset: blobOffset, bytes: blob}}),
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := segBlob(t, idx)
		localsMod := localsCallModule(localsDecl(MaxLocalsPerFunction, 0x7E), returnBlobBody(blobOffset, len(blob)), []dataSeg{{offset: blobOffset, bytes: blob}})
		specs = append(specs, vectorSpec{
			ID:         "CV-LOCALS-2",
			Purpose:    "the same call one gas short of that function's entry segment: `OUT_OF_GAS` before its first instruction runs",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCostOf(t, localsMod) + module.InitialMemoryCost(1) + costOf(t, 0x10, 0x42, 0x0B, 0x0B) + module.LocalsEntryCost(MaxLocalsPerFunction) - 1},
			ContractID: cid2,
			Module:     localsMod,
			WantStatus: codec.StatusOutOfGas,
		})
	}

	specs = append(specs, moduleVectors(t, nextIndex)...)
	specs = append(specs, chargeVectors(t, nextIndex)...)
	specs = append(specs, custodyVectors(t, nextIndex)...)
	specs = append(specs, stackVectors(t, nextIndex)...)
	specs = append(specs, grammarVectors(t, nextIndex)...)
	specs = append(specs, gasPathVectors(t, nextIndex)...)
	specs = append(specs, witnessFormVectors(t, nextIndex)...)

	{
		idx := nextIndex()
		payload := make([]byte, codec.Phase1RuntimeConfig().MaxCallPayload+1)
		for i := range payload {
			payload[i] = byte(i + 1)
		}
		ctx, args := chunkedInput(stdCtx(idx), cid2, payload)
		// The contract returns what it finds in its frame: the u32
		// payload length and first 4 payload bytes (frame offset
		// 250), then the last 16 frame bytes. The 8447-byte frame
		// starts at offset 0 and its payload at 254, so the blob
		// sits past the frame.
		const (
			chunkedBlobOffset = 16384
			frameLenOffset    = 250
			frameTailOffset   = 254 + 8193 - 16
		)
		sentinel := bytes.Repeat([]byte{0xEE}, 24)
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			ReturnData:       sentinel,
		})
		if n := bytes.Count(blob, sentinel); n != 1 {
			t.Fatalf("CV-CHUNKED-CALL-1: the sentinel occurs %d times in the blob, want 1", n)
		}
		at := uint32(bytes.Index(blob, sentinel))
		body := frameCopy(chunkedBlobOffset+at, frameLenOffset, 1)
		body = append(body, frameCopy(chunkedBlobOffset+at+8, frameTailOffset, 2)...)
		body = append(body, returnBlobBody(chunkedBlobOffset, len(blob))...)
		mod := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, body, []dataSeg{{offset: chunkedBlobOffset, bytes: blob}}))
		specs = append(specs, vectorSpec{
			ID:         "CV-CHUNKED-CALL-1",
			Purpose:    "a kind-8 input to a deployed contract: the contract runs with the assembled bytes, one more than `max_call_payload` allows a `CallL2`, as its frame payload and no deposit: `SUCCESS`, and the contract returns the payload's length, its first 4 bytes and its last 16 bytes",
			Shape:      "call",
			BatchID:    2,
			Ctx:        ctx,
			Args:       args,
			ContractID: cid2,
			Module:     mod,
			WantStatus: codec.StatusSuccess,
		})
	}

	specs = append(specs, boundaryVectors(t, nextIndex)...)
	specs = append(specs, interfaceVectors(t, nextIndex)...)

	return specs
}

// interfaceVectors returns the vectors for what a contract is given: the
// parameters of run, what the host functions return, its globals and each
// opcode. It draws their indices from nextIndex.
func interfaceVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	var specs []vectorSpec
	add := func(id, purpose string, status codec.Status, build func(idx uint64, v *vectorSpec)) {
		idx := nextIndex()
		v := vectorSpec{
			ID:         id,
			Purpose:    purpose,
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			WantStatus: status,
		}
		build(idx, &v)
		specs = append(specs, v)
	}
	// returning returns a blob with n bytes of ReturnData and the address
	// they have when the blob is at blobOffset.
	returning := func(idx uint64, n int) (blob []byte, at uint32) {
		sentinel := bytes.Repeat([]byte{0xEE}, n)
		blob = encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, ReturnData: sentinel})
		if c := bytes.Count(blob, sentinel); c != 1 {
			t.Fatalf("the sentinel occurs %d times in the blob, want 1", c)
		}
		return blob, blobOffset + uint32(bytes.Index(blob, sentinel))
	}
	// store is an instruction that writes what value leaves to at.
	store := func(op, align byte, at uint32, value ...[]byte) []byte {
		return cat(constI32(int64(at)), cat(value...), []byte{op, align, 0x00})
	}
	const keyOffset = 4096
	zero := []byte{0x00}

	add("CV-LEN-1", "`storage_len` returns `-1` for an absent key and `0` for a key whose value is empty: `SUCCESS`, and `ReturnData` is the two results, little-endian",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			blob, at := returning(idx, 16)
			length := func(key, n int64) []byte { return cat(constI32(key), constI32(n), []byte{0x10, 0x00}) }
			body := cat(store(0x37, 3, at, length(keyOffset, 7)), store(0x37, 3, at+8, length(keyOffset+7, 5)), returnBlobBody(blobOffset, len(blob)))
			v.Module = buildWasmModule(runModuleSpec([]string{"storage_len"}, 1, zero, body,
				[]dataSeg{{offset: blobOffset, bytes: blob}, {offset: keyOffset, bytes: []byte("missingempty")}}))
			v.ExtraPreState = map[domain.Path][]byte{derive(cid2, []byte("empty")): {}}
		})
	add("CV-READ-8", "`storage_read` into an out buffer of exactly the value's 8 bytes returns 8: `SUCCESS`, and `ReturnData` is the value and the result, little-endian",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			blob, at := returning(idx, 16)
			read := readCallPrefix(keyOffset, 6, at, 8)
			body := cat(store(0x37, 3, at+8, read), returnBlobBody(blobOffset, len(blob)))
			v.Module = buildWasmModule(runModuleSpec([]string{"storage_read"}, 1, zero, body,
				[]dataSeg{{offset: blobOffset, bytes: blob}, {offset: keyOffset, bytes: []byte("value8")}}))
			v.ExtraPreState = map[domain.Path][]byte{derive(cid2, []byte("value8")): {1, 2, 3, 4, 5, 6, 7, 8}}
		})
	add("CV-FRAME-4", "`run` is called with 0 and the length of the frame: `SUCCESS`, and `ReturnData` is its two parameters, little-endian",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			blob, at := returning(idx, 8)
			v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, Payload: []byte{0xCA, 0xFE, 0x01}}
			v.Module = blobModuleBody(blob, cat(store(0x36, 2, at, []byte{0x20, 0x00}), store(0x36, 2, at+4, []byte{0x20, 0x01}), returnBlobBody(blobOffset, len(blob))))
		})
	add("CV-RTL-BLOB-4", "`run` returns `0`, a blob of no bytes: it is not negative, so this is no `REVERT`, and it does not decode, so `RUNTIME_FAULT` at the metered gas",
		codec.StatusRuntimeFault, func(_ uint64, v *vectorSpec) {
			v.Module = buildWasmModule(runModuleSpec(nil, 1, zero, []byte{0x42, 0x00, 0x0B}, nil))
		})
	add("CV-GAS-LAST-4", "`unreachable` whose charge takes the last unit of the `plasma_limit`: `RUNTIME_FAULT`, not `OUT_OF_GAS`, because the gas counter is 0 and not negative",
		codec.StatusRuntimeFault, func(_ uint64, v *vectorSpec) {
			v.Module = buildWasmModule(runModuleSpec(nil, 1, zero, []byte{0x00, 0x0B}, nil))
			v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCostOf(t, v.Module) + module.InitialMemoryCost(1) + costOf(t, 0x00)}
		})
	add("CV-GLOBALS-1", "a contract with three globals sets the last to 5 and returns the last and the first: `SUCCESS`, `ReturnData` is 5 and 0, and the load charge has `instantiate.per_global` for each of the three",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			blob, at := returning(idx, 8)
			spec := runModuleSpec(nil, 1, zero, cat(constI32(5), []byte{0x24, 0x02},
				store(0x36, 2, at, []byte{0x23, 0x02}), store(0x36, 2, at+4, []byte{0x23, 0x00}), returnBlobBody(blobOffset, len(blob))),
				[]dataSeg{{offset: blobOffset, bytes: blob}})
			spec.Globals = 3
			v.Module = buildWasmModule(spec)
		})
	add("CV-OPCODES-1", "a contract with one function for each opcode of the gas table calls all of them but the one of `unreachable`: `SUCCESS`, and `ReturnData` is what each returns, a little-endian `u64`",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			cases := opcodeCases()
			blob, at := returning(idx, 8*(len(cases)-1))
			v.Module = opcodeModule(cases, blob, at)
		})
	add("CV-CUSTODY-12", "a withdrawal of 1 from a balance of 2^255 leaves 2^255 - 1: the borrow crosses all 32 bytes",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			v.Module = blobModule(encodeEffects(t, codec.ContractEffects{
				Version:          codec.ExecutionResultVersion,
				GlobalInputIndex: idx,
				Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 1)},
			}))
			v.ExtraPreState = seedCustody(t, cid2, nil, map[codec.AssetID]*big.Int{testAsset(): new(big.Int).Lsh(big.NewInt(1), 255)})
			v.WithdrawalCaps = capTable{testAsset(): u256(1)}
		})

	// longKey is a contract that returns what storage_len gives for a key
	// of n bytes "k".
	longKey := func(n int) func(idx uint64, v *vectorSpec) {
		return func(idx uint64, v *vectorSpec) {
			blob, at := returning(idx, 8)
			body := cat(store(0x37, 3, at, constI32(keyOffset), constI32(int64(n)), []byte{0x10, 0x00}), returnBlobBody(blobOffset, len(blob)))
			v.Module = buildWasmModule(runModuleSpec([]string{"storage_len"}, 1, zero, body,
				[]dataSeg{{offset: blobOffset, bytes: blob}, {offset: keyOffset, bytes: bytes.Repeat([]byte("k"), n)}}))
			v.ExtraPreState = map[domain.Path][]byte{derive(cid2, bytes.Repeat([]byte("k"), n)): {1, 2, 3, 4, 5}}
		}
	}
	add("CV-LEN-2", "`storage_len` takes a key of exactly `MaxStateKeySize` (32) bytes: `SUCCESS`, and `ReturnData` is the value's length, 5",
		codec.StatusSuccess, longKey(codec.MaxStateKeySize))
	add("CV-LEN-3", "`storage_len` traps on a key of 33 bytes: `RUNTIME_FAULT` at the metered gas with the base charge, and the key is not witnessed",
		codec.StatusRuntimeFault, longKey(codec.MaxStateKeySize+1))

	return specs
}

// boundaryVectors returns the vectors for the last value each bound
// admits, and for a kind-8 call whose bytes are not the ones it
// declares, drawing their indices from nextIndex.
func boundaryVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	var specs []vectorSpec
	add := func(id, purpose string, status codec.Status, build func(idx uint64, v *vectorSpec)) {
		idx := nextIndex()
		v := vectorSpec{
			ID:         id,
			Purpose:    purpose,
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			WantStatus: status,
		}
		build(idx, &v)
		specs = append(specs, v)
	}
	// metered is what a one-page module pays before step 6: ops are the
	// opcodes its run executes and n is the length of the blob it returns.
	metered := func(mod []byte, n int, ops ...byte) uint64 {
		return loadCostOf(t, mod) + module.InitialMemoryCost(1) + costOf(t, ops...) + module.ResultBlobCost(n)
	}

	add("CV-RTL-BLOB-3", "a blob of exactly `MaxResultBlob` (65,536) bytes passes step 0: its bytes are zero, so it does not decode and the status is `RUNTIME_FAULT`, not `RESULT_TOO_LARGE`, with the result-blob charge paid",
		codec.StatusRuntimeFault, func(_ uint64, v *vectorSpec) {
			v.Module = buildWasmModule(runModuleSpec(nil, 2, []byte{0x00}, returnBlobBody(blobOffset, MaxResultBlob), nil))
		})
	add("CV-RTL-RETURN-2", "`ReturnData` of exactly `max_return_data` (4,096) bytes is `SUCCESS`",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			v.Module = blobModule(encodeEffects(t, codec.ContractEffects{
				Version:          codec.ExecutionResultVersion,
				GlobalInputIndex: idx,
				ReturnData:       bytes.Repeat([]byte{0xAB}, codec.MaxReturnData),
			}))
		})
	add("CV-RTL-RESULT-2", "the call of `CV-RTL-RESULT-1` without its deposit: the `ExecutionResult` has exactly `max_execution_result` (32,768) bytes, so `SUCCESS`",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			k2Len := int(codec.Phase1RuntimeConfig().MaxExecutionResult) - 122 - 36 - codec.MaxStateValueSize - 36 - (36 + 16)
			v.Module = blobModule(encodeEffects(t, codec.ContractEffects{
				Version:          codec.ExecutionResultVersion,
				GlobalInputIndex: idx,
				StateDiff: []codec.LocalStateDiffEntry{
					{LocalKey: []byte("k1"), Value: make([]byte, codec.MaxStateValueSize)},
					{LocalKey: []byte("k2"), Value: make([]byte, k2Len)},
				},
			}))
			v.ExtraPreState = seeded()
		})

	// The withdrawal of 2^256 - 1 - deposit + over units beside the refund
	// of the whole deposit, from a balance and under a cap that cover it.
	maxU256 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	besideRefund := func(over int64) func(idx uint64, v *vectorSpec) {
		return func(idx uint64, v *vectorSpec) {
			amount := new(big.Int).Add(maxU256, big.NewInt(over-1000))
			blob := encodeEffects(t, codec.ContractEffects{
				Version:          codec.ExecutionResultVersion,
				GlobalInputIndex: idx,
				Outbox:           []codec.OutboxMessage{wideWithdrawal(idx, 0, testAsset(), u256FromBig(t, amount))},
			})
			v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)}
			v.Module = blobModule(blob)
			v.ExtraPreState = seedCustody(t, cid2, nil, coverBalances(t, blob, testAsset()))
			v.WithdrawalCaps = capTable{testAsset(): u256FromBig(t, maxU256)}
		}
	}
	add("CV-REFUND-1", "a withdrawal of 2^256 - 1001 in the deposit asset and the refund of the whole deposit of 1000 add up to exactly 2^256 - 1, so `SUCCESS`",
		codec.StatusSuccess, besideRefund(0))
	add("CV-REFUND-2", "the call of `CV-REFUND-1` with one unit more: withdrawal and refund add up to 2^256, so step 5a faults, although the balance covers the withdrawal and the cap admits it",
		codec.StatusRuntimeFault, besideRefund(1))

	key, value := []byte("keyA"), []byte{1, 2, 3, 4}
	write := func(idx uint64) []byte {
		return encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: key, Value: value}},
		})
	}
	effects := module.EffectCost(module.Effect{Kind: module.EffectStateDiff, Bytes: len(value)}) + module.EffectCost(module.Effect{Kind: module.EffectReturnData})
	add("CV-GAS-LAST-1", "a write that leaves the storage quota as it is, under a `plasma_limit` that pays every charge up to step 6 and leaves nothing: `SUCCESS`, `gas_used` equal to `plasma_limit`",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			blob := write(idx)
			v.Module = blobModule(blob)
			v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: metered(v.Module, len(blob), 0x42, 0x0B) + effects + module.WitnessKeyCost()}
			v.ExtraPreState = seedQuota(cid2, map[domain.Path][]byte{derive(cid2, key): {5, 6, 7, 8}}, vectorQuota)
		})
	add("CV-GAS-LAST-2", "a write of a new key, under a `plasma_limit` that pays every charge up to the quota key's at step 6a and leaves nothing: `SUCCESS`, `gas_used` equal to `plasma_limit`",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			blob := write(idx)
			v.Module = blobModule(blob)
			v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: metered(v.Module, len(blob), 0x42, 0x0B) + effects + 2*module.WitnessKeyCost()}
			v.ExtraPreState = seeded()
		})
	add("CV-GAS-LAST-3", "`abort(7)` whose charge takes the last unit of the `plasma_limit`: `REVERT` with `abort_code` 7, not `OUT_OF_GAS`",
		codec.StatusRevert, func(_ uint64, v *vectorSpec) {
			v.Module = buildWasmModule(runModuleSpec([]string{"abort"}, 1, []byte{0x00}, abortCallBody(7, 0, 0), nil))
			v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: metered(v.Module, 0, 0x41, 0x41, 0x41, 0x10, 0x42, 0x0B) + module.HostCost(module.HostAbort, 0)}
		})
	add("CV-GAS-LIMIT-1", "a `plasma_limit` of exactly `max_input_gas` (100,000,000) is admitted: `SUCCESS`",
		codec.StatusSuccess, func(idx uint64, v *vectorSpec) {
			v.Module = blobModule(segBlob(t, idx))
			v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: codec.Phase1RuntimeConfig().MaxInputGas}
		})

	mismatch := func(edit func(args *codec.ChunkedInputFinalizeArgs)) func(idx uint64, v *vectorSpec) {
		return func(idx uint64, v *vectorSpec) {
			ctx, args := chunkedInput(v.Ctx, cid2, []byte{0xCA, 0xFE})
			edit(&args)
			v.Ctx, v.Args = ctx, args
			v.Module = blobModule(segBlob(t, idx))
		}
	}
	add("CV-CHUNKED-CALL-2", "a kind-8 call whose assembled bytes are one fewer than its `total_size`: `VALIDATION_FAILED` at `gas_used` 0, the contract does not run, and `code_hash` is the contract's",
		codec.StatusValidationFailed, mismatch(func(args *codec.ChunkedInputFinalizeArgs) { args.TotalSize++ }))
	add("CV-CHUNKED-CALL-3", "a kind-8 call whose assembled bytes do not hash to its `payload_hash`: the same outcome as `CV-CHUNKED-CALL-2`",
		codec.StatusValidationFailed, mismatch(func(args *codec.ChunkedInputFinalizeArgs) { args.PayloadHash = repeatedHash(0x77) }))

	return specs
}

// witnessFormVectors returns the vectors for the length-and-hash
// witness form, drawing their indices from nextIndex.
func witnessFormVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	var specs []vectorSpec

	keyA := []byte("keyA")
	keyD := []byte("keyD")
	const (
		keyAOffset     = 1024
		formBlobOffset = 1056
		witnessOutPtr  = 2048
	)
	pathA := derive(cid2, keyA)
	pathD := derive(cid2, keyD)
	valueA := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	valueD := []byte{1, 2, 3, 4}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: keyD, Value: []byte{4, 3, 2, 1}}},
		})
		body := []byte{0x41}
		body = appendVarS64(body, keyAOffset)
		body = append(body, 0x41)
		body = appendVarS64(body, int64(len(keyA)))
		body = append(body, 0x10, 0x00, 0x1A) // storage_len(A); drop
		body = append(body, returnBlobBody(formBlobOffset, len(blob))...)
		mod := buildWasmModule(runModuleSpec([]string{"storage_len"}, 1, []byte{0x00}, body,
			[]dataSeg{{offset: keyAOffset, bytes: keyA}, {offset: formBlobOffset, bytes: blob}}))
		specs = append(specs, vectorSpec{
			ID:            "CV-WITNESS-2",
			Purpose:       "`storage_len` of a present A and a `StateDiff` overwriting a present D that the run never reads (only the quota step takes its length), with no net growth: `SUCCESS`; A and D take the length-and-hash witness form 2, the two code-hash keys form 1, and the quota key is not in `witness_keys`",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid2,
			Module:        mod,
			ExtraPreState: seedQuota(cid2, map[domain.Path][]byte{pathA: valueA, pathD: valueD}, vectorQuota),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		var body []byte
		i32 := func(v int64) {
			body = append(body, 0x41)
			body = appendVarS64(body, v)
		}
		i32(keyAOffset)
		i32(int64(len(keyA)))
		i32(witnessOutPtr)
		i32(32)
		body = append(body, 0x10, 0x00, 0x1A) // storage_read; drop
		body = append(body, returnBlobBody(formBlobOffset, len(blob))...)
		mod := buildWasmModule(runModuleSpec([]string{"storage_read"}, 1, []byte{0x00}, body,
			[]dataSeg{{offset: keyAOffset, bytes: keyA}, {offset: formBlobOffset, bytes: blob}}))
		valueCharge := module.HostCost(module.HostStorageRead, len(valueA)) - module.HostCost(module.HostStorageRead, 0)
		if valueCharge == 0 {
			t.Fatalf("CV-WITNESS-OOG-2: the storage_read value charge for %d bytes is 0", len(valueA))
		}
		specs = append(specs, vectorSpec{
			ID:            "CV-WITNESS-OOG-2",
			Purpose:       "a `storage_read` of a present A whose base and witness charges are paid but whose value charge is one gas short: `OUT_OF_GAS`; A was looked up but never read, so `witness_keys` holds A in form 2 beside the two code-hash keys",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCostOf(t, mod) + module.InitialMemoryCost(1) + costOf(t, 0x41, 0x41, 0x41, 0x41, 0x10, 0x1A, 0x42, 0x0B) + module.HostCost(module.HostStorageRead, 0) + module.WitnessKeyCost() + valueCharge - 1},
			ContractID:    cid2,
			Module:        mod,
			ExtraPreState: seedQuota(cid2, map[domain.Path][]byte{pathA: valueA}, vectorQuota),
			WantStatus:    codec.StatusOutOfGas,
		})
	}

	return specs
}

// chargeVectors returns the vectors for the per-input load charge, the result-blob charge and
// the per-key witness charge, drawing their indices from nextIndex.
func chargeVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	var specs []vectorSpec

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		mod := blobModule(blob)
		specs = append(specs, vectorSpec{
			ID:         "CV-PRELOAD-OOG-1",
			Purpose:    "a plasma_limit one short of the per-input load charge: `OUT_OF_GAS` at the whole plasma_limit before the module loads; the witness set is only the two keys the runtime reads on every call, which the load charge prices",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCostOf(t, mod) - 1},
			ContractID: cid2,
			Module:     mod,
			WantStatus: codec.StatusOutOfGas,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			ReturnData:       []byte{0x01},
		})
		mod := blobModule(blob)
		specs = append(specs, vectorSpec{
			ID:         "CV-BLOB-OOG-1",
			Purpose:    "a plasma_limit one short of the result-blob charge for the returned blob: `OUT_OF_GAS`, and the blob is never decoded",
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCostOf(t, mod) + module.InitialMemoryCost(1) + costOf(t, 0x42, 0x0B) + module.ResultBlobCost(len(blob)) - 1},
			ContractID: cid2,
			Module:     mod,
			WantStatus: codec.StatusOutOfGas,
		})
	}

	keyA, keyB := []byte("keyA"), []byte("keyB")
	const (
		keyAOffset        = 1024
		keyBOffset        = 1040
		witnessBlobOffset = 1056
		witnessOutPtr     = 2048
	)
	pathA := derive(cid2, keyA)
	valueA := []byte{1, 2, 3, 4, 5, 6, 7, 8}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff: []codec.LocalStateDiffEntry{
				{LocalKey: keyA, Value: []byte{9, 9, 9, 9, 9, 9, 9, 9}},
				{LocalKey: []byte("keyC"), Value: []byte{7, 7, 7, 7}},
			},
		})
		var body []byte
		i32 := func(v int64) {
			body = append(body, 0x41)
			body = appendVarS64(body, v)
		}
		i32(keyAOffset)
		i32(int64(len(keyA)))
		body = append(body, 0x10, 0x00, 0x1A) // storage_len(A); drop
		for _, k := range []struct {
			off int64
			key []byte
		}{{keyAOffset, keyA}, {keyBOffset, keyB}} {
			i32(k.off)
			i32(int64(len(k.key)))
			i32(witnessOutPtr)
			i32(32)
			body = append(body, 0x10, 0x01, 0x1A) // storage_read; drop
		}
		body = append(body, returnBlobBody(witnessBlobOffset, len(blob))...)
		mod := buildWasmModule(runModuleSpec([]string{"storage_len", "storage_read"}, 1, []byte{0x00}, body,
			[]dataSeg{{offset: keyAOffset, bytes: keyA}, {offset: keyBOffset, bytes: keyB}, {offset: witnessBlobOffset, bytes: blob}}))
		specs = append(specs, vectorSpec{
			ID:            "CV-WITNESS-1",
			Purpose:       "storage_len and storage_read of A, storage_read of an absent B, then a StateDiff overwriting A and creating C that the run never read: `SUCCESS`, with one witness charge for each of A, B and C, one for the quota key the net growth makes the runtime read, and two inside the load charge for the code-hash keys: six in all, matching the six keys in `witness_keys`",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID:    cid2,
			Module:        mod,
			ExtraPreState: seedQuota(cid2, map[domain.Path][]byte{pathA: valueA}, vectorQuota),
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		body := []byte{0x41}
		body = appendVarS64(body, keyAOffset)
		body = append(body, 0x41)
		body = appendVarS64(body, int64(len(keyA)))
		body = append(body, 0x10, 0x00, 0x1A) // storage_len(A); drop
		body = append(body, returnBlobBody(witnessBlobOffset, len(blob))...)
		mod := buildWasmModule(runModuleSpec([]string{"storage_len"}, 1, []byte{0x00}, body,
			[]dataSeg{{offset: keyAOffset, bytes: keyA}, {offset: witnessBlobOffset, bytes: blob}}))
		specs = append(specs, vectorSpec{
			ID:            "CV-WITNESS-OOG-1",
			Purpose:       "a storage_len whose host base charge is affordable but whose witness charge is one gas short: `OUT_OF_GAS`, the state is never read, and `witness_keys` holds only the two keys the runtime reads on every call",
			Shape:         "call",
			BatchID:       2,
			Ctx:           stdCtx(idx),
			Args:          codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCostOf(t, mod) + module.InitialMemoryCost(1) + costOf(t, 0x41, 0x41, 0x10, 0x1A, 0x42, 0x0B) + module.HostCost(module.HostStorageLen, 0) + module.WitnessKeyCost() - 1},
			ContractID:    cid2,
			Module:        mod,
			ExtraPreState: seedQuota(cid2, map[domain.Path][]byte{pathA: valueA}, vectorQuota),
			WantStatus:    codec.StatusOutOfGas,
		})
	}

	return specs
}

// abortCallBody returns i32.const code; i32.const ptr; i32.const dataLen; call 0 (abort);
// i64.const 0; end.
func abortCallBody(code, ptr, dataLen int32) []byte {
	b := []byte{0x41}
	b = appendVarS64(b, int64(code))
	b = append(b, 0x41)
	b = appendVarS64(b, int64(ptr))
	b = append(b, 0x41)
	b = appendVarS64(b, int64(dataLen))
	return append(b, 0x10, 0x00, 0x42, 0x00, 0x0B)
}

// revertPattern returns n bytes with b[i] = byte(i).
func revertPattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

// abortVectors returns the env.abort revert-data vectors, drawing their indices from nextIndex.
func abortVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	abortModule := func(body []byte, data []dataSeg) []byte {
		return buildWasmModule(runModuleSpec([]string{"abort"}, 1, []byte{0x00}, body, data))
	}
	atBlob := func(b []byte) []dataSeg { return []dataSeg{{offset: blobOffset, bytes: b}} }
	callArgs := codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit}
	spec := func(id, purpose string, mod []byte, args codec.InputArgs, caps capTable, want codec.Status) vectorSpec {
		return vectorSpec{
			ID:             id,
			Purpose:        purpose,
			Shape:          "call",
			BatchID:        2,
			Ctx:            stdCtx(nextIndex()),
			Args:           args,
			ContractID:     cid2,
			Module:         mod,
			WithdrawalCaps: caps,
			WantStatus:     want,
		}
	}

	exhausted := callArgs
	exhausted.PlasmaLimit = loadCostOf(t, abortModule(abortCallBody(7, blobOffset, 64), atBlob(revertPattern(64)))) + module.InitialMemoryCost(1) + costOf(t, 0x41, 0x41, 0x41, 0x10, 0x42, 0x0B) + module.HostCost(module.HostAbort, 64) - 1
	payable := callArgs
	payable.DepositAsset = testAsset()
	payable.DepositAmount = u256(1000)
	payable.Payload = []byte{0xCA, 0xFE}

	revert40 := abortModule(abortCallBody(7, blobOffset, 40), atBlob(revertPattern(40)))
	return []vectorSpec{
		spec("CV-ABORT-1", "abort(7) with 40 bytes of revert data: REVERT, abort_code 7, return_hash = SHA3-256 of the revert data",
			revert40, callArgs, nil, codec.StatusRevert),
		spec("CV-ABORT-2", "abort with data_len 0 and data_ptr 0xFFFFFFFF: REVERT with empty revert data and a zero return_hash; the pointer is never read",
			abortModule(abortCallBody(7, -1, 0), nil), callArgs, nil, codec.StatusRevert),
		spec("CV-ABORT-3", "data_len = MaxReturnData is accepted: REVERT carrying all of it",
			abortModule(abortCallBody(7, blobOffset, codec.MaxReturnData), atBlob(revertPattern(codec.MaxReturnData))), callArgs, nil, codec.StatusRevert),
		spec("CV-ABORT-4", "data_len = MaxReturnData + 1 over a range outside memory: RESULT_TOO_LARGE, not RUNTIME_FAULT, so memory is not read",
			abortModule(abortCallBody(7, -16, codec.MaxReturnData+1), nil), callArgs, nil, codec.StatusResultTooLarge),
		spec("CV-ABORT-5", "a revert-data range crossing the end of memory traps: RUNTIME_FAULT at the metered gas, including abort's charge",
			abortModule(abortCallBody(7, 65520, 32), nil), callArgs, nil, codec.StatusRuntimeFault),
		spec("CV-ABORT-6", "abort's data charge is unaffordable though its base is not: OUT_OF_GAS",
			abortModule(abortCallBody(7, blobOffset, 64), atBlob(revertPattern(64))), exhausted, nil, codec.StatusOutOfGas),
		spec("EXEC-DEP-11", "a payable CallL2 that aborts with revert data: REVERT, and the full deposit refund sits beside the revert data",
			revert40, payable, capsOfOne(), codec.StatusRevert),
	}
}

// assetsTestAssetDistinct returns a valid AssetID distinct from testAsset() for every b in
// [1,17]: only the trailing byte varies, and testAsset() sets bytes within
// [32-ZenonTokenStandardSize:32) to a fixed non-trailing-byte-1..17 pattern.
func assetsTestAssetDistinct(b byte) codec.AssetID {
	var a codec.AssetID
	a[31] = b
	return a
}

// assetsTestAssetRange returns assetsTestAssetDistinct(b) for b from lo to hi inclusive.
func assetsTestAssetRange(lo, hi byte) []codec.AssetID {
	var out []codec.AssetID
	for b := lo; b <= hi; b++ {
		out = append(out, assetsTestAssetDistinct(b))
	}
	return out
}

// capsOf returns a capTable giving every asset in assets the cap capValue.
func capsOf(capValue uint64, assets ...codec.AssetID) capTable {
	out := make(capTable, len(assets))
	for _, a := range assets {
		out[a] = u256(capValue)
	}
	return out
}

// unsupportedVector returns EXEC-UNSUP-1's vectorSpec: input_kind 9 is
// outside the implemented set {0..8}, so DecodeInput returns
// Input{Unsupported: true} and Apply commits UNSUPPORTED_OPERATION.
func unsupportedVector() vectorSpec {
	return vectorSpec{
		ID:      "EXEC-UNSUP-1",
		Purpose: "an unrecognized input_kind is refused deterministically as UNSUPPORTED_OPERATION",
		Shape:   "unsupported_kind",
		BatchID: 3,
		Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(),
			GlobalInputIndex: 3000,
			MomentumHeight:   1000,
			MomentumTime:     1700000000,
			MomentumHash:     momentumHashAt(1000),
			L1Sender:         repeatedAddr(0x01),
		},
		WantStatus: codec.StatusUnsupportedOperation,
	}
}

// growExpectBody is i32.const delta; memory.grow; i32.const want; i32.ne; if; unreachable; end:
// it traps unless memory.grow by delta returns want.
func growExpectBody(delta, want int32) []byte {
	b := []byte{0x41}
	b = appendVarS64(b, int64(delta))
	b = append(b, 0x40, 0x00, 0x41)
	b = appendVarS64(b, int64(want))
	return append(b, 0x47, 0x04, 0x40, 0x00, 0x0B)
}

// constI32 is i32.const v; constI64 is i64.const v.
func constI32(v int64) []byte { return appendVarS64([]byte{0x41}, v) }
func constI64(v int64) []byte { return appendVarS64([]byte{0x42}, v) }

// cat concatenates byte slices into a new slice.
func cat(parts ...[]byte) []byte {
	var b []byte
	for _, p := range parts {
		b = append(b, p...)
	}
	return b
}

// indirectModule is a module whose run (type 0, (i32,i32)->i64) carries body and whose second
// function f (type 1, ()->()) fills table slot 0 of a two-slot table; slot 1 stays
// uninitialized. The one data segment holds blob at blobOffset.
func indirectModule(blob, body []byte) []byte {
	return buildWasmModule(wasmModuleSpec{
		Types: []wasmFuncType{
			{Params: []byte{0x7F, 0x7F}, Results: []byte{0x7E}},
			{},
		},
		Funcs: []wasmFunc{
			{TypeIdx: 0, Locals: []byte{0x00}, Body: body},
			{TypeIdx: 1, Locals: []byte{0x00}, Body: []byte{0x0B}},
		},
		MemoryPages: 1,
		TableMin:    2,
		Elements:    []wasmElem{{Offset: 0, Funcs: []uint32{1}}},
		Exports: []wasmExport{
			{Name: "memory", Kind: 0x02, Index: 0},
			{Name: "run", Kind: 0x00, Index: 0},
		},
		Data: []dataSeg{{offset: blobOffset, bytes: blob}},
	})
}

// moduleVectors returns the trap, r < 0, frame, memory, storage_read, event and deposit-refund
// vectors, drawing their indices from nextIndex.
func moduleVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	var specs []vectorSpec
	zero := []byte{0x00}

	// row returns a call-shape spec for the next index; the caller sets Module and any field
	// beyond the defaults.
	row := func(idx uint64, id, purpose string, status codec.Status) vectorSpec {
		return vectorSpec{
			ID:         id,
			Purpose:    purpose,
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			WantStatus: status,
		}
	}

	trapRows := []struct {
		id, purpose string
		indirect    bool
		code        func() []byte
	}{
		{"CV-TRAP-DIV-1", "integer division by zero (`i32.div_u`) traps: `RUNTIME_FAULT` at the metered gas", false,
			func() []byte { return cat(constI32(1), constI32(0), []byte{0x6E, 0x1A}) }},
		{"CV-TRAP-OVF-1", "`i32.div_s` of `-2^31` by `-1` overflows and traps: `RUNTIME_FAULT` at the metered gas", false,
			func() []byte { return cat(constI32(-2147483648), constI32(-1), []byte{0x6D, 0x1A}) }},
		{"CV-TRAP-MEM-1", "an `i32.load` whose four bytes cross the end of memory traps, though its first three bytes are in bounds: `RUNTIME_FAULT` at the metered gas", false,
			func() []byte { return cat(constI32(65533), []byte{0x28, 0x02, 0x00, 0x1A}) }},
		{"CV-TRAP-TABLE-1", "a `call_indirect` past the end of the table traps: `RUNTIME_FAULT` at the metered gas", true,
			func() []byte { return cat(constI32(2), []byte{0x11, 0x01, 0x00}) }},
		{"CV-TRAP-NULL-1", "a `call_indirect` to an uninitialized table element traps: `RUNTIME_FAULT` at the metered gas", true,
			func() []byte { return cat(constI32(1), []byte{0x11, 0x01, 0x00}) }},
		{"CV-TRAP-SIG-1", "a `call_indirect` whose expected type differs from the function's type traps: `RUNTIME_FAULT` at the metered gas", true,
			func() []byte { return cat(constI32(0), constI32(0), constI32(0), []byte{0x11, 0x00, 0x00, 0x1A}) }},
	}
	for _, tr := range trapRows {
		idx := nextIndex()
		empty := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		body := cat(tr.code(), returnBlobBody(blobOffset, len(empty)))
		v := row(idx, tr.id, tr.purpose, codec.StatusRuntimeFault)
		if tr.indirect {
			v.Module = indirectModule(empty, body)
		} else {
			v.Module = blobModuleBody(empty, body)
		}
		specs = append(specs, v)
	}

	for _, neg := range []struct {
		id, purpose string
		r           int64
	}{
		{"CV-NEG-1", "`run` returns `-7`: `REVERT` with `abort_code` 7, empty revert data and a zero `return_hash`", -7},
		{"CV-NEG-2", "`run` returns `-2^63`: `(-r)` truncated to `i32` is 0, so `REVERT` with `abort_code` 0", math.MinInt64},
	} {
		idx := nextIndex()
		v := row(idx, neg.id, neg.purpose, codec.StatusRevert)
		v.Module = buildWasmModule(runModuleSpec(nil, 1, zero, cat(constI64(neg.r), []byte{0x0B}), nil))
		specs = append(specs, v)
	}

	{
		idx := nextIndex()
		sentinel := bytes.Repeat([]byte{0xEE}, 24)
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, ReturnData: sentinel})
		if n := bytes.Count(blob, sentinel); n != 1 {
			t.Fatalf("CV-FRAME-2: the sentinel occurs %d times in the blob, want 1", n)
		}
		at := uint32(bytes.Index(blob, sentinel))
		body := cat(frameCopy(blobOffset+at, 250, 3), returnBlobBody(blobOffset, len(blob)))
		v := row(idx, "CV-FRAME-2", "the input frame is written after the data segments: a segment over bytes 0 to 265 keeps only its bytes past the 258-byte frame, and memory past the segment is zero", codec.StatusSuccess)
		v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, Payload: []byte{0xCA, 0xFE, 0xBA, 0xBE}}
		v.Module = buildWasmModule(runModuleSpec(nil, 1, zero, body,
			[]dataSeg{{offset: 0, bytes: bytes.Repeat([]byte{0xAA}, 266)}, {offset: blobOffset, bytes: blob}}))
		specs = append(specs, v)
	}

	{
		idx := nextIndex()
		v := row(idx, "CV-FRAME-3", "a module declaring 0 initial pages cannot hold the frame: `RUNTIME_FAULT`, `run` is never called, and `gas_used` is the initial-memory charge, 0", codec.StatusRuntimeFault)
		v.Module = buildWasmModule(runModuleSpec(nil, 0, zero, cat(constI64(0), []byte{0x0B}), nil))
		specs = append(specs, v)
	}

	// growModule is a one-page module whose run executes body, then returns the segBlob.
	growModule := func(idx uint64, max uint32, body ...[]byte) []byte {
		blob := segBlob(t, idx)
		spec := runModuleSpec(nil, 1, zero, cat(cat(body...), returnBlobBody(blobOffset, len(blob))), []dataSeg{{offset: blobOffset, bytes: blob}})
		spec.MemoryMax = max
		return buildWasmModule(spec)
	}
	{
		idx := nextIndex()
		v := row(idx, "CV-GROW-2", "a module declaring a memory maximum of 1 page: `memory.grow` by 1 returns `-1` and pays no per-page surcharge", codec.StatusSuccess)
		v.Module = growModule(idx, 1, growExpectBody(1, -1))
		specs = append(specs, v)
	}
	{
		idx := nextIndex()
		v := row(idx, "CV-GROW-3", "a module declaring no memory maximum grows from 1 page to exactly `MaxMemory` (64 pages), and one more page returns `-1`", codec.StatusSuccess)
		v.Module = growModule(idx, 0, growExpectBody(63, 1), growExpectBody(1, -1))
		specs = append(specs, v)
	}
	{
		idx := nextIndex()
		v := row(idx, "CV-GROW-4", "a module declaring a memory maximum of 65 pages is capped at `MaxMemory`: it grows to 64 pages, and one more page returns `-1`", codec.StatusSuccess)
		v.Module = growModule(idx, 65, growExpectBody(63, 1), growExpectBody(1, -1))
		specs = append(specs, v)
	}
	{
		idx := nextIndex()
		v := row(idx, "CV-GROW-5", "a module declaring a memory maximum of 2 pages grows to exactly 2: `memory.grow` returns the old size 1, and `memory.size` is then 2", codec.StatusSuccess)
		sizeIs2 := cat([]byte{0x3F, 0x00}, constI32(2), []byte{0x47, 0x04, 0x40, 0x00, 0x0B})
		v.Module = growModule(idx, 2, growExpectBody(1, 1), sizeIs2)
		specs = append(specs, v)
	}

	// readRow is a storage_read module whose body is hostResultGuardBody-shaped; data holds the
	// key at 1024 and the blob at 1032.
	readRow := func(idx uint64, id, purpose string, key string, blob, body []byte, status codec.Status, preState map[domain.Path][]byte) vectorSpec {
		v := row(idx, id, purpose, status)
		v.Module = buildWasmModule(runModuleSpec([]string{"storage_read"}, 1, zero, body,
			[]dataSeg{{offset: 1024, bytes: []byte(key)}, {offset: 1032, bytes: blob}}))
		v.ExtraPreState = preState
		return v
	}
	value8 := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	pre8 := func() map[domain.Path][]byte { return map[domain.Path][]byte{derive(cid2, []byte("value8")): value8} }
	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		specs = append(specs, readRow(idx, "CV-READ-3", "`storage_read` of an absent key returns `-1` though its out buffer crosses the end of memory: the absent check precedes the out-buffer check",
			"missing", blob, hostResultGuardBody(1024, 7, 65532, 8, -1, 1032, len(blob)), codec.StatusSuccess, nil))
	}
	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		specs = append(specs, readRow(idx, "CV-READ-4", "`storage_read` returns `-2` when `out_len` is below the value's length, though its out buffer crosses the end of memory: that path never checks the buffer",
			"value8", blob, hostResultGuardBody(1024, 6, 65534, 4, -2, 1032, len(blob)), codec.StatusSuccess, pre8()))
	}
	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		specs = append(specs, readRow(idx, "CV-READ-5", "`storage_read` traps when its out buffer crosses the end of memory, though the value's 8 bytes at `out_ptr` would fit: `RUNTIME_FAULT` at the metered gas, including the read charge",
			"value8", blob, hostResultGuardBody(1024, 6, 65528, 16, 8, 1032, len(blob)), codec.StatusRuntimeFault, pre8()))
	}
	{
		idx := nextIndex()
		sentinel := bytes.Repeat([]byte{0xEE}, 16)
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, ReturnData: sentinel})
		if n := bytes.Count(blob, sentinel); n != 1 {
			t.Fatalf("CV-READ-6: the sentinel occurs %d times in the blob, want 1", n)
		}
		at := uint32(bytes.Index(blob, sentinel))
		specs = append(specs, readRow(idx, "CV-READ-6", "`storage_read` into a 16-byte out buffer writes exactly the value's 8 bytes at `out_ptr` and returns 8: the buffer's other 8 bytes keep their contents",
			"value8", blob, hostResultGuardBody(1024, 6, 1032+at, 16, 8, 1032, len(blob)), codec.StatusSuccess, pre8()))
	}
	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		specs = append(specs, readRow(idx, "CV-READ-7", "`storage_read` traps when its key range crosses the end of memory, though the key is absent: `RUNTIME_FAULT` at the metered gas, because the key-range check precedes the absent check",
			"missing", blob, hostResultGuardBody(65532, 8, 2048, 8, -1, 1032, len(blob)), codec.StatusRuntimeFault, nil))
	}

	{
		idx := nextIndex()
		var events []codec.Event
		for i := 0; i < 3; i++ {
			events = append(events, codec.Event{
				ContractID: cid2,
				InputIndex: idx,
				EventIndex: uint32(i),
				Topics:     []types.Hash{repeatedHash(byte(0xA1 + i))},
				Data:       []byte{'e', byte('0' + i)},
			})
		}
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, Events: events})
		v := row(idx, "CV-EVENTS-1", "three distinct events: `SUCCESS`, the result lists them in `event_index` order, and the per-input `event_root` promotes the odd third leaf unchanged", codec.StatusSuccess)
		v.Module = blobModule(blob)
		specs = append(specs, v)
	}

	{
		idx := nextIndex()
		empty := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx})
		v := row(idx, "EXEC-DEP-12", "a `Deposit` of 1000 whose contract claims 0 and emits nothing: `SUCCESS`, and the full refund is the only outbox message, at `outbox_index` 0", codec.StatusSuccess)
		v.Args = codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)}
		v.Module = blobModule(empty)
		v.WithdrawalCaps = capsOfOne()
		specs = append(specs, v)
	}

	return specs
}

// custodyVectors returns the relayability, custody-ledger and burn vectors, drawing their
// indices from nextIndex.
func custodyVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	var specs []vectorSpec

	// row returns a call-shape spec for the next index; the caller sets Module and any field
	// beyond the defaults.
	row := func(idx uint64, id, purpose string, status codec.Status) vectorSpec {
		return vectorSpec{
			ID:         id,
			Purpose:    purpose,
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			WantStatus: status,
		}
	}

	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			Outbox: []codec.OutboxMessage{{
				SourceContract: cid2, InputIndex: idx, OutboxIndex: 0,
				Target: codec.L1Withdrawal{RecipientL1: repeatedAddr(0x01), Asset: testAsset(), Amount: u256(1)},
			}},
		})
		v := row(idx, "CV-RELAY-2", "a withdrawal of 1 to a recipient in the embedded-contract address class is not relayable: RUNTIME_FAULT at step 2 with the full deposit refunded", codec.StatusRuntimeFault)
		v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)}
		v.Module = blobModule(blob)
		v.ExtraPreState = seedCustody(t, cid2, nil, coverBalances(t, blob, testAsset()))
		v.WithdrawalCaps = capsOfOne()
		specs = append(specs, v)
	}

	// --- the custody ledger: CV-CUSTODY-1..6 and 9..11. Withdrawals go to repeatedAddr(0xCC)
	// through withdrawal, and the caps never bind. A is testAsset(); the two-asset rows use
	// lo = assetsTestAssetDistinct(1) and hi = assetsTestAssetDistinct(2), so lo sorts below hi.

	lo, hi := assetsTestAssetDistinct(1), assetsTestAssetDistinct(2)
	balances := func(pairs ...any) map[codec.AssetID]*big.Int {
		out := map[codec.AssetID]*big.Int{}
		for i := 0; i < len(pairs); i += 2 {
			out[pairs[i].(codec.AssetID)] = big.NewInt(int64(pairs[i+1].(int)))
		}
		return out
	}
	custodyVector := func(id, purpose string, status codec.Status, args codec.InputArgs, pre map[domain.Path][]byte, caps capTable, effects func(idx uint64) codec.ContractEffects) {
		idx := nextIndex()
		v := row(idx, id, purpose, status)
		v.Args = args
		v.Module = blobModule(encodeEffects(t, effects(idx)))
		v.ExtraPreState = pre
		v.WithdrawalCaps = caps
		specs = append(specs, v)
	}
	callArgs := func(asset codec.AssetID, deposit uint64) codec.CallL2Args {
		a := codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit}
		if deposit != 0 {
			a.DepositAsset, a.DepositAmount = asset, u256(deposit)
		}
		return a
	}
	// at rebuilds a message for the vector's own input index, which nextIndex fixes only when
	// custodyVector runs.
	at := func(i uint32, asset codec.AssetID, amount uint64) func(idx uint64) codec.OutboxMessage {
		return func(idx uint64) codec.OutboxMessage { return withdrawal(idx, i, asset, amount) }
	}
	effectsOf := func(claim uint64, ms ...func(idx uint64) codec.OutboxMessage) func(idx uint64) codec.ContractEffects {
		return func(idx uint64) codec.ContractEffects {
			var outbox []codec.OutboxMessage
			for _, m := range ms {
				outbox = append(outbox, m(idx))
			}
			return codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, Outbox: outbox, ClaimedDeposit: u256(claim)}
		}
	}

	custodyVector("CV-CUSTODY-1",
		"a Deposit of 1000 in an asset the contract already holds 100 of, claiming 600 with no messages and no quota leaf: SUCCESS, the custody balance is credited to 700 and is the only StateDiff entry, and the refund of 400 is the only outbox message",
		codec.StatusSuccess,
		codec.DepositArgs{TargetContract: cid2, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
		seedCustody(t, cid2, nil, balances(testAsset(), 100)), capsOfOne(), effectsOf(600))
	custodyVector("CV-CUSTODY-2",
		"a withdrawal of 400 from a custody balance of 1000: SUCCESS, the balance is debited to 600",
		codec.StatusSuccess, callArgs(testAsset(), 0),
		seedCustody(t, cid2, nil, balances(testAsset(), 1000)), capsOfOne(),
		effectsOf(0, at(0, testAsset(), 400)))
	custodyVector("CV-CUSTODY-3",
		"500 deposited and claimed on top of a custody balance of 100, then a withdrawal of 600: SUCCESS, the balance falls to 0 and its leaf is deleted, with no refund",
		codec.StatusSuccess, callArgs(testAsset(), 500),
		seedCustody(t, cid2, nil, balances(testAsset(), 100)), capsOfOne(),
		effectsOf(500, at(0, testAsset(), 600)))
	custodyVector("CV-CUSTODY-4",
		"as CV-CUSTODY-3 but withdrawing 601, one above the balance plus the claim: RUNTIME_FAULT at the metered gas, the full 500 refunded, and the custody leaf witnessed",
		codec.StatusRuntimeFault, callArgs(testAsset(), 500),
		seedCustody(t, cid2, nil, balances(testAsset(), 100)), capsOfOne(),
		effectsOf(500, at(0, testAsset(), 601)))
	custodyVector("CV-CUSTODY-5",
		"only another contract holds a custody balance of the asset (1000) and the executing contract withdraws 1: RUNTIME_FAULT, the executing contract's custody leaf is witnessed and the other's is not",
		codec.StatusRuntimeFault, callArgs(testAsset(), 0),
		map[domain.Path][]byte{custodyPath(cid1, testAsset()): custodyLeaf(t, big.NewInt(1000))}, capsOfOne(),
		effectsOf(0, at(0, testAsset(), 1)))
	custodyVector("CV-CUSTODY-6",
		"a claim of 400 with a withdrawal of 400 from an empty custody balance, 1000 deposited: SUCCESS, the balance stays 0 so StateDiff holds no custody entry, the leaf is still witnessed, and the refund of 600 follows the withdrawal at outbox_index 1",
		codec.StatusSuccess, callArgs(testAsset(), 1000),
		nil, capsOfOne(),
		effectsOf(400, at(0, testAsset(), 400)))
	custodyVector("CV-CUSTODY-9",
		"custody balances of 10 in two assets and withdrawals of 11 in the lower asset and 1 in the other: RUNTIME_FAULT, and both custody leaves are witnessed, because step 4a reads every leaf before it checks any",
		codec.StatusRuntimeFault, callArgs(lo, 0),
		seedCustody(t, cid2, nil, balances(lo, 10, hi, 10)), capsOf(1000, lo, hi),
		effectsOf(0, at(0, lo, 11), at(1, hi, 1)))
	custodyVector("CV-CUSTODY-10",
		"no custody balances, 1000 deposited in the lower asset with 600 claimed and a withdrawal of 1 in the other: RUNTIME_FAULT because the claim credits only the deposit asset, both custody leaves are witnessed and the full 1000 is refunded",
		codec.StatusRuntimeFault, callArgs(lo, 1000),
		nil, capsOf(1000, lo, hi),
		effectsOf(600, at(0, hi, 1)))
	{
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: idx,
			StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("c"), Value: []byte{0x01}}},
			Outbox:           []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 101)},
		})
		v := row(idx, "CV-CUSTODY-11",
			"a withdrawal of 101 from a custody balance of 100 at a plasma_limit that leaves nothing for the §10.4 effect charge: RUNTIME_FAULT from step 4a, not OUT_OF_GAS from step 6",
			codec.StatusRuntimeFault)
		v.Args = codec.CallL2Args{TargetContract: cid2, PlasmaLimit: loadCostOf(t, blobModule(blob)) + module.InitialMemoryCost(1) + costOf(t, 0x42, 0x0B) + module.ResultBlobCost(len(blob))}
		v.Module = blobModule(blob)
		v.ExtraPreState = seedCustody(t, cid2, nil, balances(testAsset(), 100))
		v.WithdrawalCaps = capsOfOne()
		specs = append(specs, v)
	}

	// --- burns: CV-RELAY-3, CV-CUSTODY-7 and -8, CV-CAP-13.

	burnVector := func(id, purpose string, status codec.Status, pre map[codec.AssetID]*big.Int, caps capTable, messages func(idx uint64) []codec.OutboxMessage) {
		idx := nextIndex()
		blob := encodeEffects(t, codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: idx, Outbox: messages(idx)})
		v := row(idx, id, purpose, status)
		v.Module = blobModule(blob)
		v.ExtraPreState = seedCustody(t, cid2, nil, pre)
		v.WithdrawalCaps = caps
		specs = append(specs, v)
	}
	burnVector("CV-RELAY-3",
		"a zero-amount contract burn is not relayable: RUNTIME_FAULT at step 2",
		codec.StatusRuntimeFault, nil, capsOfOne(),
		func(idx uint64) []codec.OutboxMessage { return []codec.OutboxMessage{burn(idx, 0, testAsset(), 0)} })
	burnVector("CV-CUSTODY-7",
		"a burn of 300 from a custody balance of 1000: SUCCESS, the burn is kept at its outbox index and the balance is debited to 700",
		codec.StatusSuccess, balances(testAsset(), 1000), capsOfOne(),
		func(idx uint64) []codec.OutboxMessage { return []codec.OutboxMessage{burn(idx, 0, testAsset(), 300)} })
	burnVector("CV-CUSTODY-8",
		"a withdrawal of 600 and a burn of 401 in one asset against a custody balance of 1000 and a cap of 2000: RUNTIME_FAULT from step 4a, because the two debits are summed, and the custody leaf is witnessed",
		codec.StatusRuntimeFault, balances(testAsset(), 1000), capsOf(2000, testAsset()),
		func(idx uint64) []codec.OutboxMessage {
			return []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 600), burn(idx, 1, testAsset(), 401)}
		})
	burnVector("CV-CAP-13",
		"a withdrawal and a burn in one asset count together toward its MaxBatchWithdrawal: 600 and 401 against a cap of 1000 and a custody balance of 2000 is RUNTIME_FAULT from step 5a",
		codec.StatusRuntimeFault, balances(testAsset(), 2000), capsOfOne(),
		func(idx uint64) []codec.OutboxMessage {
			return []codec.OutboxMessage{withdrawal(idx, 0, testAsset(), 600), burn(idx, 1, testAsset(), 401)}
		})

	return specs
}

// stackModule returns the CV-STACK module: run, with runLocals i64
// locals, calls f(31) and returns blob; f(n) holds 24,573 operands,
// each computed at run time, across its call to f(n-1) and stops at
// n = 0. run's frame is runLocals + 3 slots and each of f's 32
// frames is 32,767.
func stackModule(runLocals uint32, blob []byte) []byte {
	runBody := []byte{0x41, 0x1F, 0x10, 0x01} // i32.const 31; call 1 (f)
	runBody = append(runBody, returnBlobBody(blobOffset, len(blob))...)

	fBody := bytes.Repeat([]byte{0x20, 0x00, 0xAD}, 24573) // local.get 0; i64.extend_i32_u
	fBody = append(fBody, []byte{
		0x20, 0x00, // local.get 0
		0x04, 0x40, // if (void)
		0x20, 0x00, // local.get 0
		0x41, 0x01, // i32.const 1
		0x6B,       // i32.sub
		0x10, 0x01, // call 1 (f)
		0x0B,       // end (if)
		0x0C, 0x00, // br 0
		0x0B, // end (function)
	}...)

	return buildWasmModule(wasmModuleSpec{
		Types: []wasmFuncType{
			{Params: []byte{0x7F, 0x7F}, Results: []byte{0x7E}}, // run: (i32,i32) -> i64
			{Params: []byte{0x7F}},                              // f: (i32) -> ()
		},
		Funcs: []wasmFunc{
			{TypeIdx: 0, Locals: localsDecl(runLocals, 0x7E), Body: runBody},
			{TypeIdx: 1, Locals: localsDecl(8191, 0x7E), Body: fBody},
		},
		MemoryPages: 1,
		Exports: []wasmExport{
			{Name: "memory", Kind: 0x02, Index: 0},
			{Name: "run", Kind: 0x00, Index: 0},
		},
		Data: []dataSeg{{offset: blobOffset, bytes: blob}},
	})
}

// stackVectors returns the operand-stack bound vectors, drawing their
// indices from nextIndex.
func stackVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	var specs []vectorSpec
	for _, r := range []struct {
		id        string
		runLocals uint32
		status    codec.Status
		purpose   string
	}{
		{
			id:        "CV-STACK-1",
			runLocals: 29,
			status:    codec.StatusSuccess,
			purpose:   "`run`, a frame of 32 slots, calls `f` 32 frames deep, each frame 32,767 slots with 24,573 computed operands live across its call: the live frames sum to exactly `MaxOperandStackValues` (2^20) slots and the call succeeds",
		},
		{
			id:        "CV-STACK-2",
			runLocals: 30,
			status:    codec.StatusRuntimeFault,
			purpose:   "as `CV-STACK-1` with one more local in `run`: the 32nd frame of `f` would bring the sum to 2^20 + 1 slots, so its entry faults before its entry charge",
		},
	} {
		idx := nextIndex()
		blob := segBlob(t, idx)
		specs = append(specs, vectorSpec{
			ID:         r.id,
			Purpose:    r.purpose,
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     stackModule(r.runLocals, blob),
			WantStatus: r.status,
		})
	}
	return specs
}

// grammarVectors returns the vectors for the one ContractEffects
// grammar, drawing their indices from nextIndex.
func grammarVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	idx := nextIndex()
	blob := encodeEffects(t, codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: idx,
		ReturnData:       append(bytes.Repeat([]byte{0xAB}, 48), make([]byte, 16)...),
	})
	return []vectorSpec{{
		ID:         "CV-ROOTS-2",
		Purpose:    "an honest blob with 64 bytes of `ReturnData` whose last 16 are zero, which also parses as a 9-field `ExecutionResult`, is decoded under the `ContractEffects` grammar alone: `SUCCESS`",
		Shape:      "call",
		BatchID:    2,
		Ctx:        stdCtx(idx),
		Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
		ContractID: cid2,
		Module:     blobModule(blob),
		WantStatus: codec.StatusSuccess,
	}}
}

// gasPathVectors returns the vectors whose gas depends on a loop
// back-edge, a br_table surcharge, an else landing and a call_indirect
// callee's entry charge, drawing their indices from nextIndex.
func gasPathVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	var specs []vectorSpec
	add := func(id, purpose string, build func(blob, body []byte) wasmModuleSpec, body []byte) {
		idx := nextIndex()
		blob := segBlob(t, idx)
		full := append(append([]byte{}, body...), returnBlobBody(blobOffset, len(blob))...)
		specs = append(specs, vectorSpec{
			ID:         id,
			Purpose:    purpose,
			Shape:      "call",
			BatchID:    2,
			Ctx:        stdCtx(idx),
			Args:       codec.CallL2Args{TargetContract: cid2, PlasmaLimit: callPlasmaLimit},
			ContractID: cid2,
			Module:     buildWasmModule(build(blob, full)),
			WantStatus: codec.StatusSuccess,
		})
	}
	plain := func(locals []byte) func(blob, body []byte) wasmModuleSpec {
		return func(blob, body []byte) wasmModuleSpec {
			return runModuleSpec(nil, 1, locals, body, []dataSeg{{offset: blobOffset, bytes: blob}})
		}
	}

	add("CV-SEG-LOOP-1", "a loop whose `br_if` back-edge is taken twice charges the loop body's segment three times; with `run`'s one declared local, the executed path costs 26 gas of opcode and entry charges",
		plain(localsDecl(1, 0x7F)),
		[]byte{0x41, 0x03, 0x21, 0x02, 0x03, 0x40, 0x20, 0x02, 0x41, 0x01, 0x6B, 0x22, 0x02, 0x0D, 0x00, 0x0B})
	add("CV-SEG-BRTABLE-1", "a `br_table` with two labels and a default, branching to the middle block, costs its base 2 plus 1 for each label and the default, 5; the executed path costs 14 gas of opcode charges",
		plain([]byte{0x00}),
		[]byte{0x02, 0x40, 0x02, 0x40, 0x02, 0x40, 0x41, 0x01, 0x0E, 0x02, 0x00, 0x01, 0x02, 0x0B, 0x01, 0x0B, 0x01, 0x01, 0x0B})
	add("CV-SEG-ELSE-1", "a true `if` pays the `else` its arm falls into and lands after `end` without paying it; a false `if` lands after `else` and pays its arm's `end`; the executed path costs 10 gas of opcode charges",
		plain([]byte{0x00}),
		[]byte{0x41, 0x01, 0x04, 0x40, 0x01, 0x05, 0x01, 0x01, 0x0B, 0x41, 0x00, 0x04, 0x40, 0x01, 0x01, 0x05, 0x01, 0x0B})
	add("CV-SEG-INDIRECT-1", "two `call_indirect`s, 79 each, to a `() -> ()` function declaring 3 `i64` locals each pay that function's entry charge of 6; the executed path costs 178 gas of opcode and entry charges",
		func(blob, body []byte) wasmModuleSpec {
			s := runModuleSpec(nil, 1, []byte{0x00}, body, []dataSeg{{offset: blobOffset, bytes: blob}})
			s.Types = append(s.Types, wasmFuncType{})
			s.Funcs = append(s.Funcs, wasmFunc{TypeIdx: 1, Locals: localsDecl(3, 0x7E), Body: []byte{0x01, 0x0B}})
			s.TableMin = 1
			s.Elements = []wasmElem{{Offset: 0, Funcs: []uint32{1}}}
			return s
		},
		[]byte{0x41, 0x00, 0x11, 0x01, 0x00, 0x41, 0x00, 0x11, 0x01, 0x00})
	return specs
}

package wasm

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"reflect"
	"sort"
	"strconv"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/state"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/engine"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// --- the JSON schema, frozen here. It changes only alongside a change
// to the committed bytes it describes: the artifact and its
// vectorFileDigest.

type vectorFile struct {
	Artifact               string            `json:"artifact"` // "execution-conformance-v1"
	ExecutionResultVersion uint16            `json:"executionresult_version"`
	ReceiptVersion         uint16            `json:"receipt_version"`
	ContextVersion         uint16            `json:"context_version"`
	MeteringVersion        uint16            `json:"metering_version"` // codec.MeteringVersion; gas_used is a function of it
	Hash                   string            `json:"hash"`             // "SHA3-256 (FIPS-202)"
	NetworkName            string            `json:"network_name"`     // "testnet"
	ChainID                string            `json:"chain_id"`
	RuntimeConfig          runtimeConfigJSON `json:"runtime_config"`
	Notes                  []string          `json:"notes"`
	Vectors                []vectorJSON      `json:"vectors"`
}

// runtimeConfigJSON is the header's runtime_config: the eleven fields
// of codec.RuntimeConfig, in its declaration order, every vector runs
// under.
type runtimeConfigJSON struct {
	MaxCallPayload        uint32 `json:"max_call_payload"`
	MaxInputGas           uint64 `json:"max_input_gas"`
	MaxReturnData         uint32 `json:"max_return_data"`
	MaxExecutionResult    uint32 `json:"max_execution_result"`
	MaxStateValueSize     uint32 `json:"max_state_value_size"`
	MaxEventsPerExecution uint16 `json:"max_events_per_execution"`
	MaxEventDataSize      uint32 `json:"max_event_data_size"`
	MaxTopicsPerEvent     uint8  `json:"max_topics_per_event"`
	MaxOutboxPerExecution uint16 `json:"max_outbox_per_execution"`
	MaxChunkedPayload     uint32 `json:"max_chunked_payload"`
	StorageFees           uint8  `json:"storage_fees"`
}

type vectorJSON struct {
	ID                     string            `json:"id"`
	Purpose                string            `json:"purpose"`
	Shape                  string            `json:"shape"` // "call" | "deploy" | "ownership" | "deployer_rejection" | "buy_storage" | "validation_rejection" | "unsupported_kind" | "undeployed_target"
	BatchID                uint64            `json:"batch_id"`
	GlobalInputIndex       uint64            `json:"global_input_index"`
	MomentumHeight         uint64            `json:"momentum_height"`
	MomentumTime           uint64            `json:"momentum_time"`
	MomentumHash           string            `json:"momentum_hash"`
	L1Sender               string            `json:"l1_sender"` // 20-byte hex
	SourceAccountBlockHash string            `json:"source_account_block_hash"`
	InputKind              uint8             `json:"input_kind"`
	Input                  *vectorInput      `json:"input,omitempty"`         // absent for an unrecognized kind
	DeployerCall           *deployerCallJSON `json:"deployer_call,omitempty"` // a call to WASM_DEPLOYER only
	CanonicalInputHex      string            `json:"canonical_input_hex"`
	SourceDataHex          string            `json:"source_data_hex,omitempty"`        // kind 8 only (InputContext.SourceData)
	ModuleWasmHex          string            `json:"module_wasm_hex,omitempty"`        // schema-optional
	CodeHash               string            `json:"code_hash,omitempty"`              // code_hash (pre-instrumentation)
	InstrumentedCodeHash   string            `json:"instrumented_code_hash,omitempty"` // CodeHash (post-instrumentation)
	InputFrameHex          string            `json:"input_frame_hex,omitempty"`        // call shape only
	WithdrawalCaps         map[string]string `json:"withdrawal_caps"`                  // AssetID hex -> big-endian u256 hex; an absent asset has cap 0
	PreState               map[string]string `json:"pre_state"`                        // derived path hex -> value hex ("" is present-empty)
	PreStateRoot           string            `json:"pre_state_root"`
	WitnessKeys            []string          `json:"witness_keys"`  // read ∪ written, ascending
	WitnessForms           []int             `json:"witness_forms"` // the WitnessEntry form of each witness key
	Status                 string            `json:"status"`
	GasUsed                uint64            `json:"gas_used"`
	ContractEffectsBlobHex string            `json:"contract_effects_blob_hex,omitempty"`
	ExecutionResultBlobHex string            `json:"execution_result_blob_hex,omitempty"`
	PostStateRoot          string            `json:"post_state_root"`
	Receipt                vectorReceipt     `json:"receipt"`
	ReceiptHex             string            `json:"receipt_hex"`
}

// deployerCallJSON renders a DeployerCall without its bytecode, which
// is the vector's module_wasm_hex.
type deployerCallJSON struct {
	Op          uint8  `json:"op"`
	ContractID  string `json:"contract_id"`
	MetadataHex string `json:"metadata_hex"`
}

// vectorInput is the decoded, human-readable kind-specific tail.
// canonical_input_hex is authoritative; this view exists so a reader
// can see what those bytes encode. A field the vector's kind carries is
// always present, including at its zero value; a field the kind does
// not carry is always absent. Fields whose rendering can legitimately
// be empty or zero are therefore pointers, since omitempty would erase
// them.
type vectorInput struct {
	TargetContract string  `json:"target_contract,omitempty"` // kinds 0, 1, 8
	PlasmaLimit    *uint64 `json:"plasma_limit,omitempty"`    // kinds 0, 1, 8
	DepositAsset   string  `json:"deposit_asset,omitempty"`   // kinds 0,1; 32-byte hex
	DepositAmount  string  `json:"deposit_amount,omitempty"`  // kinds 0,1; 32-byte BE hex
	PayloadHex     *string `json:"payload_hex,omitempty"`     // kind 0; "" for an empty payload
	PayloadHash    string  `json:"payload_hash,omitempty"`    // kind 8
	TotalSize      *uint64 `json:"total_size,omitempty"`      // kind 8
	ChunksHash     string  `json:"chunks_hash,omitempty"`     // kind 8
	ContractID     string  `json:"contract_id,omitempty"`     // kind 7
	Bytes          *uint64 `json:"bytes,omitempty"`           // kind 7; non-zero
}

// vectorReceipt is the decoded receipt view. Its code_hash is the
// CodeHash, i.e. the vector's instrumented_code_hash, not its top-level
// code_hash.
type vectorReceipt struct {
	Version       uint16 `json:"version"`
	InputIndex    uint64 `json:"input_index"`
	InputHash     string `json:"input_hash"`
	BatchID       uint64 `json:"batch_id"`
	ContractID    string `json:"contract_id"`
	CodeHash      string `json:"code_hash"`
	Status        string `json:"status"`
	GasUsed       uint64 `json:"gas_used"`
	AbortCode     int32  `json:"abort_code"`
	StateDiffHash string `json:"state_diff_hash"`
	ReturnHash    string `json:"return_hash"`
	EventRoot     string `json:"event_root"`
	EventCount    uint32 `json:"event_count"`
	OutboxRoot    string `json:"outbox_root"`
	OutboxCount   uint32 `json:"outbox_count"`
}

func u64p(v uint64) *uint64 { return &v }
func strp(s string) *string { return &s }

// --- vector specs.

// vectorSpec is everything hand-authored about one vector. Every committed value in the
// artifact is derived by running the vector; none is written by hand.
type vectorSpec struct {
	ID                     string
	Purpose                string
	Shape                  string
	BatchID                uint64
	Ctx                    domain.InputContext
	SourceAccountBlockHash types.Hash // set by TestGenerateVectors from ID
	Args                   codec.InputArgs
	ContractID             types.Hash
	Module                 []byte                 // raw, pre-instrumentation
	ExtraPreState          map[domain.Path][]byte // seeded beyond the two reserved leaves
	WantStatus             codec.Status           // the status this vector exists to freeze
	Call                   *codec.DeployerCall    // the call a WASM_DEPLOYER vector carries
	WithdrawalCaps         capTable               // step 5a's cap table; nil is empty
}

// capTable is a domain.CapLookup over a fixed table. An asset absent from it has cap 0, the
// rule the artifact's withdrawal_caps states.
type capTable map[codec.AssetID]codec.U256

func (c capTable) MaxBatchWithdrawals(assets []codec.AssetID) ([]codec.U256, error) {
	out := make([]codec.U256, len(assets))
	for i, a := range assets {
		out[i] = c[a]
	}
	return out, nil
}

// capsHex renders c as a withdrawal_caps object, lowercase hex, never nil.
func capsHex(c capTable) map[string]string {
	out := make(map[string]string, len(c))
	for a, v := range c {
		out[hex.EncodeToString(a[:])] = hex.EncodeToString(v[:])
	}
	return out
}

// capTableFromJSON parses a withdrawal_caps object, failing the test on a key or value that is
// not 32 bytes of hex.
func capTableFromJSON(t *testing.T, m map[string]string) capTable {
	t.Helper()
	out := capTable{}
	for k, v := range m {
		kb, err := hex.DecodeString(k)
		if err != nil || len(kb) != 32 {
			t.Fatalf("withdrawal_caps key %q is not 32 bytes of hex", k)
		}
		vb, err := hex.DecodeString(v)
		if err != nil || len(vb) != 32 {
			t.Fatalf("withdrawal_caps value %q is not 32 bytes of hex", v)
		}
		var a codec.AssetID
		var u codec.U256
		copy(a[:], kb)
		copy(u[:], vb)
		out[a] = u
	}
	return out
}

// sourceHash is the SourceAccountBlockHash of the vector with the given ID: the SHA-256 of a
// fixed prefix and the ID, so no two IDs share one and no generator allocates its own.
func sourceHash(id string) types.Hash {
	return types.Hash(sha256.Sum256([]byte("conformance-vector:" + id)))
}

// momentumHashAt is the stand-in momentum hash of the momentum at
// height: the SHA-256 of a fixed prefix and the decimal height, so
// vectors at one height share one momentum hash, as they share one
// momentum.
func momentumHashAt(height uint64) types.Hash {
	return types.Hash(sha256.Sum256([]byte("conformance-momentum:" + strconv.FormatUint(height, 10))))
}

// repeatedHash builds a 32-byte hash whose every byte is b.
func repeatedHash(b byte) types.Hash {
	var h types.Hash
	for i := range h {
		h[i] = b
	}
	return h
}

// repeatedAddr builds a 20-byte address whose every byte is b.
func repeatedAddr(b byte) types.Address {
	var a types.Address
	for i := range a {
		a[i] = b
	}
	return a
}

// spineVectors returns the three vectors this artifact is proven against.
func spineVectors(t *testing.T) []vectorSpec {
	t.Helper()

	const plasmaLimit = 10_000_000

	// EXEC-001: pure-return success.
	blob1 := encodeEffects(t, codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: 5,
		ReturnData:       []byte{0x01, 0x02, 0x03, 0x04},
	})
	body1 := appendVarS64([]byte{0x42}, (int64(1024)<<32)|int64(len(blob1)))
	body1 = append(body1, 0x0B)
	module1 := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, body1, []dataSeg{{offset: 1024, bytes: blob1}}))

	contract1 := repeatedHash(0x11)
	sender1 := repeatedAddr(0x01)

	exec001 := vectorSpec{
		ID:      "EXEC-001",
		Purpose: "pure-return success",
		Shape:   "call",
		BatchID: 1,
		Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(),
			GlobalInputIndex: 5,
			MomentumHeight:   1000,
			MomentumTime:     1700000000,
			MomentumHash:     momentumHashAt(1000),
			L1Sender:         sender1,
		},
		Args: codec.CallL2Args{
			TargetContract: contract1,
			PlasmaLimit:    plasmaLimit,
			DepositAsset:   codec.AssetID{},
			DepositAmount:  codec.U256{},
			Payload:        []byte{0xde, 0xad},
		},
		ContractID: contract1,
		Module:     module1,
		WantStatus: codec.StatusSuccess,
	}

	// EXEC-002: single-write success with an absent-key observation.
	probe := []byte("probe")
	blob2 := encodeEffects(t, codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: 6,
		StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("counter"), Value: []byte{0x00, 0x00, 0x00, 0x2a}}},
	})
	body2 := []byte{0x41}
	body2 = appendVarS64(body2, 1024)
	body2 = append(body2, 0x41)
	body2 = appendVarS64(body2, 5)
	body2 = append(body2, 0x10, 0x00) // call 0 (env.storage_len)
	body2 = append(body2, 0x1A)       // drop
	body2 = append(body2, 0x42)
	body2 = appendVarS64(body2, (int64(1032)<<32)|int64(len(blob2)))
	body2 = append(body2, 0x0B)
	module2 := buildWasmModule(runModuleSpec([]string{"storage_len"}, 1, []byte{0x00}, body2,
		[]dataSeg{{offset: 1024, bytes: probe}, {offset: 1032, bytes: blob2}}))

	exec002 := vectorSpec{
		ID:      "EXEC-002",
		Purpose: "single-write success with an absent-key observation",
		Shape:   "call",
		BatchID: 1,
		Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(),
			GlobalInputIndex: 6,
			MomentumHeight:   1000,
			MomentumTime:     1700000000,
			MomentumHash:     momentumHashAt(1000),
			L1Sender:         sender1,
		},
		Args: codec.CallL2Args{
			TargetContract: contract1,
			PlasmaLimit:    plasmaLimit,
			DepositAsset:   codec.AssetID{},
			DepositAmount:  codec.U256{},
		},
		ContractID:    contract1,
		Module:        module2,
		ExtraPreState: seedQuota(contract1, nil, vectorQuota),
		WantStatus:    codec.StatusSuccess,
	}

	// EXEC-FAIL-OUTBOX-1: a failed input carrying a deposit.
	blob3 := encodeEffects(t, codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: 8, // one less than the executing index (9): rejected by effects.go step 2
		StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("doomed"), Value: []byte{0xbe, 0xef}}},
		ReturnData:       []byte{0xc0, 0xff, 0xee},
	})
	body3 := appendVarS64([]byte{0x42}, (int64(1024)<<32)|int64(len(blob3)))
	body3 = append(body3, 0x0B)
	module3 := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, body3, []dataSeg{{offset: 1024, bytes: blob3}}))

	contract3 := repeatedHash(0x22)
	var asset3 codec.AssetID
	copy(asset3[32-types.ZenonTokenStandardSize:], []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a})

	exec3 := vectorSpec{
		ID:      "EXEC-FAIL-OUTBOX-1",
		Purpose: "a failed input carrying a deposit",
		Shape:   "call",
		BatchID: 7,
		Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(),
			GlobalInputIndex: 9,
			MomentumHeight:   1001,
			MomentumTime:     1700000600,
			MomentumHash:     momentumHashAt(1001),
			L1Sender:         repeatedAddr(0x02),
		},
		Args: codec.DepositArgs{
			TargetContract: contract3,
			PlasmaLimit:    plasmaLimit,
			DepositAsset:   asset3,
			DepositAmount:  u256(1000),
		},
		ContractID:    contract3,
		Module:        module3,
		ExtraPreState: seedQuota(contract3, nil, vectorQuota),
		WantStatus:    codec.StatusRuntimeFault,
	}

	return []vectorSpec{exec001, exec002, exec3}
}

// --- the generator.

var updateVectors = flag.Bool("update", false,
	"regenerate plugins/wasm/testdata/execution-conformance-v1.json")

const vectorFilePath = "testdata/execution-conformance-v1.json"

// inputView renders a decoded kind-specific tail as the artifact's
// human-readable input view. It is a view renderer, not a derivation,
// so both the generator and the runner use it.
func inputView(args codec.InputArgs) *vectorInput {
	switch a := args.(type) {
	case codec.CallL2Args:
		payload := hex.EncodeToString(a.Payload)
		return &vectorInput{
			TargetContract: hex.EncodeToString(a.TargetContract[:]),
			PlasmaLimit:    u64p(a.PlasmaLimit),
			DepositAsset:   hex.EncodeToString(a.DepositAsset[:]),
			DepositAmount:  hex.EncodeToString(a.DepositAmount[:]),
			PayloadHex:     strp(payload),
		}
	case codec.DepositArgs:
		return &vectorInput{
			TargetContract: hex.EncodeToString(a.TargetContract[:]),
			PlasmaLimit:    u64p(a.PlasmaLimit),
			DepositAsset:   hex.EncodeToString(a.DepositAsset[:]),
			DepositAmount:  hex.EncodeToString(a.DepositAmount[:]),
		}
	case codec.ChunkedInputFinalizeArgs:
		return &vectorInput{
			TargetContract: hex.EncodeToString(a.TargetContract[:]),
			PlasmaLimit:    u64p(a.PlasmaLimit),
			PayloadHash:    hex.EncodeToString(a.PayloadHash[:]),
			TotalSize:      u64p(a.TotalSize),
			ChunksHash:     hex.EncodeToString(a.ChunksHash[:]),
		}
	case codec.BuyStorageArgs:
		return &vectorInput{
			ContractID: hex.EncodeToString(a.ContractID[:]),
			Bytes:      u64p(a.Bytes),
		}
	default:
		return nil
	}
}

// toVectorReceipt renders a codec.Receipt as the artifact's hex-string receipt view.
func toVectorReceipt(rec codec.Receipt) vectorReceipt {
	return vectorReceipt{
		Version:       rec.Version,
		InputIndex:    rec.InputIndex,
		InputHash:     hex.EncodeToString(rec.InputHash[:]),
		BatchID:       rec.BatchID,
		ContractID:    hex.EncodeToString(rec.ContractID[:]),
		CodeHash:      hex.EncodeToString(rec.CodeHash[:]),
		Status:        rec.Status.String(),
		GasUsed:       rec.GasUsed,
		AbortCode:     rec.AbortCode,
		StateDiffHash: hex.EncodeToString(rec.StateDiffHash[:]),
		ReturnHash:    hex.EncodeToString(rec.ReturnHash[:]),
		EventRoot:     hex.EncodeToString(rec.EventRoot[:]),
		EventCount:    rec.EventCount,
		OutboxRoot:    hex.EncodeToString(rec.OutboxRoot[:]),
		OutboxCount:   rec.OutboxCount,
	}
}

// generateVector runs one call-path vector through the real Plugin.DecodeInput/Plugin.Apply
// seam against a file-backed state.Store and returns its JSON row.
func generateVector(t *testing.T, spec vectorSpec, chainID types.Hash, cfg codec.RuntimeConfig) vectorJSON {
	t.Helper()

	if err := module.Validate(spec.Module, moduleLimits()); err != nil {
		t.Fatalf("%s: Validate: %v", spec.ID, err)
	}
	instrumented, err := module.Instrument(spec.Module, moduleLimits())
	if err != nil {
		t.Fatalf("%s: Instrument: %v", spec.ID, err)
	}
	codeHash := CodeHash(spec.Module)
	instrumentedCodeHash := CodeHash(instrumented)

	p, err := New(Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("%s: New: %v", spec.ID, err)
	}
	t.Cleanup(func() { _ = p.Close() })

	if err := p.store.put(entryAssembledModule, codeHash[:], spec.Module); err != nil {
		t.Fatalf("%s: store.put assembled: %v", spec.ID, err)
	}
	if err := p.store.put(entryInstrumentedModule, instrumentedCodeHash[:], instrumented); err != nil {
		t.Fatalf("%s: store.put instrumented: %v", spec.ID, err)
	}

	// Witness backend (hard requirement): the committed accessor MUST be a state.Store-backed
	// state.Accessor. mapState records nothing on an absent-key Len observation, so a
	// mapState-backed generator would silently drop exactly the entries N1 checks for.
	store := state.OpenEmpty()
	t.Cleanup(func() { _ = store.Close() })

	seedDiff := []domain.StateDiffEntry{
		{Path: derive(spec.ContractID, keyCodeHash), Value: instrumentedCodeHash[:]},
		{Path: derive(spec.ContractID, keyPreCodeHash), Value: codeHash[:]},
	}
	preState := map[string]string{
		hex.EncodeToString(seedDiff[0].Path[:]): hex.EncodeToString(seedDiff[0].Value),
		hex.EncodeToString(seedDiff[1].Path[:]): hex.EncodeToString(seedDiff[1].Value),
	}
	for path, value := range spec.ExtraPreState {
		seedDiff = append(seedDiff, domain.StateDiffEntry{Path: path, Value: value})
		preState[hex.EncodeToString(path[:])] = hex.EncodeToString(value)
	}

	preStateRoot, err := store.Apply(seedDiff)
	if err != nil {
		t.Fatalf("%s: seed store.Apply: %v", spec.ID, err)
	}
	acc := store.Accessor()

	canonical, err := codec.Input{SourceAccountBlockHash: spec.SourceAccountBlockHash, Args: spec.Args}.Encode(cfg)
	if err != nil {
		t.Fatalf("%s: encode canonical input: %v", spec.ID, err)
	}
	inputHash := hashOf(crypto.Hash(canonical))

	ctx := spec.Ctx
	ctx.Caps = spec.WithdrawalCaps
	ctx.RuntimeConfig = cfg
	in, err := p.DecodeInput(ctx, canonical)
	if err != nil {
		t.Fatalf("%s: DecodeInput: %v", spec.ID, err)
	}
	decoded, ok := in.(Input)
	if !ok {
		t.Fatalf("%s: DecodeInput returned %T, want wasm.Input", spec.ID, in)
	}

	var args callArgs
	if finalize, ok := decoded.Args.(codec.ChunkedInputFinalizeArgs); ok {
		// A kind-8 input to a contract runs it with the supplied bytes
		// as the frame payload and no deposit.
		args = callArgs{TargetContract: finalize.TargetContract, PlasmaLimit: finalize.PlasmaLimit, Payload: spec.Ctx.SourceData}
		args.PayloadMismatch = !declares(finalize, spec.Ctx.SourceData)
	} else if args, ok = toCallArgs(decoded.Args); !ok {
		t.Fatalf("%s: toCallArgs: ok = false for %T", spec.ID, decoded.Args)
	}
	frame := buildFrame(p.chainID, spec.Ctx, args, instrumentedCodeHash)
	encodedFrame, err := frame.Encode()
	if err != nil {
		t.Fatalf("%s: frame.Encode: %v", spec.ID, err)
	}

	// The returned blob: an independent engine.Run over a throwaway accessor, so this run's
	// own storage_len observation never enters the committed witness set (acc's).
	// A budget below the load charge never reaches the engine, so the probe is skipped: out
	// stays zero and no blob exists.
	probeAcc := store.Accessor()
	loadCost := loadCostOf(t, spec.Module)
	var out engine.Outcome
	haveBlob := false
	if args.PlasmaLimit >= loadCost {
		out, err = p.engine.Run(engine.HostContext{MaxReturnData: cfg.MaxReturnData, State: probeAcc, ContractID: spec.ContractID}, instrumentedCodeHash, instrumented, encodedFrame, args.PlasmaLimit-loadCost)
		if err != nil {
			t.Fatalf("%s: engine.Run: %v", spec.ID, err)
		}
		haveBlob = out.Kind == engine.Returned && out.Ret >= 0
	}
	if args.PayloadMismatch {
		// Apply refuses such an input before it runs the contract.
		out, haveBlob = engine.Outcome{}, false
	}

	eff, err := p.Apply(acc, decoded)
	if err != nil {
		t.Fatalf("%s: Apply: %v", spec.ID, err)
	}
	if eff.Status != spec.WantStatus {
		t.Fatalf("%s: Status = %v, want %v", spec.ID, eff.Status, spec.WantStatus)
	}

	// Cross-checks tying the independent run to Apply's own.
	if eff.ContractID != spec.ContractID {
		t.Fatalf("%s: eff.ContractID = %x, want %x", spec.ID, eff.ContractID, spec.ContractID)
	}
	if eff.CodeHash != instrumentedCodeHash {
		t.Fatalf("%s: eff.CodeHash = %x, want %x", spec.ID, eff.CodeHash, instrumentedCodeHash)
	}
	w := module.WitnessKeyCost()
	quotaPath := derive(spec.ContractID, keyQuota)
	// derivedPaths and growth describe the decoded blob's StateDiff against the pre-state; they
	// are only meaningful once the blob decodes.
	var derivedPaths []domain.Path
	// custodyPaths are the custody leaves step 4a can read for the decoded blob: one per debited
	// asset and the deposit asset. They are proven but never charged.
	custodyPaths := map[domain.Path]bool{custodyPath(spec.ContractID, args.DepositAsset): true}
	growth := false
	if haveBlob && len(out.ResultBlob) <= MaxResultBlob {
		if decodedBlob, err := codec.DecodeContractEffects(out.ResultBlob, cfg); err == nil {
			for asset := range coverBalances(t, out.ResultBlob, codec.AssetID{}) {
				custodyPaths[custodyPath(spec.ContractID, asset)] = true
			}
			var delta int64
			for _, e := range decodedBlob.StateDiff {
				path := derive(spec.ContractID, e.LocalKey)
				derivedPaths = append(derivedPaths, path)
				if e.Value != nil {
					delta += leafSize(len(e.Value))
				}
				if old, present := spec.ExtraPreState[path]; present {
					delta -= leafSize(len(old))
				}
			}
			growth = delta != 0
		}
	}
	blobGas := uint64(0)
	if haveBlob {
		blobGas = module.ResultBlobCost(len(out.ResultBlob))
	}
	switch eff.Status {
	case codec.StatusSuccess:
		decodedBlob, err := codec.DecodeContractEffects(out.ResultBlob, cfg)
		if err != nil {
			t.Fatalf("%s: DecodeContractEffects: %v", spec.ID, err)
		}
		unwitnessed := uint64(0)
		for _, path := range derivedPaths {
			if _, ok := out.Witnessed[path]; !ok {
				unwitnessed++
			}
		}
		wantGasUsed := loadCost + out.GasUsed + blobGas + effectCharge(decodedBlob) + w*unwitnessed
		if growth {
			wantGasUsed += w
		}
		if eff.GasUsed != wantGasUsed {
			t.Fatalf("%s: eff.GasUsed = %d, want %d", spec.ID, eff.GasUsed, wantGasUsed)
		}
		hasQuotaEntry := false
		for _, e := range eff.StateDiff {
			if e.Path == quotaPath {
				hasQuotaEntry = true
			}
		}
		if hasQuotaEntry != growth {
			t.Fatalf("%s: StateDiff carries the quota entry = %v, want growth = %v", spec.ID, hasQuotaEntry, growth)
		}
		if !bytes.Equal(decodedBlob.ReturnData, eff.ReturnData) {
			t.Fatalf("%s: decoded blob ReturnData disagrees with eff.ReturnData", spec.ID)
		}
		if decodedBlob.ClaimedDeposit != eff.ClaimedDeposit {
			t.Fatalf("%s: decoded blob ClaimedDeposit disagrees with eff.ClaimedDeposit", spec.ID)
		}
	case codec.StatusRuntimeFault:
		if want := loadCost + out.GasUsed + blobGas; eff.GasUsed != want {
			t.Fatalf("%s: eff.GasUsed = %d, want %d (metered)", spec.ID, eff.GasUsed, want)
		}
	}

	postStateRoot, err := store.Apply(eff.StateDiff)
	if err != nil {
		t.Fatalf("%s: post store.Apply: %v", spec.ID, err)
	}

	ref := refDeriveUnder(t, cfg, eff, acc, spec.Ctx.GlobalInputIndex, spec.BatchID, preStateRoot, postStateRoot, inputHash)

	// The witness set the driver proves must equal the set the gas charged: the two runtime
	// reads, the keys the contract accessed, and, once the post-execution steps ran, the
	// StateDiff keys and the quota key when it was read. An OUT_OF_GAS may prove more than
	// it charged, because the runtime reads its keys before the budget can pay for them.
	proven := make(map[domain.Path]bool, len(ref.WitnessKeys))
	for _, path := range ref.WitnessKeys {
		proven[path] = true
	}
	for path := range custodyPaths {
		delete(proven, path)
	}
	charged := map[domain.Path]bool{
		derive(spec.ContractID, keyCodeHash):    true,
		derive(spec.ContractID, keyPreCodeHash): true,
	}
	for path := range out.Witnessed {
		charged[path] = true
	}
	past6 := eff.Status == codec.StatusSuccess || eff.Status == codec.StatusStorageQuotaExceeded ||
		(eff.Status == codec.StatusResultTooLarge && haveBlob && len(out.ResultBlob) <= MaxResultBlob)
	if past6 {
		for _, path := range derivedPaths {
			charged[path] = true
		}
		if growth {
			charged[quotaPath] = true
		}
	}
	if eff.Status == codec.StatusOutOfGas {
		for path := range charged {
			if !proven[path] {
				t.Fatalf("%s: charged key %x is not in the proven witness set", spec.ID, path)
			}
		}
	} else if !reflect.DeepEqual(charged, proven) {
		t.Fatalf("%s: charged witness keys %v differ from the proven set %v", spec.ID, charged, proven)
	}

	witnessKeys := make([]string, len(ref.WitnessKeys))
	for i, path := range ref.WitnessKeys {
		witnessKeys[i] = hex.EncodeToString(path[:])
	}

	vj := vectorJSON{
		ID:                     spec.ID,
		Purpose:                spec.Purpose,
		Shape:                  spec.Shape,
		BatchID:                spec.BatchID,
		GlobalInputIndex:       spec.Ctx.GlobalInputIndex,
		MomentumHeight:         spec.Ctx.MomentumHeight,
		MomentumTime:           spec.Ctx.MomentumTime,
		MomentumHash:           hex.EncodeToString(spec.Ctx.MomentumHash[:]),
		L1Sender:               hex.EncodeToString(spec.Ctx.L1Sender[:]),
		SourceAccountBlockHash: hex.EncodeToString(spec.SourceAccountBlockHash[:]),
		InputKind:              uint8(spec.Args.Kind()),
		Input:                  inputView(spec.Args),
		CanonicalInputHex:      hex.EncodeToString(canonical),
		SourceDataHex:          hex.EncodeToString(spec.Ctx.SourceData),
		ModuleWasmHex:          hex.EncodeToString(spec.Module),
		CodeHash:               hex.EncodeToString(codeHash[:]),
		InstrumentedCodeHash:   hex.EncodeToString(instrumentedCodeHash[:]),
		InputFrameHex:          hex.EncodeToString(encodedFrame),
		WithdrawalCaps:         capsHex(spec.WithdrawalCaps),
		PreState:               preState,
		PreStateRoot:           hex.EncodeToString(preStateRoot[:]),
		WitnessKeys:            witnessKeys,
		WitnessForms:           witnessForms(ref.WitnessKeys, acc, preState),
		Status:                 eff.Status.String(),
		GasUsed:                eff.GasUsed,
		ExecutionResultBlobHex: hex.EncodeToString(ref.ExecutionResultBlob),
		PostStateRoot:          hex.EncodeToString(postStateRoot[:]),
		Receipt:                toVectorReceipt(ref.Receipt),
		ReceiptHex:             hex.EncodeToString(ref.ReceiptBlob),
	}
	if haveBlob {
		vj.ContractEffectsBlobHex = hex.EncodeToString(out.ResultBlob)
	}

	return vj
}

// declares reports whether args' total_size and payload_hash are source's.
// The runtime does not run a contract on other bytes.
func declares(args codec.ChunkedInputFinalizeArgs, source []byte) bool {
	return args.TotalSize == uint64(len(source)) && args.PayloadHash == hashOf(crypto.Hash(source))
}

// witnessForms returns the witness form of each key in keys, in order:
// codec.WitnessFormOf of whether preState holds the key and whether
// acc's observation of it was a Read. A key acc never observed was
// not read.
func witnessForms(keys []domain.Path, acc *state.Accessor, preState map[string]string) []int {
	read := make(map[domain.Path]bool)
	for _, w := range acc.Witnesses() {
		read[w.Path] = w.Read
	}
	forms := make([]int, len(keys))
	for i, k := range keys {
		_, present := preState[hex.EncodeToString(k[:])]
		forms[i] = int(codec.WitnessFormOf(present, read[k]))
	}
	return forms
}

// generateUnsupportedVector drives one unrecognized-kind input through
// the real DecodeInput/Apply seam. Its canonical input is assembled
// here rather than by codec.Input.Encode, which refuses a kind outside
// the defined kinds {0..8} by design: the encoding is input_kind:u8 ‖
// source_account_block_hash:bytes32, with no tail.
func generateUnsupportedVector(t *testing.T, spec vectorSpec, kind uint8, chainID types.Hash) vectorJSON {
	t.Helper()

	p, err := New(Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("%s: New: %v", spec.ID, err)
	}
	t.Cleanup(func() { _ = p.Close() })

	store := state.OpenEmpty()
	t.Cleanup(func() { _ = store.Close() })

	preStateRoot, err := store.Apply(nil)
	if err != nil {
		t.Fatalf("%s: seed store.Apply: %v", spec.ID, err)
	}
	acc := store.Accessor()

	canonical := append([]byte{kind}, spec.SourceAccountBlockHash[:]...)
	if len(canonical) != 33 {
		t.Fatalf("%s: len(canonical) = %d, want 33", spec.ID, len(canonical))
	}
	inputHash := hashOf(crypto.Hash(canonical))

	in, err := p.DecodeInput(spec.Ctx, canonical)
	if err != nil {
		t.Fatalf("%s: DecodeInput: %v", spec.ID, err)
	}
	decoded, ok := in.(Input)
	if !ok {
		t.Fatalf("%s: DecodeInput returned %T, want wasm.Input", spec.ID, in)
	}
	if !decoded.Unsupported {
		t.Fatalf("%s: DecodeInput: Unsupported = false, want true", spec.ID)
	}

	eff, err := p.Apply(acc, decoded)
	if err != nil {
		t.Fatalf("%s: Apply: %v", spec.ID, err)
	}
	if eff.Status != spec.WantStatus {
		t.Fatalf("%s: Status = %v, want %v", spec.ID, eff.Status, spec.WantStatus)
	}
	if eff.GasUsed != 0 {
		t.Fatalf("%s: eff.GasUsed = %d, want 0", spec.ID, eff.GasUsed)
	}
	if eff.ContractID != (types.Hash{}) {
		t.Fatalf("%s: eff.ContractID = %x, want zero", spec.ID, eff.ContractID)
	}
	if eff.CodeHash != (types.Hash{}) {
		t.Fatalf("%s: eff.CodeHash = %x, want zero", spec.ID, eff.CodeHash)
	}
	if len(eff.OutboxMessages) != 0 {
		t.Fatalf("%s: eff.OutboxMessages = %+v, want none", spec.ID, eff.OutboxMessages)
	}

	postStateRoot, err := store.Apply(eff.StateDiff)
	if err != nil {
		t.Fatalf("%s: post store.Apply: %v", spec.ID, err)
	}

	ref := refDerive(t, eff, acc, spec.Ctx.GlobalInputIndex, spec.BatchID, preStateRoot, postStateRoot, inputHash)

	witnessKeys := make([]string, len(ref.WitnessKeys))
	for i, path := range ref.WitnessKeys {
		witnessKeys[i] = hex.EncodeToString(path[:])
	}

	return vectorJSON{
		ID:                     spec.ID,
		Purpose:                spec.Purpose,
		Shape:                  spec.Shape,
		BatchID:                spec.BatchID,
		GlobalInputIndex:       spec.Ctx.GlobalInputIndex,
		MomentumHeight:         spec.Ctx.MomentumHeight,
		MomentumTime:           spec.Ctx.MomentumTime,
		MomentumHash:           hex.EncodeToString(spec.Ctx.MomentumHash[:]),
		L1Sender:               hex.EncodeToString(spec.Ctx.L1Sender[:]),
		SourceAccountBlockHash: hex.EncodeToString(spec.SourceAccountBlockHash[:]),
		InputKind:              kind,
		Input:                  nil,
		CanonicalInputHex:      hex.EncodeToString(canonical),
		WithdrawalCaps:         capsHex(nil),
		PreState:               map[string]string{},
		PreStateRoot:           hex.EncodeToString(preStateRoot[:]),
		WitnessKeys:            witnessKeys,
		WitnessForms:           witnessForms(ref.WitnessKeys, acc, map[string]string{}),
		Status:                 eff.Status.String(),
		GasUsed:                eff.GasUsed,
		ExecutionResultBlobHex: hex.EncodeToString(ref.ExecutionResultBlob),
		PostStateRoot:          hex.EncodeToString(postStateRoot[:]),
		Receipt:                toVectorReceipt(ref.Receipt),
		ReceiptHex:             hex.EncodeToString(ref.ReceiptBlob),
	}
}

// generateDeployVector runs one deploy-, ownership-, deployer_rejection-, buy_storage-,
// validation_rejection- or undeployed_target-shape vector through the real
// Plugin.DecodeInput/Plugin.Apply seam. No frame is built and no module is run: a WASM_DEPLOYER
// call, a BuyStorage and an undeployed target invoke no contract.
func generateDeployVector(t *testing.T, spec vectorSpec) vectorJSON {
	t.Helper()

	p, err := New(Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("%s: New: %v", spec.ID, err)
	}
	t.Cleanup(func() { _ = p.Close() })

	// mod is the vector's module: the call's bytecode, or spec.Module on a spec without a call.
	mod := spec.Module
	if spec.Call != nil {
		var payload []byte
		switch a := spec.Args.(type) {
		case codec.CallL2Args:
			if a.TargetContract != codec.WasmDeployer {
				t.Fatalf("%s: CallL2 target %x, want WASM_DEPLOYER", spec.ID, a.TargetContract)
			}
			payload = a.Payload
		case codec.ChunkedInputFinalizeArgs:
			if a.TargetContract != codec.WasmDeployer {
				t.Fatalf("%s: kind-8 target %x, want WASM_DEPLOYER", spec.ID, a.TargetContract)
			}
			payload = spec.Ctx.SourceData
		default:
			t.Fatalf("%s: a deployer call needs a CallL2 or kind-8 input, got %T", spec.ID, spec.Args)
		}
		if !bytes.Equal(payload, spec.Call.Encode()) {
			t.Fatalf("%s: the input's payload is not the spec's call", spec.ID)
		}
		if len(spec.Call.Bytecode) != 0 {
			mod = spec.Call.Bytecode
		}
	}

	var codeHash types.Hash
	var haveModule bool
	if mod != nil {
		codeHash = CodeHash(mod)
		haveModule = true
	}

	var instrumentedCodeHash types.Hash
	var haveInstrumented bool
	switch {
	case spec.Shape == "deploy" && spec.WantStatus == codec.StatusSuccess:
		if err := module.Validate(mod, moduleLimits()); err != nil {
			t.Fatalf("%s: Validate: %v", spec.ID, err)
		}
		instrumented, err := module.Instrument(mod, moduleLimits())
		if err != nil {
			t.Fatalf("%s: Instrument: %v", spec.ID, err)
		}
		instrumentedCodeHash = CodeHash(instrumented)
		haveInstrumented = true
	case spec.Shape == "validation_rejection":
		// Exactly one of module.Validate, module.Instrument (run only on a module Validate
		// accepts) and codec.DecodeContractMetadata must fail; a rejected vector must have
		// exactly one cause.
		validateErr := module.Validate(mod, moduleLimits())
		var instrumentErr error
		if validateErr == nil {
			_, instrumentErr = module.Instrument(mod, moduleLimits())
		}
		_, metadataErr := codec.DecodeContractMetadata(spec.Call.Metadata)
		failures := 0
		if validateErr != nil {
			failures++
		}
		if instrumentErr != nil {
			failures++
		}
		if metadataErr != nil {
			failures++
		}
		if failures != 1 {
			t.Fatalf("%s: validation_rejection: got %d failure causes (Validate=%v, Instrument=%v, DecodeContractMetadata=%v), want exactly 1", spec.ID, failures, validateErr, instrumentErr, metadataErr)
		}
	case spec.Shape == "deploy" && spec.Call.Op == codec.DeployerUpgrade && spec.WantStatus != codec.StatusSuccess:
		if err := module.Validate(mod, moduleLimits()); !errors.Is(err, wantValidateErr(spec.ID)) {
			t.Fatalf("%s: Validate: %v, want %v", spec.ID, err, wantValidateErr(spec.ID))
		}
	}

	store := state.OpenEmpty()
	t.Cleanup(func() { _ = store.Close() })

	var seedDiff []domain.StateDiffEntry
	preState := map[string]string{}
	for path, value := range spec.ExtraPreState {
		seedDiff = append(seedDiff, domain.StateDiffEntry{Path: path, Value: value})
		preState[hex.EncodeToString(path[:])] = hex.EncodeToString(value)
	}

	preStateRoot, err := store.Apply(seedDiff)
	if err != nil {
		t.Fatalf("%s: seed store.Apply: %v", spec.ID, err)
	}
	acc := store.Accessor()

	canonical, err := codec.Input{SourceAccountBlockHash: spec.SourceAccountBlockHash, Args: spec.Args}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("%s: encode canonical input: %v", spec.ID, err)
	}
	inputHash := hashOf(crypto.Hash(canonical))

	ctx := spec.Ctx
	ctx.Caps = spec.WithdrawalCaps
	in, err := p.DecodeInput(ctx, canonical)
	if err != nil {
		t.Fatalf("%s: DecodeInput: %v", spec.ID, err)
	}
	decoded, ok := in.(Input)
	if !ok {
		t.Fatalf("%s: DecodeInput returned %T, want wasm.Input", spec.ID, in)
	}
	if decoded.Unsupported {
		t.Fatalf("%s: DecodeInput: Unsupported = true, want false", spec.ID)
	}

	eff, err := p.Apply(acc, decoded)
	if err != nil {
		t.Fatalf("%s: Apply: %v", spec.ID, err)
	}
	if eff.Status != spec.WantStatus {
		t.Fatalf("%s: Status = %v, want %v", spec.ID, eff.Status, spec.WantStatus)
	}
	if eff.GasUsed != 0 {
		t.Fatalf("%s: eff.GasUsed = %d, want 0", spec.ID, eff.GasUsed)
	}

	postStateRoot, err := store.Apply(eff.StateDiff)
	if err != nil {
		t.Fatalf("%s: post store.Apply: %v", spec.ID, err)
	}

	ref := refDerive(t, eff, acc, spec.Ctx.GlobalInputIndex, spec.BatchID, preStateRoot, postStateRoot, inputHash)

	witnessKeys := make([]string, len(ref.WitnessKeys))
	for i, path := range ref.WitnessKeys {
		witnessKeys[i] = hex.EncodeToString(path[:])
	}

	vj := vectorJSON{
		ID:                     spec.ID,
		Purpose:                spec.Purpose,
		Shape:                  spec.Shape,
		BatchID:                spec.BatchID,
		GlobalInputIndex:       spec.Ctx.GlobalInputIndex,
		MomentumHeight:         spec.Ctx.MomentumHeight,
		MomentumTime:           spec.Ctx.MomentumTime,
		MomentumHash:           hex.EncodeToString(spec.Ctx.MomentumHash[:]),
		L1Sender:               hex.EncodeToString(spec.Ctx.L1Sender[:]),
		SourceAccountBlockHash: hex.EncodeToString(spec.SourceAccountBlockHash[:]),
		InputKind:              uint8(spec.Args.Kind()),
		Input:                  inputView(spec.Args),
		CanonicalInputHex:      hex.EncodeToString(canonical),
		SourceDataHex:          hex.EncodeToString(spec.Ctx.SourceData),
		WithdrawalCaps:         capsHex(spec.WithdrawalCaps),
		PreState:               preState,
		PreStateRoot:           hex.EncodeToString(preStateRoot[:]),
		WitnessKeys:            witnessKeys,
		WitnessForms:           witnessForms(ref.WitnessKeys, acc, preState),
		Status:                 eff.Status.String(),
		GasUsed:                eff.GasUsed,
		ExecutionResultBlobHex: hex.EncodeToString(ref.ExecutionResultBlob),
		PostStateRoot:          hex.EncodeToString(postStateRoot[:]),
		Receipt:                toVectorReceipt(ref.Receipt),
		ReceiptHex:             hex.EncodeToString(ref.ReceiptBlob),
	}
	if spec.Call != nil {
		vj.DeployerCall = &deployerCallJSON{
			Op:          uint8(spec.Call.Op),
			ContractID:  hex.EncodeToString(spec.Call.ContractID[:]),
			MetadataHex: hex.EncodeToString(spec.Call.Metadata),
		}
	}
	if haveModule {
		vj.ModuleWasmHex = hex.EncodeToString(mod)
		vj.CodeHash = hex.EncodeToString(codeHash[:])
	}
	if haveInstrumented {
		vj.InstrumentedCodeHash = hex.EncodeToString(instrumentedCodeHash[:])
	}

	return vj
}

// assertUniqueIdentities fails the test if any two specs in the full artifact share an ID, a
// SourceAccountBlockHash or a (BatchID, GlobalInputIndex) pair. Indices are append-only within
// each generator's block (see nextIndex in callvectors_test.go and deployvectors_test.go): a spec
// added later takes the next unused index rather than reusing or renumbering one already
// handed out, and this check catches it if it doesn't. Source hashes follow from IDs.
func assertUniqueIdentities(t *testing.T, specs []vectorSpec) {
	t.Helper()

	byID := make(map[string]string)
	bySrc := make(map[types.Hash]string)
	type batchInput struct {
		batchID uint64
		idx     uint64
	}
	byBatchInput := make(map[batchInput]string)

	for _, spec := range specs {
		if other, ok := byID[spec.ID]; ok {
			t.Fatalf("duplicate vector ID %q used by both %q and %q", spec.ID, other, spec.ID)
		}
		byID[spec.ID] = spec.ID

		if other, ok := bySrc[spec.SourceAccountBlockHash]; ok {
			t.Fatalf("duplicate SourceAccountBlockHash %x shared by %q and %q", spec.SourceAccountBlockHash, other, spec.ID)
		}
		bySrc[spec.SourceAccountBlockHash] = spec.ID

		key := batchInput{batchID: spec.BatchID, idx: spec.Ctx.GlobalInputIndex}
		if other, ok := byBatchInput[key]; ok {
			t.Fatalf("duplicate (batch_id, global_input_index) %+v shared by %q and %q", key, other, spec.ID)
		}
		byBatchInput[key] = spec.ID
	}
}

// TestEventsBoundFollowsRuntimeConfig runs CV-LIMIT-5, a result with exactly 64 events,
// through the real plugin: it succeeds under the Phase 1 bound and faults under a bound one
// below it.
func TestEventsBoundFollowsRuntimeConfig(t *testing.T) {
	chainID := hashOf(crypto.Hash([]byte("ZENON_WASM_L2:"), []byte("testnet")))

	var spec vectorSpec
	found := false
	for _, s := range callVectors(t) {
		if s.ID == "CV-LIMIT-5" {
			spec, found = s, true
		}
	}
	if !found {
		t.Fatal("CV-LIMIT-5 is not among the call vectors")
	}
	spec.SourceAccountBlockHash = sourceHash(spec.ID)

	spec.WantStatus = codec.StatusSuccess
	if got := generateVector(t, spec, chainID, codec.Phase1RuntimeConfig()).Receipt.EventCount; got != 64 {
		t.Fatalf("EventCount under the Phase 1 bound = %d, want 64", got)
	}

	cfg := codec.Phase1RuntimeConfig()
	cfg.MaxEventsPerExecution = codec.MaxEventsPerExecution - 1
	spec.WantStatus = codec.StatusRuntimeFault
	if got := generateVector(t, spec, chainID, cfg).Receipt.EventCount; got != 0 {
		t.Fatalf("EventCount under max_events_per_execution %d = %d, want 0", cfg.MaxEventsPerExecution, got)
	}
}

// TestAbortBoundFollowsRuntimeConfig runs a contract that aborts with revert data through
// the real plugin: the longest revert data env.abort accepts is the config's max_return_data.
func TestAbortBoundFollowsRuntimeConfig(t *testing.T) {
	chainID := hashOf(crypto.Hash([]byte("ZENON_WASM_L2:"), []byte("testnet")))

	var spec vectorSpec
	found := false
	for _, s := range callVectors(t) {
		if s.ID == "CV-ABORT-3" {
			spec, found = s, true
		}
	}
	if !found {
		t.Fatal("CV-ABORT-3 is not among the call vectors")
	}
	spec.SourceAccountBlockHash = sourceHash(spec.ID)

	raised := codec.Phase1RuntimeConfig()
	raised.MaxReturnData = codec.MaxReturnData + 1
	longer := spec
	longer.Module = buildWasmModule(runModuleSpec([]string{"abort"}, 1, []byte{0x00},
		abortCallBody(7, blobOffset, int32(raised.MaxReturnData)), []dataSeg{{offset: blobOffset, bytes: revertPattern(int(raised.MaxReturnData))}}))
	longer.WantStatus = codec.StatusRevert
	generateVector(t, longer, chainID, raised)

	lowered := codec.Phase1RuntimeConfig()
	lowered.MaxReturnData = codec.MaxReturnData - 1
	spec.WantStatus = codec.StatusResultTooLarge
	generateVector(t, spec, chainID, lowered)
}

// TestGenerateVectors rebuilds the whole artifact by running every vector end to end and
// compares it against the checked-in file, writing the file instead when -update is set.
func TestGenerateVectors(t *testing.T) {
	chainID := hashOf(crypto.Hash([]byte("ZENON_WASM_L2:"), []byte("testnet")))

	specs := spineVectors(t)
	specs = append(specs, callVectors(t)...)
	deploySpecs := append(deployVectors(t), acceptedVectors(t)...)
	unsupported := unsupportedVector()
	unsupported.SourceAccountBlockHash = sourceHash(unsupported.ID)
	for _, group := range [][]vectorSpec{specs, deploySpecs} {
		for i := range group {
			group[i].SourceAccountBlockHash = sourceHash(group[i].ID)
		}
	}
	assertUniqueIdentities(t, append(append(append([]vectorSpec{}, specs...), deploySpecs...), unsupported))

	vectors := make([]vectorJSON, 0, len(specs)+len(deploySpecs)+1)
	for _, spec := range specs {
		vectors = append(vectors, generateVector(t, spec, chainID, codec.Phase1RuntimeConfig()))
	}
	for _, spec := range deploySpecs {
		vectors = append(vectors, generateDeployVector(t, spec))
	}
	vectors = append(vectors, generateUnsupportedVector(t, unsupported, 9, chainID))

	// The pair (batch_id, global_input_index) is unique, so the order is total.
	sort.SliceStable(vectors, func(i, j int) bool {
		if vectors[i].BatchID != vectors[j].BatchID {
			return vectors[i].BatchID < vectors[j].BatchID
		}
		return vectors[i].GlobalInputIndex < vectors[j].GlobalInputIndex
	})

	assertChainedRoots(t, vectors, [][2]string{
		{"EXEC-UPGRADE-2", "EXEC-DEPLOY-2"},
		{"EXEC-TRANSFER-1", "EXEC-UPGRADE-2"},
		{"EXEC-TRANSFER-2", "EXEC-TRANSFER-1"},
		{"CV-UPGRADE-RENOUNCED-1", "EXEC-TRANSFER-2"},
		{"CV-TRANSFER-UNAUTH-1", "EXEC-UPGRADE-2"},
		{"CV-UPGRADE-UNAUTH-2", "EXEC-UPGRADE-2"},
		{"CV-UPGRADE-ORDER-1", "EXEC-UPGRADE-2"},
		{"CV-UPGRADE-INVALID-1", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-ROW-1", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-PLAIN-1", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-TRANSFER-CHUNKED-1", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-REFUND-1", "EXEC-UPGRADE-2"},
		{"CV-UPGRADE-SAMEHASH-1", "EXEC-UPGRADE-2"},
		{"CV-UPGRADE-SAMEHASH-2", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-GRAMMAR-1", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-GRAMMAR-2", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-GRAMMAR-3", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-GRAMMAR-4", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-REFUND-2", "EXEC-UPGRADE-2"},
		{"CV-DEPLOYER-REFUND-4", "EXEC-UPGRADE-2"},
	})

	file := vectorFile{
		Artifact:               "execution-conformance-v1",
		ExecutionResultVersion: codec.ExecutionResultVersion,
		ReceiptVersion:         codec.ReceiptVersion,
		ContextVersion:         codec.RuntimeProfileVersion,
		MeteringVersion:        codec.MeteringVersion,
		Hash:                   "SHA3-256 (FIPS-202)",
		NetworkName:            "testnet",
		ChainID:                hex.EncodeToString(chainID[:]),
		RuntimeConfig:          runtimeConfigJSON(codec.Phase1RuntimeConfig()),
		Notes: []string{
			"gas_used is a function of metering_version and of the wazero version pinned in go.mod, which this file does not record.",
		},
		Vectors: vectors,
	}

	got, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent: %v", err)
	}
	got = append(got, '\n')

	if *updateVectors {
		if err := os.WriteFile(vectorFilePath, got, 0o644); err != nil {
			t.Fatalf("WriteFile(%s): %v", vectorFilePath, err)
		}
	}

	want, err := os.ReadFile(vectorFilePath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", vectorFilePath, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("generated artifact does not match %s; run with -update to regenerate it", vectorFilePath)
	}
}

// assertChainedRoots asserts, for each (y, x) pair, that vector y's pre_state_root equals
// vector x's post_state_root: y's ExtraPreState was hand-copied from x's post-state, and this
// is the exact check that the copy is right, exact because every vector named here starts
// generateDeployVector's store from empty.
func assertChainedRoots(t *testing.T, vectors []vectorJSON, pairs [][2]string) {
	t.Helper()
	byID := make(map[string]vectorJSON, len(vectors))
	for _, v := range vectors {
		byID[v.ID] = v
	}
	for _, pair := range pairs {
		y, ok := byID[pair[0]]
		if !ok {
			t.Fatalf("assertChainedRoots: vector %q not found", pair[0])
		}
		x, ok := byID[pair[1]]
		if !ok {
			t.Fatalf("assertChainedRoots: vector %q not found", pair[1])
		}
		if y.PreStateRoot != x.PostStateRoot {
			t.Fatalf("%s.pre_state_root = %s, want %s.post_state_root = %s", y.ID, y.PreStateRoot, x.ID, x.PostStateRoot)
		}
	}
}

// --- the tripwire.

// vectorFileDigest is the hand-recorded SHA-256 of the whole checked-in artifact. -update can
// rewrite the JSON but cannot rewrite this literal. Digesting the whole file, not just the
// module bytes, is what stops a hand-edited gas_used or receipt_hex being laundered through a
// regeneration. Stdlib SHA-256, not the protocol's SHA3-256: this is a repository integrity
// check, not a consensus value.
const vectorFileDigest = "094891bd628cff06d6aa9028af6d8292849556def6ff607b7003b250d262772a"

// TestVectorFileDigest fails loudly if the artifact's bytes changed.
func TestVectorFileDigest(t *testing.T) {
	data, err := os.ReadFile(vectorFilePath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", vectorFilePath, err)
	}
	sum := sha256.Sum256(data)
	got := hex.EncodeToString(sum[:])
	if got != vectorFileDigest {
		t.Fatalf("%s changed: got SHA-256 %s, want %s. A changed conformance artifact is a consensus change and must be reviewed; if the change is intentional, update the vectorFileDigest literal in vectors_test.go to %s.",
			vectorFilePath, got, vectorFileDigest, got)
	}
}

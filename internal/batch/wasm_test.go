package batch

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm"
)

// exec008Fixture is the minimal subset of the execution-conformance-v1.json schema this test
// needs from vector EXEC-008: the module bytes and the two pre_state leaves. The fixture file
// is normative, read here, never written.
type exec008Fixture struct {
	Vectors []execVector `json:"vectors"`
}

// execVector is the subset of one vector's fields these tests read.
type execVector struct {
	ID               string            `json:"id"`
	GlobalInputIndex uint64            `json:"global_input_index"`
	ModuleWasmHex    string            `json:"module_wasm_hex"`
	PreState         map[string]string `json:"pre_state"`
	Receipt          struct {
		ContractID string `json:"contract_id"`
	} `json:"receipt"`
}

func loadExec008(t *testing.T) (moduleBytes []byte, preState map[trie.Path][]byte) {
	t.Helper()
	return loadModuleAndPreState(t, loadExecVector(t, "EXEC-008"))
}

// loadModuleAndPreState decodes v's module and its pre_state leaves.
func loadModuleAndPreState(t *testing.T, v execVector) (moduleBytes []byte, preState map[trie.Path][]byte) {
	t.Helper()
	mb, err := hex.DecodeString(v.ModuleWasmHex)
	if err != nil {
		t.Fatalf("decode module_wasm_hex: %v", err)
	}
	ps := make(map[trie.Path][]byte, len(v.PreState))
	for pathHex, valHex := range v.PreState {
		pb, err := hex.DecodeString(pathHex)
		if err != nil {
			t.Fatalf("decode pre_state path %q: %v", pathHex, err)
		}
		var p trie.Path
		copy(p[:], pb)
		val, err := hex.DecodeString(valHex)
		if err != nil {
			t.Fatalf("decode pre_state value %q: %v", valHex, err)
		}
		ps[p] = val
	}
	return mb, ps
}

// loadExecVector reads one vector's raw fields out of the checked-in execution conformance
// artifact, normative, read here, never written.
func loadExecVector(t *testing.T, id string) execVector {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "plugins", "wasm", "testdata", "execution-conformance-v1.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var f exec008Fixture
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	for _, v := range f.Vectors {
		if v.ID == id {
			return v
		}
	}
	t.Fatalf("%s not found in plugins/wasm/testdata/execution-conformance-v1.json", id)
	panic("unreachable")
}

// loadModule reads one vector's module_wasm_hex.
func loadModule(t *testing.T, id string) []byte {
	t.Helper()
	v := loadExecVector(t, id)
	mb, err := hex.DecodeString(v.ModuleWasmHex)
	if err != nil {
		t.Fatalf("%s: decode module_wasm_hex: %v", id, err)
	}
	return mb
}

func mustHexHash(t *testing.T, s string) types.Hash {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("decode hash %q: %v", s, err)
	}
	var h types.Hash
	if len(b) != len(h) {
		t.Fatalf("hash %q is %d bytes, want %d", s, len(b), len(h))
	}
	copy(h[:], b)
	return h
}

// deployerInput returns a kind-8 input from sender at index idx
// carrying call to WASM_DEPLOYER, with the payload as SourceData.
func deployerInput(t *testing.T, src types.Hash, idx uint64, sender types.Address, call codec.DeployerCall) ledger.Input {
	t.Helper()
	payload := call.Encode()
	data, err := codec.Input{SourceAccountBlockHash: src, Args: codec.ChunkedInputFinalizeArgs{
		TargetContract: codec.WasmDeployer,
		PlasmaLimit:    10_000_000,
		PayloadHash:    hashOf(crypto.Hash(payload)),
		TotalSize:      uint64(len(payload)),
		ChunksHash:     codec.PayloadChunksHash(payload),
	}}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode deployer input: %v", err)
	}
	return ledger.Input{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: idx, L1Sender: sender, SourceData: payload}, Payload: data}
}

// --- test 8: end-to-end through the real wasm.Plugin ---

func TestDriverEndToEndThroughWasmPlugin(t *testing.T) {
	moduleBytes, preState := loadExec008(t)

	plugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("wasm.New: %v", err)
	}
	t.Cleanup(func() { plugin.Close() })

	store := openTestStore(t)

	// Seed the target's two pre_state leaves directly, before batch.New: Config.Store requires
	// the driver to own the store exclusively from construction, and the deploy only
	// populates the code store (below), never this contract's own leaves.
	var seed []domain.StateDiffEntry
	for path, val := range preState {
		seed = append(seed, domain.StateDiffEntry{Path: path, Value: val})
	}
	if _, err := store.Apply(seed); err != nil {
		t.Fatalf("seed pre_state: %v", err)
	}

	deployer := types.Address{7}
	src := hashN(1)
	target := mustHexHash(t, "1111111111111111111111111111111111111111111111111111111111111111")

	encode := func(args codec.InputArgs) []byte {
		t.Helper()
		b, err := (codec.Input{SourceAccountBlockHash: src, Args: args}).Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("encode input: %v", err)
		}
		return b
	}

	metadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable}.Encode()
	deployCall := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: moduleBytes}
	call := encode(codec.CallL2Args{TargetContract: target, PlasmaLimit: 10_000_000, DepositAsset: codec.AssetID{}, DepositAmount: codec.U256{}})

	inputs := []ledger.Input{
		deployerInput(t, src, 0, deployer, deployCall),
		// The module hard-codes global_input_index 1005; the deploy input's index is
		// otherwise unconstrained (the driver does no index arithmetic).
		{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 1005, L1Sender: deployer, Caps: allCaps(codec.U256{0x80})}, Payload: call},
	}

	cfg := Config{
		DomainID:     1,
		ExecutorID:   types.Address{9},
		Domain:       plugin,
		Store:        store,
		Inputs:       &fakeInputSource{inputs: inputs},
		Bundles:      newFakeBundleStore(),
		Receipts:     newFakeReceiptStore(),
		FirstBatchID: 1,
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	if len(got.Receipts) != 2 {
		t.Fatalf("len(Receipts) = %d, want 2", len(got.Receipts))
	}

	decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(decoded) != 2 {
		t.Fatalf("len(decoded) = %d, want 2", len(decoded))
	}

	var kind8Found bool
	var callResult codec.ExecutionResult
	for _, rec := range decoded {
		if len(rec.InputData) == 0 {
			continue
		}
		switch rec.InputData[0] {
		case 8:
			kind8Found = true
			if !bytes.Equal(rec.ChunkData, deployCall.Encode()) {
				t.Fatalf("ChunkData = %x, want the DEPLOY payload", rec.ChunkData)
			}
		case 0:
			callResult, err = codec.DecodeExecutionResult(rec.ExecutionResult, codec.Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("decode call ExecutionResult: %v", err)
			}
		}
	}
	if !kind8Found {
		t.Fatalf("no kind-8 bundle record found")
	}

	deployReceipt := got.Receipts[0]
	if deployReceipt.Status != codec.StatusSuccess {
		t.Fatalf("deploy receipt Status = %v, want SUCCESS", deployReceipt.Status)
	}

	callReceipt := got.Receipts[1]
	if callReceipt.Status != codec.StatusSuccess {
		t.Fatalf("call receipt Status = %v, want SUCCESS", callReceipt.Status)
	}
	if callReceipt.OutboxCount != 1 {
		t.Fatalf("call receipt OutboxCount = %d, want 1", callReceipt.OutboxCount)
	}

	if len(callResult.Outbox) != 1 {
		t.Fatalf("call ExecutionResult Outbox = %+v, want exactly one message", callResult.Outbox)
	}
	withdrawal, ok := callResult.Outbox[0].Target.(codec.L1Withdrawal)
	if !ok {
		t.Fatalf("call outbox message Target = %T, want codec.L1Withdrawal", callResult.Outbox[0].Target)
	}

	var summaryDebit codec.U256
	var found bool
	for _, e := range got.Commitment.AssetFlowSummary {
		if e.Asset == withdrawal.Asset {
			found = true
			summaryDebit = e.WithdrawalDebit
		}
	}
	if !found {
		t.Fatalf("no AssetFlowSummary entry for the withdrawn asset %x", withdrawal.Asset)
	}
	if summaryDebit != withdrawal.Amount {
		t.Fatalf("AssetFlowSummary WithdrawalDebit = %x, want the withdrawn amount %x", summaryDebit, withdrawal.Amount)
	}
}

// TestDriverBurnThroughWasmPlugin runs CV-CUSTODY-7 through the driver: a contract burns 300 of
// a custody balance of 1000. The burn reaches the asset flow summary and the outbox root with a
// verifiable proof, and the bundle proves the custody leaf before the debit.
func TestDriverBurnThroughWasmPlugin(t *testing.T) {
	vec := loadExecVector(t, "CV-CUSTODY-7")
	moduleBytes, preState := loadModuleAndPreState(t, vec)
	cid := mustHexHash(t, vec.Receipt.ContractID)

	plugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("wasm.New: %v", err)
	}
	t.Cleanup(func() { plugin.Close() })

	store := openTestStore(t)
	var seed []domain.StateDiffEntry
	for path, val := range preState {
		seed = append(seed, domain.StateDiffEntry{Path: path, Value: val})
	}
	if _, err := store.Apply(seed); err != nil {
		t.Fatalf("seed pre_state: %v", err)
	}

	deployer := types.Address{7}
	src := hashN(1)
	metadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable}.Encode()
	deployCall := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: moduleBytes}
	call, err := codec.Input{SourceAccountBlockHash: src, Args: codec.CallL2Args{TargetContract: cid, PlasmaLimit: 10_000_000}}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode call: %v", err)
	}
	inputs := []ledger.Input{
		deployerInput(t, src, 0, deployer, deployCall),
		{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: vec.GlobalInputIndex, L1Sender: deployer, Caps: allCaps(codec.U256{0x80})}, Payload: call},
	}
	d, err := New(Config{
		DomainID:     1,
		ExecutorID:   types.Address{9},
		Domain:       plugin,
		Store:        store,
		Inputs:       &fakeInputSource{inputs: inputs},
		Bundles:      newFakeBundleStore(),
		Receipts:     newFakeReceiptStore(),
		FirstBatchID: 1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	if len(got.Receipts) != 2 || got.Receipts[1].Status != codec.StatusSuccess {
		t.Fatalf("receipts = %+v, want a SUCCESS call receipt", got.Receipts)
	}

	records, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	var callRecord codec.BundleInputRecord
	for _, rec := range records {
		if rec.GlobalInputIndex == vec.GlobalInputIndex {
			callRecord = rec
		}
	}
	result, err := codec.DecodeExecutionResult(callRecord.ExecutionResult, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("decode call ExecutionResult: %v", err)
	}
	if len(result.Outbox) != 1 {
		t.Fatalf("call outbox = %+v, want exactly the burn", result.Outbox)
	}
	burn, ok := result.Outbox[0].Target.(codec.L1Burn)
	if !ok || burn.Amount != (codec.U256{31: 0x2c, 30: 0x01}) {
		t.Fatalf("call outbox message = %+v, want an L1Burn of 300", result.Outbox[0].Target)
	}

	var debit codec.U256
	for _, e := range got.Commitment.AssetFlowSummary {
		if e.Asset == burn.Asset {
			debit = e.WithdrawalDebit
		}
	}
	if debit != burn.Amount {
		t.Fatalf("AssetFlowSummary WithdrawalDebit = %x, want the burned amount %x", debit, burn.Amount)
	}

	ws, err := Withdrawals(got.Bundle, got.Commitment.OutboxRoot)
	if err != nil || len(ws) != 1 {
		t.Fatalf("Withdrawals = %d entries, %v; want exactly the burn", len(ws), err)
	}
	msg, err := codec.DecodeOutboxMessage(ws[0].Message)
	if err != nil || msg.Target != (codec.L1Burn{Asset: burn.Asset, Amount: burn.Amount}) {
		t.Fatalf("Withdrawals message = %+v, %v; want the L1Burn", msg, err)
	}
	if err := codec.VerifyMerkleProof(got.Commitment.OutboxRoot, ws[0].Message, ws[0].Proof); err != nil {
		t.Fatalf("VerifyMerkleProof: %v", err)
	}

	thousand, sevenHundred := codec.U256{30: 0x03, 31: 0xe8}, codec.U256{30: 0x02, 31: 0xbc}
	var custody trie.Path
	copy(custody[:], crypto.Hash(cid[:], []byte{0x00, 0x06}, burn.Asset[:]))
	var proved bool
	for _, w := range callRecord.Witnesses {
		if w.DerivedKey == custody {
			proved = true
			if w.Form != codec.WitnessValue || !bytes.Equal(w.Value, thousand[:]) {
				t.Fatalf("custody witness = form %d value %x, want form %d and 1000 as 32 bytes", w.Form, w.Value, codec.WitnessValue)
			}
		}
	}
	if !proved {
		t.Fatalf("the call record's witnesses do not prove the custody leaf %x", custody)
	}
	var diffed bool
	for _, e := range result.StateDiff {
		if e.Key == custody {
			diffed = true
			if !bytes.Equal(e.Value, sevenHundred[:]) {
				t.Fatalf("custody StateDiff value = %x, want 700 as 32 bytes", e.Value)
			}
		}
	}
	if !diffed {
		t.Fatalf("the call's StateDiff has no entry for the custody leaf %x", custody)
	}
}

// --- ownership lifecycle: deploy, upgrade, transfer, replayed from the DA bundle alone.

// TestDriverOwnershipLifecycleReplaysFromDA drives a full deploy/upgrade/transfer sequence
// through the real driver and wasm.Plugin, then replays the decoded bundle against a fresh
// plugin and code store, verifying every witness and re-deriving each record's
// ExecutionResult from nothing but the record's own input, chunk data and witnesses.
func TestDriverOwnershipLifecycleReplaysFromDA(t *testing.T) {
	moduleA := loadModule(t, "EXEC-DEPLOY-1")
	moduleB := loadModule(t, "EXEC-UPGRADE-1")

	plugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("wasm.New: %v", err)
	}
	t.Cleanup(func() { plugin.Close() })

	store := openTestStore(t)

	deployer := types.Address{0xAA} // D
	newOwner := types.Address{0xBB} // N
	src := hashN(1)

	ownerMetadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable, Owner: deployer}.Encode()

	const deployIdx = 0
	testnetChainID := hashOf(crypto.Hash([]byte("ZENON_WASM_L2:"), []byte("testnet")))
	var idxBuf [8]byte
	binary.BigEndian.PutUint64(idxBuf[:], deployIdx)
	contractC := hashOf(crypto.Hash(deployer[:], idxBuf[:], testnetChainID[:]))

	encode := func(args codec.InputArgs) []byte {
		t.Helper()
		b, err := (codec.Input{SourceAccountBlockHash: src, Args: args}).Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("encode input: %v", err)
		}
		return b
	}

	inputs := []ledger.Input{
		deployerInput(t, src, deployIdx, deployer, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: ownerMetadata, Bytecode: moduleA}),
		deployerInput(t, src, 1, deployer, codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: contractC, Bytecode: moduleB}),
		{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 2, L1Sender: deployer}, Payload: encode(codec.CallL2Args{
			TargetContract: codec.WasmDeployer,
			PlasmaLimit:    10_000_000,
			Payload:        codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: contractC, Metadata: newOwner[:]}.Encode(),
		})},
	}

	cfg := Config{
		DomainID:     1,
		ExecutorID:   types.Address{9},
		Domain:       plugin,
		Store:        store,
		Inputs:       &fakeInputSource{inputs: inputs},
		Bundles:      newFakeBundleStore(),
		Receipts:     newFakeReceiptStore(),
		FirstBatchID: 1,
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	if len(got.Receipts) != len(inputs) {
		t.Fatalf("len(Receipts) = %d, want %d", len(got.Receipts), len(inputs))
	}
	for i, rec := range got.Receipts {
		if rec.Status != codec.StatusSuccess {
			t.Fatalf("receipt %d Status = %v, want SUCCESS", i, rec.Status)
		}
	}

	decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(decoded) != len(inputs) {
		t.Fatalf("len(decoded) = %d, want %d", len(decoded), len(inputs))
	}

	// Replay against a fresh plugin (so the code store accumulates only what this replay
	// itself decodes) and a fresh state store reseeded, per record, from that record's own
	// witness set alone.
	replayPlugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("wasm.New (replay): %v", err)
	}
	t.Cleanup(func() { replayPlugin.Close() })

	for i, rec := range decoded {
		er, err := codec.DecodeExecutionResult(rec.ExecutionResult, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("record %d: DecodeExecutionResult: %v", i, err)
		}

		witnessKeys := make(map[trie.Path]bool, len(rec.Witnesses))
		var seed []domain.StateDiffEntry
		for _, w := range rec.Witnesses {
			witnessKeys[w.DerivedKey] = true
			if w.Value != nil {
				ok, err := trie.VerifyProofByPath(er.PreStateRoot, w.DerivedKey, w.Value, w.Proof)
				if err != nil || !ok {
					t.Fatalf("record %d: VerifyProofByPath(%x): ok=%v err=%v", i, w.DerivedKey, ok, err)
				}
				seed = append(seed, domain.StateDiffEntry{Path: w.DerivedKey, Value: w.Value})
			} else {
				ok, err := trie.VerifyAbsenceByPath(er.PreStateRoot, w.DerivedKey, w.Proof)
				if err != nil || !ok {
					t.Fatalf("record %d: VerifyAbsenceByPath(%x): ok=%v err=%v", i, w.DerivedKey, ok, err)
				}
			}
		}

		replayStore := openTestStore(t)
		if _, err := replayStore.Apply(seed); err != nil {
			t.Fatalf("record %d: seed replay store: %v", i, err)
		}
		acc := replayStore.Accessor()

		ctx := inputs[i].Ctx
		ctx.SourceData = rec.ChunkData
		decodedInput, err := replayPlugin.DecodeInput(ctx, rec.InputData)
		if err != nil {
			t.Fatalf("record %d: DecodeInput: %v", i, err)
		}
		eff, err := replayPlugin.Apply(acc, decodedInput)
		if err != nil {
			t.Fatalf("record %d: Apply: %v", i, err)
		}
		if eff.Status != codec.StatusSuccess {
			t.Fatalf("record %d: replayed Status = %v, want SUCCESS", i, eff.Status)
		}

		for _, w := range acc.Witnesses() {
			if !witnessKeys[w.Path] {
				t.Fatalf("record %d: accessor observed %x, which is not a witness key", i, w.Path)
			}
		}

		replayedER := codec.ExecutionResult{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: rec.GlobalInputIndex,
			PreStateRoot:     er.PreStateRoot,
			PostStateRoot:    er.PostStateRoot,
			StateDiff:        toDerivedStateDiff(eff.StateDiff),
			Events:           eff.Events,
			Outbox:           eff.OutboxMessages,
			ReturnData:       eff.ReturnData,
			ClaimedDeposit:   eff.ClaimedDeposit,
		}
		replayedBytes, err := replayedER.Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("record %d: Encode replayed ExecutionResult: %v", i, err)
		}
		if !bytes.Equal(replayedBytes, rec.ExecutionResult) {
			t.Fatalf("record %d: replayed ExecutionResult != bundle record's:\n got  %x\n want %x", i, replayedBytes, rec.ExecutionResult)
		}
	}
}

// --- the witness charge matches the keys the driver proves.

// TestWitnessKeyGasMatchesDriverWitnesses runs conformance vector CV-WITNESS-1 through the
// driver: the call's gas_used is the vector's, and its bundle record proves exactly the six keys
// the vector's gas charged a witness cost for (the target's code-hash, pre-code-hash and quota
// keys, and the keys A, B and C). Each proven key's witness form is the
// vector's.
func TestWitnessKeyGasMatchesDriverWitnesses(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "plugins", "wasm", "testdata", "execution-conformance-v1.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var file struct {
		Vectors []struct {
			ID               string            `json:"id"`
			ModuleWasmHex    string            `json:"module_wasm_hex"`
			PreState         map[string]string `json:"pre_state"`
			WitnessKeys      []string          `json:"witness_keys"`
			WitnessForms     []int             `json:"witness_forms"`
			GlobalInputIndex uint64            `json:"global_input_index"`
			Status           string            `json:"status"`
			GasUsed          uint64            `json:"gas_used"`
			Receipt          struct {
				ContractID string `json:"contract_id"`
			} `json:"receipt"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	vec := -1
	for i, v := range file.Vectors {
		if v.ID == "CV-WITNESS-1" {
			vec = i
		}
	}
	if vec < 0 {
		t.Fatal("CV-WITNESS-1 not found in plugins/wasm/testdata/execution-conformance-v1.json")
	}
	v := file.Vectors[vec]
	moduleBytes, err := hex.DecodeString(v.ModuleWasmHex)
	if err != nil {
		t.Fatalf("decode module_wasm_hex: %v", err)
	}
	target := mustHexHash(t, v.Receipt.ContractID)

	plugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("wasm.New: %v", err)
	}
	t.Cleanup(func() { plugin.Close() })

	store := openTestStore(t)
	var seed []domain.StateDiffEntry
	for pathHex, valHex := range v.PreState {
		pb, err := hex.DecodeString(pathHex)
		if err != nil {
			t.Fatalf("decode pre_state path: %v", err)
		}
		val, err := hex.DecodeString(valHex)
		if err != nil {
			t.Fatalf("decode pre_state value: %v", err)
		}
		var p trie.Path
		copy(p[:], pb)
		seed = append(seed, domain.StateDiffEntry{Path: p, Value: val})
	}
	if _, err := store.Apply(seed); err != nil {
		t.Fatalf("seed pre_state: %v", err)
	}

	deployer := types.Address{7}
	src := hashN(1)
	encode := func(args codec.InputArgs) []byte {
		t.Helper()
		b, err := (codec.Input{SourceAccountBlockHash: src, Args: args}).Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("encode input: %v", err)
		}
		return b
	}
	metadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable}.Encode()
	inputs := []ledger.Input{
		deployerInput(t, src, 0, deployer, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: moduleBytes}),
		// The module's blob names the vector's own global_input_index.
		{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: v.GlobalInputIndex, L1Sender: deployer, Caps: allCaps(codec.U256{0x80})}, Payload: encode(
			codec.CallL2Args{TargetContract: target, PlasmaLimit: 10_000_000, DepositAsset: codec.AssetID{}, DepositAmount: codec.U256{}})},
	}

	d, err := New(Config{
		DomainID:     1,
		ExecutorID:   types.Address{9},
		Domain:       plugin,
		Store:        store,
		Inputs:       &fakeInputSource{inputs: inputs},
		Bundles:      newFakeBundleStore(),
		Receipts:     newFakeReceiptStore(),
		FirstBatchID: 1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	callReceipt := got.Receipts[1]
	if callReceipt.Status != codec.StatusSuccess {
		t.Fatalf("call receipt Status = %v, want SUCCESS", callReceipt.Status)
	}
	if callReceipt.GasUsed != v.GasUsed {
		t.Fatalf("call receipt GasUsed = %d, want the vector's %d", callReceipt.GasUsed, v.GasUsed)
	}

	decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	var callRecord *codec.BundleInputRecord
	for i := range decoded {
		if len(decoded[i].InputData) > 0 && decoded[i].InputData[0] == 0 {
			callRecord = &decoded[i]
		}
	}
	if callRecord == nil {
		t.Fatal("no kind-0 bundle record found")
	}

	derive := func(key []byte) trie.Path {
		var p trie.Path
		copy(p[:], crypto.Hash(target[:], key))
		return p
	}
	want := map[trie.Path]bool{}
	for _, key := range [][]byte{{0x00, 0x01}, {0x00, 0x02}, {0x00, 0x05}, []byte("keyA"), []byte("keyB"), []byte("keyC")} {
		want[derive(key)] = true
	}
	if len(callRecord.Witnesses) != len(want) {
		t.Fatalf("record proves %d keys, want %d", len(callRecord.Witnesses), len(want))
	}
	for _, w := range callRecord.Witnesses {
		if !want[w.DerivedKey] {
			t.Fatalf("record proves unexpected key %x", w.DerivedKey)
		}
	}

	if len(v.WitnessForms) != len(v.WitnessKeys) {
		t.Fatalf("vector has %d witness_forms for %d witness_keys", len(v.WitnessForms), len(v.WitnessKeys))
	}
	wantForm := make(map[string]int, len(v.WitnessKeys))
	for i, k := range v.WitnessKeys {
		wantForm[k] = v.WitnessForms[i]
	}
	for _, w := range callRecord.Witnesses {
		k := hex.EncodeToString(w.DerivedKey[:])
		if f, ok := wantForm[k]; !ok || int(w.Form) != f {
			t.Fatalf("record's form for key %s = %d, the vector's is %d (present %v)", k, w.Form, f, ok)
		}
	}
}

func TestDriverHaltsOnBytesThatAreNotTheAcceptedChunks(t *testing.T) {
	metadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable}.Encode()
	payload := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: loadModule(t, "EXEC-008")}.Encode()
	tampered := append([]byte(nil), payload...)
	tampered[len(tampered)-1] ^= 1

	kind8 := func(t *testing.T, source []byte, chunksHash types.Hash) ledger.Input {
		t.Helper()
		data, err := codec.Input{SourceAccountBlockHash: hashN(1), Args: codec.ChunkedInputFinalizeArgs{
			TargetContract: codec.WasmDeployer,
			PlasmaLimit:    10_000_000,
			PayloadHash:    hashOf(crypto.Hash(payload)),
			TotalSize:      uint64(len(payload)),
			ChunksHash:     chunksHash,
		}}.Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("encode input: %v", err)
		}
		return ledger.Input{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 0, L1Sender: types.Address{7}, SourceData: source}, Payload: data}
	}
	driverFor := func(t *testing.T, in ledger.Input) (*Driver, *fakeReceiptStore, *fakeBundleStore) {
		t.Helper()
		plugin, err := wasm.New(wasm.Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
		if err != nil {
			t.Fatalf("wasm.New: %v", err)
		}
		t.Cleanup(func() { plugin.Close() })
		receipts, bundles := newFakeReceiptStore(), newFakeBundleStore()
		d, err := New(Config{
			DomainID:     1,
			ExecutorID:   types.Address{9},
			Domain:       plugin,
			Store:        openTestStore(t),
			Inputs:       &fakeInputSource{inputs: []ledger.Input{in}},
			Bundles:      bundles,
			Receipts:     receipts,
			FirstBatchID: 1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return d, receipts, bundles
	}

	halts := map[string]ledger.Input{
		"bytes that are not the accepted chunks get no receipt":                          kind8(t, tampered, codec.PayloadChunksHash(payload)),
		"bytes that hash to payload_hash but are not the accepted chunks get no receipt": kind8(t, payload, codec.PayloadChunksHash(tampered)),
	}
	for name, in := range halts {
		t.Run(name, func(t *testing.T) {
			d, receipts, bundles := driverFor(t, in)
			_, ok, err := d.NextBatch()
			if ok || !errors.Is(err, wasm.ErrChunksHashMismatch) {
				t.Fatalf("NextBatch: ok=%v err=%v, want ok=false and an error wrapping ErrChunksHashMismatch", ok, err)
			}
			if len(receipts.puts) != 0 || len(bundles.m) != 0 {
				t.Fatalf("stored %d receipts and %d bundles, want none", len(receipts.puts), len(bundles.m))
			}
		})
	}

	t.Run("accepted chunks that do not hash to payload_hash are VALIDATION_FAILED", func(t *testing.T) {
		d, receipts, _ := driverFor(t, kind8(t, tampered, codec.PayloadChunksHash(tampered)))
		got, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		if len(got.Receipts) != 1 || got.Receipts[0].InputIndex != 0 || got.Receipts[0].Status != codec.StatusValidationFailed {
			t.Fatalf("Receipts = %+v, want one VALIDATION_FAILED receipt at input index 0", got.Receipts)
		}
		if len(receipts.puts) != 1 {
			t.Fatalf("receipt puts = %d, want 1", len(receipts.puts))
		}
	})
}

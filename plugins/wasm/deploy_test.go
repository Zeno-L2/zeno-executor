package wasm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// immutableMetadata is the 23-byte version-1 IMMUTABLE, zero-owner ContractMetadata encoding.
var immutableMetadata = codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable}.Encode()

// upgradeState builds a mapState seeding a deployed contract's keyCodeHash leaf plus an
// optionally present policy and owner.
func upgradeState(id, oldCodeHash types.Hash, policyPresent bool, policy []byte, ownerPresent bool, owner []byte) *mapState {
	values := map[domain.Path][]byte{
		derive(id, keyCodeHash): oldCodeHash[:],
	}
	if policyPresent {
		values[derive(id, keyUpgradePolicy)] = policy
	}
	if ownerPresent {
		values[derive(id, keyOwner)] = owner
	}
	return &mapState{values: values}
}

// assertUpgradeReads checks the fixed, branch-independent four-key read
// order.
func assertUpgradeReads(t *testing.T, state *mapState, id types.Hash) {
	t.Helper()
	want := []domain.Path{
		derive(id, keyCodeHash),
		derive(id, keyPreCodeHash),
		derive(id, keyUpgradePolicy),
		derive(id, keyOwner),
	}
	if !reflect.DeepEqual(state.reads, want) {
		t.Fatalf("read sequence = %v, want %v", state.reads, want)
	}
}

// buildElementModule builds a module.Validate-shaped module carrying a table of tableMin
// entries and one active element segment of one function index at elemOffset, so
// parseElements' bounds check is reachable. Sections are emitted in ascending id order:
// 1 type, 3 function, 4 table, 5 memory, 7 export, 9 element, 10 code.
func buildElementModule(tableMin, elemOffset uint32) []byte {
	var out []byte
	out = append(out, wasmHeader...)

	runType := encodeFuncType([]byte{0x7F, 0x7F}, []byte{0x7E})
	typeSec := appendVarU32(nil, 1)
	typeSec = append(typeSec, runType...)
	out = append(out, section(1, typeSec)...)

	funcSec := []byte{0x01, 0x00}
	out = append(out, section(3, funcSec)...)

	tableSec := appendVarU32([]byte{0x01, 0x70, 0x00}, tableMin)
	out = append(out, section(4, tableSec)...)

	memSec := []byte{0x01, 0x00, 0x01}
	out = append(out, section(5, memSec)...)

	exportSec := []byte{0x02}
	exportSec = appendName(exportSec, "memory")
	exportSec = append(exportSec, 0x02, 0x00)
	exportSec = appendName(exportSec, "run")
	exportSec = append(exportSec, 0x00, 0x00)
	out = append(out, section(7, exportSec)...)

	elemSec := appendVarU32(nil, 1) // 1 segment
	elemSec = append(elemSec, 0x00) // flags: active, implicit table 0
	elemSec = append(elemSec, 0x41)
	elemSec = appendVarS64(elemSec, int64(elemOffset))
	elemSec = append(elemSec, 0x0B)
	elemSec = appendVarU32(elemSec, 1) // 1 function index
	elemSec = append(elemSec, 0x00)    // func 0
	out = append(out, section(9, elemSec)...)

	body := []byte{0x00, 0x42, 0x00, 0x0B}
	codeSec := []byte{0x01}
	codeSec = appendVarU32(codeSec, uint32(len(body)))
	codeSec = append(codeSec, body...)
	out = append(out, section(10, codeSec)...)

	return out
}

// --- pure-function tests: contractID.

func TestContractIDFixedVector(t *testing.T) {
	var deployer types.Address
	for i := range deployer {
		deployer[i] = byte(i)
	}
	idx := uint64(0x0102030405060708)
	var chainID types.Hash
	for i := range chainID {
		chainID[i] = byte(i)
	}

	var beIdx [8]byte
	binary.BigEndian.PutUint64(beIdx[:], idx)
	preimage := append(append(append([]byte{}, deployer[:]...), beIdx[:]...), chainID[:]...)
	if len(preimage) != 60 {
		t.Fatalf("len(preimage) = %d, want 60", len(preimage))
	}
	want := hashOf(crypto.Hash(preimage))
	got := contractID(deployer, idx, chainID)
	if got != want {
		t.Fatalf("contractID = %x, want %x", got, want)
	}

	var leIdx [8]byte
	binary.LittleEndian.PutUint64(leIdx[:], idx)
	lePreimage := append(append(append([]byte{}, deployer[:]...), leIdx[:]...), chainID[:]...)
	leResult := hashOf(crypto.Hash(lePreimage))
	if got == leResult {
		t.Fatal("contractID matches a little-endian index encoding, want big-endian")
	}

	if contractID(deployer, idx+1, chainID) == got {
		t.Fatal("contractID unaffected by a change to globalInputIndex")
	}
	otherDeployer := deployer
	otherDeployer[0] ^= 0xFF
	if contractID(otherDeployer, idx, chainID) == got {
		t.Fatal("contractID unaffected by a change to deployer")
	}
	otherChain := chainID
	otherChain[0] ^= 0xFF
	if contractID(deployer, idx, otherChain) == got {
		t.Fatal("contractID unaffected by a change to chainID")
	}
}

func hasOwnerLeaf(eff domain.Effects) bool {
	for _, e := range eff.StateDiff {
		if e.Path == derive(eff.ContractID, keyOwner) {
			return true
		}
	}
	return false
}

// deployCall is a DEPLOY of raw with metadata.
func deployCall(raw, metadata []byte) codec.DeployerCall {
	return codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: raw}
}

// upgradeCall is an UPGRADE of contract id to raw.
func upgradeCall(id types.Hash, raw []byte) codec.DeployerCall {
	return codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: id, Bytecode: raw}
}

// transferCall is a TRANSFER_OWNERSHIP of contract id to owner.
func transferCall(id types.Hash, owner types.Address) codec.DeployerCall {
	return codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: id, Metadata: owner[:]}
}

// --- deploy: two deployers of one module, the success effects, metadata handling and
// module rejection.

func TestApplyDeployTwoDeployersSameCodeHash(t *testing.T) {
	const callIndex = 6
	blob := encodeEffects(t, codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: callIndex,
		StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("k"), Value: []byte("v")}},
		ReturnData:       []byte("ok"),
	})
	offset := uint32(1024)
	body := appendVarS64([]byte{0x42}, (int64(offset)<<32)|int64(len(blob)))
	body = append(body, 0x0B)
	raw := buildModule(&dataSeg{offset: offset, bytes: blob}, []byte{0x00}, body, 1)
	a := types.Address{1}
	b := types.Address{2}
	bMeta := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable, Owner: b}.Encode()

	p := newTestPlugin(t)
	deploy := func(sender types.Address, idx uint64, metadata []byte) domain.Effects {
		ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: idx, L1Sender: sender}
		return applyDeployerInput(t, p, &mapState{}, chunkedDeployer(ctx, deployCall(raw, metadata)))
	}
	effA := deploy(a, 7, immutableMetadata)
	effB := deploy(b, 8, bMeta)

	if effA.Status != codec.StatusSuccess || effB.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v/%v, want StatusSuccess for both", effA.Status, effB.Status)
	}
	if effA.ContractID != contractID(a, 7, p.chainID) || effB.ContractID != contractID(b, 8, p.chainID) {
		t.Fatalf("ContractIDs = %x/%x, want each derived from its own sender", effA.ContractID, effB.ContractID)
	}
	if effA.ContractID == effB.ContractID {
		t.Fatal("both deployments have one ContractID, want distinct ids")
	}
	if effA.CodeHash != effB.CodeHash {
		t.Fatalf("CodeHash = %x/%x, want one shared CodeHash", effA.CodeHash, effB.CodeHash)
	}
	if hasOwnerLeaf(effA) {
		t.Fatal("A's deploy carries a keyOwner leaf: it read B's metadata")
	}
	if !hasOwnerLeaf(effB) {
		t.Fatal("B's deploy has no keyOwner leaf: it did not read its own metadata")
	}

	for i, eff := range []domain.Effects{effA, effB} {
		state := &mapState{values: map[domain.Path][]byte{}}
		for _, e := range eff.StateDiff {
			state.values[e.Path] = e.Value
		}
		buy, err := p.Apply(state, Input{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: callIndex}, Args: codec.BuyStorageArgs{ContractID: eff.ContractID, Bytes: 4096}})
		if err != nil || buy.Status != codec.StatusSuccess {
			t.Fatalf("contract %d: buy: status %v, err %v", i, buy.Status, err)
		}
		for _, e := range buy.StateDiff {
			state.values[e.Path] = e.Value
		}
		call, err := p.Apply(state, Input{
			Ctx:  domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: callIndex, L1Sender: a},
			Args: codec.CallL2Args{TargetContract: eff.ContractID, PlasmaLimit: 10_000_000},
		})
		if err != nil || call.Status != codec.StatusSuccess {
			t.Fatalf("contract %d: call: status %v, err %v", i, call.Status, err)
		}
	}
}

func TestApplyDeploySuccess(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
	}{
		{"SmallModule", buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)},
		{"LargeModule", buildModule(&dataSeg{offset: 0, bytes: make([]byte, 16000)}, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t)
			sender := types.Address{1, 2, 3}
			codeHash := CodeHash(tc.raw)

			ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 42, L1Sender: sender}
			eff := applyDeployerInput(t, p, &mapState{}, chunkedDeployer(ctx, deployCall(tc.raw, immutableMetadata)))
			if eff.Status != codec.StatusSuccess {
				t.Fatalf("Status = %v, want StatusSuccess", eff.Status)
			}
			if eff.GasUsed != 0 {
				t.Fatalf("GasUsed = %d, want 0", eff.GasUsed)
			}
			wantID := contractID(sender, ctx.GlobalInputIndex, p.chainID)
			if eff.ContractID != wantID {
				t.Fatalf("ContractID = %x, want %x", eff.ContractID, wantID)
			}

			instrumented, err := module.Instrument(tc.raw, moduleLimits())
			if err != nil {
				t.Fatalf("Instrument: %v", err)
			}
			wantCodeHash := CodeHash(instrumented)
			if eff.CodeHash != wantCodeHash {
				t.Fatalf("CodeHash = %x, want %x", eff.CodeHash, wantCodeHash)
			}

			wantReturn := append(append([]byte{}, codeHash[:]...), wantCodeHash[:]...)
			if len(eff.ReturnData) != 64 || !bytes.Equal(eff.ReturnData, wantReturn) {
				t.Fatalf("ReturnData = %x, want %x", eff.ReturnData, wantReturn)
			}

			wantDiff := sortStateDiff([]domain.StateDiffEntry{
				{Path: derive(wantID, keyCodeHash), Value: wantCodeHash[:]},
				{Path: derive(wantID, keyPreCodeHash), Value: codeHash[:]},
				{Path: derive(wantID, keyUpgradePolicy), Value: []byte{policyImmutable}},
			})
			if !reflect.DeepEqual(eff.StateDiff, wantDiff) {
				t.Fatalf("StateDiff = %+v, want %+v", eff.StateDiff, wantDiff)
			}
			if eff.Events != nil || eff.OutboxMessages != nil {
				t.Fatalf("Events/OutboxMessages = %+v/%+v, want nil/nil", eff.Events, eff.OutboxMessages)
			}

			gotAssembled, ok, err := p.store.get(entryAssembledModule, codeHash[:])
			if err != nil || !ok {
				t.Fatalf("store.get(assembled): ok=%v err=%v", ok, err)
			}
			if CodeHash(gotAssembled) != codeHash {
				t.Fatal("stored assembled bytes do not hash to codeHash")
			}
			gotInstrumented, ok, err := p.store.get(entryInstrumentedModule, wantCodeHash[:])
			if err != nil || !ok {
				t.Fatalf("store.get(instrumented): ok=%v err=%v", ok, err)
			}
			if CodeHash(gotInstrumented) != wantCodeHash {
				t.Fatal("stored instrumented bytes do not hash to wantCodeHash")
			}

			record, ok, err := p.store.get(entryModuleShape, wantCodeHash[:])
			if err != nil || !ok {
				t.Fatalf("store.get(shape): ok=%v err=%v", ok, err)
			}
			gotShape, ok := decodeShape(record)
			wantShape, err := module.ShapeOf(gotInstrumented)
			if err != nil {
				t.Fatalf("ShapeOf: %v", err)
			}
			if !ok || gotShape != wantShape {
				t.Fatalf("stored shape = %+v (ok %v), want %+v", gotShape, ok, wantShape)
			}
		})
	}
}

// --- deploy metadata: OWNER_UPGRADEABLE writes the owner leaf; malformed metadata is
// VALIDATION_FAILED.

func TestApplyDeployOwnerUpgradeableWritesOwnerLeaf(t *testing.T) {
	p := newTestPlugin(t)
	sender := types.Address{1, 2, 3}
	raw := buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)
	owner := types.Address{9, 9, 9}
	metadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable, Owner: owner}.Encode()
	codeHash := CodeHash(raw)

	ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 42, L1Sender: sender}
	eff := applyDeployerInput(t, p, &mapState{}, chunkedDeployer(ctx, deployCall(raw, metadata)))
	if eff.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v, want StatusSuccess", eff.Status)
	}

	instrumented, err := module.Instrument(raw, moduleLimits())
	if err != nil {
		t.Fatalf("Instrument: %v", err)
	}
	wantCodeHash := CodeHash(instrumented)
	wantOwnerHash := callerHash(owner)
	wantDiff := sortStateDiff([]domain.StateDiffEntry{
		{Path: derive(eff.ContractID, keyCodeHash), Value: wantCodeHash[:]},
		{Path: derive(eff.ContractID, keyPreCodeHash), Value: codeHash[:]},
		{Path: derive(eff.ContractID, keyUpgradePolicy), Value: []byte{policyOwnerUpgradeable}},
		{Path: derive(eff.ContractID, keyOwner), Value: wantOwnerHash[:]},
	})
	if !reflect.DeepEqual(eff.StateDiff, wantDiff) {
		t.Fatalf("StateDiff = %+v, want %+v", eff.StateDiff, wantDiff)
	}
}

func TestApplyDeployMalformedMetadataValidationFailed(t *testing.T) {
	cases := []struct {
		name     string
		metadata []byte
	}{
		{"UnknownVersion", codec.ContractMetadata{Version: 2, UpgradePolicy: codec.PolicyImmutable}.Encode()},
		{"Truncated", []byte{0x00, 0x01}},
		{"TrailingBytes", append(append([]byte{}, immutableMetadata...), 0x00)},
		{"InvalidPolicy", codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: 2}.Encode()},
		{"ImmutableWithOwner", codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable, Owner: types.Address{1}}.Encode()},
		{"OwnerUpgradeableZeroOwner", codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable}.Encode()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t)
			sender := types.Address{1, 2, 3}
			raw := buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)

			eff := applyDeployerInput(t, p, &mapState{}, chunkedDeployer(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: sender}, deployCall(raw, tc.metadata)))
			if eff.Status != codec.StatusValidationFailed {
				t.Fatalf("Status = %v, want StatusValidationFailed", eff.Status)
			}
			if eff.ContractID != (types.Hash{}) || eff.CodeHash != (types.Hash{}) {
				t.Fatalf("ContractID/CodeHash = %x/%x, want zero/zero", eff.ContractID, eff.CodeHash)
			}
			if len(eff.StateDiff) != 0 {
				t.Fatalf("StateDiff = %+v, want empty", eff.StateDiff)
			}
		})
	}
}

func TestApplyDeployModuleRejection(t *testing.T) {
	oobData := buildModule(&dataSeg{offset: 65530, bytes: make([]byte, 16)}, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)
	illTyped := buildModule(nil, []byte{0x00}, []byte{0x41, 0x00, 0x0B}, 1)
	oneParamAbort := runModuleSpec([]string{"abort"}, 1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, nil)
	oneParamAbort.Types[1].Params = []byte{0x7F}

	cases := []struct {
		name        string
		raw         []byte
		wantSuccess bool
	}{
		{"DataSegmentOutOfBounds", oobData, false},
		{"ElementSegmentOutOfBounds", buildElementModule(1, 1), false},
		{"ElementSegmentInBounds", buildElementModule(2, 0), true},
		{"EngineRejectedIllTyped", illTyped, false},
		{"OneParameterAbortImport", buildWasmModule(oneParamAbort), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t)
			sender := types.Address{1}
			codeHash := CodeHash(tc.raw)

			eff := applyDeployerInput(t, p, &mapState{}, chunkedDeployer(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: sender}, deployCall(tc.raw, immutableMetadata)))
			if tc.wantSuccess {
				if eff.Status != codec.StatusSuccess {
					t.Fatalf("Status = %v, want StatusSuccess", eff.Status)
				}
				return
			}
			if eff.Status != codec.StatusValidationFailed {
				t.Fatalf("Status = %v, want StatusValidationFailed", eff.Status)
			}
			if len(eff.StateDiff) != 0 {
				t.Fatalf("StateDiff = %+v, want empty", eff.StateDiff)
			}
			if _, ok, _ := p.store.get(entryAssembledModule, codeHash[:]); ok {
				t.Fatal("assembled tier written for a rejected module")
			}
		})
	}
}

// --- a store write fault halts the deploy.

func TestApplyDeployStoreFaultHalts(t *testing.T) {
	t.Run("WriteFault", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permissions")
		}
		root := t.TempDir()
		p, err := New(Config{NetworkName: "testnet", CodeStorePath: root})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = p.Close() })
		sender := types.Address{1}
		raw := buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)

		dir := filepath.Join(root, entryAssembledModule.dirName())
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o755) })

		if _, err := p.Apply(&mapState{}, chunkedDeployer(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: sender}, deployCall(raw, immutableMetadata))); err == nil {
			t.Fatal("Apply: got nil error when the assembled tier cannot be written, want a halt")
		}
	})
}

// --- upgrade: statuses.

func TestApplyUpgradeStatuses(t *testing.T) {
	id := types.Hash{0x10}
	sender := types.Address{1, 2, 3}
	oldCodeHash := types.Hash{0xAA}
	owner := callerHash(sender)
	raw := buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)

	cases := []struct {
		name          string
		policyPresent bool
		policy        []byte
		ownerPresent  bool
		owner         []byte
	}{
		{"ImmutablePolicy", true, []byte{policyImmutable}, false, nil},
		{"WrongOwner", true, []byte{policyOwnerUpgradeable}, true, []byte{0xFF}},
		{"NoOwnerLeaf", true, []byte{policyOwnerUpgradeable}, false, nil},
		{"NoPolicyLeaf", false, nil, true, owner[:]},
		{"ReservedFuturePolicy", true, []byte{2}, true, owner[:]},
		{"WrongWidthPolicy", true, []byte{policyOwnerUpgradeable, 0x00}, true, owner[:]},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t)
			state := upgradeState(id, oldCodeHash, tc.policyPresent, tc.policy, tc.ownerPresent, tc.owner)
			ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: sender}
			eff := applyDeployerInput(t, p, state, chunkedDeployer(ctx, upgradeCall(id, raw)))
			if eff.Status != codec.StatusUnauthorized {
				t.Fatalf("Status = %v, want StatusUnauthorized", eff.Status)
			}
			if eff.ContractID != id {
				t.Fatalf("ContractID = %x, want %x", eff.ContractID, id)
			}
			if eff.CodeHash != oldCodeHash {
				t.Fatalf("CodeHash = %x, want %x (unchanged)", eff.CodeHash, oldCodeHash)
			}
			if len(eff.StateDiff) != 0 {
				t.Fatalf("StateDiff = %+v, want empty", eff.StateDiff)
			}
			assertUpgradeReads(t, state, id)
		})
	}
}

func TestApplyUpgradeSuccess(t *testing.T) {
	p := newTestPlugin(t)
	id := types.Hash{0x20}
	sender := types.Address{4, 5, 6}
	oldCodeHash := types.Hash{0xBB}
	owner := callerHash(sender)

	raw := buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)
	newPreCodeHash := CodeHash(raw)

	state := upgradeState(id, oldCodeHash, true, []byte{policyOwnerUpgradeable}, true, owner[:])
	contractPath := derive(id, []byte{0x01, 0x00})
	state.values[contractPath] = []byte("contract state")

	ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: sender}
	eff := applyDeployerInput(t, p, state, chunkedDeployer(ctx, upgradeCall(id, raw)))
	if eff.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v, want StatusSuccess", eff.Status)
	}
	if eff.GasUsed != 0 {
		t.Fatalf("GasUsed = %d, want 0", eff.GasUsed)
	}
	if eff.ContractID != id {
		t.Fatalf("ContractID = %x, want %x (unchanged)", eff.ContractID, id)
	}

	instrumented, err := module.Instrument(raw, moduleLimits())
	if err != nil {
		t.Fatalf("Instrument: %v", err)
	}
	wantCodeHash := CodeHash(instrumented)
	if eff.CodeHash != wantCodeHash {
		t.Fatalf("CodeHash = %x, want %x", eff.CodeHash, wantCodeHash)
	}

	wantReturn := append(append([]byte{}, oldCodeHash[:]...), wantCodeHash[:]...)
	if len(eff.ReturnData) != 64 || !bytes.Equal(eff.ReturnData, wantReturn) {
		t.Fatalf("ReturnData = %x, want %x", eff.ReturnData, wantReturn)
	}
	if bytes.Equal(eff.ReturnData[:32], eff.ReturnData[32:]) {
		t.Fatal("ReturnData halves are equal, want the old and new code hash to differ")
	}

	wantDiff := sortStateDiff([]domain.StateDiffEntry{
		{Path: derive(id, keyCodeHash), Value: wantCodeHash[:]},
		{Path: derive(id, keyPreCodeHash), Value: newPreCodeHash[:]},
	})
	if !reflect.DeepEqual(eff.StateDiff, wantDiff) {
		t.Fatalf("StateDiff = %+v, want %+v", eff.StateDiff, wantDiff)
	}
	for _, e := range eff.StateDiff {
		if e.Path == derive(id, keyUpgradePolicy) || e.Path == derive(id, keyOwner) || e.Path == contractPath {
			t.Fatalf("StateDiff touches a path that must be preserved by absence: %x", e.Path)
		}
	}

	assertUpgradeReads(t, state, id)
}

// --- upgrade halt paths on state, and the deliberate keyCodeHash/keyPreCodeHash asymmetry.

func TestApplyUpgradeHaltsOnStateReadError(t *testing.T) {
	p := newTestPlugin(t)
	state := &mapState{err: fmt.Errorf("boom")}
	if _, err := p.Apply(state, chunkedDeployer(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, upgradeCall(types.Hash{1}, deployerRaw()))); err == nil {
		t.Fatal("Apply: got nil error when StateAccess.Read fails, want a halt")
	}
}

func TestApplyUpgradeHaltsOnMalformedCodeHashWidth(t *testing.T) {
	p := newTestPlugin(t)
	id := types.Hash{0x60}
	state := &mapState{values: map[domain.Path][]byte{
		derive(id, keyCodeHash): make([]byte, 31),
	}}
	if _, err := p.Apply(state, chunkedDeployer(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, upgradeCall(id, deployerRaw()))); err == nil {
		t.Fatal("Apply: got nil error for a 31-byte keyCodeHash leaf, want a halt")
	}
}

func TestApplyUpgradeSucceedsWithMalformedPreCodeHashWidth(t *testing.T) {
	p := newTestPlugin(t)
	id := types.Hash{0x70}
	sender := types.Address{1}
	oldCodeHash := types.Hash{0xEE}
	owner := callerHash(sender)

	raw := buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)

	state := upgradeState(id, oldCodeHash, true, []byte{policyOwnerUpgradeable}, true, owner[:])
	state.values[derive(id, keyPreCodeHash)] = make([]byte, 31)

	ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: sender}
	eff, err := p.Apply(state, chunkedDeployer(ctx, upgradeCall(id, raw)))
	if err != nil {
		t.Fatalf("Apply: got error %v, want nil", err)
	}
	if eff.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v, want StatusSuccess despite a malformed keyPreCodeHash leaf", eff.Status)
	}
}

// --- transfer ownership: read order and every status row.

// assertTransferReads checks the fixed, branch-independent three-key
// read order (no keyPreCodeHash read).
func assertTransferReads(t *testing.T, state *mapState, id types.Hash) {
	t.Helper()
	want := []domain.Path{
		derive(id, keyCodeHash),
		derive(id, keyUpgradePolicy),
		derive(id, keyOwner),
	}
	if !reflect.DeepEqual(state.reads, want) {
		t.Fatalf("read sequence = %v, want %v", state.reads, want)
	}
}

func TestApplyTransferOwnershipRows(t *testing.T) {
	id := types.Hash{0x90}
	codeHash := types.Hash{0xAB}
	owner := callerHash(types.Address{1, 2, 3})
	newOwnerAddr := types.Address{4, 5, 6}

	t.Run("NoCodeHashLeafValidationFailed", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{}}
		eff, err := p.Apply(state, plainDeployer(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, transferCall(id, newOwnerAddr), 0))
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if eff.Status != codec.StatusValidationFailed {
			t.Fatalf("Status = %v, want StatusValidationFailed", eff.Status)
		}
		if eff.ContractID != id {
			t.Fatalf("ContractID = %x, want %x", eff.ContractID, id)
		}
		if eff.CodeHash != (types.Hash{}) {
			t.Fatalf("CodeHash = %x, want zero", eff.CodeHash)
		}
		assertTransferReads(t, state, id)
	})

	t.Run("UnauthorizedNoOwnerLeaf", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{
			derive(id, keyCodeHash): codeHash[:],
		}}
		eff, err := p.Apply(state, plainDeployer(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, transferCall(id, newOwnerAddr), 0))
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if eff.Status != codec.StatusUnauthorized {
			t.Fatalf("Status = %v, want StatusUnauthorized", eff.Status)
		}
		if eff.CodeHash != codeHash {
			t.Fatalf("CodeHash = %x, want %x (current)", eff.CodeHash, codeHash)
		}
		assertTransferReads(t, state, id)
	})

	t.Run("SuccessNonZeroNewOwnerRewritesOwnerLeaf", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{
			derive(id, keyCodeHash):      codeHash[:],
			derive(id, keyUpgradePolicy): {policyOwnerUpgradeable},
			derive(id, keyOwner):         owner[:],
		}}
		ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: types.Address{1, 2, 3}}
		eff, err := p.Apply(state, plainDeployer(ctx, transferCall(id, newOwnerAddr), 0))
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if eff.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess", eff.Status)
		}
		if eff.GasUsed != 0 {
			t.Fatalf("GasUsed = %d, want 0", eff.GasUsed)
		}
		if eff.ContractID != id || eff.CodeHash != codeHash {
			t.Fatalf("ContractID/CodeHash = %x/%x, want %x/%x", eff.ContractID, eff.CodeHash, id, codeHash)
		}
		newOwnerHash := callerHash(newOwnerAddr)
		want := []domain.StateDiffEntry{{Path: derive(id, keyOwner), Value: newOwnerHash[:]}}
		if !reflect.DeepEqual(eff.StateDiff, want) {
			t.Fatalf("StateDiff = %+v, want %+v", eff.StateDiff, want)
		}
		if eff.Events != nil || eff.OutboxMessages != nil || eff.ReturnData != nil {
			t.Fatalf("Events/OutboxMessages/ReturnData = %+v/%+v/%+v, want nil/nil/nil", eff.Events, eff.OutboxMessages, eff.ReturnData)
		}
		assertTransferReads(t, state, id)
	})

	t.Run("SuccessZeroNewOwnerRenounces", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{
			derive(id, keyCodeHash):      codeHash[:],
			derive(id, keyUpgradePolicy): {policyOwnerUpgradeable},
			derive(id, keyOwner):         owner[:],
		}}
		ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: types.Address{1, 2, 3}}
		eff, err := p.Apply(state, plainDeployer(ctx, transferCall(id, types.Address{}), 0))
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if eff.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess", eff.Status)
		}
		want := sortStateDiff([]domain.StateDiffEntry{
			{Path: derive(id, keyUpgradePolicy), Value: []byte{policyImmutable}},
			{Path: derive(id, keyOwner), Value: nil},
		})
		if !reflect.DeepEqual(eff.StateDiff, want) {
			t.Fatalf("StateDiff = %+v, want %+v", eff.StateDiff, want)
		}
		assertTransferReads(t, state, id)
	})

	t.Run("HaltsOnMalformedCodeHashWidth", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{
			derive(id, keyCodeHash): make([]byte, 31),
		}}
		if _, err := p.Apply(state, plainDeployer(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, transferCall(id, newOwnerAddr), 0)); err == nil {
			t.Fatal("Apply: got nil error for a 31-byte keyCodeHash leaf, want a halt")
		}
	})
}

// --- upgrade behaviour must not depend on code-store cache warmth.

func TestApplyUpgradeWarmVsColdCodeStore(t *testing.T) {
	sender := types.Address{1, 2, 3}
	id := types.Hash{0x80}
	oldCodeHash := types.Hash{0xFF}
	owner := callerHash(sender)
	raw := buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)

	run := func(t *testing.T, warm bool) (domain.Effects, []domain.Path) {
		t.Helper()
		p := newTestPlugin(t)
		newPreCodeHash := CodeHash(raw)
		if warm {
			instrumented, err := module.Instrument(raw, moduleLimits())
			if err != nil {
				t.Fatalf("Instrument: %v", err)
			}
			codeHash := CodeHash(instrumented)
			if err := p.store.put(entryAssembledModule, newPreCodeHash[:], raw); err != nil {
				t.Fatalf("store.put: %v", err)
			}
			if err := p.store.put(entryInstrumentedModule, codeHash[:], instrumented); err != nil {
				t.Fatalf("store.put: %v", err)
			}
		}
		state := upgradeState(id, oldCodeHash, true, []byte{policyOwnerUpgradeable}, true, owner[:])
		ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), L1Sender: sender}
		eff := applyDeployerInput(t, p, state, chunkedDeployer(ctx, upgradeCall(id, raw)))
		return eff, state.reads
	}

	coldEff, coldReads := run(t, false)
	warmEff, warmReads := run(t, true)

	if !reflect.DeepEqual(coldEff, warmEff) {
		t.Fatalf("Effects differ between cold and warm code store: %+v vs %+v", coldEff, warmEff)
	}
	if !reflect.DeepEqual(coldReads, warmReads) {
		t.Fatalf("read sequences differ between cold and warm code store: %v vs %v", coldReads, warmReads)
	}
}

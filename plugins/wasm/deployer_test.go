package wasm

import (
	"bytes"
	"errors"
	"io/fs"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

var deployerSender = types.Address{1, 2, 3}

func deployerRaw() []byte {
	return buildModule(nil, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)
}

func deployerCtx(payload []byte) domain.InputContext {
	return domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 42, L1Sender: deployerSender, SourceData: payload}
}

// chunkedDeployer is a kind-8 input to WASM_DEPLOYER carrying call.
func chunkedDeployer(ctx domain.InputContext, call codec.DeployerCall) Input {
	payload := call.Encode()
	ctx.SourceData = payload
	return Input{Ctx: ctx, Args: codec.ChunkedInputFinalizeArgs{
		TargetContract: codec.WasmDeployer,
		PlasmaLimit:    10_000_000,
		PayloadHash:    hashOf(crypto.Hash(payload)),
		TotalSize:      uint64(len(payload)),
		ChunksHash:     codec.PayloadChunksHash(payload),
	}}
}

// plainDeployer is a CallL2 to WASM_DEPLOYER carrying call.
func plainDeployer(ctx domain.InputContext, call codec.DeployerCall, amount uint64) Input {
	var asset codec.AssetID
	asset[31] = 0x01
	return Input{Ctx: ctx, Args: codec.CallL2Args{
		TargetContract: codec.WasmDeployer,
		PlasmaLimit:    10_000_000,
		DepositAsset:   asset,
		DepositAmount:  u256(amount),
		Payload:        call.Encode(),
	}}
}

func rawPlainDeployer(ctx domain.InputContext, payload []byte, amount uint64) Input {
	in := plainDeployer(ctx, codec.DeployerCall{}, amount)
	a := in.Args.(codec.CallL2Args)
	a.Payload = payload
	in.Args = a
	return in
}

func applyDeployerInput(t *testing.T, p *Plugin, state domain.StateAccess, in Input) domain.Effects {
	t.Helper()
	eff, err := p.Apply(state, in)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	return eff
}

func wantNoRead(t *testing.T, state *mapState) {
	t.Helper()
	if len(state.reads) != 0 {
		t.Fatalf("reads = %v, want none", state.reads)
	}
}

func wantRefund(t *testing.T, eff domain.Effects, in Input, amount uint64) {
	t.Helper()
	if amount == 0 {
		if len(eff.OutboxMessages) != 0 {
			t.Fatalf("OutboxMessages = %+v, want none", eff.OutboxMessages)
		}
		return
	}
	a := in.Args.(codec.CallL2Args)
	want := []codec.OutboxMessage{{
		SourceContract: types.Hash{},
		InputIndex:     42,
		OutboxIndex:    0,
		Target:         codec.L1Withdrawal{RecipientL1: deployerSender, Asset: a.DepositAsset, Amount: u256(amount)},
	}}
	if !reflect.DeepEqual(eff.OutboxMessages, want) {
		t.Fatalf("OutboxMessages = %+v, want %+v", eff.OutboxMessages, want)
	}
}

func assertRejected(t *testing.T, eff domain.Effects) {
	t.Helper()
	if eff.Status != codec.StatusValidationFailed {
		t.Fatalf("Status = %v, want StatusValidationFailed", eff.Status)
	}
	if eff.GasUsed != 0 || len(eff.StateDiff) != 0 || len(eff.Events) != 0 || len(eff.ReturnData) != 0 || eff.ClaimedDeposit != (codec.U256{}) {
		t.Fatalf("effects = %+v, want gas 0 and no StateDiff, Events, ReturnData or ClaimedDeposit", eff)
	}
}

func assertIDs(t *testing.T, eff domain.Effects, id, codeHash types.Hash) {
	t.Helper()
	if eff.ContractID != id || eff.CodeHash != codeHash {
		t.Fatalf("ContractID/CodeHash = %x/%x, want %x/%x", eff.ContractID, eff.CodeHash, id, codeHash)
	}
}

func hasAssembled(p *Plugin, h types.Hash) bool {
	_, ok, _ := p.store.get(entryAssembledModule, h[:])
	return ok
}

func TestDeployerDeployContractIDFollowsSenderAndIndex(t *testing.T) {
	raw := deployerRaw()
	call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: raw}
	p := newTestPlugin(t)
	ids := map[types.Hash]bool{}
	for _, c := range []domain.InputContext{
		{GlobalInputIndex: 1, L1Sender: types.Address{1}},
		{GlobalInputIndex: 2, L1Sender: types.Address{1}},
		{GlobalInputIndex: 1, L1Sender: types.Address{2}},
		{GlobalInputIndex: 1, L1Sender: types.Address{1}},
	} {
		eff := applyDeployerInput(t, p, &mapState{}, chunkedDeployer(c, call))
		if eff.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want SUCCESS", eff.Status)
		}
		if eff.ContractID != contractID(c.L1Sender, c.GlobalInputIndex, p.chainID) {
			t.Fatalf("ContractID = %x for %+v", eff.ContractID, c)
		}
		ids[eff.ContractID] = true
	}
	if len(ids) != 3 {
		t.Fatalf("distinct contract ids = %d, want 3", len(ids))
	}
}

func TestDeployerDeployThenCall(t *testing.T) {
	p := newTestPlugin(t)
	callIndex := uint64(6)
	decoded := codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: callIndex,
		StateDiff:        []codec.LocalStateDiffEntry{{LocalKey: []byte("k"), Value: []byte("v")}},
		ReturnData:       []byte("ok"),
	}
	blob := encodeEffects(t, decoded)
	offset := uint32(1024)
	body := appendVarS64([]byte{0x42}, (int64(offset)<<32)|int64(len(blob)))
	body = append(body, 0x0B)
	raw := buildModule(&dataSeg{offset: offset, bytes: blob}, []byte{0x00}, body, 1)

	ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 5, L1Sender: deployerSender}
	eff := applyDeployerInput(t, p, &mapState{}, chunkedDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: raw}))
	if eff.Status != codec.StatusSuccess {
		t.Fatalf("deploy Status = %v, want SUCCESS", eff.Status)
	}
	state := &mapState{values: map[domain.Path][]byte{}}
	for _, e := range eff.StateDiff {
		state.values[e.Path] = e.Value
	}
	buy := applyDeployerInput(t, p, state, Input{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 5}, Args: codec.BuyStorageArgs{ContractID: eff.ContractID, Bytes: 4096}})
	if buy.Status != codec.StatusSuccess {
		t.Fatalf("buy Status = %v, want SUCCESS", buy.Status)
	}
	for _, e := range buy.StateDiff {
		state.values[e.Path] = e.Value
	}
	call := applyDeployerInput(t, p, state, Input{
		Ctx:  domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: callIndex, L1Sender: deployerSender},
		Args: codec.CallL2Args{TargetContract: eff.ContractID, PlasmaLimit: 10_000_000},
	})
	if call.Status != codec.StatusSuccess {
		t.Fatalf("call Status = %v, want SUCCESS", call.Status)
	}
}

// authorizedUpgrade is the deployed, owner-upgradeable contract of
// TestApplyUpgradeSuccess, owned by deployerSender.
func authorizedUpgrade(id, oldCodeHash types.Hash) *mapState {
	owner := callerHash(deployerSender)
	return upgradeState(id, oldCodeHash, true, []byte{policyOwnerUpgradeable}, true, owner[:])
}

func TestDeployerUpgradeStatuses(t *testing.T) {
	id := types.Hash{0x20}
	old := types.Hash{0xBB}
	raw := deployerRaw()
	ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 9, L1Sender: deployerSender}
	upgrade := func(code []byte) Input {
		return chunkedDeployer(ctx, codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: id, Bytecode: code})
	}

	t.Run("not deployed", func(t *testing.T) {
		p := newTestPlugin(t)
		state := &mapState{values: map[domain.Path][]byte{}}
		eff := applyDeployerInput(t, p, state, upgrade(raw))
		assertRejected(t, eff)
		assertIDs(t, eff, id, types.Hash{})
		assertUpgradeReads(t, state, id)
	})

	unauthorized := map[string]*mapState{
		"immutable policy": upgradeState(id, old, true, []byte{policyImmutable}, false, nil),
		"wrong owner":      upgradeState(id, old, true, []byte{policyOwnerUpgradeable}, true, []byte{0xFF}),
	}
	for name, state := range unauthorized {
		t.Run(name, func(t *testing.T) {
			p := newTestPlugin(t)
			eff := applyDeployerInput(t, p, state, upgrade(raw))
			if eff.Status != codec.StatusUnauthorized {
				t.Fatalf("Status = %v, want UNAUTHORIZED", eff.Status)
			}
			assertIDs(t, eff, id, old)
			if len(eff.StateDiff) != 0 {
				t.Fatalf("StateDiff = %+v, want none", eff.StateDiff)
			}
			if hasAssembled(p, CodeHash(raw)) {
				t.Fatal("pipeline ran for an unauthorized caller")
			}
			assertUpgradeReads(t, state, id)
		})
	}

	t.Run("empty bytecode keeps the current code hash", func(t *testing.T) {
		p := newTestPlugin(t)
		state := authorizedUpgrade(id, old)
		eff := applyDeployerInput(t, p, state, upgrade(nil))
		assertRejected(t, eff)
		assertIDs(t, eff, id, old)
		assertUpgradeReads(t, state, id)
	})

	t.Run("invalid module keeps the current code hash", func(t *testing.T) {
		p := newTestPlugin(t)
		state := authorizedUpgrade(id, old)
		eff := applyDeployerInput(t, p, state, upgrade([]byte{0x00, 0x61, 0x73, 0x6d}))
		assertRejected(t, eff)
		assertIDs(t, eff, id, old)
		assertUpgradeReads(t, state, id)
	})

	t.Run("module instrumenting to the current code hash", func(t *testing.T) {
		p := newTestPlugin(t)
		_, same, err := deriveModuleErr(raw)
		if err != nil {
			t.Fatalf("derive: %v", err)
		}
		state := authorizedUpgrade(id, same)
		eff := applyDeployerInput(t, p, state, upgrade(raw))
		assertRejected(t, eff)
		assertIDs(t, eff, id, same)
		assertUpgradeReads(t, state, id)
	})
}

func TestDeployerRejects(t *testing.T) {
	id := types.Hash{0x20}
	old := types.Hash{0xBB}
	raw := deployerRaw()
	ctx := deployerCtx(nil)
	illTyped := buildModule(nil, []byte{0x00}, []byte{0x41, 0x00, 0x0B}, 1)
	oobData := buildModule(&dataSeg{offset: 65530, bytes: make([]byte, 16)}, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, 1)
	upgradeCall := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: id, Bytecode: raw}
	nonZeroOwner := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable, Owner: types.Address{1}}.Encode()

	type row struct {
		name     string
		in       Input
		state    *mapState
		wantID   types.Hash
		wantCode types.Hash
		refund   uint64
		stored   *types.Hash
	}
	pre := CodeHash(raw)
	rows := []row{
		{name: "plain deploy", in: plainDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: raw}, 0), stored: &pre},
		{name: "plain deploy with value", in: plainDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: raw}, 5), refund: 5, stored: &pre},
		{name: "plain upgrade by the owner", in: plainDeployer(ctx, upgradeCall, 0), state: authorizedUpgrade(id, old), wantID: id, stored: &pre},
		{name: "plain upgrade by a non-owner", in: plainDeployer(ctx, upgradeCall, 0), state: upgradeState(id, old, true, []byte{policyOwnerUpgradeable}, true, []byte{0xFF}), wantID: id, stored: &pre},
		{name: "plain upgrade of an undeployed contract", in: plainDeployer(ctx, upgradeCall, 0), wantID: id, stored: &pre},
		{name: "plain upgrade with value", in: plainDeployer(ctx, upgradeCall, 9), wantID: id, refund: 9, stored: &pre},
		{name: "chunked deploy with empty bytecode", in: chunkedDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata}), stored: func() *types.Hash { h := CodeHash(nil); return &h }()},
		{name: "deposit to the deployer", in: Input{Ctx: ctx, Args: codec.DepositArgs{TargetContract: codec.WasmDeployer, PlasmaLimit: 1, DepositAsset: codec.AssetID{31: 1}, DepositAmount: u256(5)}}, refund: 5},
		{name: "empty payload with value", in: rawPlainDeployer(ctx, nil, 5), refund: 5},
		{name: "unknown op with value", in: rawPlainDeployer(ctx, append([]byte{3}, make([]byte, 32+4+4)...), 5), refund: 5},
		{name: "transfer with 19-byte owner and value", in: rawPlainDeployer(ctx, codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: id, Metadata: make([]byte, 19)}.Encode(), 5), refund: 5},
		{name: "trailing bytes", in: rawPlainDeployer(ctx, append(codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: id, Metadata: make([]byte, 20)}.Encode(), 0), 5), refund: 5},
		{name: "deploy with non-zero contract id", in: rawPlainDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, ContractID: id, Metadata: immutableMetadata, Bytecode: raw}.Encode(), 0)},
		{name: "upgrade with metadata", in: rawPlainDeployer(ctx, codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: id, Metadata: []byte{1}, Bytecode: raw}.Encode(), 0)},
		{name: "chunked upgrade with metadata", in: chunkedDeployer(ctx, codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: id, Metadata: []byte{1}, Bytecode: raw}), state: authorizedUpgrade(id, old), stored: &pre},
		{name: "chunked deploy with 22-byte metadata", in: chunkedDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata[:22], Bytecode: raw}), stored: &pre},
		{name: "chunked deploy of an immutable contract with an owner", in: chunkedDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: nonZeroOwner, Bytecode: raw}), stored: &pre},
		{name: "chunked deploy of an ill-typed module", in: chunkedDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: illTyped}), stored: func() *types.Hash { h := CodeHash(illTyped); return &h }()},
		{name: "chunked deploy of an out-of-bounds data segment", in: chunkedDeployer(ctx, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: oobData}), stored: func() *types.Hash { h := CodeHash(oobData); return &h }()},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t)
			state := tc.state
			if state == nil {
				state = &mapState{values: map[domain.Path][]byte{}}
			}
			eff := applyDeployerInput(t, p, state, tc.in)
			assertRejected(t, eff)
			assertIDs(t, eff, tc.wantID, tc.wantCode)
			wantNoRead(t, state)
			if tc.stored != nil && hasAssembled(p, *tc.stored) {
				t.Fatal("assembled module stored for a rejected input")
			}
			if _, ok := tc.in.Args.(codec.CallL2Args); ok {
				wantRefund(t, eff, tc.in, tc.refund)
			} else if tc.refund != 0 {
				if len(eff.OutboxMessages) != 1 {
					t.Fatalf("OutboxMessages = %+v, want one refund", eff.OutboxMessages)
				}
				m := eff.OutboxMessages[0]
				w, ok := m.Target.(codec.L1Withdrawal)
				if !ok || w.Amount != u256(tc.refund) || w.RecipientL1 != deployerSender || m.OutboxIndex != 0 || m.SourceContract != (types.Hash{}) {
					t.Fatalf("refund = %+v, want %d to the sender at index 0", m, tc.refund)
				}
			}
		})
	}
}

func TestDeployerChunkedPayloadMismatch(t *testing.T) {
	raw := deployerRaw()
	ctx := deployerCtx(nil)
	call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: raw}

	t.Run("hash mismatch to the deployer carries zero ids", func(t *testing.T) {
		p := newTestPlugin(t)
		in := chunkedDeployer(ctx, call)
		a := in.Args.(codec.ChunkedInputFinalizeArgs)
		a.PayloadHash[0] ^= 1
		in.Args = a
		state := &mapState{values: map[domain.Path][]byte{}}
		eff := applyDeployerInput(t, p, state, in)
		assertRejected(t, eff)
		assertIDs(t, eff, types.Hash{}, types.Hash{})
		wantNoRead(t, state)
		if hasAssembled(p, CodeHash(raw)) {
			t.Fatal("module stored")
		}
	})

	t.Run("size mismatch to the deployer carries zero ids", func(t *testing.T) {
		p := newTestPlugin(t)
		in := chunkedDeployer(ctx, call)
		a := in.Args.(codec.ChunkedInputFinalizeArgs)
		a.TotalSize++
		in.Args = a
		state := &mapState{values: map[domain.Path][]byte{}}
		eff := applyDeployerInput(t, p, state, in)
		assertRejected(t, eff)
		assertIDs(t, eff, types.Hash{}, types.Hash{})
		wantNoRead(t, state)
	})

	t.Run("bytes that are not the accepted chunks halt before any read", func(t *testing.T) {
		p := newTestPlugin(t)
		in := chunkedDeployer(ctx, call)
		source := append([]byte(nil), in.Ctx.SourceData...)
		source[len(source)-1] ^= 1
		in.Ctx.SourceData = source
		state := &mapState{values: map[domain.Path][]byte{}}
		eff, err := p.Apply(state, in)
		if !errors.Is(err, ErrChunksHashMismatch) {
			t.Fatalf("Apply error = %v, want ErrChunksHashMismatch", err)
		}
		if !reflect.DeepEqual(eff, domain.Effects{}) {
			t.Fatalf("Effects = %+v, want none", eff)
		}
		wantNoRead(t, state)
		if hasAssembled(p, CodeHash(raw)) {
			t.Fatal("module stored")
		}
	})

	t.Run("mismatch to a deployed contract keeps its code hash", func(t *testing.T) {
		p, f := chunkedFixture(t)
		payload := []byte("payload")
		in := Input{Ctx: deployerCtx(payload), Args: codec.ChunkedInputFinalizeArgs{
			TargetContract: f.contractID, PlasmaLimit: 10_000_000, PayloadHash: types.Hash{1}, TotalSize: uint64(len(payload)), ChunksHash: codec.PayloadChunksHash(payload),
		}}
		eff := applyDeployerInput(t, p, f.state(), in)
		assertRejected(t, eff)
		assertIDs(t, eff, f.contractID, f.codeHash)
	})
}

func TestDeployerChunkedTransferAllowed(t *testing.T) {
	id := types.Hash{0x90}
	codeHash := types.Hash{0xAB}
	owner := callerHash(deployerSender)
	newOwner := types.Address{4, 5, 6}
	state := &mapState{values: map[domain.Path][]byte{
		derive(id, keyCodeHash): codeHash[:], derive(id, keyUpgradePolicy): {policyOwnerUpgradeable}, derive(id, keyOwner): owner[:],
	}}
	p := newTestPlugin(t)
	eff := applyDeployerInput(t, p, state, chunkedDeployer(deployerCtx(nil), codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: id, Metadata: newOwner[:]}))
	if eff.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v, want SUCCESS", eff.Status)
	}
	assertIDs(t, eff, id, codeHash)
	assertTransferReads(t, state, id)
	h := callerHash(newOwner)
	if len(eff.StateDiff) != 1 || eff.StateDiff[0].Path != derive(id, keyOwner) || !bytes.Equal(eff.StateDiff[0].Value, h[:]) {
		t.Fatalf("StateDiff = %+v, want the owner leaf rewritten", eff.StateDiff)
	}
}

func TestDeployerRefundOnSuccess(t *testing.T) {
	id := types.Hash{0x90}
	codeHash := types.Hash{0xAB}
	owner := callerHash(deployerSender)
	newOwner := types.Address{4, 5, 6}
	state := &mapState{values: map[domain.Path][]byte{
		derive(id, keyCodeHash): codeHash[:], derive(id, keyUpgradePolicy): {policyOwnerUpgradeable}, derive(id, keyOwner): owner[:],
	}}
	p := newTestPlugin(t)
	in := plainDeployer(deployerCtx(nil), codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: id, Metadata: newOwner[:]}, 7)
	eff := applyDeployerInput(t, p, state, in)
	if eff.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v, want SUCCESS", eff.Status)
	}
	if eff.GasUsed != 0 || eff.ClaimedDeposit != (codec.U256{}) {
		t.Fatalf("GasUsed/ClaimedDeposit = %d/%x, want 0/zero", eff.GasUsed, eff.ClaimedDeposit)
	}
	if len(eff.StateDiff) == 0 {
		t.Fatal("StateDiff empty, want the transfer's diff")
	}
	wantRefund(t, eff, in, 7)
}

func TestDeployerRefundOnUnauthorizedTransfer(t *testing.T) {
	id := types.Hash{0x90}
	codeHash := types.Hash{0xAB}
	state := &mapState{values: map[domain.Path][]byte{derive(id, keyCodeHash): codeHash[:]}}
	p := newTestPlugin(t)
	in := plainDeployer(deployerCtx(nil), codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: id, Metadata: make([]byte, 20)}, 3)
	eff := applyDeployerInput(t, p, state, in)
	if eff.Status != codec.StatusUnauthorized {
		t.Fatalf("Status = %v, want UNAUTHORIZED", eff.Status)
	}
	assertIDs(t, eff, id, codeHash)
	wantRefund(t, eff, in, 3)
}

func TestDeployerGasUsedIsZeroWhateverPlasmaLimit(t *testing.T) {
	raw := deployerRaw()
	for _, limit := range []uint64{0, 1, 10_000_000} {
		p := newTestPlugin(t)
		in := chunkedDeployer(deployerCtx(nil), codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: raw})
		a := in.Args.(codec.ChunkedInputFinalizeArgs)
		a.PlasmaLimit = limit
		in.Args = a
		eff := applyDeployerInput(t, p, &mapState{}, in)
		if eff.Status != codec.StatusSuccess || eff.GasUsed != 0 {
			t.Fatalf("limit %d: Status/GasUsed = %v/%d, want SUCCESS/0", limit, eff.Status, eff.GasUsed)
		}
	}
}

// dirListing returns the relative path and size of every file under
// dir.
func dirListing(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		out[rel] = info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return out
}

func TestDeployIgnoresCodeStoreHistory(t *testing.T) {
	deploy := func(owner types.Address) codec.DeployerCall {
		metadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable, Owner: owner}.Encode()
		return codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: metadata, Bytecode: deployerRaw()}
	}
	in := chunkedDeployer(deployerCtx(nil), deploy(types.Address{0x0A}))
	want := applyDeployerInput(t, newTestPlugin(t), &mapState{}, in)
	if want.Status != codec.StatusSuccess {
		t.Fatalf("reference deploy: status %v, want SUCCESS", want.Status)
	}

	dir := t.TempDir()
	p := newPluginAt(t, dir)

	// Inputs a reorg retracts, or that fail, leave nothing a later
	// deploy of the same module reads.
	otherOwner := chunkedDeployer(deployerCtx(nil), deploy(types.Address{0x0B}))
	if eff := applyDeployerInput(t, p, &mapState{}, otherOwner); eff.Status != codec.StatusSuccess {
		t.Fatalf("deploy with another owner: status %v, want SUCCESS", eff.Status)
	}
	badMetadata := deploy(types.Address{0x0A})
	badMetadata.Metadata = []byte{0x00}
	if eff := applyDeployerInput(t, p, &mapState{}, chunkedDeployer(deployerCtx(nil), badMetadata)); eff.Status != codec.StatusValidationFailed {
		t.Fatalf("deploy with bad metadata: status %v, want VALIDATION_FAILED", eff.Status)
	}
	wrongSize := in
	args := in.Args.(codec.ChunkedInputFinalizeArgs)
	args.TotalSize++
	wrongSize.Args = args
	if eff := applyDeployerInput(t, p, &mapState{}, wrongSize); eff.Status != codec.StatusValidationFailed {
		t.Fatalf("deploy with a wrong total size: status %v, want VALIDATION_FAILED", eff.Status)
	}

	if got := applyDeployerInput(t, p, &mapState{}, in); !reflect.DeepEqual(got, want) {
		t.Fatalf("deploy after that history:\n got %+v\nwant %+v", got, want)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// DecodeInput writes nothing, and the decoded input applies to the
	// same effects.
	p = newPluginAt(t, dir)
	t.Cleanup(func() { _ = p.Close() })
	before := dirListing(t, dir)
	payload, err := codec.Input{SourceAccountBlockHash: types.Hash{1}, Args: in.Args}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode input: %v", err)
	}
	decoded, err := p.DecodeInput(in.Ctx, payload)
	if err != nil {
		t.Fatalf("DecodeInput: %v", err)
	}
	if after := dirListing(t, dir); !reflect.DeepEqual(after, before) {
		t.Fatalf("DecodeInput changed the code store:\nbefore %v\nafter  %v", before, after)
	}
	got, err := p.Apply(&mapState{}, decoded)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("apply of the decoded input:\n got %+v\nwant %+v", got, want)
	}
}

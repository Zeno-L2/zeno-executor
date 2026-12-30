package wasm

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/engine"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// Upgrade policy byte values stored under the 0x0003 reserved key.
const (
	policyImmutable        = codec.PolicyImmutable
	policyOwnerUpgradeable = codec.PolicyOwnerUpgradeable
)

// ErrEngineCompile is returned by deriveModuleErr when the engine
// refuses the original or the instrumented module.
var ErrEngineCompile = errors.New("wasm: engine refused the module")

// ErrDerivePanic is returned by deriveModuleErr when a derivation step
// panics.
var ErrDerivePanic = errors.New("wasm: module derivation panicked")

// deriveModule is the pipeline's derive step: validation, the
// engine compile of the original, instrumentation, the engine compile
// of the instrumented output, and the CodeHash derivation. It has no
// error return because none of these steps can ever be a halt: every
// one of them is a pure, deterministic function of the assembled bytes
// under the pinned engine, so a rejection here is a rejection on every
// node. ok == false is VALIDATION_FAILED.
func (p *Plugin) deriveModule(assembled []byte) (instrumented []byte, codeHash types.Hash, ok bool) {
	instrumented, codeHash, err := deriveModuleErr(assembled)
	if err != nil {
		return nil, types.Hash{}, false
	}
	return instrumented, codeHash, true
}

// deriveModuleErr is the body of deriveModule with the rejection
// reason kept. A panic becomes ErrDerivePanic, both engine compile
// failures become ErrEngineCompile, and module.Validate and
// module.Instrument errors are returned unchanged.
func deriveModuleErr(assembled []byte) (instrumented []byte, codeHash types.Hash, err error) {
	defer func() {
		if r := recover(); r != nil {
			instrumented = nil
			codeHash = types.Hash{}
			err = fmt.Errorf("%w: %v", ErrDerivePanic, r)
		}
	}()

	if err := module.Validate(assembled, moduleLimits()); err != nil {
		return nil, types.Hash{}, err
	}
	if err := engine.Compile(context.Background(), assembled); err != nil {
		return nil, types.Hash{}, fmt.Errorf("%w: %v", ErrEngineCompile, err)
	}
	inst, err := module.Instrument(assembled, moduleLimits())
	if err != nil {
		return nil, types.Hash{}, err
	}
	if err := engine.Compile(context.Background(), inst); err != nil {
		return nil, types.Hash{}, fmt.Errorf("%w: %v", ErrEngineCompile, err)
	}
	return inst, CodeHash(inst), nil
}

// deriveAndStore derives assembled's instrumented module and CodeHash
// and, on success, memoizes the assembled module under preCodeHash,
// its pre-instrumentation code_hash, and the instrumented module and
// its shape under the CodeHash. The caller computes preCodeHash. ok
// false is VALIDATION_FAILED; an error ends the run, as a halt unless the
// disk failed.
func (p *Plugin) deriveAndStore(assembled []byte, preCodeHash types.Hash) (codeHash types.Hash, ok bool, err error) {
	instrumented, derivedHash, ok := p.deriveModule(assembled)
	if !ok {
		return types.Hash{}, false, nil
	}
	if err := p.store.put(entryAssembledModule, preCodeHash[:], assembled); err != nil {
		return types.Hash{}, false, fmt.Errorf("wasm: store module: memoize assembled module for code hash %x: %w", preCodeHash, err)
	}
	if err := p.store.put(entryInstrumentedModule, derivedHash[:], instrumented); err != nil {
		return types.Hash{}, false, fmt.Errorf("wasm: store module: memoize instrumented module for code hash %x: %w", derivedHash, err)
	}
	if _, err := p.storeShape(derivedHash, instrumented); err != nil {
		return types.Hash{}, false, fmt.Errorf("wasm: store module: memoize module shape for code hash %x: %w", derivedHash, err)
	}
	return derivedHash, true, nil
}

// deployEffects is a successful deploy's Effects: the contract id from
// ctx's L1 sender and global input index, the CodeHash, pre code hash
// and policy leaves, the owner leaf for OWNER_UPGRADEABLE, and
// ReturnData code_hash ‖ CodeHash.
func (p *Plugin) deployEffects(ctx domain.InputContext, meta codec.ContractMetadata, preCodeHash, codeHash types.Hash) domain.Effects {
	// Only ctx.L1Sender, which is consensus-sourced, feeds the ContractID.
	id := contractID(ctx.L1Sender, ctx.GlobalInputIndex, p.chainID)

	entries := []domain.StateDiffEntry{
		{Path: derive(id, keyCodeHash), Value: codeHash[:]},
		{Path: derive(id, keyPreCodeHash), Value: preCodeHash[:]},
		{Path: derive(id, keyUpgradePolicy), Value: []byte{meta.UpgradePolicy}},
	}
	if meta.UpgradePolicy == policyOwnerUpgradeable {
		owner := callerHash(meta.Owner)
		entries = append(entries, domain.StateDiffEntry{Path: derive(id, keyOwner), Value: owner[:]})
	}
	diff := sortStateDiff(entries)

	returnData := append(append([]byte{}, preCodeHash[:]...), codeHash[:]...)

	return domain.Effects{
		Status:     codec.StatusSuccess,
		GasUsed:    0,
		ContractID: id,
		CodeHash:   codeHash,
		StateDiff:  diff,
		ReturnData: returnData,
	}
}

// applyUpgrade replaces contractID's code with the module prepare
// derives. preCodeHash is that module's pre-instrumentation code_hash.
// prepare returns the derived CodeHash, with ok false for a pipeline
// failure; its error ends the run, as a halt unless the disk failed.
func (p *Plugin) applyUpgrade(state domain.StateAccess, ctx domain.InputContext, contractID, preCodeHash types.Hash, prepare func() (codeHash types.Hash, ok bool, err error)) (domain.Effects, error) {
	// Unconditional, in this fixed order, before any branch — the witness set is committed in
	// DAHash and must not depend on which authorization branch is taken.
	codeHashLeaf, codeHashPresent, err := state.Read(derive(contractID, keyCodeHash))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply upgrade: read code hash: %w", err)
	}
	// keyPreCodeHash's value is never used on this path; it is read only to keep the witness
	// set a pure, branch-independent function of state.
	_, _, err = state.Read(derive(contractID, keyPreCodeHash))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply upgrade: read pre code hash: %w", err)
	}
	policyLeaf, policyPresent, err := state.Read(derive(contractID, keyUpgradePolicy))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply upgrade: read upgrade policy: %w", err)
	}
	ownerLeaf, ownerPresent, err := state.Read(derive(contractID, keyOwner))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply upgrade: read owner: %w", err)
	}

	if codeHashPresent && len(codeHashLeaf) != len(types.Hash{}) {
		return domain.Effects{}, fmt.Errorf("wasm: apply upgrade: code hash leaf has width %d, want %d", len(codeHashLeaf), len(types.Hash{}))
	}

	if !codeHashPresent {
		return domain.Effects{Status: codec.StatusValidationFailed, ContractID: contractID}, nil
	}
	var oldCodeHash types.Hash
	copy(oldCodeHash[:], codeHashLeaf)

	if !ownerAuthorized(policyLeaf, policyPresent, ownerLeaf, ownerPresent, callerHash(ctx.L1Sender)) {
		return domain.Effects{Status: codec.StatusUnauthorized, ContractID: contractID, CodeHash: oldCodeHash}, nil
	}

	codeHash, ok, err := prepare()
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply upgrade: %w", err)
	}
	if !ok {
		return domain.Effects{Status: codec.StatusValidationFailed, ContractID: contractID, CodeHash: oldCodeHash}, nil
	}
	// An upgrade must produce a new CodeHash, so a match is a pipeline
	// failure. The comparison is on the post-instrumentation CodeHash,
	// because distinct source modules can instrument to the same one.
	if codeHash == oldCodeHash {
		return domain.Effects{Status: codec.StatusValidationFailed, ContractID: contractID, CodeHash: oldCodeHash}, nil
	}

	diff := sortStateDiff([]domain.StateDiffEntry{
		{Path: derive(contractID, keyCodeHash), Value: codeHash[:]},
		{Path: derive(contractID, keyPreCodeHash), Value: preCodeHash[:]},
	})

	returnData := append(append([]byte{}, oldCodeHash[:]...), codeHash[:]...)

	return domain.Effects{
		Status:     codec.StatusSuccess,
		GasUsed:    0,
		ContractID: contractID,
		CodeHash:   codeHash,
		StateDiff:  diff,
		ReturnData: returnData,
	}, nil
}

// ownerAuthorized reports whether the caller is the contract's current owner: the policy leaf
// must be present, exactly one byte wide and OWNER_UPGRADEABLE, and the owner leaf must be
// present and equal to caller. A policy leaf of any other width is unauthorized, for both
// upgrade and transfer.
func ownerAuthorized(policyLeaf []byte, policyPresent bool, ownerLeaf []byte, ownerPresent bool, caller types.Hash) bool {
	return policyPresent && len(policyLeaf) == 1 && policyLeaf[0] == policyOwnerUpgradeable &&
		ownerPresent && bytes.Equal(ownerLeaf, caller[:])
}

// applyTransferOwnership moves contractID's ownership to newOwner, or
// renounces it when newOwner is zero.
func (p *Plugin) applyTransferOwnership(state domain.StateAccess, ctx domain.InputContext, contractID types.Hash, newOwner types.Address) (domain.Effects, error) {
	// Unconditional, in this order, before any branch: the runtime writes these reserved keys
	// itself, so the step-3 reserved-key scan is not involved and this read order alone fixes
	// the witness set.
	codeHashLeaf, codeHashPresent, err := state.Read(derive(contractID, keyCodeHash))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply transfer ownership: read code hash: %w", err)
	}
	policyLeaf, policyPresent, err := state.Read(derive(contractID, keyUpgradePolicy))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply transfer ownership: read upgrade policy: %w", err)
	}
	ownerLeaf, ownerPresent, err := state.Read(derive(contractID, keyOwner))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply transfer ownership: read owner: %w", err)
	}

	if codeHashPresent && len(codeHashLeaf) != len(types.Hash{}) {
		return domain.Effects{}, fmt.Errorf("wasm: apply transfer ownership: code hash leaf has width %d, want %d", len(codeHashLeaf), len(types.Hash{}))
	}

	if !codeHashPresent {
		return domain.Effects{Status: codec.StatusValidationFailed, ContractID: contractID}, nil
	}
	var current types.Hash
	copy(current[:], codeHashLeaf)

	if !ownerAuthorized(policyLeaf, policyPresent, ownerLeaf, ownerPresent, callerHash(ctx.L1Sender)) {
		return domain.Effects{Status: codec.StatusUnauthorized, ContractID: contractID, CodeHash: current}, nil
	}

	var diff []domain.StateDiffEntry
	if newOwner != (types.Address{}) {
		owner := callerHash(newOwner)
		diff = []domain.StateDiffEntry{{Path: derive(contractID, keyOwner), Value: owner[:]}}
	} else {
		diff = sortStateDiff([]domain.StateDiffEntry{
			{Path: derive(contractID, keyUpgradePolicy), Value: []byte{policyImmutable}},
			{Path: derive(contractID, keyOwner), Value: nil},
		})
	}

	return domain.Effects{
		Status:     codec.StatusSuccess,
		GasUsed:    0,
		ContractID: contractID,
		CodeHash:   current,
		StateDiff:  diff,
	}, nil
}

// contractID derives a contract's id: SHA3-256(deployer_l1_address(20)
// ‖ globalInputIndex(8B BE) ‖ chain_id(32)), over the raw 20-byte L1
// address.
func contractID(deployer types.Address, globalInputIndex uint64, chainID types.Hash) types.Hash {
	var idxBuf [8]byte
	binary.BigEndian.PutUint64(idxBuf[:], globalInputIndex)
	return hashOf(crypto.Hash(deployer[:], idxBuf[:], chainID[:]))
}

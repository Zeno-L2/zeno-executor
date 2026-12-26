package wasm

import (
	"bytes"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// This file holds the deploy/upgrade and validator rejection
// vectorSpecs, the fixture bodies they need and the
// fixture-to-validator-rule map. All fixtures go through
// buildWasmModule/runModuleSpec (fixtures_test.go); no ad-hoc WASM
// bytes, no new builder.

// deployModule is the module EXEC-DEPLOY-1 and EXEC-DEPLOY-2 deploy, and
// CV-DEPLOY-HASH-1 and CV-DEPLOYER-PLAIN-2 carry.
var deployModule = buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, nil))

// upgradeModule is the new code all three upgrade vectors name.
var upgradeModule = buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, []byte{0x42, 0x01, 0x0B}, nil))

// The three upgrade targets and their seeded old code hashes.
var (
	upCid       = repeatedHash(0x66) // EXEC-UPGRADE-1's target
	oldCodeHash = repeatedHash(0x9A) // the keyCodeHash leaf EXEC-UPGRADE-1 seeds for upCid

	undeployedCid = repeatedHash(0x67) // CV-UPGRADE-UNDEPLOYED-1's target: no leaves at all
	unauthCid     = repeatedHash(0x68) // CV-UPGRADE-UNAUTH-1's target
	unauthOldHash = repeatedHash(0x9B) // the keyCodeHash leaf CV-UPGRADE-UNAUTH-1 seeds

	upOwnerHash = callerHash(repeatedAddr(0x01)) // EXEC-UPGRADE-1's seeded keyOwner leaf

	quotaCid      = repeatedHash(0x69) // the BuyStorage vectors' deployed target
	quotaCodeHash = repeatedHash(0x9C) // the keyCodeHash leaf the BuyStorage vectors seed for quotaCid
)

// rejectionReasons binds each vector that the deploy pipeline rejects to that pipeline step's
// error: the validator rule, the instrumentation ceiling or the metadata rule. A
// validation_rejection vector missing from it fails the suite.
var rejectionReasons = map[string]error{
	"CV-REJECT-WASI-1":     module.ErrDisallowedImport,
	"CV-MEM-MIN-1":         module.ErrMemoryTooLarge,
	"CV-REJECT-FLOAT-1":    module.ErrFloatInstruction,
	"CV-REJECT-ATOMIC-1":   module.ErrAtomics,
	"CV-REJECT-SIMD-1":     module.ErrSIMD,
	"CV-REJECT-SIGNEXT-1":  module.ErrSignExtension,
	"CV-REJECT-SATCONV-1":  module.ErrSaturatingConversion,
	"CV-DEPLOY-META-1":     codec.ErrUnknownVersion,
	"CV-DEPLOY-META-2":     codec.ErrTruncated,
	"CV-DEPLOY-META-3":     codec.ErrTrailingBytes,
	"CV-DEPLOY-META-4":     codec.ErrInvalidPolicy,
	"CV-DEPLOY-META-5":     codec.ErrInvalidOwner,
	"CV-DEPLOY-META-6":     codec.ErrInvalidOwner,
	"CV-UPGRADE-ORDER-1":   module.ErrFloatInstruction,
	"CV-UPGRADE-INVALID-1": module.ErrFloatInstruction,

	"CV-STRUCT-TYPES-1":       module.ErrTooManyTypes,
	"CV-STRUCT-TYPEPARAMS-1":  module.ErrTooManyParams,
	"CV-STRUCT-PARAMS-1":      module.ErrTotalParamsExceeded,
	"CV-STRUCT-FUNCS-1":       module.ErrTooManyFunctions,
	"CV-STRUCT-TABLE-1":       module.ErrTableTooLarge,
	"CV-STRUCT-GLOBALS-1":     module.ErrTooManyGlobals,
	"CV-STRUCT-ELEMS-1":       module.ErrTotalElementEntriesExceeded,
	"CV-STRUCT-DATA-1":        module.ErrTooManyDataSegments,
	"CV-STRUCT-LOCALS-1":      module.ErrTooManyLocals,
	"CV-STRUCT-TOTALLOCALS-1": module.ErrTotalLocalsExceeded,
	"CV-FIT-DATA-1":           module.ErrDataSegmentOutOfBounds,
	"CV-FIT-ELEM-1":           module.ErrElementSegmentOutOfBounds,
	"CV-IMPORT-MODULE-1":      module.ErrDisallowedImport,
	"CV-IMPORT-NAME-1":        module.ErrDisallowedImport,
	"CV-IMPORT-DUP-1":         module.ErrDisallowedImport,
	"CV-IMPORT-SIG-1":         module.ErrImportSignature,
	"CV-IMPORT-KIND-1":        module.ErrDisallowedImport,
	"CV-SECTION-START-1":      module.ErrStartSection,
	"CV-SECTION-CUSTOM-1":     module.ErrCustomSection,
	"CV-SECTION-CUSTOM-2":     module.ErrCustomSection,
	"CV-EXPORT-MUTGLOBAL-1":   module.ErrMutableGlobalExport,
	"CV-EXPORT-START-1":       module.ErrReservedExport,
	"CV-EXPORT-ZENON-1":       module.ErrReservedExport,
	"CV-EXPORT-NORUN-1":       module.ErrMissingExport,
	"CV-EXPORT-NOMEMORY-1":    module.ErrMissingExport,
	"CV-EXPORT-RUNSIG-1":      module.ErrRunSignature,
	"CV-EXPORT-RUNIMPORT-1":   module.ErrRunImported,
	"CV-INSTR-SIZE-1":         module.ErrInstrumentedTooLarge,
	"CV-LEB-PADDED-1":         module.ErrNonCanonicalLEB128,

	"CV-STRUCT-FRAMESLOTS-1": module.ErrFrameTooLarge,
	"CV-STRUCT-FRAMESLOTS-3": module.ErrFrameTooLarge,

	"CV-ALIGN-1":       module.ErrAlignmentTooLarge,
	"CV-ALIGN-2":       module.ErrAlignmentTooLarge,
	"CV-ALIGN-3":       module.ErrAlignmentTooLarge,
	"CV-ALIGN-5":       module.ErrAlignmentTooLarge,
	"CV-EXPORT-NAME-1": module.ErrExportNameTooLong,

	"CV-STRUCT-EXPORTS-1": module.ErrTooManyExports,
	"CV-STRUCT-BRTABLE-1": module.ErrBrTableTooLarge,
	"CV-BRTABLE-LABELS-1": module.ErrBrTableLabelTypes,
}

// wantValidateErr returns the module.Validate error vector id's module
// must produce: its rejectionReasons entry, or nil when it has none.
func wantValidateErr(id string) error {
	return rejectionReasons[id]
}

// chunkedDeployerCall returns ctx with call's encoding as SourceData,
// and the kind-8 tail that carries it to WASM_DEPLOYER.
func chunkedDeployerCall(ctx domain.InputContext, call codec.DeployerCall) (domain.InputContext, codec.ChunkedInputFinalizeArgs) {
	return chunkedInput(ctx, codec.WasmDeployer, call.Encode())
}

// chunkedInput returns ctx with payload as SourceData, and the kind-8
// tail that carries payload to target.
func chunkedInput(ctx domain.InputContext, target types.Hash, payload []byte) (domain.InputContext, codec.ChunkedInputFinalizeArgs) {
	ctx.SourceData = payload
	return ctx, codec.ChunkedInputFinalizeArgs{
		TargetContract: target,
		PlasmaLimit:    callPlasmaLimit,
		PayloadHash:    hashOf(crypto.Hash(payload)),
		TotalSize:      uint64(len(payload)),
		ChunksHash:     codec.PayloadChunksHash(payload),
	}
}

// plainDeployerCall returns the CallL2 tail that carries call to
// WASM_DEPLOYER with amount of testAsset() attached (none when amount
// is zero).
func plainDeployerCall(call codec.DeployerCall, amount codec.U256) codec.CallL2Args {
	args := codec.CallL2Args{
		TargetContract: codec.WasmDeployer,
		PlasmaLimit:    callPlasmaLimit,
		DepositAmount:  amount,
		Payload:        call.Encode(),
	}
	if amount != (codec.U256{}) {
		args.DepositAsset = testAsset()
	}
	return args
}

// deployVectors returns every deploy-shape, ownership-shape, deployer_rejection-shape and
// validation_rejection-shape vectorSpec, in the file's table order.
func deployVectors(t *testing.T) []vectorSpec {
	t.Helper()

	n := 0
	// The index block is [2000, 3000), append-only.
	nextIndex := func() uint64 {
		idx := uint64(2000 + n)
		n++
		return idx
	}

	var specs []vectorSpec

	// --- EXEC-DEPLOY-1: a chunked DEPLOY.

	nextIndex() // index slot with no vector
	nextIndex() // index slot with no vector

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "EXEC-DEPLOY-1",
			Purpose:    "a chunked DEPLOY through WASM_DEPLOYER: the three reserved leaves are written and ReturnData is code_hash then CodeHash",
			Shape:      "deploy",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusSuccess,
		})
	}

	// --- Upgrade: SUCCESS, undeployed target, unauthorized.

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: upCid, Bytecode: upgradeModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "EXEC-UPGRADE-1",
			Purpose:    "an authorized upgrade rewrites both code-hash leaves and returns the old then the new CodeHash",
			Shape:      "deploy",
			BatchID:    4,
			Ctx:        ctx,
			ContractID: upCid,
			Args:       args,
			Call:       &call,
			ExtraPreState: map[domain.Path][]byte{
				derive(upCid, keyCodeHash):      oldCodeHash[:],
				derive(upCid, keyUpgradePolicy): {policyOwnerUpgradeable},
				derive(upCid, keyOwner):         upOwnerHash[:],
			},
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: undeployedCid, Bytecode: upgradeModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:            "CV-UPGRADE-UNDEPLOYED-1",
			Purpose:       "an upgrade naming a contract_id with no code-hash leaf is VALIDATION_FAILED, not UNAUTHORIZED",
			Shape:         "deploy",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    undeployedCid,
			Args:          args,
			Call:          &call,
			ExtraPreState: nil,
			WantStatus:    codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: unauthCid, Bytecode: upgradeModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-UPGRADE-UNAUTH-1",
			Purpose:    "an upgrade of a deployed contract with no upgrade-policy leaf is UNAUTHORIZED and its receipt carries the unchanged CodeHash",
			Shape:      "deploy",
			BatchID:    4,
			Ctx:        ctx,
			ContractID: unauthCid,
			Args:       args,
			Call:       &call,
			ExtraPreState: map[domain.Path][]byte{
				derive(unauthCid, keyCodeHash): unauthOldHash[:],
			},
			WantStatus: codec.StatusUnauthorized,
		})
	}

	// --- validator rejections.

	{
		idx := nextIndex()
		fixture := buildWasmModule(wasmModuleSpec{
			Types:       []wasmFuncType{{Params: []byte{0x7F, 0x7F}, Results: []byte{0x7E}}},
			Imports:     []wasmImport{{Module: "wasi_snapshot_preview1", Name: "fd_write", TypeIdx: 0}},
			Funcs:       []wasmFunc{{TypeIdx: 0, Locals: []byte{0x00}, Body: []byte{0x42, 0x00, 0x0B}}},
			MemoryPages: 1,
			Exports: []wasmExport{
				{Name: "memory", Kind: 0x02, Index: 0},
				{Name: "run", Kind: 0x00, Index: 1}, // run follows the one import
			},
		})
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-REJECT-WASI-1",
			Purpose:    "a deploy of a module importing from wasi_snapshot_preview1",
			Shape:      "validation_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		fixture := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, []byte{0xA0, 0x42, 0x00, 0x0B}, nil))
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-REJECT-FLOAT-1",
			Purpose:    "a deploy of a module using a float instruction",
			Shape:      "validation_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		fixture := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, []byte{0xFE, 0x10, 0x42, 0x00, 0x0B}, nil))
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-REJECT-ATOMIC-1",
			Purpose:    "a deploy of a module using an atomic instruction",
			Shape:      "validation_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		fixture := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, []byte{0xFD, 0x0C, 0x42, 0x00, 0x0B}, nil))
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-REJECT-SIMD-1",
			Purpose:    "a deploy of a module using a v128 instruction",
			Shape:      "validation_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		fixture := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, []byte{0xC0, 0x42, 0x00, 0x0B}, nil))
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-REJECT-SIGNEXT-1",
			Purpose:    "a deploy of a module using a sign-extension instruction",
			Shape:      "validation_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		fixture := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, []byte{0xFC, 0x00, 0x42, 0x00, 0x0B}, nil))
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-REJECT-SATCONV-1",
			Purpose:    "a deploy of a module using a saturating float-to-int conversion",
			Shape:      "validation_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	// --- Contract metadata, upgrade policy and ownership: a chained
	// sequence of vectors sharing ownedCid's reserved leaves. Each
	// vector's spec.ExtraPreState is the reserved leaves the vector
	// before it in the chain leaves, computed inline
	// (generateDeployVector gives every vectorSpec its own fresh store;
	// nothing here shares a store across vectors).

	testnetChainID := hashOf(crypto.Hash([]byte("ZENON_WASM_L2:"), []byte("testnet")))
	deployInstrumented, err := module.Instrument(deployModule, moduleLimits())
	if err != nil {
		t.Fatalf("Instrument(deployModule): %v", err)
	}
	deployInstrumentedHash := CodeHash(deployInstrumented)
	upgradeInstrumented, err := module.Instrument(upgradeModule, moduleLimits())
	if err != nil {
		t.Fatalf("Instrument(upgradeModule): %v", err)
	}
	upgradeInstrumentedHash := CodeHash(upgradeInstrumented)

	ownerMetadata := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable, Owner: repeatedAddr(0x01)}.Encode()
	owner1Hash := callerHash(repeatedAddr(0x01))
	owner2Hash := callerHash(repeatedAddr(0x02))

	var ownedCid types.Hash

	{
		idx := nextIndex()
		ownedCid = contractID(repeatedAddr(0x01), idx, testnetChainID)
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: ownerMetadata, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "EXEC-DEPLOY-2",
			Purpose:    "an OWNER_UPGRADEABLE deploy writes the policy and owner leaves alongside the two code-hash leaves",
			Shape:      "deploy",
			BatchID:    4,
			Ctx:        ctx,
			ContractID: ownedCid,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusSuccess,
		})
	}

	// EXEC-DEPLOY-2's post-state: the four reserved leaves an OWNER_UPGRADEABLE DEPLOY writes.
	deployModuleHash := CodeHash(deployModule)
	deploy2PostState := map[domain.Path][]byte{
		derive(ownedCid, keyCodeHash):      deployInstrumentedHash[:],
		derive(ownedCid, keyPreCodeHash):   deployModuleHash[:],
		derive(ownedCid, keyUpgradePolicy): {policyOwnerUpgradeable},
		derive(ownedCid, keyOwner):         owner1Hash[:],
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: ownedCid, Bytecode: upgradeModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:            "EXEC-UPGRADE-2",
			Purpose:       "an authorized upgrade of an OWNER_UPGRADEABLE contract leaves its policy and owner leaves untouched",
			Shape:         "deploy",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    ownedCid,
			Args:          args,
			Call:          &call,
			ExtraPreState: deploy2PostState,
			WantStatus:    codec.StatusSuccess,
		})
	}

	// EXEC-UPGRADE-2's post-state: keyCodeHash/keyPreCodeHash rewritten to the new module;
	// policy and owner unchanged.
	upgradeModuleHash := CodeHash(upgradeModule)
	upgrade2PostState := map[domain.Path][]byte{
		derive(ownedCid, keyCodeHash):      upgradeInstrumentedHash[:],
		derive(ownedCid, keyPreCodeHash):   upgradeModuleHash[:],
		derive(ownedCid, keyUpgradePolicy): {policyOwnerUpgradeable},
		derive(ownedCid, keyOwner):         owner1Hash[:],
	}

	{
		idx := nextIndex()
		ctx := stdCtx(idx)
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: ownedCid, Metadata: repeatedAddr(0x02).Bytes()}
		specs = append(specs, vectorSpec{
			ID:            "EXEC-TRANSFER-1",
			Purpose:       "an owner's transfer rewrites only the owner leaf",
			Shape:         "ownership",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    ownedCid,
			Args:          plainDeployerCall(call, codec.U256{}),
			Call:          &call,
			ExtraPreState: upgrade2PostState,
			WantStatus:    codec.StatusSuccess,
		})
	}

	// EXEC-TRANSFER-1's post-state: keyOwner rewritten to repeatedAddr(0x02)'s caller hash.
	transfer1PostState := map[domain.Path][]byte{
		derive(ownedCid, keyCodeHash):      upgradeInstrumentedHash[:],
		derive(ownedCid, keyPreCodeHash):   upgradeModuleHash[:],
		derive(ownedCid, keyUpgradePolicy): {policyOwnerUpgradeable},
		derive(ownedCid, keyOwner):         owner2Hash[:],
	}

	{
		idx := nextIndex()
		ctx := stdCtx(idx)
		ctx.L1Sender = repeatedAddr(0x02)
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: ownedCid, Metadata: make([]byte, 20)}
		specs = append(specs, vectorSpec{
			ID:            "EXEC-TRANSFER-2",
			Purpose:       "a renounce (zero new_owner) sets the policy to IMMUTABLE and deletes the owner leaf",
			Shape:         "ownership",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    ownedCid,
			Args:          plainDeployerCall(call, codec.U256{}),
			Call:          &call,
			ExtraPreState: transfer1PostState,
			WantStatus:    codec.StatusSuccess,
		})
	}

	// EXEC-TRANSFER-2's post-state: policy IMMUTABLE, owner leaf absent.
	transfer2PostState := map[domain.Path][]byte{
		derive(ownedCid, keyCodeHash):      upgradeInstrumentedHash[:],
		derive(ownedCid, keyPreCodeHash):   upgradeModuleHash[:],
		derive(ownedCid, keyUpgradePolicy): {policyImmutable},
	}

	{
		idx := nextIndex()
		ctx := stdCtx(idx)
		ctx.L1Sender = repeatedAddr(0x02)
		call := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: ownedCid, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(ctx, call)
		specs = append(specs, vectorSpec{
			ID:            "CV-UPGRADE-RENOUNCED-1",
			Purpose:       "an upgrade against a renounced (IMMUTABLE, no owner leaf) contract is UNAUTHORIZED",
			Shape:         "deploy",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    ownedCid,
			Args:          args,
			Call:          &call,
			ExtraPreState: transfer2PostState,
			WantStatus:    codec.StatusUnauthorized,
		})
	}

	{
		idx := nextIndex()
		ctx := stdCtx(idx)
		ctx.L1Sender = repeatedAddr(0x03)
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: ownedCid, Metadata: repeatedAddr(0x04).Bytes()}
		specs = append(specs, vectorSpec{
			ID:            "CV-TRANSFER-UNAUTH-1",
			Purpose:       "a transfer by a non-owner is UNAUTHORIZED and its receipt carries the unchanged CodeHash",
			Shape:         "ownership",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    ownedCid,
			Args:          plainDeployerCall(call, codec.U256{}),
			Call:          &call,
			ExtraPreState: upgrade2PostState,
			WantStatus:    codec.StatusUnauthorized,
		})
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: undeployedCid, Metadata: repeatedAddr(0x02).Bytes()}
		specs = append(specs, vectorSpec{
			ID:         "CV-TRANSFER-UNDEPLOYED-1",
			Purpose:    "a transfer naming a contract_id with no code-hash leaf is VALIDATION_FAILED",
			Shape:      "ownership",
			BatchID:    4,
			Ctx:        stdCtx(idx),
			ContractID: undeployedCid,
			Args:       plainDeployerCall(call, codec.U256{}),
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	// --- CV-DEPLOY-META-1..6: each malformed metadata shape CV-META-2 also rejects, carried by a
	// chunked DEPLOY, in the same order.
	deployMetaCases := []struct {
		id       string
		metadata []byte
	}{
		{"CV-DEPLOY-META-1", codec.ContractMetadata{Version: 2, UpgradePolicy: codec.PolicyImmutable}.Encode()},
		{"CV-DEPLOY-META-2", immutableMetadata[:22]},
		{"CV-DEPLOY-META-3", append(append([]byte{}, immutableMetadata...), 0x00)},
		{"CV-DEPLOY-META-4", codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: 2}.Encode()},
		{"CV-DEPLOY-META-5", codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable, Owner: repeatedAddr(0x01)}.Encode()},
		{"CV-DEPLOY-META-6", codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable}.Encode()},
	}
	for _, tc := range deployMetaCases {
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: tc.metadata, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         tc.id,
			Purpose:    "a chunked DEPLOY whose metadata is malformed is VALIDATION_FAILED",
			Shape:      "validation_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	// --- CV-QUOTA-6..8: BuyStorage (kind 7), one vector per outcome.
	{
		idx := nextIndex()
		v8 := []byte{8, 8, 8, 8, 8, 8, 8, 8}
		pre := seedQuota(quotaCid, map[domain.Path][]byte{derive(quotaCid, []byte("q0")): v8}, 1000)
		pre[derive(quotaCid, keyCodeHash)] = quotaCodeHash[:]
		specs = append(specs, vectorSpec{
			ID:            "CV-QUOTA-6",
			Purpose:       "BuyStorage adds bytes to purchased and leaves used unchanged",
			Shape:         "buy_storage",
			BatchID:       4,
			Ctx:           stdCtx(idx),
			ContractID:    quotaCid,
			Args:          codec.BuyStorageArgs{ContractID: quotaCid, Bytes: 4096},
			ExtraPreState: pre,
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		specs = append(specs, vectorSpec{
			ID:         "CV-QUOTA-7",
			Purpose:    "BuyStorage naming a contract_id with no code-hash leaf is VALIDATION_FAILED",
			Shape:      "buy_storage",
			BatchID:    4,
			Ctx:        stdCtx(idx),
			ContractID: undeployedCid,
			Args:       codec.BuyStorageArgs{ContractID: undeployedCid, Bytes: 4096},
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		specs = append(specs, vectorSpec{
			ID:         "CV-QUOTA-8",
			Purpose:    "BuyStorage whose purchased + bytes is 2^64 is VALIDATION_FAILED, and its receipt carries the unchanged CodeHash",
			Shape:      "buy_storage",
			BatchID:    4,
			Ctx:        stdCtx(idx),
			ContractID: quotaCid,
			Args:       codec.BuyStorageArgs{ContractID: quotaCid, Bytes: 4096},
			ExtraPreState: map[domain.Path][]byte{
				derive(quotaCid, keyCodeHash): quotaCodeHash[:],
				derive(quotaCid, keyQuota):    encodeQuota(math.MaxUint64-4095, 0),
			},
			WantStatus: codec.StatusValidationFailed,
		})
	}

	invalidModule := buildWasmModule(runModuleSpec(nil, 1, []byte{0x00}, []byte{0xA0, 0x42, 0x00, 0x0B}, nil))
	upgradeModuleMaxSpec := runModuleSpec(nil, 1, []byte{0x00}, []byte{0x42, 0x01, 0x0B}, nil)
	upgradeModuleMaxSpec.MemoryMax = MaxMemoryPages
	upgradeModuleMax := buildWasmModule(upgradeModuleMaxSpec)

	nextIndex() // index slot with no vector

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		args.PayloadHash = repeatedHash(0x9D)
		specs = append(specs, vectorSpec{
			ID:         "CV-DEPLOY-HASH-1",
			Purpose:    "a chunked input to WASM_DEPLOYER whose payload does not hash to its payload_hash is VALIDATION_FAILED with zero contract_id and code_hash, and creates no contract",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	upgradeRow := func(id, purpose string, mod []byte, sender *types.Address, want codec.Status) {
		idx := nextIndex()
		ctx := stdCtx(idx)
		if sender != nil {
			ctx.L1Sender = *sender
		}
		call := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: ownedCid, Bytecode: mod}
		ctx, args := chunkedDeployerCall(ctx, call)
		specs = append(specs, vectorSpec{
			ID:            id,
			Purpose:       purpose,
			Shape:         "deploy",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    ownedCid,
			Args:          args,
			Call:          &call,
			ExtraPreState: upgrade2PostState,
			WantStatus:    want,
		})
	}
	stranger := repeatedAddr(0x03)

	upgradeRow("CV-UPGRADE-UNAUTH-2", "an upgrade of an OWNER_UPGRADEABLE contract by a caller other than its owner is UNAUTHORIZED and its receipt carries the unchanged CodeHash",
		deployModule, &stranger, codec.StatusUnauthorized)
	upgradeRow("CV-UPGRADE-ORDER-1", "an upgrade by a non-owner whose new module also fails validation is UNAUTHORIZED, not VALIDATION_FAILED: authorization precedes the §11.3 pipeline",
		invalidModule, &stranger, codec.StatusUnauthorized)
	upgradeRow("CV-UPGRADE-INVALID-1", "an authorized upgrade whose new module fails validation is VALIDATION_FAILED, with no code change and the unchanged CodeHash in its receipt",
		invalidModule, nil, codec.StatusValidationFailed)
	nextIndex() // index slot with no vector
	upgradeRow("CV-UPGRADE-SAMEHASH-1", "an authorized upgrade to the contract's current module is VALIDATION_FAILED: an upgrade must produce a new CodeHash",
		upgradeModule, nil, codec.StatusValidationFailed)
	upgradeRow("CV-UPGRADE-SAMEHASH-2", "an authorized upgrade to a different module that instruments to the contract's current CodeHash is VALIDATION_FAILED: the comparison is on CodeHash, not code_hash",
		upgradeModuleMax, nil, codec.StatusValidationFailed)

	{
		idx := nextIndex()
		fixture := buildWasmModule(runModuleSpec(nil, MaxMemoryPages+1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, nil))
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-MEM-MIN-1",
			Purpose:    "a deploy of a module declaring 65 initial pages, one above `MaxMemory`, is `VALIDATION_FAILED`",
			Shape:      "validation_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	specs = append(specs, deployValidationVectors(t, nextIndex)...)

	{
		idx := nextIndex()
		specs = append(specs, vectorSpec{
			ID:             "CV-DEPOSIT-UNDEPLOYED-1",
			Purpose:        "a `Deposit` of 1000 naming a `target_contract` with no code-hash leaf is `VALIDATION_FAILED` at `gas_used` 0 with a zero receipt `code_hash`; the full deposit is refunded as the only outbox message, and the witness set is exactly the target's absent `0x0001` and `0x0002` leaves",
			Shape:          "undeployed_target",
			BatchID:        4,
			Ctx:            stdCtx(idx),
			ContractID:     undeployedCid,
			Args:           codec.DepositArgs{TargetContract: undeployedCid, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000)},
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		specs = append(specs, vectorSpec{
			ID:             "CV-CALL-UNDEPLOYED-1",
			Purpose:        "a payable `CallL2` with a payload and a deposit of 1000 naming a `target_contract` with no code-hash leaf has the same outcome as a `Deposit`: `VALIDATION_FAILED` at `gas_used` 0, the full deposit refunded, and a witness set of exactly the target's absent `0x0001` and `0x0002` leaves",
			Shape:          "undeployed_target",
			BatchID:        4,
			Ctx:            stdCtx(idx),
			ContractID:     undeployedCid,
			Args:           codec.CallL2Args{TargetContract: undeployedCid, PlasmaLimit: callPlasmaLimit, DepositAsset: testAsset(), DepositAmount: u256(1000), Payload: []byte{0xCA, 0xFE}},
			WithdrawalCaps: capsOfOne(),
			WantStatus:     codec.StatusValidationFailed,
		})
	}

	// --- the deployer decision vectors. Each vector runs against upgrade2PostState unless noted.

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: ownedCid, Metadata: []byte{0x00}, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:            "CV-DEPLOYER-ROW-1",
			Purpose:       "a chunked UPGRADE whose metadata is 1 byte breaks its op's row: VALIDATION_FAILED with zero contract_id and code_hash, and no state is read although the contract is deployed",
			Shape:         "deployer_rejection",
			BatchID:       4,
			Ctx:           ctx,
			Args:          args,
			Call:          &call,
			ExtraPreState: upgrade2PostState,
			WantStatus:    codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		ctx := stdCtx(idx)
		ctx.L1Sender = repeatedAddr(0x03)
		call := codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: ownedCid, Bytecode: deployModule}
		specs = append(specs, vectorSpec{
			ID:            "CV-DEPLOYER-PLAIN-1",
			Purpose:       "an UPGRADE sent as a plain CallL2 by a non-owner with 7 units attached is VALIDATION_FAILED, not UNAUTHORIZED: contract_id is the op's, code_hash is zero, no state is read, and all 7 are refunded at outbox_index 0",
			Shape:         "deployer_rejection",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    ownedCid,
			Args:          plainDeployerCall(call, u256(7)),
			Call:          &call,
			ExtraPreState: upgrade2PostState,
			WantStatus:    codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: deployModule}
		specs = append(specs, vectorSpec{
			ID:         "CV-DEPLOYER-PLAIN-2",
			Purpose:    "a DEPLOY sent as a plain CallL2 is VALIDATION_FAILED with zero contract_id and code_hash, reads no state, and creates no contract",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        stdCtx(idx),
			Args:       plainDeployerCall(call, codec.U256{}),
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: ownedCid, Metadata: repeatedAddr(0x02).Bytes()}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:            "CV-DEPLOYER-TRANSFER-CHUNKED-1",
			Purpose:       "a TRANSFER_OWNERSHIP sent as a chunked input by the owner succeeds as a plain one does: only the owner leaf is rewritten",
			Shape:         "ownership",
			BatchID:       4,
			Ctx:           ctx,
			ContractID:    ownedCid,
			Args:          args,
			Call:          &call,
			ExtraPreState: upgrade2PostState,
			WantStatus:    codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: ownedCid, Metadata: repeatedAddr(0x02).Bytes()}
		specs = append(specs, vectorSpec{
			ID:            "CV-DEPLOYER-REFUND-1",
			Purpose:       "a TRANSFER_OWNERSHIP by the owner with 7 units attached succeeds and refunds all 7 at outbox_index 0",
			Shape:         "ownership",
			BatchID:       4,
			Ctx:           stdCtx(idx),
			ContractID:    ownedCid,
			Args:          plainDeployerCall(call, u256(7)),
			Call:          &call,
			ExtraPreState: upgrade2PostState,
			WantStatus:    codec.StatusSuccess,
		})
	}

	specs = append(specs, frameSlotVectors(t, nextIndex)...)
	specs = append(specs, deployRuleVectors(t, nextIndex)...)

	// --- deployer grammar, sizing and refund vectors.

	// owned appends a vector that runs against upgrade2PostState.
	owned := func(spec vectorSpec) vectorSpec {
		spec.ExtraPreState = upgrade2PostState
		return spec
	}
	var (
		zeroAmount = codec.U256{}
		sevenUnits = u256(7)
	)

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerOp(3), ContractID: ownedCid, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, owned(vectorSpec{
			ID:         "CV-DEPLOYER-GRAMMAR-1",
			Purpose:    "a chunked `DeployerCall` with op 3, which no row defines: `VALIDATION_FAILED` with zero `contract_id` and `code_hash`, and no state is read although the named contract is deployed",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		}))
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerDeploy, ContractID: ownedCid, Metadata: immutableMetadata, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, owned(vectorSpec{
			ID:         "CV-DEPLOYER-GRAMMAR-2",
			Purpose:    "a chunked `DEPLOY` with a non-zero `contract_id` breaks its op's row: `VALIDATION_FAILED` with zero `contract_id` and `code_hash`, and no state is read",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		}))
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: ownedCid, Metadata: repeatedAddr(0x02).Bytes()[:19]}
		specs = append(specs, owned(vectorSpec{
			ID:         "CV-DEPLOYER-GRAMMAR-3",
			Purpose:    "a `TRANSFER_OWNERSHIP` by the owner whose new owner is 19 bytes breaks its op's row: `VALIDATION_FAILED` with zero `contract_id` and `code_hash`, and no state is read",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        stdCtx(idx),
			Args:       plainDeployerCall(call, zeroAmount),
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		}))
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: ownedCid, Metadata: repeatedAddr(0x02).Bytes(), Bytecode: []byte{0x00}}
		specs = append(specs, owned(vectorSpec{
			ID:         "CV-DEPLOYER-GRAMMAR-4",
			Purpose:    "a `TRANSFER_OWNERSHIP` by the owner that carries bytecode breaks its op's row: `VALIDATION_FAILED` with zero `contract_id` and `code_hash`, and no state is read",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        stdCtx(idx),
			Args:       plainDeployerCall(call, zeroAmount),
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		}))
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: deployModule}
		ctx, args := chunkedInput(stdCtx(idx), codec.WasmDeployer, append(call.Encode(), 0x00))
		specs = append(specs, vectorSpec{
			ID:         "CV-DEPLOYER-GRAMMAR-5",
			Purpose:    "a chunked payload that is a valid `DEPLOY` followed by one more byte does not decode: `VALIDATION_FAILED` with zero `contract_id` and `code_hash`, and no contract is created; the vector has no `deployer_call`",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: deployModule}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		args.TotalSize++
		specs = append(specs, vectorSpec{
			ID:         "CV-DEPLOY-SIZE-1",
			Purpose:    "a chunked input to `WASM_DEPLOYER` whose payload hashes to its `payload_hash` but whose `total_size` is one more than its length is `VALIDATION_FAILED` with zero `contract_id` and `code_hash`, and creates no contract",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		// padded is deployModule plus one data segment of n zero bytes,
		// with n the smallest value that makes the DEPLOY payload
		// exactly one full chunk piece.
		var call codec.DeployerCall
		for n := 0; ; n++ {
			spec := runModuleSpec(nil, 1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, []dataSeg{{offset: 0, bytes: make([]byte, n)}})
			call = codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: buildWasmModule(spec)}
			size := len(call.Encode())
			if size == int(constants.MaxChunkData) {
				break
			}
			if size > int(constants.MaxChunkData) {
				t.Fatalf("CV-DEPLOY-1: no padding gives a payload of exactly %d bytes (%d at %d padding bytes)", constants.MaxChunkData, size, n)
			}
		}
		if err := module.Validate(call.Bytecode, moduleLimits()); err != nil {
			t.Fatalf("CV-DEPLOY-1: padded module: Validate: %v", err)
		}
		ctx, args := chunkedDeployerCall(stdCtx(idx), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-DEPLOY-1",
			Purpose:    "a chunked `DEPLOY` of exactly `MaxChunkData` = 15 360 bytes, one full piece with no empty piece after it: `chunks_hash` is the hash of that piece's hash, and the deploy succeeds",
			Shape:      "deploy",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		idx := nextIndex()
		ctx := stdCtx(idx)
		ctx.L1Sender = repeatedAddr(0x03)
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: ownedCid, Metadata: repeatedAddr(0x04).Bytes()}
		specs = append(specs, owned(vectorSpec{
			ID:         "CV-DEPLOYER-REFUND-2",
			Purpose:    "a `TRANSFER_OWNERSHIP` by a non-owner with 7 units attached is `UNAUTHORIZED` and refunds all 7 at `outbox_index` 0",
			Shape:      "ownership",
			BatchID:    4,
			Ctx:        ctx,
			ContractID: ownedCid,
			Args:       plainDeployerCall(call, sevenUnits),
			Call:       &call,
			WantStatus: codec.StatusUnauthorized,
		}))
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: undeployedCid, Metadata: repeatedAddr(0x02).Bytes()}
		specs = append(specs, vectorSpec{
			ID:         "CV-DEPLOYER-REFUND-3",
			Purpose:    "a `TRANSFER_OWNERSHIP` naming an undeployed contract with 7 units attached is `VALIDATION_FAILED` and refunds all 7 at `outbox_index` 0",
			Shape:      "ownership",
			BatchID:    4,
			Ctx:        stdCtx(idx),
			ContractID: undeployedCid,
			Args:       plainDeployerCall(call, sevenUnits),
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		})
	}

	{
		idx := nextIndex()
		call := codec.DeployerCall{Op: codec.DeployerOp(3), ContractID: ownedCid, Bytecode: deployModule}
		specs = append(specs, owned(vectorSpec{
			ID:         "CV-DEPLOYER-REFUND-4",
			Purpose:    "a `CallL2` to `WASM_DEPLOYER` with 7 units attached whose payload does not decode (op 3) is `VALIDATION_FAILED` with zero `contract_id` and `code_hash`, reads no state, and refunds all 7 at `outbox_index` 0",
			Shape:      "deployer_rejection",
			BatchID:    4,
			Ctx:        stdCtx(idx),
			Args:       plainDeployerCall(call, sevenUnits),
			Call:       &call,
			WantStatus: codec.StatusValidationFailed,
		}))
	}

	{
		idx := nextIndex()
		specs = append(specs, vectorSpec{
			ID:      "CV-DEPLOYER-REFUND-5",
			Purpose: "a `Deposit` of 7 to `WASM_DEPLOYER` has an empty payload, which does not decode: `VALIDATION_FAILED` with zero `contract_id` and `code_hash`, no state read, and all 7 refunded at `outbox_index` 0",
			Shape:   "deployer_rejection",
			BatchID: 4,
			Ctx:     stdCtx(idx),
			Args: codec.DepositArgs{
				TargetContract: codec.WasmDeployer,
				PlasmaLimit:    callPlasmaLimit,
				DepositAsset:   testAsset(),
				DepositAmount:  sevenUnits,
			},
			WantStatus: codec.StatusValidationFailed,
		})
	}

	specs = append(specs, engineParityVectors(t, nextIndex)...)

	return specs
}

// rejectionVector returns a validation_rejection row for bad, after
// checking that good, bad with its one defect undone, validates and
// instruments.
func rejectionVector(t *testing.T, ctx domain.InputContext, id, purpose string, bad, good wasmModuleSpec) vectorSpec {
	t.Helper()
	goodRaw := buildWasmModule(good)
	if err := module.Validate(goodRaw, moduleLimits()); err != nil {
		t.Fatalf("%s: module with its defect undone: Validate: %v", id, err)
	}
	if _, err := module.Instrument(goodRaw, moduleLimits()); err != nil {
		t.Fatalf("%s: module with its defect undone: Instrument: %v", id, err)
	}
	fixture := buildWasmModule(bad)
	call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
	ctx, args := chunkedDeployerCall(ctx, call)
	return vectorSpec{
		ID:         id,
		Purpose:    purpose,
		Shape:      "validation_rejection",
		BatchID:    4,
		Ctx:        ctx,
		Args:       args,
		Call:       &call,
		WantStatus: codec.StatusValidationFailed,
	}
}

// instrSizeReturns is the number of `return`s in CV-INSTR-SIZE-1's run body. Each instruments to
// 9 bytes, so the module stays under MaxCodeSize and the instrumented module exceeds
// MaxInstrumentedCodeSize.
const instrSizeReturns = 151_000

// deployValidationVectors returns the structural-cap, segment-fit, import, section, export,
// instrumented-size and padded-LEB128 vectors, drawing their indices from nextIndex. It fails
// unless each rejection vector's module, with its one defect undone, validates and instruments.
func deployValidationVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	const i64 = 0x7E
	var specs []vectorSpec

	base := func() wasmModuleSpec {
		return runModuleSpec(nil, 1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, nil)
	}
	withImports := func(names ...string) wasmModuleSpec {
		return runModuleSpec(names, 1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, nil)
	}
	void := wasmFuncType{}
	filler := wasmFunc{TypeIdx: 1, Locals: []byte{0x00}, Body: []byte{0x0B}}
	i32s := func(n int) []byte { return bytes.Repeat([]byte{0x7F}, n) }
	voidTypes := func(n int) []wasmFuncType { return make([]wasmFuncType, n) }
	fillers := func(n int) []wasmFunc {
		out := make([]wasmFunc, n)
		for i := range out {
			out[i] = filler
		}
		return out
	}
	heavy := func(n uint32) wasmFunc {
		return wasmFunc{TypeIdx: 1, Locals: localsDecl(n, i64), Body: []byte{0x0B}}
	}

	// reject appends a validation_rejection row for bad after checking that good, bad with its
	// one defect undone, validates and instruments.
	reject := func(id, purpose string, bad, good wasmModuleSpec) {
		specs = append(specs, rejectionVector(t, stdCtx(nextIndex()), id, purpose, bad, good))
	}

	{
		bad, good := base(), base()
		bad.Types = append(bad.Types, voidTypes(1024)...)
		good.Types = append(good.Types, voidTypes(1023)...)
		reject("CV-STRUCT-TYPES-1", "a deploy of a module declaring `MaxTypeCount` + 1 (1,025) function types is `VALIDATION_FAILED`", bad, good)
	}
	{
		bad, good := base(), base()
		bad.Types = append(bad.Types, wasmFuncType{Params: i32s(1001)})
		good.Types = append(good.Types, wasmFuncType{Params: i32s(1000)})
		reject("CV-STRUCT-TYPEPARAMS-1", "a deploy of a module declaring an unused function type with `MaxTypeParams` + 1 (1,001) parameters is `VALIDATION_FAILED`, though the type section's total stays under `MaxTotalParams`", bad, good)
	}
	{
		bad, good := base(), base()
		for i := 0; i < 65; i++ {
			bad.Types = append(bad.Types, wasmFuncType{Params: i32s(1000)})
			good.Types = append(good.Types, wasmFuncType{Params: i32s(1000)})
		}
		bad.Types = append(bad.Types, wasmFuncType{Params: i32s(535)})
		good.Types = append(good.Types, wasmFuncType{Params: i32s(534)})
		reject("CV-STRUCT-PARAMS-1", "a deploy of a module whose function types declare `MaxTotalParams` + 1 (65,537) parameters in total, none above `MaxTypeParams`, is `VALIDATION_FAILED`", bad, good)
	}
	{
		bad, good := base(), base()
		bad.Types = append(bad.Types, void)
		bad.Funcs = append(bad.Funcs, fillers(8192)...)
		good.Types = append(good.Types, void)
		good.Funcs = append(good.Funcs, fillers(8191)...)
		reject("CV-STRUCT-FUNCS-1", "a deploy of a module defining `MaxFunctions` + 1 (8,193) functions is `VALIDATION_FAILED`", bad, good)
	}
	{
		bad, good := base(), base()
		bad.TableMin = MaxTableEntries + 1
		good.TableMin = MaxTableEntries
		reject("CV-STRUCT-TABLE-1", "a deploy of a module whose table declares a minimum of `MaxTableEntries` + 1 (10,001) entries is `VALIDATION_FAILED`", bad, good)
	}
	{
		bad, good := base(), base()
		bad.Globals = MaxGlobals + 1
		good.Globals = MaxGlobals
		reject("CV-STRUCT-GLOBALS-1", "a deploy of a module declaring `MaxGlobals` + 1 (1,025) globals is `VALIDATION_FAILED`", bad, good)
	}
	{
		elems := func(second int) wasmModuleSpec {
			s := base()
			s.TableMin = MaxTableEntries
			s.Elements = []wasmElem{{Offset: 0, Funcs: make([]uint32, 10000)}, {Offset: 0, Funcs: make([]uint32, second)}}
			return s
		}
		reject("CV-STRUCT-ELEMS-1", "a deploy of a module whose two element segments hold `MaxTotalElementEntries` + 1 (16,385) entries in total, each within the table, is `VALIDATION_FAILED`", elems(6385), elems(6384))
	}
	{
		bad, good := base(), base()
		bad.Data = make([]dataSeg, MaxDataSegments+1)
		good.Data = make([]dataSeg, MaxDataSegments)
		reject("CV-STRUCT-DATA-1", "a deploy of a module declaring `MaxDataSegments` + 1 (1,025) data segments is `VALIDATION_FAILED`", bad, good)
	}
	{
		locals := func(n uint32) wasmModuleSpec {
			return runModuleSpec(nil, 1, localsDecl(n, i64), []byte{0x42, 0x00, 0x0B}, nil)
		}
		reject("CV-STRUCT-LOCALS-1", "a deploy of a module whose `run` has 2 parameters and 8,191 declared locals, `MaxLocalsPerFunction` + 1 in total, is `VALIDATION_FAILED`: parameters count toward the cap", locals(8191), locals(8190))
	}
	{
		bad, good := base(), base()
		bad.Types = append(bad.Types, void)
		good.Types = append(good.Types, void)
		for i := 0; i < 127; i++ {
			bad.Funcs = append(bad.Funcs, heavy(8192))
			good.Funcs = append(good.Funcs, heavy(8192))
		}
		bad.Funcs = append(bad.Funcs, heavy(8191))
		reject("CV-STRUCT-TOTALLOCALS-1", "a deploy of a module whose parameters and declared locals sum to `MaxTotalLocals` + 1 across its functions, with the declared locals alone one below the cap, is `VALIDATION_FAILED`: parameters count toward the cap", bad, good)
	}

	{
		atCap := base()
		atCap.Types = append(atCap.Types, void)
		for i := 0; i < 126; i++ {
			atCap.Types = append(atCap.Types, wasmFuncType{Params: i32s(65)})
		}
		for i := 0; i < 896; i++ {
			atCap.Types = append(atCap.Types, wasmFuncType{Params: i32s(64)})
		}
		atCap.Funcs = append(atCap.Funcs, fillers(MaxFunctions-1)...)
		atCap.Funcs[1] = heavy(MaxLocalsPerFunction)
		atCap.Globals = MaxGlobals
		atCap.TableMin = MaxTableEntries
		atCap.Elements = []wasmElem{
			{Offset: 0, Funcs: make([]uint32, MaxTableEntries)},
			{Offset: 0, Funcs: make([]uint32, MaxTotalElementEntries-MaxTableEntries)},
		}
		atCap.Data = append(make([]dataSeg, MaxDataSegments-1), dataSeg{offset: 65535, bytes: []byte{0xAA}})
		fixture := buildWasmModule(atCap)
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: fixture}
		ctx, args := chunkedDeployerCall(stdCtx(nextIndex()), call)
		specs = append(specs, vectorSpec{
			ID:         "CV-STRUCT-ATCAP-1",
			Purpose:    "a deploy of a module exactly at `MaxTypeCount`, `MaxTotalParams`, `MaxFunctions`, `MaxLocalsPerFunction`, `MaxGlobals`, `MaxDataSegments`, `MaxTableEntries` and `MaxTotalElementEntries`, with an element segment ending exactly at the table minimum and a data segment ending exactly at the end of initial memory, succeeds",
			Shape:      "deploy",
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusSuccess,
		})
	}

	{
		bad, good := base(), base()
		bad.Data = []dataSeg{{offset: 65535, bytes: []byte{0xAA, 0xBB}}}
		good.Data = []dataSeg{{offset: 65534, bytes: []byte{0xAA, 0xBB}}}
		reject("CV-FIT-DATA-1", "a deploy of a module whose active data segment at offset 65,535 holds 2 bytes, one past its 1-page initial memory, is `VALIDATION_FAILED` at deploy, not at its first call", bad, good)
	}
	{
		elem := func(offset uint32) wasmModuleSpec {
			s := base()
			s.TableMin = 2
			s.Elements = []wasmElem{{Offset: offset, Funcs: []uint32{0, 0}}}
			return s
		}
		reject("CV-FIT-ELEM-1", "a deploy of a module whose active element segment at offset 1 holds 2 entries, one past its table minimum of 2, is `VALIDATION_FAILED` at deploy, not at its first call", elem(1), elem(0))
	}

	{
		bad := withImports("storage_len")
		bad.Imports[0].Module = "zenon"
		reject("CV-IMPORT-MODULE-1", "a deploy of a module importing `storage_len`, with its signature, from module `zenon` rather than `env` is `VALIDATION_FAILED`", bad, withImports("storage_len"))
	}
	{
		bad := withImports("storage_len")
		bad.Imports[0].Name = "storage_write"
		reject("CV-IMPORT-NAME-1", "a deploy of a module importing `env.storage_write`, a name outside the three host functions, is `VALIDATION_FAILED`", bad, withImports("storage_len"))
	}
	reject("CV-IMPORT-DUP-1", "a deploy of a module importing `env.storage_len` twice is `VALIDATION_FAILED`", withImports("storage_len", "storage_len"), withImports("storage_len"))
	{
		bad := withImports("abort")
		bad.Types[1] = wasmFuncType{Params: []byte{0x7F}}
		reject("CV-IMPORT-SIG-1", "a deploy of a module importing `env.abort` with the one-parameter signature `(i32) -> ()` is `VALIDATION_FAILED`", bad, withImports("abort"))
	}
	{
		bad := withImports("storage_len")
		bad.Imports[0].Desc = []byte{0x03, 0x7F, 0x00}
		bad.Exports[1].Index = 0
		reject("CV-IMPORT-KIND-1", "a deploy of a module importing `env.storage_len` as an `i32` global rather than a function is `VALIDATION_FAILED`", bad, withImports("storage_len"))
	}

	{
		one := uint32(1)
		bad, good := base(), base()
		bad.Types = append(bad.Types, void)
		bad.Funcs = append(bad.Funcs, filler)
		bad.Start = &one
		good.Types = append(good.Types, void)
		good.Funcs = append(good.Funcs, filler)
		reject("CV-SECTION-START-1", "a deploy of a module with a start section naming a `() -> ()` function is `VALIDATION_FAILED`", bad, good)
	}
	{
		bad := base()
		bad.Custom = []wasmCustom{{Name: "name", Payload: []byte{0x00, 0x02, 0x01, 0x6D}}}
		reject("CV-SECTION-CUSTOM-1", "a deploy of a module whose only defect is a trailing `name` custom section is `VALIDATION_FAILED`", bad, base())
	}
	{
		bad := base()
		bad.Custom = []wasmCustom{{Name: "zeno"}}
		reject("CV-SECTION-CUSTOM-2", "a deploy of a module whose only defect is a trailing empty custom section named `zeno` is `VALIDATION_FAILED`", bad, base())
	}

	{
		bad, good := base(), base()
		bad.Globals, good.Globals = 1, 1
		bad.Exports = append(bad.Exports, wasmExport{Name: "g", Kind: 0x03, Index: 0})
		reject("CV-EXPORT-MUTGLOBAL-1", "a deploy of a module exporting a mutable `i32` global is `VALIDATION_FAILED`", bad, good)
	}
	{
		bad, good := base(), base()
		bad.Exports = append(bad.Exports, wasmExport{Name: "_start", Kind: 0x00, Index: 0})
		good.Exports = append(good.Exports, wasmExport{Name: "start", Kind: 0x00, Index: 0})
		reject("CV-EXPORT-START-1", "a deploy of a module that also exports `run` under the name `_start` is `VALIDATION_FAILED`", bad, good)
	}
	{
		bad, good := base(), base()
		bad.Exports = append(bad.Exports, wasmExport{Name: "__zenon_gas", Kind: 0x00, Index: 0})
		good.Exports = append(good.Exports, wasmExport{Name: "zenon_gas", Kind: 0x00, Index: 0})
		reject("CV-EXPORT-ZENON-1", "a deploy of a module that also exports `run` under the name `__zenon_gas`, which the instrumenter never injects, is `VALIDATION_FAILED`: every name beginning `__zenon_` is reserved", bad, good)
	}
	{
		bad := base()
		bad.Exports = []wasmExport{{Name: "memory", Kind: 0x02, Index: 0}}
		reject("CV-EXPORT-NORUN-1", "a deploy of a module exporting `memory` but no `run` is `VALIDATION_FAILED`", bad, base())
	}
	{
		bad := base()
		bad.Exports = []wasmExport{{Name: "run", Kind: 0x00, Index: 0}}
		reject("CV-EXPORT-NOMEMORY-1", "a deploy of a module that declares a memory but exports only `run` is `VALIDATION_FAILED`", bad, base())
	}
	{
		bad := runModuleSpec(nil, 1, []byte{0x00}, []byte{0x41, 0x00, 0x0B}, nil)
		bad.Types[0].Results = []byte{0x7F}
		reject("CV-EXPORT-RUNSIG-1", "a deploy of a module whose `run` is `(i32, i32) -> i32` is `VALIDATION_FAILED`", bad, base())
	}
	{
		bad := withImports("storage_len")
		bad.Exports[1].Index = 0
		reject("CV-EXPORT-RUNIMPORT-1", "a deploy of a module whose `run` export names its `env.storage_len` import, which has `run`'s signature, is `VALIDATION_FAILED`: `run` must be a function the module defines", bad, withImports("storage_len"))
	}

	{
		returns := func(n int) wasmModuleSpec {
			body := append([]byte{0x42, 0x00}, bytes.Repeat([]byte{0x0F}, n)...)
			return runModuleSpec(nil, 1, []byte{0x00}, append(body, 0x0B), nil)
		}
		reject("CV-INSTR-SIZE-1", "a deploy of a module under `MaxCodeSize` whose `run` is `i64.const 0` then 151,000 `return`s: each `return` instruments to 9 bytes, so the instrumented module exceeds `MaxInstrumentedCodeSize` (1 MiB) and the deploy is `VALIDATION_FAILED`", returns(instrSizeReturns), returns(1000))
	}
	{
		bad := runModuleSpec(nil, 1, []byte{0x80, 0x00}, []byte{0x42, 0x00, 0x0B}, nil)
		reject("CV-LEB-PADDED-1", "a deploy of a module whose only defect is `run`'s locals vector count 0 encoded in two bytes (`80 00`), within Core 1.0's five-byte limit, is `VALIDATION_FAILED`: every LEB128 integer must use its shortest encoding", bad, base())
	}

	return specs
}

// frameWideModule returns base's module plus a () -> () function that
// declares 8,192 i64 locals and whose body is lead, then height
// i64.const 0, then br 0: a frame of 8,192 + height slots.
func frameWideModule(lead []byte, height int) []byte {
	spec := runModuleSpec(nil, 1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, nil)
	body := append([]byte(nil), lead...)
	for i := 0; i < height; i++ {
		body = append(body, 0x42, 0x00)
	}
	body = append(body, 0x0C, 0x00, 0x0B)
	spec.Types = append(spec.Types, wasmFuncType{})
	spec.Funcs = append(spec.Funcs, wasmFunc{TypeIdx: 1, Locals: localsDecl(8192, 0x7E), Body: body})
	return buildWasmModule(spec)
}

// frameSlotVectors returns the deploy vectors that pin the frame size
// and its cap, drawing their indices from nextIndex.
func frameSlotVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	rows := []struct {
		id      string
		shape   string
		raw     []byte
		status  codec.Status
		purpose string
	}{
		{
			id:      "CV-STRUCT-FRAMESLOTS-1",
			shape:   "validation_rejection",
			raw:     frameWideModule(nil, 24577),
			status:  codec.StatusValidationFailed,
			purpose: "a deploy of a module with a function of 8,192 declared locals and an operand height of 24,577, a frame of `MaxFrameSlots` + 1 (32,769) slots, is `VALIDATION_FAILED`",
		},
		{
			id:      "CV-STRUCT-FRAMESLOTS-2",
			shape:   "deploy",
			raw:     frameWideModule(nil, 24576),
			status:  codec.StatusSuccess,
			purpose: "the same function with an operand height of 24,576, a frame of exactly `MaxFrameSlots` (32,768) slots, deploys",
		},
		{
			id:      "CV-STRUCT-FRAMESLOTS-3",
			shape:   "validation_rejection",
			raw:     frameWideModule([]byte{0x00}, 24577),
			status:  codec.StatusValidationFailed,
			purpose: "as `CV-STRUCT-FRAMESLOTS-1` with every push after an `unreachable`: operands pushed in unreachable code count toward the height, so the frame is 32,769 slots and the deploy is `VALIDATION_FAILED`",
		},
		{
			id:      "CV-STACK-3",
			shape:   "deploy",
			raw:     stackRulesModule(),
			status:  codec.StatusSuccess,
			purpose: "a deploy of a module with one function per edge rule of the operand height (calls, call_indirect, select, stores, br_if into a block and a loop in reachable and unreachable code, return, br and br_table inside a block, else, pushes and pops after unreachable, and end of a block whose body ended unreachable) succeeds; its CodeHash fixes every function's frame size",
		},
	}

	var specs []vectorSpec
	for _, r := range rows {
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: r.raw}
		ctx, args := chunkedDeployerCall(stdCtx(nextIndex()), call)
		specs = append(specs, vectorSpec{
			ID:         r.id,
			Purpose:    r.purpose,
			Shape:      r.shape,
			BatchID:    4,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: r.status,
		})
	}
	return specs
}

// deployRuleVectors returns the vectors for the alignment, type
// parameter and export name rules and for a memory maximum above
// MaxMemory, drawing their indices from nextIndex.
func deployRuleVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	base := func() wasmModuleSpec {
		return runModuleSpec(nil, 1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, nil)
	}
	load := func(align uint32) wasmModuleSpec {
		body := []byte{0x41, 0x00, 0x28}
		body = appendVarU32(body, align)
		body = append(body, 0x00, 0x1A, 0x42, 0x00, 0x0B)
		return runModuleSpec(nil, 1, []byte{0x00}, body, nil)
	}
	withExport := func(n int) wasmModuleSpec {
		s := base()
		s.Exports = append(s.Exports, wasmExport{Name: strings.Repeat("a", n), Kind: 0x00, Index: 0})
		return s
	}

	// accessBody is CV-ALIGN-4's run body: each integer load and store
	// at its largest alignment exponent.
	accessBody := func() []byte {
		var b []byte
		for _, l := range [][2]byte{{0x28, 2}, {0x29, 3}, {0x2C, 0}, {0x2D, 0}, {0x2E, 1}, {0x2F, 1}, {0x30, 0}, {0x31, 0}, {0x32, 1}, {0x33, 1}, {0x34, 2}, {0x35, 2}} {
			b = append(b, 0x41, 0x00, l[0], l[1], 0x00, 0x1A)
		}
		for _, st := range [][2]byte{{0x36, 2}, {0x3A, 0}, {0x3B, 1}} {
			b = append(b, 0x41, 0x00, 0x41, 0x00, st[0], st[1], 0x00)
		}
		for _, st := range [][2]byte{{0x37, 3}, {0x3C, 0}, {0x3D, 1}, {0x3E, 2}} {
			b = append(b, 0x41, 0x00, 0x42, 0x00, st[0], st[1], 0x00)
		}
		return append(b, 0x42, 0x00, 0x0B)
	}

	var specs []vectorSpec
	reject := func(id, purpose string, bad, good wasmModuleSpec) {
		specs = append(specs, rejectionVector(t, stdCtx(nextIndex()), id, purpose, bad, good))
	}
	succeed := func(id, purpose string, spec wasmModuleSpec) {
		specs = append(specs, deploySuccessVector(stdCtx(nextIndex()), id, purpose, spec))
	}

	reject("CV-ALIGN-1", "a deploy of a module whose `run` has an `i32.load` with alignment exponent 3, 8 bytes for a 4-byte access, is `VALIDATION_FAILED`", load(3), load(2))
	reject("CV-ALIGN-2", "as `CV-ALIGN-1` with alignment exponent 63", load(63), load(2))
	reject("CV-ALIGN-3", "as `CV-ALIGN-1` with alignment exponent 64", load(64), load(2))
	succeed("CV-ALIGN-4", "a deploy of a module with each of the 19 integer loads and stores at its largest alignment exponent, `2^a` equal to its access width, succeeds",
		runModuleSpec(nil, 1, []byte{0x00}, accessBody(), nil))

	typed := base()
	typed.Types = append(typed.Types, wasmFuncType{Params: bytes.Repeat([]byte{0x7F}, 1000)})
	typed.Funcs = append(typed.Funcs, wasmFunc{TypeIdx: 1, Locals: []byte{0x00}, Body: []byte{0x0B}})
	succeed("CV-STRUCT-TYPEPARAMS-2", "a deploy of a module defining a function whose type has exactly `MaxTypeParams` (1,000) parameters succeeds", typed)

	reject("CV-EXPORT-NAME-1", "a deploy of a module that also exports `run` under a name of `MaxExportNameLength` + 1 (257) bytes is `VALIDATION_FAILED`", withExport(257), withExport(256))
	succeed("CV-EXPORT-NAME-2", "the same module with a name of exactly `MaxExportNameLength` (256) bytes deploys", withExport(256))

	capped := base()
	capped.MemoryMax = 65536
	succeed("CV-MEM-MAX-1", "a deploy of a module declaring a memory maximum of 65,536 pages, above `MaxMemory`, succeeds: the maximum is capped, not rejected", capped)

	// The extra 0x00 after the flags keeps the body well formed if a
	// decoder reads flags 0x42 as exponent 2 plus a memory index.
	multiMemory := runModuleSpec(nil, 1, []byte{0x00}, []byte{0x41, 0x00, 0x28, 0x42, 0x00, 0x00, 0x1A, 0x42, 0x00, 0x0B}, nil)
	reject("CV-ALIGN-5", "as `CV-ALIGN-1` with memarg flags 0x42, read as the raw `u32` alignment exponent 66: no flag bit selects a memory, so a decoder that clears bit 6 and reads a memory index does not apply the rule", multiMemory, load(2))

	return specs
}

// engineParityVectors returns the vectors for the two caps that keep a
// deployed module inside wasmparser's own limits and for the type of a
// br_table's labels, drawing their indices from nextIndex.
func engineParityVectors(t *testing.T, nextIndex func() uint64) []vectorSpec {
	t.Helper()

	withBody := func(body ...byte) wasmModuleSpec {
		return runModuleSpec(nil, 1, []byte{0x00}, body, nil)
	}
	withExports := func(n int) wasmModuleSpec {
		s := withBody(0x42, 0x00, 0x0B)
		for i := len(s.Exports); i < n; i++ {
			s.Exports = append(s.Exports, wasmExport{Name: strconv.Itoa(i), Kind: 0x00, Index: 0})
		}
		return s
	}
	withBrTable := func(targets int) wasmModuleSpec {
		body := []byte{0x02, 0x40, 0x20, 0x00, 0x0E}
		body = appendVarU32(body, uint32(targets))
		body = append(body, make([]byte, targets+1)...)
		return withBody(append(body, 0x0B, 0x42, 0x00, 0x0B)...)
	}

	var specs []vectorSpec
	reject := func(id, purpose string, bad, good wasmModuleSpec) {
		specs = append(specs, rejectionVector(t, stdCtx(nextIndex()), id, purpose, bad, good))
	}
	succeed := func(id, purpose string, spec wasmModuleSpec) {
		specs = append(specs, deploySuccessVector(stdCtx(nextIndex()), id, purpose, spec))
	}

	reject("CV-STRUCT-EXPORTS-1", "a deploy of a module with `MaxExports` + 1 (513) exports is `VALIDATION_FAILED`", withExports(MaxExports+1), withExports(MaxExports))
	succeed("CV-STRUCT-EXPORTS-2", "the same module with exactly `MaxExports` (512) exports deploys", withExports(MaxExports))
	reject("CV-STRUCT-BRTABLE-1", "a deploy of a module whose `run` has a `br_table` with `MaxBrTableTargets` + 1 (65,537) targets beside its default is `VALIDATION_FAILED`", withBrTable(MaxBrTableTargets+1), withBrTable(MaxBrTableTargets))
	succeed("CV-STRUCT-BRTABLE-2", "the same module with exactly `MaxBrTableTargets` (65,536) targets deploys", withBrTable(MaxBrTableTargets))

	// block (result i32) block (result t) unreachable br_table 0 1 end,
	// with an i32.wrap_i64 behind the inner block when t is i64.
	reject("CV-BRTABLE-LABELS-1", "a deploy of a module whose `run` has, after an `unreachable`, a `br_table` to a block with an `i64` result and to one with an `i32` result is `VALIDATION_FAILED`: Core 1.0 gives all labels of a `br_table` one type, and a validator that follows the later rule accepts it",
		withBody(0x02, 0x7F, 0x02, 0x7E, 0x00, 0x0E, 0x01, 0x00, 0x01, 0x0B, 0xA7, 0x0B, 0xAC, 0x0B),
		withBody(0x02, 0x7F, 0x02, 0x7F, 0x00, 0x0E, 0x01, 0x00, 0x01, 0x0B, 0x0B, 0xAC, 0x0B))

	helpers := withBody(0x42, 0x00, 0x0B)
	helpers.Types = append(helpers.Types, wasmFuncType{}, wasmFuncType{Results: []byte{0x7F}})
	helpers.Funcs = append(helpers.Funcs,
		wasmFunc{TypeIdx: 1, Locals: []byte{0x00}, Body: []byte{0x02, 0x40, 0x41, 0x00, 0x0E, 0x01, 0x00, 0x01, 0x0B, 0x0B}},
		wasmFunc{TypeIdx: 2, Locals: []byte{0x00}, Body: []byte{0x02, 0x7F, 0x41, 0x00, 0x41, 0x00, 0x0E, 0x01, 0x00, 0x01, 0x0B, 0x0B}})
	succeed("CV-BRTABLE-LABELS-2", "a deploy of a module with a function that returns nothing and one that returns an `i32`, each with a `br_table` to a block of that type and to the function's own label, succeeds", helpers)

	return specs
}

// deploySuccessVector returns the vector of a chunked DEPLOY of spec's
// module that succeeds.
func deploySuccessVector(ctx domain.InputContext, id, purpose string, spec wasmModuleSpec) vectorSpec {
	call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: buildWasmModule(spec)}
	ctx, args := chunkedDeployerCall(ctx, call)
	return vectorSpec{
		ID:         id,
		Purpose:    purpose,
		Shape:      "deploy",
		BatchID:    4,
		Ctx:        ctx,
		Args:       args,
		Call:       &call,
		WantStatus: codec.StatusSuccess,
	}
}

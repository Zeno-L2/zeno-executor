package reader

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/keys"
)

// maxDeploysPage is the most contracts one contractsByDeployer page
// holds.
const maxDeploysPage = 100

// Views returns the views the domain serves, in order.
func (r *Reader) Views() []domain.View {
	return []domain.View{
		{
			Name:    "contract",
			Profile: profileName,
			Params:  []domain.Param{{Name: "contractId", Type: domain.ParamHash}},
			Result:  []string{"codeHash", "sourceCodeHash", "upgradePolicy", "owner", "ownerCaller", "quota", "nativeAddress"},
			Read:    contractView,
		},
		{
			Name:    "storage",
			Profile: profileName,
			Params: []domain.Param{
				{Name: "contractId", Type: domain.ParamHash},
				{Name: "key", Type: domain.ParamBytes, MaxLen: codec.MaxStateKeySize},
			},
			Result: []string{"present", "value"},
			Read:   storageView,
		},
		{
			Name:    "contractsByDeployer",
			Profile: profileName,
			Params: []domain.Param{
				{Name: "address", Type: domain.ParamAddress},
				{Name: "cursor", Type: domain.ParamBytes, MaxLen: 8, Optional: true},
			},
			Result: []string{"contracts", "nextCursor"},
			Read:   deployerView,
		},
		{
			Name:    "module",
			Profile: profileName,
			Params:  []domain.Param{{Name: "sourceCodeHash", Type: domain.ParamHash}},
			Result:  []string{"sourceCodeHash", "module"},
			Read:    moduleView,
		},
	}
}

// quotaJSON is a contract's storage quota in bytes.
type quotaJSON struct {
	Purchased domain.U64 `json:"purchased"`
	Used      domain.U64 `json:"used"`
}

// contractJSON is the result of the contract view. A field is null
// when its leaf is absent.
type contractJSON struct {
	CodeHash       *types.Hash    `json:"codeHash"`
	SourceCodeHash *types.Hash    `json:"sourceCodeHash"`
	UpgradePolicy  *string        `json:"upgradePolicy"`
	Owner          *types.Address `json:"owner"`
	OwnerCaller    *types.Hash    `json:"ownerCaller"`
	Quota          *quotaJSON     `json:"quota"`
	NativeAddress  any            `json:"nativeAddress"`
}

// leaf is one reserved leaf as the state holds it.
type leaf struct {
	value   []byte
	present bool
}

// hashLeaf returns the leaf's hash, nil when absent.
func hashLeaf(l leaf, name string, contract types.Hash) (*types.Hash, error) {
	if !l.present {
		return nil, nil
	}
	if len(l.value) != types.HashSize {
		return nil, fmt.Errorf("contract %s: the %s leaf is %d bytes, not %d", contract, name, len(l.value), types.HashSize)
	}
	h, err := types.BytesToHash(l.value)
	if err != nil {
		return nil, fmt.Errorf("contract %s: the %s leaf: %w", contract, name, err)
	}
	return &h, nil
}

func contractView(rc domain.ReadContext, args map[string]any) (any, error) {
	id := args["contractId"].(types.Hash)
	var leaves [5]leaf
	for i, k := range [][]byte{keys.CodeHash, keys.PreCodeHash, keys.UpgradePolicy, keys.Owner, keys.Quota} {
		v, ok, err := rc.Read(keys.Derive(id, k))
		if err != nil {
			return nil, err
		}
		leaves[i] = leaf{v, ok}
	}
	codeL, preL, policyL, ownerL, quotaL := leaves[0], leaves[1], leaves[2], leaves[3], leaves[4]

	var res contractJSON
	var err error
	if res.CodeHash, err = hashLeaf(codeL, "CodeHash", id); err != nil {
		return nil, err
	}
	if res.SourceCodeHash, err = hashLeaf(preL, "PreCodeHash", id); err != nil {
		return nil, err
	}
	if policyL.present {
		if len(policyL.value) != 1 || policyL.value[0] > codec.PolicyOwnerUpgradeable {
			return nil, fmt.Errorf("contract %s: the UpgradePolicy leaf is not 0 or 1", id)
		}
		name := "IMMUTABLE"
		if policyL.value[0] == codec.PolicyOwnerUpgradeable {
			name = "OWNER_UPGRADEABLE"
		}
		res.UpgradePolicy = &name
	}
	if res.OwnerCaller, err = hashLeaf(ownerL, "Owner", id); err != nil {
		return nil, err
	}
	if quotaL.present && len(quotaL.value) != 16 {
		return nil, fmt.Errorf("contract %s: the Quota leaf is %d bytes, not 16", id, len(quotaL.value))
	}
	if res.OwnerCaller != nil {
		owner, err := ownerOf(rc, id, *res.OwnerCaller)
		if err != nil {
			return nil, err
		}
		res.Owner = &owner
	}
	if res.CodeHash != nil {
		q := quotaJSON{}
		if quotaL.present {
			q = quotaJSON{domain.U64(binary.BigEndian.Uint64(quotaL.value[:8])), domain.U64(binary.BigEndian.Uint64(quotaL.value[8:]))}
		}
		res.Quota = &q
	}
	return res, nil
}

// storageJSON is the result of the storage view.
type storageJSON struct {
	Present bool      `json:"present"`
	Value   *hexBytes `json:"value"`
}

func storageView(rc domain.ReadContext, args map[string]any) (any, error) {
	id := args["contractId"].(types.Hash)
	v, ok, err := rc.Read(keys.Derive(id, args["key"].([]byte)))
	if err != nil {
		return nil, err
	}
	res := storageJSON{Present: ok}
	if ok {
		hb := hexBytes(v)
		res.Value = &hb
	}
	return res, nil
}

// deployedJSON is one contract of the contractsByDeployer view.
type deployedJSON struct {
	ContractID       types.Hash `json:"contractId"`
	SendHash         types.Hash `json:"sendHash"`
	GlobalInputIndex domain.U64 `json:"globalInputIndex"`
	BatchID          domain.U64 `json:"batchId"`
}

// deployerJSON is the result of the contractsByDeployer view.
type deployerJSON struct {
	Contracts  []deployedJSON `json:"contracts"`
	NextCursor *hexBytes      `json:"nextCursor"`
}

func deployerView(rc domain.ReadContext, args map[string]any) (any, error) {
	addr := args["address"].(types.Address)
	before := uint64(math.MaxUint64)
	if c, ok := args["cursor"]; ok {
		cur := c.([]byte)
		if len(cur) != 8 {
			return nil, fmt.Errorf("%w: cursor must be a nextCursor of this view", domain.ErrInvalidParams)
		}
		before = binary.BigEndian.Uint64(cur)
	}
	res := deployerJSON{Contracts: []deployedJSON{}}
	err := rc.Deploys(addr, before, func(in domain.IndexedInput) (bool, error) {
		res.Contracts = append(res.Contracts, deployedJSON{in.Receipt.ContractID, in.SendHash, domain.U64(in.GlobalInputIndex), domain.U64(in.BatchID)})
		return len(res.Contracts) < maxDeploysPage, nil
	})
	if err != nil {
		return nil, err
	}
	if len(res.Contracts) == maxDeploysPage {
		next := hexBytes(binary.BigEndian.AppendUint64(nil, uint64(res.Contracts[maxDeploysPage-1].GlobalInputIndex)))
		res.NextCursor = &next
	}
	return res, nil
}

// moduleJSON is the result of the module view.
type moduleJSON struct {
	SourceCodeHash types.Hash `json:"sourceCodeHash"`
	Module         hexBytes   `json:"module"`
}

func moduleView(rc domain.ReadContext, args map[string]any) (any, error) {
	h := args["sourceCodeHash"].(types.Hash)
	first, ok, err := rc.FirstCodeInput(h)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: module %s", domain.ErrNotFound, h)
	}
	call, err := deployerCallOf(rc, first)
	if err != nil {
		return nil, fmt.Errorf("module %s: %w", h, err)
	}
	if call.Op != codec.DeployerDeploy && call.Op != codec.DeployerUpgrade {
		return nil, fmt.Errorf("module %s: input %d is not a deploy or upgrade", h, first.GlobalInputIndex)
	}
	if types.NewHash(call.Bytecode) != h {
		return nil, fmt.Errorf("module %s: the bytecode of input %d does not hash to the code hash", h, first.GlobalInputIndex)
	}
	return moduleJSON{h, call.Bytecode}, nil
}

// Code returns the as-deployed module whose hash is sourceCodeHash at
// rc's batch, as the module view does.
func (r *Reader) Code(rc domain.ReadContext, sourceCodeHash types.Hash) ([]byte, error) {
	res, err := moduleView(rc, map[string]any{"sourceCodeHash": sourceCodeHash})
	if err != nil {
		return nil, err
	}
	return res.(moduleJSON).Module, nil
}

// ownerOf returns the owner address of contract, checked against the
// owner leaf's caller hash ownerCaller. The address comes from the
// newest WASM_DEPLOYER deploy or ownership transfer of the contract.
func ownerOf(rc domain.ReadContext, contract, ownerCaller types.Hash) (types.Address, error) {
	in, ok, err := rc.LastOwnerInput(contract)
	if err != nil {
		return types.Address{}, fmt.Errorf("owner of contract %s: %w", contract, err)
	}
	if !ok {
		return types.Address{}, fmt.Errorf("owner of contract %s: no deploy or ownership transfer is indexed", contract)
	}
	call, err := deployerCallOf(rc, in)
	if err != nil {
		return types.Address{}, fmt.Errorf("owner of contract %s: %w", contract, err)
	}
	var owner types.Address
	switch call.Op {
	case codec.DeployerDeploy:
		meta, err := codec.DecodeContractMetadata(call.Metadata)
		if err != nil {
			return types.Address{}, fmt.Errorf("owner of contract %s: %w", contract, err)
		}
		owner = meta.Owner
	case codec.DeployerTransferOwnership:
		copy(owner[:], call.Metadata)
	default:
		return types.Address{}, fmt.Errorf("owner of contract %s: input %d is an upgrade", contract, in.GlobalInputIndex)
	}
	if keys.Caller(owner) != ownerCaller {
		return types.Address{}, fmt.Errorf("owner of contract %s: the derived owner does not match the owner leaf", contract)
	}
	return owner, nil
}

// deployerCallOf returns the WASM_DEPLOYER call that in carries: a
// CallL2's payload, or a chunked call's payload from the index.
func deployerCallOf(rc domain.ReadContext, in domain.IndexedInput) (codec.DeployerCall, error) {
	dec, err := codec.DecodeInput(in.InputData, rc.RuntimeConfig())
	if err != nil {
		return codec.DeployerCall{}, fmt.Errorf("input %d: %w", in.GlobalInputIndex, err)
	}
	var payload []byte
	switch a := dec.Args.(type) {
	case codec.CallL2Args:
		if a.TargetContract != codec.WasmDeployer {
			return codec.DeployerCall{}, fmt.Errorf("input %d is not a call to WASM_DEPLOYER", in.GlobalInputIndex)
		}
		payload = a.Payload
	case codec.ChunkedInputFinalizeArgs:
		if a.TargetContract != codec.WasmDeployer {
			return codec.DeployerCall{}, fmt.Errorf("input %d is not a call to WASM_DEPLOYER", in.GlobalInputIndex)
		}
		payload, err = rc.ChunkData(in.GlobalInputIndex)
		if err != nil {
			return codec.DeployerCall{}, err
		}
	default:
		return codec.DeployerCall{}, fmt.Errorf("input %d is not a call to WASM_DEPLOYER", in.GlobalInputIndex)
	}
	call, err := codec.DecodeDeployerCall(payload)
	if err != nil {
		return codec.DeployerCall{}, fmt.Errorf("input %d: %w", in.GlobalInputIndex, err)
	}
	return call, nil
}

package wasm

import (
	"fmt"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// applyDeployer runs a call to WASM_DEPLOYER, whose payload is a
// DeployerCall. chunked reports a ChunkedInputFinalize, whose payload
// already matched its payload_hash and total_size. Every outcome has
// gas_used 0 and refunds args' deposit in full.
func (p *Plugin) applyDeployer(state domain.StateAccess, ctx domain.InputContext, args callArgs, chunked bool) (domain.Effects, error) {
	eff, err := p.deployerOp(state, ctx, args.Payload, chunked)
	if err != nil {
		return domain.Effects{}, err
	}
	s := settlement{GlobalInputIndex: ctx.GlobalInputIndex, L1Sender: ctx.L1Sender, DepositAsset: args.DepositAsset, DepositAmount: args.DepositAmount}
	eff.OutboxMessages = s.refund(codec.U256{}, 0)
	return eff, nil
}

// deployerOp decodes payload and runs its op. DEPLOY and UPGRADE
// require chunked.
func (p *Plugin) deployerOp(state domain.StateAccess, ctx domain.InputContext, payload []byte, chunked bool) (domain.Effects, error) {
	call, err := codec.DecodeDeployerCall(payload)
	if err != nil {
		return domain.Effects{Status: codec.StatusValidationFailed}, nil
	}

	if call.Op == codec.DeployerTransferOwnership {
		var newOwner types.Address
		copy(newOwner[:], call.Metadata)
		return p.applyTransferOwnership(state, ctx, call.ContractID, newOwner)
	}

	// A plain call fails before any state read.
	if !chunked {
		if call.Op == codec.DeployerUpgrade {
			return domain.Effects{Status: codec.StatusValidationFailed, ContractID: call.ContractID}, nil
		}
		return domain.Effects{Status: codec.StatusValidationFailed}, nil
	}

	pre := CodeHash(call.Bytecode)
	if call.Op == codec.DeployerUpgrade {
		return p.applyUpgrade(state, ctx, call.ContractID, pre, func() (types.Hash, bool, error) {
			return p.deriveAndStore(call.Bytecode, pre)
		})
	}

	meta, err := codec.DecodeContractMetadata(call.Metadata)
	if err != nil {
		return domain.Effects{Status: codec.StatusValidationFailed}, nil
	}
	codeHash, ok, err := p.deriveAndStore(call.Bytecode, pre)
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: deployer deploy: %w", err)
	}
	if !ok {
		return domain.Effects{Status: codec.StatusValidationFailed}, nil
	}
	return p.deployEffects(ctx, meta, pre, codeHash), nil
}

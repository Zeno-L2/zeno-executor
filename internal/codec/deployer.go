package codec

import (
	"fmt"
	"math"

	"github.com/zenon-network/go-zenon/common/types"
)

// WasmDeployer is the reserved WASM_DEPLOYER target,
// SHA3-256("ZENON_WASM_L2:deployer"). It names no contract: a call to
// it carries one DeployerCall as its payload.
var WasmDeployer = types.NewHash([]byte("ZENON_WASM_L2:deployer"))

// DeployerOp is a DeployerCall's op ordinal.
type DeployerOp uint8

// DeployerCall op ordinals.
const (
	DeployerDeploy            DeployerOp = 0
	DeployerUpgrade           DeployerOp = 1
	DeployerTransferOwnership DeployerOp = 2
)

// transferOwnerLen is the metadata width of a TRANSFER_OWNERSHIP: the
// new owner's 20-byte L1 address.
const transferOwnerLen = len(types.Address{})

// DeployerCall is the payload of a call to WasmDeployer:
// op:u8 ‖ contract_id:bytes32 ‖ metadata:Bytes ‖ bytecode:Bytes.
type DeployerCall struct {
	Op         DeployerOp
	ContractID types.Hash
	Metadata   []byte
	Bytecode   []byte
}

// Encode writes the canonical encoding with no validation. Tests,
// vector construction and zeno-exec call it; the runtime never
// encodes a DeployerCall.
func (c DeployerCall) Encode() []byte {
	w := &writer{}
	w.u8(uint8(c.Op))
	w.hash(c.ContractID)
	w.bytes(c.Metadata)
	w.bytes(c.Bytecode)
	return w.buf
}

// DecodeDeployerCall decodes a canonical DeployerCall and checks its
// op's row: DEPLOY has a zero contract_id, UPGRADE has empty metadata,
// and TRANSFER_OWNERSHIP has 20 bytes of metadata and empty bytecode.
// It does not decode a DEPLOY's ContractMetadata.
func DecodeDeployerCall(b []byte) (DeployerCall, error) {
	c, err := decodeDeployerCallBody(newReader(b))
	if err != nil {
		return DeployerCall{}, fmt.Errorf("codec: decode deployer call: %w", err)
	}
	return c, nil
}

func decodeDeployerCallBody(r *reader) (DeployerCall, error) {
	op, err := r.u8()
	if err != nil {
		return DeployerCall{}, err
	}
	if DeployerOp(op) > DeployerTransferOwnership {
		return DeployerCall{}, ErrInvalidKind
	}
	id, err := r.hash()
	if err != nil {
		return DeployerCall{}, err
	}
	metadata, err := r.bytes(math.MaxUint32)
	if err != nil {
		return DeployerCall{}, err
	}
	bytecode, err := r.bytes(math.MaxUint32)
	if err != nil {
		return DeployerCall{}, err
	}
	if err := r.end(); err != nil {
		return DeployerCall{}, err
	}

	c := DeployerCall{Op: DeployerOp(op), ContractID: id, Metadata: metadata, Bytecode: bytecode}
	switch c.Op {
	case DeployerDeploy:
		if c.ContractID != (types.Hash{}) {
			return DeployerCall{}, ErrDeployerRow
		}
	case DeployerUpgrade:
		if len(c.Metadata) != 0 {
			return DeployerCall{}, ErrDeployerRow
		}
	case DeployerTransferOwnership:
		if len(c.Metadata) != transferOwnerLen || len(c.Bytecode) != 0 {
			return DeployerCall{}, ErrDeployerRow
		}
	}
	return c, nil
}

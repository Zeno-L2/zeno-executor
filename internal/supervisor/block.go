package supervisor

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/dp"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
	"github.com/zenon-network/go-zenon/wallet"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// blockNode is what buildSend reads from the node. *znnd.Client implements it.
type blockNode interface {
	FrontierAccountBlock(addr types.Address) (*nom.AccountBlock, error)
	FrontierMomentum() (*nom.Momentum, error)
	RequiredPlasma(from, to types.Address, data []byte) (znnd.PlasmaRequirement, error)
}

var _ blockNode = (*znnd.Client)(nil)

// errInsufficientPlasma marks a send the executor address cannot pay for with fused plasma
// yet. It is retryable: the caller warns the operator and tries again at a later momentum,
// and never halts.
var errInsufficientPlasma = errors.New("supervisor: insufficient plasma")

// errWrongChain marks a frontier momentum on a chain other than the
// one networkName names. Nothing is signed against it.
var errWrongChain = errors.New("supervisor: the node is on another network")

// checkChain returns an error wrapping errWrongChain unless m is on
// the chain network names (znnd.OnNetwork). A node that misreports its
// chain cannot make the check pass for a block it should not sign,
// because signSend copies m's chain identifier into the signed block.
func checkChain(network string, m *nom.Momentum) error {
	if znnd.OnNetwork(network, m.ChainIdentifier) {
		return nil
	}
	return fmt.Errorf("%w: networkName is %q and the node's frontier momentum %d is on chain %d", errWrongChain, network, m.Height, m.ChainIdentifier)
}

// buildSend builds and signs a user send block from kp.Address to the
// Settlement contract carrying data, at the next height of
// kp.Address's account chain as the node reports it now. It signs
// nothing, and reads no plasma, when the frontier momentum is on a
// chain other than the one network names.
func buildSend(node blockNode, kp *wallet.KeyPair, network string, data []byte) (*nom.AccountBlock, error) {
	// The account frontier is read before the momentum so the momentum is at least as new as
	// the one the previous block acknowledges; the node rejects a block that acknowledges an
	// older momentum than its predecessor.
	prev, err := node.FrontierAccountBlock(kp.Address)
	if err != nil {
		return nil, err
	}
	m, err := node.FrontierMomentum()
	if err != nil {
		return nil, err
	}
	if err := checkChain(network, m); err != nil {
		return nil, err
	}
	req, err := node.RequiredPlasma(kp.Address, types.SettlementContract, data)
	if err != nil {
		return nil, err
	}

	fused, err := fusedPlasma(req.BasePlasma, m)
	if err != nil {
		return nil, err
	}
	if req.AvailablePlasma < fused {
		return nil, fmt.Errorf("%w: executor address %s has %d plasma available, the send needs %d", errInsufficientPlasma, kp.Address, req.AvailablePlasma, fused)
	}

	height, previous := uint64(1), types.ZeroHash
	if prev != nil {
		height, previous = prev.Height+1, prev.Hash
	}
	return signSend(kp, m, data, fused, height, previous), nil
}

// fusedPlasma returns the fused plasma a send of base plasma base pays
// to meet the fusion price of the momentum after m: base before dynamic
// plasma, otherwise base x m.NextFusionPrice / dp.PriceScaleFactor
// rounded up. It fails when that exceeds a uint64.
func fusedPlasma(base uint64, m *nom.Momentum) (uint64, error) {
	// The momentum version stands in for the RPC's spork check: the
	// header carries no spork flag, and consensus prices from the
	// version alone.
	if m.Version < nom.DynamicPlasmaMomentumVersion {
		return base, nil
	}
	// Rounded up so the fused plasma meets the floor at this momentum's
	// fusion price.
	v := new(big.Int).Mul(new(big.Int).SetUint64(base), new(big.Int).SetUint64(m.NextFusionPrice))
	v.Add(v, new(big.Int).SetUint64(dp.PriceScaleFactor-1))
	v.Div(v, new(big.Int).SetUint64(dp.PriceScaleFactor))
	if !v.IsUint64() {
		return 0, fmt.Errorf("supervisor: fused plasma for base plasma %d at fusion price %d exceeds %d", base, m.NextFusionPrice, uint64(math.MaxUint64))
	}
	return v.Uint64(), nil
}

// signSend builds and signs the user send from kp.Address to the
// Settlement contract carrying data at height, after previous,
// acknowledging m and paying fused plasma.
func signSend(kp *wallet.KeyPair, m *nom.Momentum, data []byte, fused, height uint64, previous types.Hash) *nom.AccountBlock {
	b := &nom.AccountBlock{
		Version:              1,
		ChainIdentifier:      m.ChainIdentifier,
		BlockType:            nom.BlockTypeUserSend,
		Height:               height,
		PreviousHash:         previous,
		MomentumAcknowledged: m.Identifier(),
		Address:              kp.Address,
		ToAddress:            types.SettlementContract,
		Amount:               big.NewInt(0),
		Data:                 data,
		FusedPlasma:          fused,
	}
	b.Hash = b.ComputeHash()
	b.PublicKey = kp.Public
	b.Signature = kp.Sign(b.Hash.Bytes())
	return b
}

// repriceNode is what repriceSend reads from the node. *znnd.Client
// implements it.
type repriceNode interface {
	blockNode
	AccountBlockAtHeight(addr types.Address, height uint64) (*nom.AccountBlock, error)
}

var _ repriceNode = (*znnd.Client)(nil)

// errForeignSend marks a pooled block that is not the send the
// executor signed.
var errForeignSend = errors.New("supervisor: pooled block is not the executor's own send")

// recordData returns r's data, or nil when it is not valid hex.
func recordData(r SendRecord) []byte {
	data, err := hex.DecodeString(r.DataHex)
	if err != nil {
		return nil
	}
	return data
}

// recordHoldsData reports whether r carries the data its DataHash
// names.
func recordHoldsData(r SendRecord) bool {
	return r.DataHex != "" && types.NewHash(recordData(r)) == r.DataHash
}

// sendRecordOf returns the record of b when it is a send of the
// supervisor: signed by kp, from kp.Address to the Settlement contract with
// no amount, with the data of a batch, a relay or a release this build can
// read. ok is false for every other block.
func sendRecordOf(kp *wallet.KeyPair, b *nom.AccountBlock) (r SendRecord, ok bool) {
	if b.BlockType != nom.BlockTypeUserSend || b.ToAddress != types.SettlementContract || b.Amount == nil || b.Amount.Sign() != 0 || ownBlock(kp, b) != nil {
		return SendRecord{}, false
	}
	m, err := definition.ABISettlement.MethodById(b.Data)
	if err != nil {
		return SendRecord{}, false
	}
	r = SendRecord{Method: m.Name, Height: b.Height, Hash: b.Hash, DataHash: types.NewHash(b.Data), DataHex: hex.EncodeToString(b.Data), PreviousHex: b.PreviousHash.String()}
	switch m.Name {
	case definition.SettlementSubmitBatchMethodName:
		var p struct{ Commitment []byte }
		if err := definition.ABISettlement.UnpackMethod(&p, m.Name, b.Data); err != nil {
			return SendRecord{}, false
		}
		c, err := codec.DecodeBatchCommitment(p.Commitment)
		if err != nil {
			return SendRecord{}, false
		}
		r.DomainID, r.BatchID = c.DomainID, c.BatchID
	case definition.SettlementRelayMessageMethodName:
		var p struct {
			DomainId       uint32
			BatchId        uint64
			Message        []byte
			InclusionProof []byte
		}
		if err := definition.ABISettlement.UnpackMethod(&p, m.Name, b.Data); err != nil {
			return SendRecord{}, false
		}
		out, err := codec.DecodeOutboxMessage(p.Message)
		if err != nil {
			return SendRecord{}, false
		}
		r.DomainID, r.BatchID = p.DomainId, p.BatchId
		r.OutboxID = codec.OutboxID(p.DomainId, p.BatchId, out.InputIndex, out.OutboxIndex)
	case definition.SettlementReleaseWithdrawalsMethodName:
		if err := definition.ABISettlement.UnpackMethod(&r.DomainID, m.Name, b.Data); err != nil {
			return SendRecord{}, false
		}
	default:
		return SendRecord{}, false
	}
	return r, true
}

// ownBlock confirms kp signed b: its hash is the hash of its content, and
// it is from kp.Address, signed under kp.Public.
func ownBlock(kp *wallet.KeyPair, b *nom.AccountBlock) error {
	switch {
	case b.ComputeHash() != b.Hash:
		return fmt.Errorf("%w: block %s does not hash to its hash", errForeignSend, b.Hash)
	case b.Address != kp.Address:
		return fmt.Errorf("%w: block %s is from %s", errForeignSend, b.Hash, b.Address)
	}
	if ok, err := wallet.VerifySignature(kp.Public, b.Hash.Bytes(), b.Signature); !ok || err != nil {
		return fmt.Errorf("%w: block %s is not signed by the executor key", errForeignSend, b.Hash)
	}
	return nil
}

// ownSend confirms old, a block the node reports at r's height, is the
// block the executor signed for r: ownBlock confirms it, and it carries
// r's data and previous hash.
func ownSend(kp *wallet.KeyPair, r SendRecord, old *nom.AccountBlock) error {
	if !recordHoldsData(r) {
		return fmt.Errorf("%w: the record of send %s holds no data that hashes to %s", errForeignSend, r.Hash, r.DataHash)
	}
	if err := ownBlock(kp, old); err != nil {
		return err
	}
	if types.NewHash(old.Data) != r.DataHash {
		return fmt.Errorf("%w: block %s carries data that does not hash to the recorded %s", errForeignSend, old.Hash, r.DataHash)
	}
	if old.PreviousHash.String() != r.PreviousHex {
		return fmt.Errorf("%w: block %s follows %s, not the recorded %s", errForeignSend, old.Hash, old.PreviousHash, r.PreviousHex)
	}
	return nil
}

// repriceSend rebuilds the send r records, which the node reports
// unconfirmed as old, at r's height and previous hash, acknowledging m
// and paying the fused plasma m's fusion price requires for r's data,
// and signs it. The replacement carries only the data and previous hash
// the executor recorded; old is used to confirm it is the executor's
// own block (see ownSend) and for its fused plasma. It returns nil, nil
// when the account frontier is below old's height, or when old already
// pays that much; the comparison assumes both copies have the same base
// plasma, which holds unless a spork between them reprices the data.
// The fused plasma of old and of every block above it up to the
// frontier counts as available, since the replacement drops them all.
// It reads nothing and signs nothing when m is on a chain other than
// the one network names.
func repriceSend(node repriceNode, kp *wallet.KeyPair, network string, r SendRecord, old *nom.AccountBlock, m *nom.Momentum) (*nom.AccountBlock, error) {
	if err := checkChain(network, m); err != nil {
		return nil, err
	}
	if err := ownSend(kp, r, old); err != nil {
		return nil, err
	}
	f, err := node.FrontierAccountBlock(kp.Address)
	if err != nil {
		return nil, err
	}
	if f == nil || f.Height < old.Height {
		return nil, nil
	}
	freed := old.FusedPlasma
	for h := old.Height + 1; h <= f.Height; h++ {
		blk, err := node.AccountBlockAtHeight(kp.Address, h)
		if err != nil {
			return nil, err
		}
		if blk == nil {
			return nil, fmt.Errorf("supervisor: znnd reported frontier height %d for %s but no block at height %d", f.Height, kp.Address, h)
		}
		freed += blk.FusedPlasma
	}
	req, err := node.RequiredPlasma(kp.Address, types.SettlementContract, recordData(r))
	if err != nil {
		return nil, err
	}
	fused, err := fusedPlasma(req.BasePlasma, m)
	if err != nil {
		return nil, err
	}
	if fused <= old.FusedPlasma {
		return nil, nil
	}
	// Compared as a shortfall so the sum cannot overflow.
	if req.AvailablePlasma < fused && fused-req.AvailablePlasma > freed {
		return nil, fmt.Errorf("%w: executor address %s has %d plasma available and %d in the sends the replacement drops, the replacement needs %d", errInsufficientPlasma, kp.Address, req.AvailablePlasma, freed, fused)
	}
	previous, err := types.HexToHash(r.PreviousHex)
	if err != nil {
		return nil, fmt.Errorf("%w: the record of send %s holds an unreadable previous hash: %w", errForeignSend, r.Hash, err)
	}
	return signSend(kp, m, recordData(r), fused, old.Height, previous), nil
}

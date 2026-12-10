package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// SenderSource binds a batch record's input to the L1 send it names.
// The index wraps every call in a deadline and ends ctx with it, so a
// call stops reading once its deadline has passed.
type SenderSource interface {
	// Sender returns the address that sent the block hashed sendHash,
	// once inputData is the canonical encoding, under cfg's bounds, of
	// the input that send made to domain domainID. A send that is not
	// an input of the domain, or input data that is not its input,
	// returns an error wrapping errNotDomainInput. A
	// ChunkedInputFinalize that Settlement received above the confirmed
	// height is not bound yet, and returns a plain error.
	Sender(ctx context.Context, domainID uint32, sendHash types.Hash, inputData []byte, cfg codec.RuntimeConfig, confirmed uint64) (types.Address, error)
}

// errNotDomainInput marks a record whose input L1 does not hold: the
// send it names is genuine but is not an input of the domain (it is
// not a user send to the Settlement contract, does not call an input
// method, names another domain, or is a ChunkedInputFinalize whose
// Settlement receive failed), or the record's input data is not the
// input that send made. It rests only on hash-checked blocks and
// proven Settlement state, so it is permanent.
var errNotDomainInput = errors.New("the record's input is not an input of this domain on L1")

// ZnndSenders binds inputs through a znnd node. It trusts a send block
// only after recomputing its hash, which covers the sender's address,
// the destination, the block type, the value and the call data. It
// trusts a chunked input's attempt only as hash-checked Settlement
// receives and Settlement state proven against momentum headers.
type ZnndSenders struct {
	status   func(types.Hash) (znnd.SendStatus, error)
	finalize func(ctx context.Context, domainID uint32, f *nom.AccountBlock, height uint64) (codec.ChunkedInputFinalizeArgs, bool, error)
}

// NewZnndSenders returns the sender source over c, reading chunked
// inputs' attempts through r.
func NewZnndSenders(c *znnd.Client, r *settlement.Reader) ZnndSenders {
	return ZnndSenders{status: c.SendStatus, finalize: r.FinalizeArgs}
}

// inputMethods names the Settlement methods whose sends are domain
// inputs. Each takes domainId as its first argument.
var inputMethods = map[string]bool{
	definition.SettlementCallL2MethodName:               true,
	definition.SettlementDepositMethodName:              true,
	definition.SettlementBuyStorageMethodName:           true,
	definition.SettlementChunkedInputFinalizeMethodName: true,
}

// Sender returns the address that sent the block hashed sendHash, once
// inputData is bound to the input that send made. A block that is not
// an input of domain domainID, or input data that is not that input,
// returns an error wrapping errNotDomainInput.
func (z ZnndSenders) Sender(ctx context.Context, domainID uint32, sendHash types.Hash, inputData []byte, cfg codec.RuntimeConfig, confirmed uint64) (types.Address, error) {
	st, err := z.status(sendHash)
	if err != nil {
		return types.Address{}, err
	}
	b := st.Block
	if b == nil {
		return types.Address{}, fmt.Errorf("gateway: the znnd node has no confirmed send block %s", sendHash)
	}
	// ComputeHash dereferences every descendant, so a nil entry must be
	// rejected first.
	for _, d := range b.DescendantBlocks {
		if d == nil {
			return types.Address{}, fmt.Errorf("gateway: the znnd node returned send block %s with a nil descendant", sendHash)
		}
	}
	if got := b.ComputeHash(); got != sendHash {
		return types.Address{}, fmt.Errorf("gateway: the znnd node returned a block hashing to %s for send %s", got, sendHash)
	}
	if b.BlockType != nom.BlockTypeUserSend || b.ToAddress != types.SettlementContract {
		return types.Address{}, fmt.Errorf("gateway: send %s is not a user send to the Settlement contract: %w", sendHash, errNotDomainInput)
	}
	m, err := definition.ABISettlement.MethodById(b.Data)
	if err != nil || !inputMethods[m.Name] {
		return types.Address{}, fmt.Errorf("gateway: send %s does not call a Settlement input method: %w", sendHash, errNotDomainInput)
	}
	var p struct{ DomainId uint32 }
	if err := definition.ABISettlement.UnpackMethod(&p, m.Name, b.Data); err != nil {
		return types.Address{}, fmt.Errorf("gateway: send %s: its %s arguments do not decode: %v: %w", sendHash, m.Name, err, errNotDomainInput)
	}
	if p.DomainId != domainID {
		return types.Address{}, fmt.Errorf("gateway: send %s names domain %d, not %d: %w", sendHash, p.DomainId, domainID, errNotDomainInput)
	}
	var args codec.InputArgs
	if m.Name == definition.SettlementChunkedInputFinalizeMethodName {
		if !st.Received {
			return types.Address{}, fmt.Errorf("gateway: no momentum holds Settlement's receive of send %s yet", sendHash)
		}
		if st.ReceiveHeight > confirmed {
			return types.Address{}, fmt.Errorf("gateway: Settlement received send %s at height %d, above the confirmed height %d", sendHash, st.ReceiveHeight, confirmed)
		}
		a, admitted, err := z.finalize(ctx, domainID, b, st.ReceiveHeight)
		if err != nil {
			return types.Address{}, err
		}
		if !admitted {
			return types.Address{}, fmt.Errorf("gateway: send %s: Settlement's receive of it at height %d failed: %w", sendHash, st.ReceiveHeight, errNotDomainInput)
		}
		args = a
	} else {
		_, a, _, _, err := ledger.SendArgs(b)
		if err != nil {
			return types.Address{}, fmt.Errorf("gateway: send %s: %v: %w", sendHash, err, errNotDomainInput)
		}
		args = a
	}
	want, err := codec.Input{SourceAccountBlockHash: sendHash, Args: args}.Encode(cfg)
	if err != nil {
		return types.Address{}, fmt.Errorf("gateway: send %s: its input is outside the domain's bounds: %v: %w", sendHash, err, errNotDomainInput)
	}
	if !bytes.Equal(inputData, want) {
		return types.Address{}, fmt.Errorf("gateway: the record's input data is not the input send %s made: %w", sendHash, errNotDomainInput)
	}
	return b.Address, nil
}

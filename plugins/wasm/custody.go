package wasm

import (
	"bytes"
	"fmt"
	"math/big"
	"sort"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// keyCustodyPrefix starts the local key of a custody-balance leaf:
// 0x0006 || asset_id, 34 bytes. A contract key is at most
// MaxStateKeySize (32) bytes, so no contract can name one.
var keyCustodyPrefix = []byte{0x00, 0x06}

// custodyPath is the SMT path of contractID's custody balance of
// asset: SHA3-256(contract_id || 0x0006 || asset_id).
func custodyPath(contractID types.Hash, asset codec.AssetID) domain.Path {
	return derive(contractID, append(append([]byte(nil), keyCustodyPrefix...), asset[:]...))
}

// debits sums the amounts of outbox's L1 withdrawals and burns per
// asset. A delivery debits nothing.
func debits(outbox []codec.OutboxMessage) map[codec.AssetID]*big.Int {
	out := map[codec.AssetID]*big.Int{}
	for _, m := range outbox {
		var asset codec.AssetID
		var amount codec.U256
		switch t := m.Target.(type) {
		case codec.L1Withdrawal:
			asset, amount = t.Asset, t.Amount
		case codec.L1Burn:
			asset, amount = t.Asset, t.Amount
		default:
			continue
		}
		total, ok := out[asset]
		if !ok {
			total = new(big.Int)
			out[asset] = total
		}
		total.Add(total, new(big.Int).SetBytes(amount[:]))
	}
	return out
}

// custodyLeafLen is the width of a custody-balance leaf: a 32-byte
// big-endian balance.
const custodyLeafLen = 32

// custody is step 4a. It credits claimed to the balance of the deposit
// asset and requires each asset's balance to cover its debit. It
// returns the StateDiff entries of the balances it changes, or
// ok == false when a balance falls short. An error means halt.
func (s settlement) custody(debit map[codec.AssetID]*big.Int, claimed codec.U256) (entries []domain.StateDiffEntry, ok bool, err error) {
	credit := new(big.Int).SetBytes(claimed[:])
	assets := make([]codec.AssetID, 0, len(debit)+1)
	for a := range debit {
		assets = append(assets, a)
	}
	if _, debited := debit[s.DepositAsset]; credit.Sign() != 0 && !debited {
		assets = append(assets, s.DepositAsset)
	}
	sort.Slice(assets, func(i, j int) bool { return bytes.Compare(assets[i][:], assets[j][:]) < 0 })

	// Every leaf is read before any is checked, so a fault witnesses
	// them all.
	leaves := make([][]byte, len(assets))
	for i, a := range assets {
		leaf, present, err := s.State.Read(custodyPath(s.ContractID, a))
		if err != nil {
			return nil, false, fmt.Errorf("wasm: custody: read balance: %w", err)
		}
		if present && len(leaf) != custodyLeafLen {
			return nil, false, fmt.Errorf("wasm: custody: balance leaf has width %d, want %d", len(leaf), custodyLeafLen)
		}
		leaves[i] = leaf
	}

	limit := new(big.Int).Lsh(big.NewInt(1), 256)
	for i, a := range assets {
		balance := new(big.Int).SetBytes(leaves[i])
		if a == s.DepositAsset {
			balance.Add(balance, credit)
			if balance.Cmp(limit) >= 0 {
				return nil, false, fmt.Errorf("wasm: custody: claim credits asset %x past 2^256 - 1", a)
			}
		}
		next := balance
		if d, debited := debit[a]; debited {
			if d.Cmp(balance) > 0 {
				return nil, false, nil
			}
			next = new(big.Int).Sub(balance, d)
		}
		if next.Cmp(new(big.Int).SetBytes(leaves[i])) == 0 {
			continue
		}
		entry := domain.StateDiffEntry{Path: custodyPath(s.ContractID, a)}
		if next.Sign() != 0 {
			value, err := codec.U256FromBig(next)
			if err != nil {
				return nil, false, fmt.Errorf("wasm: custody: encode balance: %w", err)
			}
			entry.Value = append([]byte(nil), value[:]...)
		}
		entries = append(entries, entry)
	}
	return entries, true, nil
}

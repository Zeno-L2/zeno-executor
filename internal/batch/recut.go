package batch

import (
	"errors"
	"fmt"
	"math/big"

	"github.com/zenon-network/go-zenon/common/crypto"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
)

// Record is one executed input of a stored batch, rebuilt from the
// batch's bundle, receipt sidecar and input fees without executing
// it again.
type Record struct{ a applied }

// Index is the record's GlobalInputIndex.
func (r Record) Index() uint64 { return r.a.input.Ctx.GlobalInputIndex }

// Records rebuilds the records of c from its stored bundle and
// receipt sidecar and the fee of each of its inputs whose fee is
// not zero. The sidecar may be one written for the same bundle
// under another batch id. It returns an error when the records do
// not reproduce c. It decodes them under codec.WidestRuntimeConfig,
// and each record it returns carries that config: a rebuilt record is
// never executed again, and every encoding a batch assembles from it
// is the same under it.
func Records(c codec.BatchCommitment, bundle, sidecar []byte, fees map[uint64]codec.U256) ([]Record, error) {
	cfg := codec.WidestRuntimeConfig()
	bundleRecords, err := codec.DecodeBundle(bundle, cfg)
	if err != nil {
		return nil, fmt.Errorf("batch %d: %w", c.BatchID, err)
	}
	receipts, _, err := codec.DecodeReceiptSidecar(sidecar)
	if err != nil {
		return nil, fmt.Errorf("batch %d: %w", c.BatchID, err)
	}
	if len(bundleRecords) != len(receipts) {
		return nil, fmt.Errorf("batch %d: the bundle holds %d inputs and the receipt sidecar %d receipts", c.BatchID, len(bundleRecords), len(receipts))
	}
	if len(bundleRecords) == 0 {
		return nil, fmt.Errorf("batch %d: the bundle holds no inputs", c.BatchID)
	}

	out := make([]Record, len(bundleRecords))
	rebased := make([][]byte, len(bundleRecords))
	for i, br := range bundleRecords {
		receipt := receipts[i]
		if receipt.InputIndex != br.GlobalInputIndex {
			return nil, fmt.Errorf("batch %d: the receipt at position %d is for input %d, not input %d", c.BatchID, i, receipt.InputIndex, br.GlobalInputIndex)
		}
		rec, err := rebuild(br, fees[br.GlobalInputIndex], cfg)
		if err != nil {
			return nil, fmt.Errorf("batch %d: input %d: %w", c.BatchID, br.GlobalInputIndex, err)
		}
		rec.eff.Status = receipt.Status
		rec.eff.GasUsed = receipt.GasUsed
		rec.eff.ContractID = receipt.ContractID
		rec.eff.CodeHash = receipt.CodeHash
		rec.eff.AbortCode = receipt.AbortCode

		want, err := assembleReceipt(rec, receipt.BatchID, rec.input.Ctx.RuntimeConfig)
		if err != nil {
			return nil, fmt.Errorf("batch %d: input %d: %w", c.BatchID, br.GlobalInputIndex, err)
		}
		if want != receipt {
			return nil, fmt.Errorf("batch %d: input %d: the receipt differs from the one its bundle record produces", c.BatchID, br.GlobalInputIndex)
		}
		receipt.BatchID = c.BatchID
		if rebased[i], err = receipt.Encode(); err != nil {
			return nil, fmt.Errorf("batch %d: input %d: %w", c.BatchID, br.GlobalInputIndex, err)
		}
		out[i] = Record{a: rec}
	}

	if root := codec.MerkleRoot(rebased); root != c.ReceiptRoot {
		return nil, fmt.Errorf("batch %d: the receipts hash to %s, not the receiptRoot %s", c.BatchID, root, c.ReceiptRoot)
	}
	if first, last := out[0].Index(), out[len(out)-1].Index(); first != c.FirstInputSeq || last != c.LastInputSeq {
		return nil, fmt.Errorf("batch %d: the bundle covers inputs %d-%d, not %d-%d", c.BatchID, first, last, c.FirstInputSeq, c.LastInputSeq)
	}

	inBatch := make(map[uint64]bool, len(out))
	for _, r := range out {
		inBatch[r.Index()] = true
	}
	sum := new(big.Int)
	for index, fee := range fees {
		if !inBatch[index] {
			return nil, fmt.Errorf("batch %d: a fee names input %d, which is not in the batch", c.BatchID, index)
		}
		sum.Add(sum, new(big.Int).SetBytes(fee[:]))
	}
	if sum.Cmp(new(big.Int).SetBytes(c.FeeTotal[:])) != 0 {
		return nil, fmt.Errorf("batch %d: the input fees sum to %s, not the feeTotal %s", c.BatchID, sum, new(big.Int).SetBytes(c.FeeTotal[:]))
	}
	return out, nil
}

// rebuild returns the applied record of br, short of the receipt
// fields the bundle does not hold.
func rebuild(br codec.BundleInputRecord, fee codec.U256, cfg codec.RuntimeConfig) (applied, error) {
	result, err := codec.DecodeExecutionResult(br.ExecutionResult, cfg)
	if err != nil {
		return applied{}, err
	}
	rec := applied{
		input: ledger.Input{
			Ctx: domain.InputContext{GlobalInputIndex: br.GlobalInputIndex, SourceData: br.ChunkData, RuntimeConfig: cfg},
			Fee: fee,
		},
		inputData:     br.InputData,
		inputHash:     hashOf(crypto.Hash(br.InputData)),
		preStateRoot:  result.PreStateRoot,
		postStateRoot: result.PostStateRoot,
		witnesses:     br.Witnesses,
		encodedResult: br.ExecutionResult,
	}
	rec.eff.ClaimedDeposit = result.ClaimedDeposit
	rec.eff.Events = result.Events
	rec.eff.OutboxMessages = result.Outbox
	rec.eff.ReturnData = result.ReturnData
	for _, e := range result.StateDiff {
		rec.eff.StateDiff = append(rec.eff.StateDiff, domain.StateDiffEntry{Path: e.Key, Value: e.Value})
	}

	ci, err := codec.DecodeInput(br.InputData, cfg)
	switch {
	case err == nil:
		rec.depositAsset, rec.depositAmount = depositOf(ci.Args)
	case errors.Is(err, codec.ErrInvalidKind):
		// An unsupported-kind input carries no deposit.
	default:
		return applied{}, fmt.Errorf("decode canonical input: %w", err)
	}
	return rec, nil
}

// Assemble builds, stores and self-verifies batch id over records,
// which must be non-empty and in input order, exactly as NextBatch
// builds a batch over the same inputs. The next batch the driver
// builds is then id+1. A store failure wraps ErrStore.
func (d *Driver) Assemble(id uint64, records []Record) (Batch, error) {
	applieds := make([]applied, len(records))
	for i, r := range records {
		applieds[i] = r.a
	}
	d.batchID = id
	b, err := d.assemble(applieds)
	if err != nil {
		return Batch{}, err
	}
	d.batchID = id + 1
	return b, nil
}

// Resume makes id the next batch the driver builds. A non-empty open
// starts the batch the next NextBatchTo call builds: that call
// continues it with the carried record, when there is one, and then
// the source, until it ends at the accepted lastInputSeq. The driver
// must hold no open records of its own: Resume returns an error
// when it does, since those records are already applied.
func (d *Driver) Resume(id uint64, open []Record) error {
	if len(d.open) > 0 {
		return fmt.Errorf("batch: resume: the driver holds applied records for inputs %d-%d", d.open[0].input.Ctx.GlobalInputIndex, d.open[len(d.open)-1].input.Ctx.GlobalInputIndex)
	}
	d.batchID = id
	d.open = nil
	for _, r := range open {
		d.open = append(d.open, r.a)
	}
	return nil
}

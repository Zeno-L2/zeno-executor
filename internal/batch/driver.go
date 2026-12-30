package batch

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"sort"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// MaxBatchInputs is the per-batch input count cap.
const MaxBatchInputs = codec.MaxBatchInputs

// MaxBatchCheckBytes bounds the bytes a gateway's check of one batch
// NextBatch closes hashes in proportion to the bundle and its
// witnesses, as checkBytes counts them. It is this executor's policy,
// not a protocol rule: Settlement does not check it, and NextBatchTo
// ignores it. At 200 MB/s of SHA3-256 it is about 1.3 s of hashing,
// and it is below the gateway's 1 GiB bundle ceiling. It does not
// count the check's per-record work: re-hashing each record's input
// data, execution result and chunk data, and the state tree hashes
// of each state diff entry. MaxBatchInputs and the per-record bounds
// cap that work at about 36 MB and 15 million tree hashes, about 10 s
// at the same rate, and about 1.3 s at a tree depth of 32. A record
// within the Phase 1 WASM domain's bounds counts at most about 178
// MB, so it fits; a record that counts more, under another
// runtimeConfig, forms a batch of its own.
const MaxBatchCheckBytes = 256 << 20

// MaxBatchHandOff bounds the withdrawals and burns, the messages a
// batch's hand-off carries, of a batch NextBatch closes: the
// MaxBatchInputs inputs of a domain at codec.MaxOutboxPerExecution,
// each with codec.MaxOutboxPerResult messages (2,112). It is this
// executor's policy, not a protocol rule, and NextBatchTo ignores it.
// A batch's first input is admitted whatever it carries, so a batch
// NextBatch closes hands off at most the larger of MaxBatchHandOff and
// max_outbox_per_execution + 1 messages.
const MaxBatchHandOff = MaxBatchInputs * codec.MaxOutboxPerResult

// DAMode is the DA mode of every batch: best effort, the only mode
// Settlement approves.
const DAMode = codec.DAModeBestEffort

// InputSource is the ordered per-domain input stream. *ledger.Follower satisfies it; ok ==
// false with a nil error means the source has nothing further right now.
type InputSource interface {
	Next() (ledger.Input, bool, error)
}

// BundleStore is the persistence seam the DAHash round-trip reads back
// through. recovery.BundleStore is the on-disk implementation.
type BundleStore interface {
	Put(daHash types.Hash, bundle []byte) error
	Get(daHash types.Hash) ([]byte, error)
}

// ReceiptStore persists a batch's receipt sidecar by DAHash. Put
// rejects a sidecar whose leaves do not hash to receiptRoot.
type ReceiptStore interface {
	Put(daHash, receiptRoot types.Hash, sidecar []byte) error
}

// Config is a Driver's construction-time configuration. Every field is validated by New.
type Config struct {
	DomainID     uint32
	ExecutorID   types.Address
	Domain       domain.Domain
	Store        *state.Store
	Inputs       InputSource
	Bundles      BundleStore
	Receipts     ReceiptStore
	FirstBatchID uint64
	// OnApplied, when set, is called on the driver's goroutine after
	// each input's execution and witness proofs, with the input's
	// GlobalInputIndex, before the driver reads another input. It is
	// called once per input executed, whether the input lands in the
	// batch or is carried into the next one.
	OnApplied func(globalInputIndex uint64)
}

// Batch is one built, self-verified batch. The commitment carries DAHash and the roots; Bundle
// is the exact bytes DAHash covers and the DA layer publishes.
type Batch struct {
	Commitment codec.BatchCommitment
	Receipts   []codec.Receipt
	Bundle     []byte
	// Fees holds the fee of each input of the batch whose fee is not
	// zero, by GlobalInputIndex.
	Fees map[uint64]codec.U256
}

var (
	// ErrDAHashMismatch reports a batch's DA bundle round-trip (Put, Get, decode, re-encode,
	// re-hash) failed to reproduce the bundle bytes DAHash commits.
	ErrDAHashMismatch = errors.New("batch: DA bundle round-trip mismatch")

	// ErrStore reports that Config.Bundles or Config.Receipts failed to
	// store a batch's bundle or receipt sidecar, or to read the bundle
	// back. It is not a halt: the caller ends the run, and a restart
	// re-derives the batch from the last commit.
	ErrStore = errors.New("batch: bundle or receipt store failed")
	// ErrUnbatchable reports that the first input of a batch alone
	// exceeds a per-batch cap. plugins/wasm's step 5a bounds a lone
	// input's footprint, holds its contract withdrawals and burns per
	// asset within the cap its own capLimit covers, and faults it when
	// those plus its deposit refund in the deposit asset exceed
	// 2^256 - 1. A failed input's only message is a refund of at most
	// its deposit. So a lone input's withdrawalDebit and depositCredit
	// both fit a codec.U256, and this is unreachable for the WASM
	// plugin. Kept as a structural, fail-closed guard for any domain.
	ErrUnbatchable = errors.New("batch: first input of a batch alone exceeds a per-batch cap")
	// ErrEffectsInvariant reports that an input's Effects carried
	// content that violates a committed invariant: a non-SUCCESS status
	// forbids a non-empty StateDiff or Events, a non-empty ReturnData
	// outside REVERT, a non-zero ClaimedDeposit, a non-zero AbortCode
	// outside REVERT, or an OutboxMessages set other than empty or
	// exactly one runtime-emitted deposit refund; on SUCCESS,
	// ClaimedDeposit must not exceed the input's own deposit_amount.
	ErrEffectsInvariant = errors.New("batch: non-success effects carry committed content")
	// ErrDriverReorged reports that NextBatch was called again on a Driver that already returned
	// a *ledger.ReorgError. The caller must discard this Driver and construct a fresh one over
	// the rolled-back store instead of reusing it.
	ErrDriverReorged = errors.New("batch: driver reused after a *ledger.ReorgError")
	// ErrMisaligned reports that the input stream cannot end a batch at the lastInputSeq NextBatchTo
	// was given: an input past it, or MaxBatchInputs inputs without reaching it.
	ErrMisaligned = errors.New("batch: input stream does not end a batch at the accepted lastInputSeq")
)

// Driver runs the per-input execution pipeline against Config.Domain
// and Config.Store, slices Config.Inputs' stream into batches under the
// per-batch caps, and assembles and self-verifies each batch through
// NextBatch.
//
// Config.Store's exclusive ownership by the Driver, for its entire lifetime, is a precondition:
// the Driver caches the store's current root and refreshes it only from its own Store.Apply
// calls, so a concurrent writer would desync the cache from the store's true root.
type Driver struct {
	cfg Config

	root    types.Hash
	rootSet bool

	batchID uint64

	// carried is the first input of the next batch when a cap closed
	// the previous one: computed by computeRecord, unapplied, resumed
	// at cap evaluation by the next NextBatch call. In an aligned
	// call it follows the open records, when there are any.
	carried *applied

	// maxCheckBytes is MaxBatchCheckBytes; tests lower it.
	maxCheckBytes uint64

	// open holds the records of a batch NextBatchTo has not closed yet,
	// applied to the store and waiting for the input that ends the
	// batch. It is nil otherwise. A carried record, when there is one,
	// follows them.
	open []applied

	// reorged is set once NextBatch returns a *ledger.ReorgError, and makes every subsequent call
	// fail with ErrDriverReorged instead of silently caching a stale root past an external
	// rollback the Driver cannot observe (see NextBatch's doc comment).
	reorged bool
}

// New returns a Driver over cfg, rejecting a nil Domain, Store, Inputs, Bundles or Receipts.
func New(cfg Config) (*Driver, error) {
	if cfg.Domain == nil {
		return nil, errors.New("batch: Config.Domain is nil")
	}
	if cfg.Store == nil {
		return nil, errors.New("batch: Config.Store is nil")
	}
	if cfg.Inputs == nil {
		return nil, errors.New("batch: Config.Inputs is nil")
	}
	if cfg.Bundles == nil {
		return nil, errors.New("batch: Config.Bundles is nil")
	}
	if cfg.Receipts == nil {
		return nil, errors.New("batch: Config.Receipts is nil")
	}
	return &Driver{cfg: cfg, batchID: cfg.FirstBatchID, maxCheckBytes: MaxBatchCheckBytes}, nil
}

// applied is one input's per-input pipeline output, computed by
// computeRecord (through the witness proofs). postStateRoot and
// encodedResult are set only once finishApply has run; a carried record
// is the same value short of those two fields.
type applied struct {
	input         ledger.Input
	inputData     []byte
	inputHash     types.Hash
	depositAsset  codec.AssetID
	depositAmount codec.U256
	caps          map[codec.AssetID]codec.U256 // the cap of each asset the input holds a contract L1Withdrawal in

	eff domain.Effects

	preStateRoot  types.Hash
	postStateRoot types.Hash

	witnesses []codec.WitnessEntry

	// checkBytes is checkBytes of the input's bundle record, set by
	// computeRecord.
	checkBytes uint64

	encodedResult []byte
}

// NextBatch executes inputs from Config.Inputs until a batch closes,
// then assembles and self-verifies it (the DAHash round-trip below).
//
// Besides the source cases below, a batch closes at MaxBatchInputs
// inputs, before an input that would breach a per-batch cap, before an
// input that would take the batch's check bytes (checkBytes) above
// MaxBatchCheckBytes, and before an input that would take its
// withdrawals and burns above MaxBatchHandOff. The input that closes a
// batch is carried into the next one. A batch's first input is never
// refused on check bytes or on its withdrawals and burns.
//
// Its error contract, by class:
//
//   - ok == false with a nil error: the source yielded nothing and nothing was accumulated.
//
//   - A source error with nothing accumulated: returned wrapped with
//     %w, never reclassified, so errors.As(err, **ledger.ReorgError)
//     and errors.Is(err, ledger.ErrSourceRead) both survive to the
//     caller. ledger.Follower.Next documents three distinct classes: an
//     unlatched MomentumSource read error the caller may retry, a
//     one-shot *ReorgError, and a latched permanent error. Each class
//     calls for a different behaviour ("retry with backoff" vs "roll
//     back cursor+state" vs HALTED). Classification and backoff are the
//     caller's; NextBatch must not collapse them into a halt.
//
//   - A *ledger.ReorgError, whatever is accumulated: discard the
//     accumulated records and return the error wrapped. NextBatch never
//     closes and returns a batch on this class. A reorg means the
//     ledger no longer extends the last momentum the follower consumed,
//     so inputs already popped and applied may come from a retracted
//     momentum; returning them with a nil error would let the caller
//     submit them before its next call tells it about the reorg.
//     Nothing is lost by discarding: the store already carries their
//     writes, and the recovery layer's rollback must restore the side
//     effects a discarded record produced that it owns: the cursor and
//     the state trie. A domain plugin's local store holds only
//     content-addressed memo entries, which a rollback need not undo.
//
//   - After a *ledger.ReorgError, the caller MUST NOT reuse this Driver instance: it caches the
//     store's current root (currentRoot) and only ever refreshes it from its own Store.Apply
//     calls, so it has no way to observe an external rollback of the store it does not own past
//     that point. Construct a fresh Driver once the store (and every side effect named above) has
//     been rolled back. Every subsequent NextBatch call on this Driver fails with
//     ErrDriverReorged instead of silently committing a stale PreStateRoot.
//
//   - A transient-read or latched-permanent source error with records already accumulated: close
//     the batch with what is accumulated and return it with a nil error, exactly as a clean
//     drain does. Neither class retracts anything already read. The error is not stashed: a read
//     error is not latched and nothing advanced, and a permanent error is latched, so both
//     re-present on the next call. This is what keeps already-executed, already-applied inputs
//     from being dropped between batches.
//
//   - An error wrapping ledger.ErrCapRead, from Domain.Apply
//     (plugins/wasm's step 5a) or from the driver's own cap lookup
//     after Apply: the withdrawal-cap source is unavailable. It is not
//     a halt and not a retry. The caller ends the run on it and the
//     supervisor restarts the worker. NextBatch discards the
//     accumulated records, whose writes the store already carries, so
//     the caller MUST NOT call NextBatch on this Driver again. A
//     restart replays safely: boot reopens the snapshot at the last
//     commit, so the dropped records are re-derived and never applied
//     twice.
//
//   - An error wrapping ErrStore: Config.Bundles or Config.Receipts
//     failed while the driver assembled the batch. It is not a halt.
//     NextBatch discards the accumulated records, whose writes the
//     store already carries, so the caller MUST NOT call NextBatch on
//     this Driver again. The caller ends the run, and a restart
//     replays from the last commit as it does after a cap-read error.
//
//   - Every other non-source error is a halt: a Domain.DecodeInput/Domain.Apply error, an encode
//     error, ErrDAHashMismatch, ErrEffectsInvariant, ErrUnbatchable. A Domain.Apply error that
//     recovery.DiskFailed reports ends the run instead, as ErrStore does.
//
// Outside a reorg discard, a cap-read error or a store error, the
// store always equals the last returned batch's PostStateRoot: cap and
// check-byte evaluation precede Store.Apply, so the store never runs
// ahead of a batch NextBatch has not yet returned. Those three
// cases break the invariant: the store is then ahead of it by the
// dropped records' writes. Restoring it is the rollback's job after a
// reorg and the restart's job after a cap-read or store error, never
// the Driver's. While d.open holds records the store is likewise ahead
// of the last returned batch's PostStateRoot, by their writes, and the
// caller must not commit.
func (d *Driver) NextBatch() (Batch, bool, error) {
	return d.nextBatch(0, false)
}

// NextBatchTo builds a batch that ends exactly on the input whose
// GlobalInputIndex is lastInputSeq, the end of a batch Settlement
// already accepted. It closes on that record before asking the source
// again, and never earlier: a drained source, a non-reorg source error
// and the per-batch withdrawal cap, the asset footprint,
// MaxBatchCheckBytes and MaxBatchHandOff do not close it, because
// Settlement checks no withdrawal cap at acceptance and the accepted
// entry decides.
//
// A drained source or a non-reorg source error with records accumulated keeps them in the Driver
// and returns (Batch{}, false, nil) or the wrapped error; the next call resumes from them. A
// reorg, an input past lastInputSeq (ErrMisaligned) and MaxBatchInputs inputs without reaching
// lastInputSeq (ErrMisaligned) drop the records, and every other error behaves as in NextBatch.
func (d *Driver) NextBatchTo(lastInputSeq uint64) (Batch, bool, error) {
	return d.nextBatch(lastInputSeq, true)
}

func (d *Driver) nextBatch(to uint64, aligned bool) (Batch, bool, error) {
	if d.reorged {
		return Batch{}, false, ErrDriverReorged
	}

	var records []applied
	var checkTotal uint64
	var handOff int
	totals := batchTotals{}

	if aligned {
		records = d.open
		d.open = nil
	}

	if d.carried != nil {
		rec := *d.carried
		d.carried = nil

		if aligned {
			if rec.input.Ctx.GlobalInputIndex > to {
				return Batch{}, false, misalignedAt(rec.input.Ctx.GlobalInputIndex, nil, to)
			}
		} else if _, err := admitCandidate(&totals, &rec, true); err != nil {
			// isFirst=true: a breach here is ErrUnbatchable, never a
			// close-and-carry, since this batch has nothing accumulated
			// yet to close.
			return Batch{}, false, err
		}

		rec, err := d.finishApply(rec)
		if err != nil {
			return Batch{}, false, err
		}
		records = append(records, rec)
		checkTotal += rec.checkBytes
		handOff += handOffCount(rec.eff)
	}

	closed := false
	for len(records) < MaxBatchInputs {
		if aligned && len(records) > 0 && records[len(records)-1].input.Ctx.GlobalInputIndex == to {
			closed = true
			break
		}

		in, ok, err := d.cfg.Inputs.Next()
		if err != nil {
			var reorgErr *ledger.ReorgError
			if errors.As(err, &reorgErr) {
				d.reorged = true
				return Batch{}, false, fmt.Errorf("batch: %w", err)
			}
			if len(records) == 0 {
				return Batch{}, false, fmt.Errorf("batch: %w", err)
			}
			if aligned {
				d.open = records
				return Batch{}, false, fmt.Errorf("batch: %w", err)
			}
			break
		}
		if !ok {
			if aligned && len(records) > 0 {
				d.open = records
			}
			if len(records) == 0 || aligned {
				return Batch{}, false, nil
			}
			break
		}

		if aligned && in.Ctx.GlobalInputIndex > to {
			var prev *uint64
			if len(records) > 0 {
				p := records[len(records)-1].input.Ctx.GlobalInputIndex
				prev = &p
			}
			return Batch{}, false, misalignedAt(in.Ctx.GlobalInputIndex, prev, to)
		}

		rec, err := d.computeRecord(in)
		if err != nil {
			return Batch{}, false, err
		}
		if d.cfg.OnApplied != nil {
			d.cfg.OnApplied(in.Ctx.GlobalInputIndex)
		}

		if !aligned {
			// The first record is admitted whatever it counts or
			// carries, so a lone input never fails on either budget.
			if len(records) > 0 && checkTotal+rec.checkBytes > d.maxCheckBytes {
				d.carried = &rec
				break
			}
			if len(records) > 0 && handOff+handOffCount(rec.eff) > MaxBatchHandOff {
				d.carried = &rec
				break
			}
			admitted, err := admitCandidate(&totals, &rec, len(records) == 0)
			if err != nil {
				return Batch{}, false, err
			}
			if !admitted {
				d.carried = &rec
				break
			}
		}

		rec, err = d.finishApply(rec)
		if err != nil {
			return Batch{}, false, err
		}
		records = append(records, rec)
		checkTotal += rec.checkBytes
		handOff += handOffCount(rec.eff)
	}

	if aligned && !closed {
		if records[len(records)-1].input.Ctx.GlobalInputIndex != to {
			return Batch{}, false, fmt.Errorf("%w: %d inputs from %d to %d do not reach %d",
				ErrMisaligned, len(records), records[0].input.Ctx.GlobalInputIndex,
				records[len(records)-1].input.Ctx.GlobalInputIndex, to)
		}
	}

	batch, err := d.assemble(records)
	if err != nil {
		return Batch{}, false, err
	}
	d.batchID++
	return batch, true, nil
}

// misalignedAt wraps ErrMisaligned for an input whose index is past the batch's last input index
// to, naming the previous record's index when there is one.
func misalignedAt(index uint64, prev *uint64, to uint64) error {
	if prev == nil {
		return fmt.Errorf("%w: input %d is past %d", ErrMisaligned, index, to)
	}
	return fmt.Errorf("%w: input %d after input %d is past %d", ErrMisaligned, index, *prev, to)
}

// currentRoot returns the driver's cached pre-state root, seeded by one Store.Root() call at
// the first input the driver ever executes.
func (d *Driver) currentRoot() (types.Hash, error) {
	if d.rootSet {
		return d.root, nil
	}
	root, err := d.cfg.Store.Root()
	if err != nil {
		return types.Hash{}, fmt.Errorf("batch: root: %w", err)
	}
	d.root = root
	d.rootSet = true
	return root, nil
}

// computeRecord runs the per-input pipeline against in: the cached
// pre-state root, the canonical input encoding and its deposit, decode,
// apply, the non-SUCCESS effects invariant, and the witness proofs. Cap
// evaluation (admitCandidate) and finishApply are driven by NextBatch.
func (d *Driver) computeRecord(in ledger.Input) (applied, error) {
	var rec applied
	rec.input = in

	pre, err := d.currentRoot()
	if err != nil {
		return applied{}, err
	}
	rec.preStateRoot = pre

	inputData, err := codec.CanonicalInput(in.Payload, in.Ctx.RuntimeConfig)
	if err != nil {
		return applied{}, fmt.Errorf("batch: canonical input: %w", err)
	}
	rec.inputData = inputData
	rec.inputHash = hashOf(crypto.Hash(inputData))

	var args codec.InputArgs
	ci, err := codec.DecodeInput(inputData, in.Ctx.RuntimeConfig)
	switch {
	case err == nil:
		args = ci.Args
		rec.depositAsset, rec.depositAmount = depositOf(args)
	case errors.Is(err, codec.ErrInvalidKind):
		// An unsupported-kind input carries no deposit; not a halt.
	default:
		return applied{}, fmt.Errorf("batch: decode canonical input: %w", err)
	}

	acc := d.cfg.Store.Accessor()
	defer acc.Release()

	dIn, err := d.cfg.Domain.DecodeInput(in.Ctx, in.Payload)
	if err != nil {
		return applied{}, fmt.Errorf("batch: domain decode input: %w", err)
	}

	eff, err := d.cfg.Domain.Apply(acc, dIn)
	if err != nil {
		return applied{}, fmt.Errorf("batch: domain apply: %w", err)
	}
	rec.eff = eff

	if err := CheckEffects(eff, in.Ctx, args); err != nil {
		return applied{}, err
	}

	caps, err := withdrawalCaps(in, eff)
	if err != nil {
		return applied{}, err
	}
	rec.caps = caps

	observed := acc.Witnesses()
	read := make(map[trie.Path]bool, len(observed))
	for _, w := range observed {
		read[w.Path] = w.Read
	}
	keys := witnessKeys(observed, eff.StateDiff)
	witnesses := make([]codec.WitnessEntry, 0, len(keys))
	for _, k := range keys {
		present, value, proof, err := d.cfg.Store.Prove(k)
		if err != nil {
			return applied{}, fmt.Errorf("batch: prove: %w", err)
		}
		w := codec.WitnessEntry{DerivedKey: k, Form: codec.WitnessFormOf(present, read[k]), Proof: proof}
		switch w.Form {
		case codec.WitnessValue:
			w.Value = value
			if w.Value == nil {
				w.Value = []byte{}
			}
		case codec.WitnessLengthAndHash:
			w.ValueLen = uint32(len(value))
			w.ValueHash = hashOf(crypto.Hash(value))
		}
		witnesses = append(witnesses, w)
	}
	rec.witnesses = witnesses

	br := codec.BundleInputRecord{GlobalInputIndex: in.Ctx.GlobalInputIndex, InputData: inputData, Witnesses: witnesses}
	if codec.HasChunkData(inputData) {
		br.ChunkData = in.Ctx.SourceData
	}
	rec.checkBytes = checkBytes(br, in.Ctx.RuntimeConfig)

	return rec, nil
}

// withdrawalCaps returns the cap in.Ctx.Caps answers for each asset
// eff holds a capped message in (debitOf), of any amount, in one
// lookup. For a contract withdrawal it is the cap plugins/wasm's step
// 5a checked the input against. A refund needs no cap. It returns nil
// when eff holds no capped message.
func withdrawalCaps(in ledger.Input, eff domain.Effects) (map[codec.AssetID]codec.U256, error) {
	var assets []codec.AssetID
	seen := map[codec.AssetID]bool{}
	for _, m := range eff.OutboxMessages {
		asset, _, capped, ok := debitOf(m)
		if !ok || !capped || seen[asset] {
			continue
		}
		seen[asset] = true
		assets = append(assets, asset)
	}
	if len(assets) == 0 {
		return nil, nil
	}
	if in.Ctx.Caps == nil {
		return nil, fmt.Errorf("batch: input %d debits asset %x with no cap lookup", in.Ctx.GlobalInputIndex, assets[0])
	}
	vals, err := in.Ctx.Caps.MaxBatchWithdrawals(assets)
	if err != nil {
		return nil, fmt.Errorf("batch: withdrawal caps of input %d: %w", in.Ctx.GlobalInputIndex, err)
	}
	caps := make(map[codec.AssetID]codec.U256, len(assets))
	for i, a := range assets {
		caps[a] = vals[i]
	}
	return caps, nil
}

// handOffCount returns how many of eff's outbox messages a hand-off
// carries: its withdrawals and burns.
func handOffCount(eff domain.Effects) int {
	n := 0
	for _, m := range eff.OutboxMessages {
		if _, _, _, ok := debitOf(m); ok {
			n++
		}
	}
	return n
}

// finishApply applies the record: on SUCCESS, Store.Apply and refresh
// the cached root; otherwise postStateRoot equals preStateRoot and the
// store is untouched. Either way it assembles and encodes the
// ExecutionResult.
func (d *Driver) finishApply(rec applied) (applied, error) {
	if rec.eff.Status == codec.StatusSuccess {
		post, err := d.cfg.Store.Apply(rec.eff.StateDiff)
		if err != nil {
			return applied{}, fmt.Errorf("batch: store apply: %w", err)
		}
		rec.postStateRoot = post
		d.root = post
		d.rootSet = true
	} else {
		rec.postStateRoot = rec.preStateRoot
	}

	result := codec.ExecutionResult{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: rec.input.Ctx.GlobalInputIndex,
		PreStateRoot:     rec.preStateRoot,
		PostStateRoot:    rec.postStateRoot,
		StateDiff:        toDerivedStateDiff(rec.eff.StateDiff),
		Events:           rec.eff.Events,
		Outbox:           rec.eff.OutboxMessages,
		ReturnData:       rec.eff.ReturnData,
		ClaimedDeposit:   rec.eff.ClaimedDeposit,
	}
	encoded, err := result.Encode(rec.input.Ctx.RuntimeConfig)
	if err != nil {
		return applied{}, fmt.Errorf("batch: encode execution result: %w", err)
	}
	rec.encodedResult = encoded
	return rec, nil
}

// CheckEffects returns an error wrapping ErrEffectsInvariant when eff
// holds content the executor never commits for the input of ctx whose
// decoded arguments are args, nil for an input of no defined kind. A
// non-SUCCESS eff must hold no StateDiff, Events or ClaimedDeposit,
// and no ReturnData or AbortCode outside REVERT. A SUCCESS eff must
// claim no more than the input's deposit_amount. On every status the
// messages with a zero SourceContract must be exactly the refund
// checkRefund describes. The batch driver halts on the error, and a
// simulator answers it as a failed simulation. Because a refund is at
// most its own input's deposit, any subset of an admitted batch's
// inputs also passes the per-batch refund check, which the runtime's
// re-cut relies on.
func CheckEffects(eff domain.Effects, ctx domain.InputContext, args codec.InputArgs) error {
	asset, amount := depositOf(args)
	if eff.Status != codec.StatusSuccess {
		if err := checkNonSuccessInvariant(eff); err != nil {
			return err
		}
		return checkRefund(eff, ctx, asset, amount)
	}
	if err := checkClaimedDeposit(eff.ClaimedDeposit, amount); err != nil {
		return err
	}
	remainder := new(big.Int).Sub(new(big.Int).SetBytes(amount[:]), new(big.Int).SetBytes(eff.ClaimedDeposit[:]))
	var rest codec.U256
	remainder.FillBytes(rest[:])
	return checkRefund(eff, ctx, asset, rest)
}

// checkRefund requires that the messages of eff with a zero
// SourceContract are exactly the deposit refund the input owes: none
// when remainder is zero; otherwise one, the last message, an
// L1Withdrawal at OutboxIndex equal to its position, with InputIndex
// ctx.GlobalInputIndex, RecipientL1 ctx.L1Sender, Asset asset, Amount
// remainder and an empty Payload.
func checkRefund(eff domain.Effects, ctx domain.InputContext, asset codec.AssetID, remainder codec.U256) error {
	last := len(eff.OutboxMessages) - 1
	refunds := 0
	refundAt := -1
	for i, m := range eff.OutboxMessages {
		if m.SourceContract != (types.Hash{}) {
			continue
		}
		refunds++
		refundAt = i
	}
	if remainder == (codec.U256{}) {
		if refunds != 0 {
			return fmt.Errorf("%w: refund for a zero remainder", ErrEffectsInvariant)
		}
		return nil
	}
	if refunds == 0 {
		return fmt.Errorf("%w: no refund for a deposit remainder", ErrEffectsInvariant)
	}
	if refunds != 1 || refundAt != last {
		return fmt.Errorf("%w: refund is not the last outbox message", ErrEffectsInvariant)
	}

	m := eff.OutboxMessages[last]
	w, ok := m.Target.(codec.L1Withdrawal)
	if !ok {
		return fmt.Errorf("%w: refund is not an L1Withdrawal", ErrEffectsInvariant)
	}
	if m.OutboxIndex != uint32(last) {
		return fmt.Errorf("%w: refund OutboxIndex %d, want %d", ErrEffectsInvariant, m.OutboxIndex, last)
	}
	if m.InputIndex != ctx.GlobalInputIndex {
		return fmt.Errorf("%w: refund InputIndex %d, want %d", ErrEffectsInvariant, m.InputIndex, ctx.GlobalInputIndex)
	}
	if w.RecipientL1 != ctx.L1Sender {
		return fmt.Errorf("%w: refund recipient %s, want %s", ErrEffectsInvariant, w.RecipientL1, ctx.L1Sender)
	}
	if w.Asset != asset {
		return fmt.Errorf("%w: refund asset %x, want %x", ErrEffectsInvariant, w.Asset, asset)
	}
	if w.Amount != remainder {
		return fmt.Errorf("%w: refund amount %x, want %x", ErrEffectsInvariant, w.Amount, remainder)
	}
	if len(m.Payload) != 0 {
		return fmt.Errorf("%w: refund payload of %d bytes", ErrEffectsInvariant, len(m.Payload))
	}
	return nil
}

// checkNonSuccessInvariant enforces that a non-SUCCESS input's Effects
// carry no StateDiff or Events, no ReturnData unless the status is
// REVERT (where it is the revert data), a zero ClaimedDeposit,
// AbortCode zero unless the status is REVERT, and an OutboxMessages set
// that is either empty or exactly one message that is a
// codec.L1Withdrawal at OutboxIndex 0 with a zero SourceContract. That
// message is the runtime-emitted deposit refund, the only outbox
// content a failed input may carry.
func checkNonSuccessInvariant(eff domain.Effects) error {
	if len(eff.StateDiff) != 0 || len(eff.Events) != 0 {
		return fmt.Errorf("%w: non-empty StateDiff/Events", ErrEffectsInvariant)
	}
	if len(eff.ReturnData) != 0 && eff.Status != codec.StatusRevert {
		return fmt.Errorf("%w: non-empty ReturnData outside REVERT", ErrEffectsInvariant)
	}
	if eff.ClaimedDeposit != (codec.U256{}) {
		return fmt.Errorf("%w: non-zero ClaimedDeposit", ErrEffectsInvariant)
	}
	if eff.AbortCode != 0 && eff.Status != codec.StatusRevert {
		return fmt.Errorf("%w: non-zero AbortCode outside REVERT", ErrEffectsInvariant)
	}
	switch len(eff.OutboxMessages) {
	case 0:
	case 1:
		m := eff.OutboxMessages[0]
		if _, ok := m.Target.(codec.L1Withdrawal); !ok {
			return fmt.Errorf("%w: outbox message is not an L1Withdrawal", ErrEffectsInvariant)
		}
		if m.OutboxIndex != 0 {
			return fmt.Errorf("%w: refund OutboxIndex != 0", ErrEffectsInvariant)
		}
		if m.SourceContract != (types.Hash{}) {
			return fmt.Errorf("%w: refund SourceContract != zero", ErrEffectsInvariant)
		}
	default:
		return fmt.Errorf("%w: more than one outbox message", ErrEffectsInvariant)
	}
	return nil
}

// checkClaimedDeposit enforces, on a SUCCESS effects, that the plugin's
// own ClaimedDeposit does not exceed the input's deposit_amount, the
// bound plugins/wasm's step 4 already enforces (effects.go:107),
// re-checked here at the plugin seam because ClaimedDeposit is content
// a plugin returns and the driver commits on trust otherwise (deposit
// conservation). Violation is ErrEffectsInvariant, the same sentinel
// checkNonSuccessInvariant uses for a plugin's untrusted effects.
func checkClaimedDeposit(claimed, depositAmount codec.U256) error {
	if new(big.Int).SetBytes(claimed[:]).Cmp(new(big.Int).SetBytes(depositAmount[:])) > 0 {
		return fmt.Errorf("%w: ClaimedDeposit exceeds the input's deposit_amount", ErrEffectsInvariant)
	}
	return nil
}

// witnessKeys returns the union of observed paths and diff paths,
// deduplicated and ascending. On a non-SUCCESS input diff is empty
// (checkNonSuccessInvariant enforces it), so the union reduces to the
// observed paths alone with no special-casing needed here.
func witnessKeys(observed []state.Witness, diff []domain.StateDiffEntry) []trie.Path {
	set := make(map[trie.Path]bool, len(observed)+len(diff))
	for _, w := range observed {
		set[w.Path] = true
	}
	for _, e := range diff {
		set[e.Path] = true
	}
	keys := make([]trie.Path, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i][:], keys[j][:]) < 0 })
	return keys
}

// depositOf projects a decoded input's own deposit onto (asset, amount), zero for a kind with
// no deposit field.
func depositOf(args codec.InputArgs) (codec.AssetID, codec.U256) {
	switch a := args.(type) {
	case codec.CallL2Args:
		return a.DepositAsset, a.DepositAmount
	case codec.DepositArgs:
		return a.DepositAsset, a.DepositAmount
	default:
		return codec.AssetID{}, codec.U256{}
	}
}

// toDerivedStateDiff projects domain.StateDiffEntry onto codec.StateDiffEntry, preserving
// order; the domain plugin is responsible for canonical (ascending, deduplicated) ordering.
func toDerivedStateDiff(entries []domain.StateDiffEntry) []codec.StateDiffEntry {
	out := make([]codec.StateDiffEntry, len(entries))
	for i, e := range entries {
		out[i] = codec.StateDiffEntry{Key: e.Path, Value: e.Value}
	}
	return out
}

// hashOf packs a 32-byte hash's raw bytes into a types.Hash.
func hashOf(b []byte) types.Hash {
	var out types.Hash
	copy(out[:], b)
	return out
}

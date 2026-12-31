package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	lerrors "github.com/syndtr/goleveldb/leveldb/errors"
	"github.com/syndtr/goleveldb/leveldb/iterator"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/util"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// The index's keys. All integers are big-endian: id is a batch id
// (u64), g a global input index (u64) and j an event or outbox index
// (u32). No prefix is a prefix of another.
const (
	keyMarker    = "t"   // the highest indexed batch id
	keyFinalized = "F"   // the index's finalized batch id
	pfxManifest  = "m/"  // id
	pfxBatch     = "b/"  // id
	pfxDAHash    = "B/"  // daHash
	pfxInput     = "n/"  // g
	pfxSendHash  = "s/"  // sendHash, first writer wins
	pfxSender    = "S/"  // sendHash: sender(20) ‖ bound input hash(32), kept until takeBack
	pfxKind      = "k/"  // kind(1) g
	pfxSenderIdx = "a/"  // sender(20) g
	pfxContract  = "c/"  // contractId(32) g
	pfxDeploy    = "f/"  // contractId, first writer wins
	pfxDeployer  = "d/"  // deployer(20) g
	pfxCodeHash  = "h/"  // codeHash(32) g
	pfxEvent     = "e/"  // g j
	pfxEventCtr  = "ec/" // contractId g j
	pfxOutbox    = "o/"  // g j
	pfxOutboxTo  = "oa/" // recipient(20) g j
	pfxOutboxID  = "x/"  // outboxId
	pfxOwnerSet  = "w/"  // contractId(32) g
	pfxChunk     = "D/"  // g: a chunked WASM_DEPLOYER call's payload

	// keyMetaSchema holds the index schema, which indexSchema names.
	// Only the marker's batch writes it, so no manifest lists it and
	// no retraction deletes it.
	keyMetaSchema = "meta/schema"

	// keyMetaSenders holds the momentum the last kept senders were read
	// at: height ‖ hash(32). It is deleted with them.
	keyMetaSenders = "meta/senders"
)

// indexSchema is the version of the index's key set and of the checks
// an indexed batch has passed. A build that changes either raises it,
// and a cache of another version is rebuilt.
const indexSchema = 4

// manifestValue is one batch's manifest: the daHash and receiptRoot
// it was indexed from, whether Settlement had accepted it, the momentum
// it was last checked against, and every key it added. A manifest of an
// earlier build has no momentum.
type manifestValue struct {
	DAHash      types.Hash
	ReceiptRoot types.Hash
	Accepted    bool
	Height      uint64
	Momentum    types.Hash
	Keys        [][]byte
}

// batchValue is one indexed batch: its commitment fields and the
// global indexes of its inputs in order.
type batchValue struct {
	FirstInputSeq, LastInputSeq uint64
	PreStateRoot, PostStateRoot types.Hash
	ReceiptRoot, OutboxRoot     types.Hash
	DAHash                      types.Hash
	Inputs                      []uint64
}

// inputValue is one indexed input.
type inputValue struct {
	BatchID    uint64
	SendHash   types.Hash
	Sender     types.Address
	InputData  []byte
	Receipt    []byte // the receipt's canonical encoding
	ReturnData []byte
}

func be64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

func be32(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }

// ikey returns prefix followed by parts.
func ikey(prefix string, parts ...[]byte) []byte {
	k := []byte(prefix)
	for _, p := range parts {
		k = append(k, p...)
	}
	return k
}

// Index is one domain's on-disk index. Poll is its only writer; views
// of it are safe from any goroutine.
type Index struct {
	db      *leveldb.DB
	senders SenderSource
	// timeout bounds each sender read; openIndex sets readTimeout.
	timeout time.Duration
	// read is the momentum the boot checked the index against, or the
	// highest one the index names when that is above it. It is zero when
	// the index was empty. The first poll compares it as a later one does
	// its predecessor's.
	read momentumRef
}

// errIndexDamaged marks an index the gateway cannot use: it cannot be
// opened, a value does not decode, or its markers or manifests
// disagree with each other or with the snapshot. OpenChain discards
// the domain's cache on it.
var errIndexDamaged = errors.New("the index is damaged")

// errIndexConflict reports a batch that differs from the one the
// index holds for that id as accepted or finalized, or a retraction of
// a batch the index holds as finalized.
var errIndexConflict = errors.New("the batch differs from the one the index holds for it as accepted or finalized")

// openIndex opens the index of domainID under storagePath, creating
// it when missing.
func openIndex(storagePath string, domainID uint32, senders SenderSource) (*Index, error) {
	p := cachePathsFor(storagePath, domainID)
	if err := guardCache(filepath.Dir(p.index)); err != nil {
		return nil, fmt.Errorf("gateway: domain %d: %w", domainID, err)
	}
	if err := os.MkdirAll(p.index, 0o700); err != nil {
		return nil, fmt.Errorf("gateway: domain %d: %w", domainID, err)
	}
	if err := secureLeaf(p.index, euid()); err != nil {
		return nil, fmt.Errorf("gateway: domain %d: %w", domainID, err)
	}
	db, err := leveldb.OpenFile(p.index, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: the index cannot be opened: %v", errIndexDamaged, err)
	}
	return &Index{db: db, senders: senders, timeout: readTimeout}, nil
}

// Close closes the index.
func (x *Index) Close() error { return x.db.Close() }

// kv is the read side that *leveldb.DB and *leveldb.Snapshot share.
type kv interface {
	Get(key []byte, ro *opt.ReadOptions) ([]byte, error)
	Has(key []byte, ro *opt.ReadOptions) (bool, error)
	NewIterator(slice *util.Range, ro *opt.ReadOptions) iterator.Iterator
}

// indexView reads the index through r: a snapshot for readers on
// other goroutines, or the live database for Poll, the only writer.
type indexView struct {
	r    kv
	snap *leveldb.Snapshot // nil for the live view
}

// view returns a read of the index as it stands now; later writes do
// not change it. The caller must call Release.
func (x *Index) view() (*indexView, error) {
	s, err := x.db.GetSnapshot()
	if err != nil {
		return nil, err
	}
	return &indexView{r: s, snap: s}, nil
}

// live returns a view of the live database. Only Poll's goroutine
// uses it.
func (x *Index) live() *indexView { return &indexView{r: x.db} }

// Release releases the view's snapshot, when it has one.
func (v *indexView) Release() {
	if v.snap != nil {
		v.snap.Release()
	}
}

// get returns the value of key; ok is false when it is missing.
func (v *indexView) get(key []byte) ([]byte, bool, error) {
	b, err := v.r.Get(key, nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return b, true, nil
}

func damaged(key []byte, err error) error {
	return fmt.Errorf("%w: key %q: %v", errIndexDamaged, key, err)
}

// getJSON decodes the JSON value of key into out.
func (v *indexView) getJSON(key []byte, out any) (bool, error) {
	b, ok, err := v.get(key)
	if err != nil || !ok {
		return false, err
	}
	if err := json.Unmarshal(b, out); err != nil {
		return false, damaged(key, err)
	}
	return true, nil
}

// getU64 returns the 8-byte value of key.
func (v *indexView) getU64(key []byte) (uint64, bool, error) {
	b, ok, err := v.get(key)
	if err != nil || !ok {
		return 0, false, err
	}
	if len(b) != 8 {
		return 0, false, damaged(key, fmt.Errorf("value is %d bytes, not 8", len(b)))
	}
	return binary.BigEndian.Uint64(b), true, nil
}

func (v *indexView) marker() (uint64, bool, error) {
	return v.getU64([]byte(keyMarker))
}

func (v *indexView) finalized() (uint64, bool, error) {
	return v.getU64([]byte(keyFinalized))
}

// sendersRead returns the momentum the last kept senders were read at,
// zero when none is kept.
func (v *indexView) sendersRead() (momentumRef, error) {
	key := []byte(keyMetaSenders)
	b, ok, err := v.get(key)
	if err != nil || !ok {
		return momentumRef{}, err
	}
	if len(b) != 8+types.HashSize {
		return momentumRef{}, damaged(key, fmt.Errorf("value is %d bytes, not %d", len(b), 8+types.HashSize))
	}
	m := momentumRef{height: binary.BigEndian.Uint64(b)}
	copy(m.hash[:], b[8:])
	return m, nil
}

func (v *indexView) manifestAt(id uint64) (manifestValue, bool, error) {
	var m manifestValue
	ok, err := v.getJSON(ikey(pfxManifest, be64(id)), &m)
	return m, ok, err
}

func (v *indexView) batchAt(id uint64) (batchValue, bool, error) {
	var b batchValue
	ok, err := v.getJSON(ikey(pfxBatch, be64(id)), &b)
	return b, ok, err
}

func (v *indexView) inputAt(g uint64) (inputValue, bool, error) {
	var in inputValue
	ok, err := v.getJSON(ikey(pfxInput, be64(g)), &in)
	return in, ok, err
}

func (v *indexView) inputBySendHash(h types.Hash) (uint64, bool, error) {
	return v.getU64(ikey(pfxSendHash, h[:]))
}

func (v *indexView) batchByDAHash(h types.Hash) (uint64, bool, error) {
	return v.getU64(ikey(pfxDAHash, h[:]))
}

func (v *indexView) deployOf(contract types.Hash) (uint64, bool, error) {
	return v.getU64(ikey(pfxDeploy, contract[:]))
}

// outboxAt returns the global input index and outbox index of the
// outbox message id names.
func (v *indexView) outboxAt(id types.Hash) (g uint64, j uint32, ok bool, err error) {
	key := ikey(pfxOutboxID, id[:])
	b, ok, err := v.get(key)
	if err != nil || !ok {
		return 0, 0, false, err
	}
	if len(b) != 12 {
		return 0, 0, false, damaged(key, fmt.Errorf("value is %d bytes, not 12", len(b)))
	}
	return binary.BigEndian.Uint64(b), binary.BigEndian.Uint32(b[8:]), true, nil
}

// eventsOf returns input g's first n event encodings in order.
func (v *indexView) eventsOf(g uint64, n uint32) ([][]byte, error) {
	return v.listOf(pfxEvent, g, n)
}

// outboxOf returns input g's first n outbox encodings in order.
func (v *indexView) outboxOf(g uint64, n uint32) ([][]byte, error) {
	return v.listOf(pfxOutbox, g, n)
}

func (v *indexView) listOf(prefix string, g uint64, n uint32) ([][]byte, error) {
	out := make([][]byte, 0, min(n, 1024))
	for j := uint32(0); j < n; j++ {
		key := ikey(prefix, be64(g), be32(j))
		b, ok, err := v.get(key)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, damaged(key, errors.New("missing inside an indexed batch"))
		}
		out = append(out, b)
	}
	return out, nil
}

// scanLimit returns the exclusive upper bound of the keys under
// prefix whose next 8 bytes are at most hi.
func scanLimit(prefix []byte, hi uint64) []byte {
	if hi == math.MaxUint64 {
		return util.BytesPrefix(prefix).Limit
	}
	return append(append([]byte(nil), prefix...), be64(hi+1)...)
}

// scanDesc visits the keys under prefix whose next 8 bytes, a global
// input index, lie in [lo, hi], highest first, and below before when
// before is set. It stops when fn returns false or after max keys.
// stop is the suffix after prefix of the last key it visited when it
// stopped at max, else nil; visited counts the keys it passed to fn.
func (v *indexView) scanDesc(prefix []byte, lo, hi uint64, before []byte, max int, fn func(suffix, value []byte) (bool, error)) (stop []byte, visited int, err error) {
	rng := &util.Range{
		Start: append(append([]byte(nil), prefix...), be64(lo)...),
		Limit: scanLimit(prefix, hi),
	}
	if len(before) > 0 {
		b := append(append([]byte(nil), prefix...), before...)
		if string(b) < string(rng.Limit) {
			rng.Limit = b
		}
	}
	it := v.r.NewIterator(rng, nil)
	defer it.Release()
	for ok := it.Last(); ok; ok = it.Prev() {
		if visited >= max {
			break
		}
		suffix := append([]byte(nil), it.Key()[len(prefix):]...)
		value := append([]byte(nil), it.Value()...)
		visited++
		more, err := fn(suffix, value)
		if err != nil {
			return nil, visited, err
		}
		if !more {
			return nil, visited, it.Error()
		}
		if visited == max {
			return suffix, visited, it.Error()
		}
	}
	return nil, visited, it.Error()
}

// indexBatch is one checked batch as the index stores it.
type indexBatch struct {
	domainID     uint32
	id           uint64
	want         expect
	preStateRoot types.Hash
	inputs       []batchInput
	confirmed    uint64      // the confirmed height the batch is read at
	read         momentumRef // the momentum at that height
	in           momentumRef // the momentum the batch was checked against
}

// sameIdentity reports whether a batch with daHash and receiptRoot is
// the batch b.
func (b indexBatch) sameIdentity(daHash, receiptRoot types.Hash) bool {
	return daHash == b.want.daHash && receiptRoot == b.want.receiptRoot
}

func (b indexBatch) conflict(daHash, receiptRoot types.Hash) error {
	return fmt.Errorf("batch %d holds daHash %s and receiptRoot %s, not %s and %s: %w", b.id, daHash, receiptRoot, b.want.daHash, b.want.receiptRoot, errIndexConflict)
}

var syncWrite = &opt.WriteOptions{Sync: true}

// add indexes batch b, reading any sender it lacks from the sender
// source under ctx. A batch the index already holds with the same
// daHash and receiptRoot is kept, and its manifest is marked accepted
// when accepted is set. A batch whose record's input is not the input
// of the L1 send it names returns an error wrapping errNotDomainInput.
func (x *Index) add(ctx context.Context, b indexBatch, accepted bool) error {
	v := x.live()
	m, ok, err := v.marker()
	if err != nil {
		return err
	}
	f, hasF, err := v.finalized()
	if err != nil {
		return err
	}

	if hasF && b.id <= f {
		bv, has, err := v.batchAt(b.id)
		if err != nil {
			return err
		}
		if !has {
			return fmt.Errorf("%w: batch %d is at or below the finalized batch but not indexed", errIndexDamaged, b.id)
		}
		if b.sameIdentity(bv.DAHash, bv.ReceiptRoot) {
			return nil
		}
		return b.conflict(bv.DAHash, bv.ReceiptRoot)
	}

	if ok && b.id <= m {
		mf, has, err := v.manifestAt(b.id)
		if err != nil {
			return err
		}
		if !has {
			return fmt.Errorf("%w: batch %d has no manifest", errIndexDamaged, b.id)
		}
		if b.sameIdentity(mf.DAHash, mf.ReceiptRoot) {
			if mf.Accepted && !accepted {
				return nil // read below the momentum that accepted it
			}
			return x.mark(b.id, mf, accepted, b.in)
		}
		if mf.Accepted {
			return b.conflict(mf.DAHash, mf.ReceiptRoot)
		}
		if err := x.retract(b.id); err != nil {
			return err
		}
	} else if (ok && b.id != m+1) || (!ok && b.id != 0) {
		return fmt.Errorf("gateway: index: batch %d does not follow the last indexed batch", b.id)
	}
	return x.write(ctx, v, b, accepted)
}

// write writes batch b, which the index does not hold, in one atomic
// leveldb batch.
func (x *Index) write(ctx context.Context, v *indexView, b indexBatch, accepted bool) error {
	if err := x.db.Put([]byte(keyMetaSenders), append(be64(b.read.height), b.read.hash[:]...), &opt.WriteOptions{Sync: false}); err != nil {
		return err
	}
	senders := make([]types.Address, len(b.inputs))
	hashes := make([]types.Hash, len(b.inputs))
	for i, in := range b.inputs {
		copy(hashes[i][:], in.inputData[1:33])
		s, err := x.sender(ctx, b.domainID, hashes[i], in.inputData, in.cfg, b.confirmed)
		if err != nil {
			return fmt.Errorf("read the L1 sender of send %s: %w", hashes[i], err)
		}
		senders[i] = s
	}

	var batch leveldb.Batch
	var keys [][]byte
	wrote := make(map[string]bool)
	put := func(k, val []byte) {
		keys = append(keys, k)
		batch.Put(k, val)
	}
	putFirst := func(k, val []byte) error {
		if wrote[string(k)] {
			return nil
		}
		has, err := v.r.Has(k, nil)
		if err != nil || has {
			return err
		}
		put(k, val)
		wrote[string(k)] = true
		return nil
	}

	gs := make([]uint64, len(b.inputs))
	for i, in := range b.inputs {
		g, sender := in.gidx, senders[i]
		gs[i] = g
		val, err := json.Marshal(inputValue{
			BatchID: b.id, SendHash: hashes[i], Sender: sender,
			InputData: in.inputData, Receipt: in.leaf, ReturnData: in.result.ReturnData,
		})
		if err != nil {
			return err
		}
		put(ikey(pfxInput, be64(g)), val)
		if err := putFirst(ikey(pfxSendHash, hashes[i][:]), be64(g)); err != nil {
			return err
		}
		put(ikey(pfxKind, in.inputData[:1], be64(g)), nil)
		put(ikey(pfxSenderIdx, sender[:], be64(g)), nil)
		if in.receipt.ContractID != (types.Hash{}) {
			put(ikey(pfxContract, in.receipt.ContractID[:], be64(g)), nil)
		}
		for j, enc := range in.events {
			put(ikey(pfxEvent, be64(g), be32(uint32(j))), enc)
			if c := in.result.Events[j].ContractID; c != (types.Hash{}) {
				put(ikey(pfxEventCtr, c[:], be64(g), be32(uint32(j))), nil)
			}
		}
		for j, enc := range in.outbox {
			jb := be32(uint32(j))
			put(ikey(pfxOutbox, be64(g), jb), enc)
			id := codec.OutboxID(b.domainID, b.id, g, uint32(j))
			put(ikey(pfxOutboxID, id[:]), append(be64(g), jb...))
			if w, ok := in.result.Outbox[j].Target.(codec.L1Withdrawal); ok {
				put(ikey(pfxOutboxTo, w.RecipientL1[:], be64(g), jb), nil)
			}
		}
		if err := x.deployKeys(put, putFirst, in, sender); err != nil {
			return err
		}
	}

	bv, err := json.Marshal(batchValue{
		FirstInputSeq: b.want.firstInputSeq, LastInputSeq: b.want.lastInputSeq,
		PreStateRoot: b.preStateRoot, PostStateRoot: b.want.postStateRoot,
		ReceiptRoot: b.want.receiptRoot, OutboxRoot: b.want.outboxRoot,
		DAHash: b.want.daHash, Inputs: gs,
	})
	if err != nil {
		return err
	}
	put(ikey(pfxBatch, be64(b.id)), bv)
	put(ikey(pfxDAHash, b.want.daHash[:]), be64(b.id))
	mfKey := ikey(pfxManifest, be64(b.id))
	mf, err := json.Marshal(manifestValue{DAHash: b.want.daHash, ReceiptRoot: b.want.receiptRoot, Accepted: accepted, Height: b.in.height, Momentum: b.in.hash, Keys: keys})
	if err != nil {
		return err
	}
	batch.Put(mfKey, mf)

	top := b.id
	if m, ok, err := v.marker(); err != nil {
		return err
	} else if ok && m > top {
		top = m
	}
	batch.Put([]byte(keyMarker), be64(top))
	batch.Put([]byte(keyMetaSchema), be64(indexSchema))
	return x.db.Write(&batch, syncWrite)
}

// deployKeys adds the keys of a successful call to WASM_DEPLOYER: a
// chunked call's payload, and the deploy, deployer, owner-set and code
// keys of its op.
func (x *Index) deployKeys(put func(k, v []byte), putFirst func(k, v []byte) error, in batchInput, sender types.Address) error {
	if in.receipt.Status != codec.StatusSuccess {
		return nil
	}
	dec, err := codec.DecodeInput(in.inputData, in.cfg)
	if err != nil {
		return nil
	}
	var payload []byte
	chunked := false
	switch a := dec.Args.(type) {
	case codec.CallL2Args:
		if a.TargetContract != codec.WasmDeployer {
			return nil
		}
		payload = a.Payload
	case codec.ChunkedInputFinalizeArgs:
		if a.TargetContract != codec.WasmDeployer {
			return nil
		}
		payload, chunked = in.chunk, true
	default:
		return nil
	}
	call, err := codec.DecodeDeployerCall(payload)
	if err != nil {
		return nil
	}
	if chunked {
		put(ikey(pfxChunk, be64(in.gidx)), payload)
	}
	id := in.receipt.ContractID
	switch call.Op {
	case codec.DeployerDeploy:
		if err := putFirst(ikey(pfxDeploy, id[:]), be64(in.gidx)); err != nil {
			return err
		}
		put(ikey(pfxDeployer, sender[:], be64(in.gidx)), id[:])
		put(ikey(pfxOwnerSet, id[:], be64(in.gidx)), nil)
		code := types.NewHash(call.Bytecode)
		put(ikey(pfxCodeHash, code[:], be64(in.gidx)), nil)
	case codec.DeployerUpgrade:
		code := types.NewHash(call.Bytecode)
		put(ikey(pfxCodeHash, code[:], be64(in.gidx)), nil)
	case codec.DeployerTransferOwnership:
		put(ikey(pfxOwnerSet, id[:], be64(in.gidx)), nil)
	}
	return nil
}

// sender returns the L1 sender of send h once inputData, the input
// data of a record that names h, is bound to it. The index keeps, until
// takeBack, h's sender and the hash of the input data the sender source
// last bound to h. Input data with that hash is not read again. Any
// other input data, or a kept value that holds a sender alone, is
// bound by the sender source, and a successful bind replaces the kept
// value.
func (x *Index) sender(ctx context.Context, domainID uint32, h types.Hash, inputData []byte, cfg codec.RuntimeConfig, confirmed uint64) (types.Address, error) {
	key := ikey(pfxSender, h[:])
	inputHash := types.NewHash(inputData)
	b, ok, err := x.live().get(key)
	if err != nil {
		return types.Address{}, err
	}
	if ok {
		switch len(b) {
		case types.AddressSize + types.HashSize:
			if bytes.Equal(b[types.AddressSize:], inputHash[:]) {
				a, err := types.BytesToAddress(b[:types.AddressSize])
				if err != nil {
					return types.Address{}, damaged(key, err)
				}
				return a, nil
			}
		case types.AddressSize:
		default:
			return types.Address{}, damaged(key, fmt.Errorf("value is %d bytes, not %d or %d", len(b), types.AddressSize, types.AddressSize+types.HashSize))
		}
	}
	// Cancelling rctx when the deadline passes stops an abandoned bind
	// before its next node read.
	rctx, cancel := context.WithTimeout(ctx, x.timeout)
	defer cancel()
	addr, err := withDeadline(rctx, x.timeout, func() (types.Address, error) {
		return x.senders.Sender(rctx, domainID, h, inputData, cfg, confirmed)
	})
	if err != nil {
		return types.Address{}, err
	}
	if err := x.db.Put(key, append(append([]byte(nil), addr[:]...), inputHash[:]...), &opt.WriteOptions{Sync: false}); err != nil {
		return types.Address{}, err
	}
	return addr, nil
}

// accept marks batch id's manifest accepted in the chain of momentum in.
func (x *Index) accept(id uint64, in momentumRef) error {
	mf, ok, err := x.live().manifestAt(id)
	if err != nil || !ok || mf.Accepted {
		return err
	}
	return x.mark(id, mf, true, in)
}

// mark writes mf, batch id's manifest, with the momentum in that the batch
// was last checked against.
func (x *Index) mark(id uint64, mf manifestValue, accepted bool, in momentumRef) error {
	if mf.Accepted == accepted && mf.Height == in.height && mf.Momentum == in.hash {
		return nil
	}
	mf.Accepted, mf.Height, mf.Momentum = accepted, in.height, in.hash
	b, err := json.Marshal(mf)
	if err != nil {
		return err
	}
	return x.db.Put(ikey(pfxManifest, be64(id)), b, syncWrite)
}

// finalize deletes batch id's manifest and raises the finalized
// marker to id; the batch's entries stay.
func (x *Index) finalize(id uint64) error {
	f, hasF, err := x.live().finalized()
	if err != nil {
		return err
	}
	if hasF && f > id {
		id = f
	}
	var batch leveldb.Batch
	batch.Delete(ikey(pfxManifest, be64(id)))
	batch.Put([]byte(keyFinalized), be64(id))
	return x.db.Write(&batch, syncWrite)
}

// retract deletes the keys and manifests of batch id and every indexed
// batch above it, and sets the marker below id.
func (x *Index) retract(id uint64) error {
	v := x.live()
	if f, hasF, err := v.finalized(); err != nil {
		return err
	} else if hasF && id <= f {
		return fmt.Errorf("batch %d is finalized in the index: %w", id, errIndexConflict)
	}
	t, ok, err := v.marker()
	if err != nil {
		return err
	}
	if !ok || id > t {
		return nil
	}
	var batch leveldb.Batch
	for k := id; k <= t; k++ {
		mf, has, err := v.manifestAt(k)
		if err != nil {
			return err
		}
		if !has {
			continue
		}
		for _, key := range mf.Keys {
			batch.Delete(key)
		}
		batch.Delete(ikey(pfxManifest, be64(k)))
	}
	if id == 0 {
		batch.Delete([]byte(keyMarker))
	} else {
		batch.Put([]byte(keyMarker), be64(id-1))
	}
	return x.db.Write(&batch, syncWrite)
}

// takeBack deletes batch id and every indexed batch above it, except
// those the index holds as finalized, and every kept sender: the input
// a send made can be another one on another chain. The senders go first,
// and the momentum they were read at last of them: while that or a
// manifest names the replaced momentum, a boot after a crash begins again.
func (x *Index) takeBack(id uint64) error {
	f, hasF, err := x.live().finalized()
	if err != nil {
		return err
	}
	if hasF && id <= f {
		id = f + 1
	}
	it := x.db.NewIterator(util.BytesPrefix([]byte(pfxSender)), nil)
	defer it.Release()
	var batch leveldb.Batch
	for it.Next() {
		batch.Delete(it.Key())
		if batch.Len() == 1<<12 {
			if err := x.db.Write(&batch, syncWrite); err != nil {
				return err
			}
			batch.Reset()
		}
	}
	if err := it.Error(); lerrors.IsCorrupted(err) {
		return damaged([]byte(pfxSender), err)
	} else if err != nil {
		return err
	}
	batch.Delete([]byte(keyMetaSenders))
	if err := x.db.Write(&batch, syncWrite); err != nil {
		return err
	}
	return x.retract(id)
}

// takeBackAbove takes back every batch from the first above the finalized
// one that was checked against a momentum above height h, and every kept
// sender when one was read above h.
func (x *Index) takeBackAbove(h uint64) error {
	v := x.live()
	id := uint64(0)
	if f, hasF, err := v.finalized(); err != nil {
		return err
	} else if hasF {
		id = f + 1
	}
	m, ok, err := v.marker()
	if err != nil {
		return err
	}
	above := false
	if ok && id <= m {
		heads, err := manifestHeads(v, id, m)
		if err != nil {
			return err
		}
		for _, mh := range heads {
			if above = mh.Height > h; above {
				break
			}
			id++
		}
	}
	senders, err := v.sendersRead()
	if err != nil || !above && senders.height <= h {
		return err
	}
	return x.takeBack(id)
}

// manifestHead is the part of a manifest the boot walk reads.
type manifestHead struct {
	DAHash      types.Hash
	ReceiptRoot types.Hash
	Accepted    bool
	Height      uint64
	Momentum    types.Hash
}

// replacedHead returns the index of the first of heads that was checked
// against a momentum the chain no longer has, or len(heads). As in
// Chain.takeBack, while the chain has the momentum of an accepted batch,
// the accepted ones below it are of this chain too, and the same holds for
// the pending ones.
func replacedHead(ctx context.Context, s Settlement, timeout time.Duration, heads []manifestHead) (int, error) {
	var accepted, pending []int
	for i, m := range heads {
		if m.Accepted {
			accepted = append(accepted, i)
		} else {
			pending = append(pending, i)
		}
	}
	for _, known := range [][]int{accepted, pending} {
		n, err := firstNotHeld(0, len(known), func(i int) (bool, error) {
			m := heads[known[i]]
			return inChain(ctx, s, timeout, momentumRef{height: m.Height, hash: m.Momentum})
		})
		if err != nil {
			return 0, err
		}
		if n < len(known) {
			return known[n], nil
		}
	}
	return len(heads), nil
}

// reconcileIndex checks the manifests above the index's finalized
// batch against Settlement at the confirmed height and the executor's
// batch records, and the finalized batch against its Settlement entry
// when that is visible. It keeps the manifests that still match and
// retracts from the first one that does not. It returns the batch at
// which an accepted manifest's entry changed, or nil.
//
// A reorg can have replaced momenta while the gateway was stopped. Then it
// first takes back every batch from the first that was checked against a
// replaced one, accepted ones included, and every kept sender. It does the
// same from the first batch whose momentum an earlier build did not write,
// and the polls check those again. When the
// confirmed height is below the highest momentum the index names, it
// leaves the index as it is. The first poll then waits until the node can
// say whether the chain has that momentum, and takes back everything above
// the finalized batch if it does not.
func reconcileIndex(ctx context.Context, x *Index, domainID uint32, start *BatchHead, s Settlement, src Source, timeout time.Duration, logf func(format string, args ...any)) (*uint64, error) {
	v := x.live()
	m, ok, err := v.marker()
	if err != nil {
		return nil, err
	}
	if ok {
		got, has, err := v.getU64([]byte(keyMetaSchema))
		if err != nil {
			return nil, err
		}
		switch {
		case !has:
			return nil, fmt.Errorf("%w: the index schema is missing; this build uses %d", errIndexDamaged, indexSchema)
		case got != indexSchema:
			return nil, fmt.Errorf("%w: the index schema is %d; this build uses %d", errIndexDamaged, got, indexSchema)
		}
	}
	f, hasF, err := v.finalized()
	if err != nil {
		return nil, err
	}
	if start != nil {
		switch {
		case !ok:
			return nil, fmt.Errorf("%w: the index holds no batch, but the snapshot holds batch %d", errIndexDamaged, start.BatchID)
		case m < start.BatchID:
			return nil, fmt.Errorf("%w: the index ends at batch %d, below the snapshot's batch %d", errIndexDamaged, m, start.BatchID)
		case !hasF || f < start.BatchID:
			fs := "none"
			if hasF {
				fs = fmt.Sprint(f)
			}
			return nil, fmt.Errorf("%w: the index's finalized batch is %s, below the snapshot's batch %d", errIndexDamaged, fs, start.BatchID)
		}
	}
	first := uint64(0)
	if hasF {
		first = f + 1
	}

	var heads []manifestHead
	if ok && first <= m {
		heads, err = manifestHeads(v, first, m)
		if err != nil {
			return nil, err
		}
	}
	senders, err := v.sendersRead()
	if err != nil {
		return nil, err
	}
	// An earlier build wrote no momentum, so nothing tells whether a reorg
	// has replaced what it checked.
	for i, mh := range heads {
		if mh.Height > 0 {
			continue
		}
		id := first + uint64(i)
		logf("gateway: domain %d: index: an earlier build checked batch %d; it and every indexed batch above it are checked again", domainID, id)
		if err := x.takeBack(id); err != nil {
			return nil, fmt.Errorf("gateway: domain %d: index: %w", domainID, err)
		}
		heads, senders = heads[:i], momentumRef{}
		break
	}
	if !hasF && len(heads) == 0 && senders.height == 0 {
		return nil, nil
	}

	h, err := withDeadline(ctx, timeout, s.ConfirmedHeight)
	if err != nil {
		return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
	}
	view, err := withDeadline(ctx, timeout, func() (SettlementView, error) { return s.At(h) })
	if err != nil {
		return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
	}
	tv := timedView{ctx: ctx, timeout: timeout, view: view}

	x.read = senders
	for _, mh := range heads {
		if mh.Height > x.read.height {
			x.read = momentumRef{height: mh.Height, hash: mh.Momentum}
		}
	}
	behind := x.read.height > h
	if !behind {
		k, err := replacedHead(ctx, s, timeout, heads)
		if err != nil {
			return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
		}
		if k < len(heads) {
			id := first + uint64(k)
			logf("gateway: WARN: domain %d: a reorg deeper than confirmationDepth replaced the momentum %s at height %d while the gateway was stopped; batch %d and every indexed batch above it removed", domainID, heads[k].Momentum, heads[k].Height, id)
			if err := x.takeBack(id); err != nil {
				return nil, fmt.Errorf("gateway: domain %d: index: %w", domainID, err)
			}
			heads = heads[:k]
		} else if senders.height > 0 {
			held, err := inChain(ctx, s, timeout, senders)
			if err != nil {
				return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
			}
			if !held {
				// No batch rests on it, only senders do.
				if err := x.takeBack(first + uint64(len(heads))); err != nil {
					return nil, fmt.Errorf("gateway: domain %d: index: %w", domainID, err)
				}
			}
		}
		_, _, hash := view.Momentum()
		x.read = momentumRef{height: h, hash: hash}
	}

	if hasF {
		bv, has, err := v.batchAt(f)
		if err != nil {
			return nil, err
		}
		if !has {
			return nil, fmt.Errorf("%w: the finalized batch %d is not indexed", errIndexDamaged, f)
		}
		e, vis, err := tv.BatchEntry(domainID, f)
		if err != nil {
			return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
		}
		if vis && (e.DaHash != bv.DAHash || e.ReceiptRoot != bv.ReceiptRoot) {
			return nil, fmt.Errorf("%w: the finalized batch %d is daHash %s and receiptRoot %s in the index, but daHash %s and receiptRoot %s in Settlement", errIndexDamaged, f, bv.DAHash, bv.ReceiptRoot, e.DaHash, e.ReceiptRoot)
		}
	}

	if behind {
		return nil, nil
	}
	retractFrom := func(k uint64, reason string) (*uint64, error) {
		if err := x.retract(k); err != nil {
			return nil, fmt.Errorf("gateway: domain %d: index: %w", domainID, err)
		}
		logf("gateway: domain %d: index: batch %d and every indexed batch above it removed at boot (%s)", domainID, k, reason)
		return nil, nil
	}
	for i, mh := range heads {
		k := first + uint64(i)
		e, vis, err := tv.BatchEntry(domainID, k)
		if err != nil {
			return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
		}
		switch {
		case vis && e.DaHash == mh.DAHash && e.ReceiptRoot == mh.ReceiptRoot:
			continue
		case vis && mh.Accepted:
			return &k, nil
		case vis:
			return retractFrom(k, fmt.Sprintf("Settlement accepted daHash %s, receiptRoot %s for it", e.DaHash, e.ReceiptRoot))
		case mh.Accepted:
			continue
		}
		rec, has, err := src.Record(k)
		if err != nil {
			return nil, nil
		}
		if has && rec.DAHash == mh.DAHash {
			if cm, err := codec.DecodeBatchCommitment(rec.Commitment); err == nil && cm.ReceiptRoot == mh.ReceiptRoot {
				continue
			}
		}
		return retractFrom(k, "its batch record was removed or changed")
	}
	return nil, nil
}

// manifestHeads reads the manifests of batches first through last,
// which must run without a gap.
func manifestHeads(v *indexView, first, last uint64) ([]manifestHead, error) {
	prefix := []byte(pfxManifest)
	it := v.r.NewIterator(&util.Range{Start: ikey(pfxManifest, be64(first)), Limit: scanLimit(prefix, last)}, nil)
	defer it.Release()
	var heads []manifestHead
	next := first
	for it.Next() {
		key := it.Key()
		if len(key) != len(prefix)+8 || binary.BigEndian.Uint64(key[len(prefix):]) != next {
			break
		}
		var mh manifestHead
		if err := json.Unmarshal(it.Value(), &mh); err != nil {
			return nil, damaged(key, err)
		}
		heads = append(heads, mh)
		next++
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	if next != last+1 {
		return nil, fmt.Errorf("%w: batch %d has no manifest", errIndexDamaged, next)
	}
	return heads, nil
}

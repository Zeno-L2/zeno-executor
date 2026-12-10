// Package settlement reads the Settlement contract's storage from a znnd node and checks every
// value against the state root in a momentum header, so a node cannot feed the executor state
// the header does not commit to.
package settlement

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// Reader opens verified views of Settlement storage at confirmed heights.
type Reader struct {
	c     *znnd.Client
	sends sendCache
}

// NewReader returns a reader over c.
func NewReader(c *znnd.Client) *Reader {
	return &Reader{c: c}
}

// ErrStateNotRetained marks a proof read the node cannot serve because
// it no longer holds the state version at that height: its state tree
// is pruned. Replaying Settlement's history needs a node that keeps
// every version.
var ErrStateNotRetained = errors.New("the node no longer holds that state version; the gateway needs a znnd node that keeps every state-tree version (StateTreeArchive = true)")

// ErrNoStateRoot marks a momentum before the StateRootSpork: its
// header carries no state root, so no Settlement state can be proven
// at it, and no domain exists there.
var ErrNoStateRoot = errors.New("the momentum predates the StateRootSpork and carries no state root")

// nodeNoVersion is the text in go-zenon's answer to a proof request
// for a height its state tree no longer retains ("trie: no such
// version").
const nodeNoVersion = "no such version"

// halted marks a consistency fault: data the node returned contradicts the header, or fails to
// verify against it. The executor stops until an operator acts.
func halted(height uint64, format string, args ...any) error {
	return fmt.Errorf("%w: settlement at height %d: %s", recovery.ErrHalted, height, fmt.Sprintf(format, args...))
}

// ConfirmedHeight returns the node's frontier height minus confirmationDepth.
func (r *Reader) ConfirmedHeight(confirmationDepth uint64) (uint64, error) {
	frontier, err := r.c.FrontierHeight()
	if err != nil {
		return 0, err
	}
	if frontier <= confirmationDepth {
		return 0, fmt.Errorf("settlement: frontier height %d is not above confirmation depth %d", frontier, confirmationDepth)
	}
	return frontier - confirmationDepth, nil
}

// View is Settlement storage as of one momentum, verified against that momentum's state root.
type View struct {
	Height uint64

	c    *znnd.Client
	root types.Hash // the momentum header's StateRoot at Height
	time uint64     // the momentum's TimestampUnix
	hash types.Hash // the momentum's hash
}

// At returns the view at height. It fails when the momentum does not exist, does not hash to
// its own Hash, or predates the StateRootSpork, whose headers carry no state root.
func (r *Reader) At(height uint64) (*View, error) {
	ms, err := r.c.DetailedMomentumsByHeight(height, 1)
	if err != nil {
		return nil, err
	}
	m, err := checkedMomentum(ms, height)
	if err != nil {
		return nil, err
	}
	if m.Version < nom.StateRootMomentumVersion {
		return nil, fmt.Errorf("settlement: StateRootSpork is not active at height %d (momentum version %d): %w", height, m.Version, ErrNoStateRoot)
	}
	return &View{Height: height, c: r.c, root: m.StateRoot, time: m.TimestampUnix, hash: m.Hash}, nil
}

// Momentum returns the view's height, and its momentum's unix time
// and hash.
func (v *View) Momentum() (height, unixTime uint64, hash types.Hash) {
	return v.Height, v.time, v.hash
}

// CheckNode confirms the node serves usable state at the confirmed height: the StateRootSpork
// is active, the node's state root matches the header, and a proven read succeeds. It returns
// the first error unchanged.
func (r *Reader) CheckNode(confirmationDepth uint64) error {
	h, err := r.ConfirmedHeight(confirmationDepth)
	if err != nil {
		return err
	}
	v, err := r.At(h)
	if err != nil {
		return err
	}
	root, err := r.c.StateRoot(h)
	if err != nil {
		return err
	}
	if root != v.root {
		return fmt.Errorf("settlement: node state root %s at height %d differs from the header state root %s", root, h, v.root)
	}
	_, err = v.GlobalPauseState()
	return err
}

// pillarInfoVariableName is go-zenon's ABI variable name for a pillar record, which go-zenon
// does not export.
const pillarInfoVariableName = "pillarInfo"

// peripheryConfigKey and peripheryConfigVariableName are go-zenon's
// storage key and ABI variable name for the Periphery record, which
// go-zenon does not export.
var peripheryConfigKey = []byte{0x0D}

const peripheryConfigVariableName = "peripheryConfig"

// receivedInputCounterKey and receivedInputCounterVariableName are
// go-zenon's storage key and ABI variable name for the global
// received-input counter, which go-zenon does not export.
var receivedInputCounterKey = []byte{0x04}

const receivedInputCounterVariableName = "receivedInputCounter"

// chunkedInputRecordVariableName and chunkedInputChunkVariableName are
// go-zenon's ABI variable names for a chunked-input record and a chunk
// entry, which go-zenon does not export.
const (
	chunkedInputRecordVariableName = "chunkedInputRecord"
	chunkedInputChunkVariableName  = "chunkedInputChunk"
)

// read returns the proven value stored under key in Settlement storage, or nil when the key is
// proven absent.
func (v *View) read(key []byte) ([]byte, error) {
	return v.readAt(types.SettlementContract, key)
}

// readAt returns the proven value stored under key in contract's storage, or nil when the key
// is proven absent.
func (v *View) readAt(contract types.Address, key []byte) ([]byte, error) {
	raw := append(append(append([]byte{0x03}, contract.Bytes()...), 0x04), key...)
	p, err := v.c.Proof(v.Height, raw)
	if err != nil {
		if strings.Contains(err.Error(), nodeNoVersion) {
			return nil, fmt.Errorf("settlement: proof at height %d: %w: %w", v.Height, ErrStateNotRetained, err)
		}
		return nil, err
	}
	if p.Root != v.root {
		return nil, v.guard(halted(v.Height, "proof root %s differs from the header state root %s", p.Root, v.root))
	}
	path := trie.Path(types.NewHash(raw))
	var ok bool
	if len(p.Value) == 0 {
		ok, err = trie.VerifyAbsenceByPath(v.root, path, p.Proof)
	} else {
		ok, err = trie.VerifyProofByPath(v.root, path, p.Value, p.Proof)
	}
	if err != nil {
		return nil, v.guard(halted(v.Height, "proof verification failed: %v", err))
	}
	if !ok {
		return nil, v.guard(halted(v.Height, "proof does not verify against the header state root"))
	}
	if len(p.Value) == 0 {
		return nil, nil
	}
	return p.Value, nil
}

// guard returns err unchanged unless it wraps recovery.ErrHalted and
// the view knows its momentum's hash. Then it re-fetches the momentum
// at v.Height, and returns the plain error from Reader.unchanged when
// the node no longer serves that momentum, so endpoint skew is retried
// rather than halting the domain.
func (v *View) guard(err error) error {
	if err == nil || v.hash == (types.Hash{}) || !errors.Is(err, recovery.ErrHalted) {
		return err
	}
	if uerr := (&Reader{c: v.c}).unchanged(v.Height, v.hash); uerr != nil {
		return uerr
	}
	return err
}

// unpack decodes a proven value into out.
func (v *View) unpack(out any, name string, value []byte) error {
	if err := definition.ABISettlement.UnpackVariable(out, name, value); err != nil {
		return halted(v.Height, "proven %s value does not decode: %v", name, err)
	}
	return nil
}

// DomainRecord returns the domain's record, or false when the domain is not registered.
func (v *View) DomainRecord(domainID uint32) (*definition.DomainRecord, bool, error) {
	value, err := v.read((&definition.DomainRecordKey{DomainId: domainID}).Key())
	if err != nil || value == nil {
		return nil, false, err
	}
	rec := new(definition.DomainRecord)
	if err := v.unpack(rec, definition.DomainRecordVariableName, value); err != nil {
		return nil, false, err
	}
	rec.DomainId = domainID
	return rec, true, nil
}

// InputSequenceCursor returns the domain's cursor, all zero when the domain has none.
func (v *View) InputSequenceCursor(domainID uint32) (*definition.InputSequenceCursor, error) {
	value, err := v.read(definition.InputSequenceCursorKey(domainID))
	if err != nil {
		return nil, err
	}
	cur := &definition.InputSequenceCursor{DomainId: domainID}
	if value == nil {
		return cur, nil
	}
	if err := v.unpack(cur, definition.InputSequenceCursorVariableName, value); err != nil {
		return nil, err
	}
	cur.DomainId = domainID
	return cur, nil
}

// ReleaseQueueMeta returns the domain's release queue cursors, both
// zero when the domain has no queue.
func (v *View) ReleaseQueueMeta(domainID uint32) (*definition.ReleaseQueueMeta, error) {
	value, err := v.read(definition.ReleaseQueueMetaKey(domainID))
	if err != nil {
		return nil, err
	}
	m := &definition.ReleaseQueueMeta{DomainId: domainID}
	if value == nil {
		return m, nil
	}
	if err := v.unpack(m, definition.ReleaseQueueMetaVariableName, value); err != nil {
		return nil, err
	}
	m.DomainId = domainID
	return m, nil
}

// BatchEntry returns the domain's batch entry, or false when no such batch was accepted.
func (v *View) BatchEntry(domainID uint32, batchID uint64) (*definition.BatchEntry, bool, error) {
	value, err := v.read((&definition.BatchEntryKey{DomainId: domainID, BatchId: batchID}).Key())
	if err != nil || value == nil {
		return nil, false, err
	}
	e := new(definition.BatchEntry)
	if err := v.unpack(e, definition.BatchEntryVariableName, value); err != nil {
		return nil, false, err
	}
	e.DomainId = domainID
	e.BatchId = batchID
	return e, true, nil
}

// DomainInputCounter returns how many inputs the domain has received.
func (v *View) DomainInputCounter(domainID uint32) (uint64, error) {
	value, err := v.read(definition.DomainInputCounterKey(domainID))
	if err != nil || value == nil {
		return 0, err
	}
	c := new(definition.DomainInputCounter)
	if err := v.unpack(c, definition.DomainInputCounterVariableName, value); err != nil {
		return 0, err
	}
	return c.Count, nil
}

// ChunkedInputRecord returns the chunked-input record stored under
// (domainID, caller, payloadHash), or false when none is. It does not
// judge expiry.
func (v *View) ChunkedInputRecord(domainID uint32, caller types.Address, payloadHash types.Hash) (*definition.ChunkedInputRecord, bool, error) {
	key := definition.ChunkedInputRecordKey{DomainId: domainID, Caller: caller, PayloadHash: payloadHash}
	value, err := v.read(key.Key())
	if err != nil || value == nil {
		return nil, false, err
	}
	rec := new(definition.ChunkedInputRecord)
	if err := v.unpack(rec, chunkedInputRecordVariableName, value); err != nil {
		return nil, false, err
	}
	rec.ChunkedInputRecordKey = key
	return rec, true, nil
}

// ChunkedInputChunk returns the ChunkHash stored under key, or false
// when none is.
func (v *View) ChunkedInputChunk(key definition.ChunkedInputChunkKey) (types.Hash, bool, error) {
	value, err := v.read(key.Key())
	if err != nil || value == nil {
		return types.Hash{}, false, err
	}
	c := new(definition.ChunkedInputChunk)
	if err := v.unpack(c, chunkedInputChunkVariableName, value); err != nil {
		return types.Hash{}, false, err
	}
	return c.ChunkHash, true, nil
}

// InputChainHead returns the domain's input chain value after its last
// admitted input, the zero hash before the first. Settlement never
// deletes it.
func (v *View) InputChainHead(domainID uint32) (types.Hash, error) {
	value, err := v.read(definition.InputChainHeadKey(domainID))
	if err != nil || value == nil {
		return types.Hash{}, err
	}
	h := new(definition.InputChainHead)
	if err := v.unpack(h, definition.InputChainHeadVariableName, value); err != nil {
		return types.Hash{}, err
	}
	return h.Value, nil
}

// ReceivedInputCounter returns how many inputs Settlement has admitted
// across every domain: the next global input index.
func (v *View) ReceivedInputCounter() (uint64, error) {
	value, err := v.read(receivedInputCounterKey)
	if err != nil || value == nil {
		return 0, err
	}
	c := new(definition.ReceivedInputCounter)
	if err := v.unpack(c, receivedInputCounterVariableName, value); err != nil {
		return 0, err
	}
	return c.Count, nil
}

// DomainInputOrdinal returns the domain's input at ordinal, or false when it is absent.
func (v *View) DomainInputOrdinal(domainID uint32, ordinal uint64) (*definition.DomainInputOrdinal, bool, error) {
	value, err := v.read(definition.DomainInputOrdinalKey(domainID, ordinal))
	if err != nil || value == nil {
		return nil, false, err
	}
	o := new(definition.DomainInputOrdinal)
	if err := v.unpack(o, definition.DomainInputOrdinalVariableName, value); err != nil {
		return nil, false, err
	}
	o.DomainId = domainID
	o.Ordinal = ordinal
	return o, true, nil
}

// AssetConfig returns the domain's config for the asset, or false when none is set.
func (v *View) AssetConfig(domainID uint32, assetID types.Hash) (*definition.AssetConfig, bool, error) {
	value, err := v.read(definition.AssetConfigKey(domainID, assetID))
	if err != nil || value == nil {
		return nil, false, err
	}
	c := new(definition.AssetConfig)
	if err := v.unpack(c, definition.AssetConfigVariableName, value); err != nil {
		return nil, false, err
	}
	c.DomainId = domainID
	c.AssetId = assetID
	return c, true, nil
}

func (v *View) pauseState(key []byte) (definition.PauseState, error) {
	value, err := v.read(key)
	if err != nil || value == nil {
		return definition.PauseState{}, err
	}
	var p definition.PauseState
	if err := v.unpack(&p, definition.PauseStateVariableName, value); err != nil {
		return definition.PauseState{}, err
	}
	return p, nil
}

// GlobalPauseState returns the network-wide pause flags.
func (v *View) GlobalPauseState() (definition.PauseState, error) {
	return v.pauseState(definition.GlobalPauseStateKey())
}

// DomainPauseState returns the domain's pause flags.
func (v *View) DomainPauseState(domainID uint32) (definition.PauseState, error) {
	return v.pauseState(definition.DomainPauseStateKey(domainID))
}

// ExecutorSetMember returns the executor-set member registered for the pillar, or false.
func (v *View) ExecutorSetMember(pillarName string) (*definition.ExecutorSetMember, bool, error) {
	value, err := v.read(definition.ExecutorSetMemberKey(pillarName))
	if err != nil || value == nil {
		return nil, false, err
	}
	m := new(definition.ExecutorSetMember)
	if err := v.unpack(m, definition.ExecutorSetMemberVariableName, value); err != nil {
		return nil, false, err
	}
	return m, true, nil
}

// PeripheryConfig returns the network-wide Periphery record, or false
// when none is stored.
func (v *View) PeripheryConfig() (*definition.PeripheryConfig, bool, error) {
	value, err := v.read(peripheryConfigKey)
	if err != nil || value == nil {
		return nil, false, err
	}
	c := new(definition.PeripheryConfig)
	if err := v.unpack(c, peripheryConfigVariableName, value); err != nil {
		return nil, false, err
	}
	return c, true, nil
}

// PillarActive reports whether the pillar is registered and not revoked, from the Pillar
// contract's storage. A value that does not decode is an error wrapping recovery.ErrHalted.
func (v *View) PillarActive(name string) (bool, error) {
	value, err := v.readAt(types.PillarContract, definition.GetPillarInfoKey(name))
	if err != nil || value == nil {
		return false, err
	}
	p := new(definition.PillarInfo)
	if err := definition.ABIPillars.UnpackVariable(p, pillarInfoVariableName, value); err != nil {
		return false, halted(v.Height, "proven %s value does not decode: %v", pillarInfoVariableName, err)
	}
	return p.IsActive(), nil
}

// OutboxProcessed reports whether the outbox message was relayed. Settlement stores the single
// byte 0x01 for a processed id, so the value is not ABI-decoded.
func (v *View) OutboxProcessed(outboxID types.Hash) (bool, error) {
	value, err := v.read(definition.ProcessedOutboxKey(outboxID))
	if err != nil || value == nil {
		return false, err
	}
	if !bytes.Equal(value, []byte{0x01}) {
		return false, halted(v.Height, "processed-outbox value %x is not 0x01", value)
	}
	return true, nil
}

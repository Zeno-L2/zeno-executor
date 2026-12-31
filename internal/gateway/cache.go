package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// snapshotExt is the extension state.SaveSnapshot gives a snapshot
// file.
const snapshotExt = ".snap"

// cachePaths are one domain's gateway cache paths under storagePath.
type cachePaths struct {
	snapshots, index string
}

// cachePathsFor returns the cache paths for domainID under
// storagePath, creating nothing.
func cachePathsFor(storagePath string, domainID uint32) cachePaths {
	root := filepath.Join(storagePath, strconv.FormatUint(uint64(domainID), 10))
	return cachePaths{
		snapshots: filepath.Join(root, "snapshots"),
		index:     filepath.Join(root, "index"),
	}
}

// bootRecord reads the domain record at the confirmed height; nil when
// it is not visible there. Each read fails after timeout or when ctx
// ends.
func bootRecord(ctx context.Context, s Settlement, domainID uint32, timeout time.Duration) (*definition.DomainRecord, error) {
	h, err := withDeadline(ctx, timeout, s.ConfirmedHeight)
	if err != nil {
		return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
	}
	view, err := withDeadline(ctx, timeout, func() (SettlementView, error) { return s.At(h) })
	if err != nil {
		return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
	}
	tv := timedView{ctx: ctx, timeout: timeout, view: view}
	rec, ok, err := tv.DomainRecord(domainID)
	if err != nil {
		return nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
	}
	if !ok {
		return nil, nil
	}
	return rec, nil
}

// OpenChain boots one domain's engine. It opens the gateway's finalized
// state from its newest snapshot, checked against Settlement, or from
// genesis, opens and reconciles the domain's index, and discards the
// domain's cache when the snapshot or the index cannot be trusted. Its
// Settlement reads end when ctx does. When the read of the domain
// record fails, it returns a chain whose first Poll finishes the boot,
// once the read succeeds, if a snapshot exists, and otherwise a chain
// at genesis with no runtimeConfig. Neither deletes the cache.
func OpenChain(ctx context.Context, storagePath string, d DomainConfig, s Settlement, senders SenderSource, logf func(format string, args ...any)) (*Chain, error) {
	switch d.Source {
	case "LOCAL":
		if sameTree(storagePath, d.ExecutorStoragePath) {
			return nil, fmt.Errorf("gateway: domain %d: storagePath %q and executorStoragePath %q overlap", d.DomainID, storagePath, d.ExecutorStoragePath)
		}
	case "REMOTE":
	default:
		return nil, fmt.Errorf("gateway: domain %d: source %q is not LOCAL or REMOTE", d.DomainID, d.Source)
	}
	var src Source
	if d.Source == "REMOTE" {
		rs, err := NewRemoteSource(storagePath, d.DomainID, d.Upstreams, logf)
		if err != nil {
			return nil, err
		}
		src = rs
	} else {
		src = NewLocalSource(d.ExecutorStoragePath, d.DomainID)
	}
	rec, err := bootRecord(ctx, s, d.DomainID, readTimeout)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		logf("gateway: domain %d: the domain record could not be read at boot; each poll retries it", d.DomainID)
		if hasSnapshotFile(cachePathsFor(storagePath, d.DomainID).snapshots) {
			// The snapshot cannot be checked against an unread tag and
			// the cache stays as it is: Poll retries the read and then
			// opens the cache.
			return deferredChain(storagePath, d, s, src, senders, logf), nil
		}
		// With no snapshot the domain starts at genesis, and the first
		// Poll that reads the record sets its runtimeConfig.
		rec = nil
	}
	return openChainWith(ctx, storagePath, d, s, src, senders, rec, logf)
}

// hasSnapshotFile reports whether dir holds a snapshot file name. It
// opens no file.
func hasSnapshotFile(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), snapshotExt) {
			return true
		}
	}
	return false
}

// deferredChain returns a chain that holds no cache and serves nothing
// until its first Poll reads the domain record and finishes the boot.
func deferredChain(storagePath string, d DomainConfig, s Settlement, src Source, senders SenderSource, logf func(format string, args ...any)) *Chain {
	c := NewChain(ChainConfig{
		DomainID:   d.DomainID,
		Source:     src,
		Settlement: s,
		Final:      state.OpenEmpty(),
		Snapshots:  cachePathsFor(storagePath, d.DomainID).snapshots,
		Logf:       logf,
	})
	c.boot = func(ctx context.Context) error {
		rec, err := bootRecord(ctx, s, d.DomainID, readTimeout)
		if err != nil {
			return err
		}
		nc, err := openChainWith(ctx, storagePath, d, s, src, senders, rec, logf)
		if err != nil {
			return err
		}
		_ = c.cfg.Final.Close()
		c.cfg.Final, c.cfg.Start, c.cfg.RuntimeConfig = nc.cfg.Final, nc.cfg.Start, nc.cfg.RuntimeConfig
		c.mu.Lock()
		c.cfg.Index = nc.cfg.Index
		c.finalized, c.finalVersion, c.current = nc.finalized, nc.finalVersion, nc.current
		c.status, c.inconsistentAt = nc.status, nc.inconsistentAt
		c.mu.Unlock()
		c.boot = nil
		return nil
	}
	return c
}

// openChainWith finishes OpenChain's boot over rec, the record read at
// boot; nil when it was not visible.
func openChainWith(ctx context.Context, storagePath string, d DomainConfig, s Settlement, src Source, senders SenderSource, rec *definition.DomainRecord, logf func(format string, args ...any)) (*Chain, error) {
	final, start, err := openFinal(ctx, storagePath, d.DomainID, s, rec, readTimeout, logf)
	if err != nil {
		return nil, err
	}
	var bad *uint64
	idx, err := openIndex(storagePath, d.DomainID, senders)
	if err == nil {
		bad, err = reconcileIndex(ctx, idx, d.DomainID, start, s, src, readTimeout, logf)
		if diskFailed(err) {
			err = diskErr(storagePath, d.DomainID, err)
		}
	}
	if err == nil && idx.marked() {
		// A domain that cannot be rebuilt still serves what its index holds.
		if aerr := requireArchive(ctx, s, d.DomainID, readTimeout); errors.Is(aerr, settlement.ErrStateNotRetained) {
			logf("gateway: WARN: domain %d: the index is damaged; the domain goes on over it, because a rebuild needs a znnd node that keeps every state-tree version (StateTreeArchive = true)", d.DomainID)
		} else {
			err = fmt.Errorf("%w: a poll of an earlier run met it", errIndexDamaged)
		}
	}
	if errors.Is(err, errIndexDamaged) {
		if idx != nil {
			_ = idx.Close()
		}
		_ = final.Close()
		final, start, idx, err = rebuildCache(ctx, storagePath, d.DomainID, s, rec, senders, err.Error(), logf)
		bad = nil
	}
	if err != nil {
		if idx != nil {
			_ = idx.Close()
		}
		if final != nil {
			_ = final.Close()
		}
		return nil, err
	}
	if start != nil {
		logf("gateway: domain %d: booted from the snapshot of finalized batch %d", d.DomainID, start.BatchID)
	} else {
		logf("gateway: domain %d: booted at genesis", d.DomainID)
	}
	var cur *codec.RuntimeConfig
	if rec != nil {
		if cfg, err := codec.DecodeRuntimeConfig(rec.RuntimeConfig); err != nil {
			logf("gateway: domain %d: the domain's runtimeConfig is refused: %v; the domain is INCONSISTENT once polled", d.DomainID, err)
		} else {
			cur = &cfg
			logf("gateway: domain %d: simulating under runtimeConfig %x", d.DomainID, rec.RuntimeConfig)
		}
	}
	c := NewChain(ChainConfig{
		DomainID:      d.DomainID,
		Source:        src,
		Settlement:    s,
		Final:         final,
		Start:         start,
		Snapshots:     cachePathsFor(storagePath, d.DomainID).snapshots,
		Index:         idx,
		RuntimeConfig: cur,
		Logf:          logf,
	})
	if bad != nil {
		c.markInconsistent(*bad, errors.New("the accepted Settlement entry differs from the batch the gateway indexed"))
	}
	return c, nil
}

// requireArchive checks, before a rebuild discards the domain's cache,
// that the node serves a Settlement proof at the height batch 0 was
// submitted at. A replay also reads chunked-input proofs below that
// height, so a node that passes can still fail a later read. It reads
// nothing old, and returns nil, when
// Settlement has accepted no batch of the domain at the confirmed
// height or does not show batch 0's entry there. It returns an error
// wrapping settlement.ErrStateNotRetained when the node pruned that
// height, and the read's own error when the read fails otherwise; the
// cache stays as it is either way. Each read fails after timeout or
// when ctx ends.
func requireArchive(ctx context.Context, s Settlement, domainID uint32, timeout time.Duration) error {
	fail := func(err error) error {
		return fmt.Errorf("gateway: domain %d: the cache is kept: the rebuild needs old Settlement state and the probe failed: %w", domainID, err)
	}
	h, err := withDeadline(ctx, timeout, s.ConfirmedHeight)
	if err != nil {
		return fail(err)
	}
	at := func(height uint64) (timedView, error) {
		v, err := withDeadline(ctx, timeout, func() (SettlementView, error) { return s.At(height) })
		return timedView{ctx: ctx, timeout: timeout, view: v}, err
	}
	v, err := at(h)
	if err != nil {
		return fail(err)
	}
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		return fail(err)
	}
	if cur.NextBatchId == 0 {
		return nil
	}
	e, ok, err := v.BatchEntry(domainID, 0)
	if err != nil {
		return fail(err)
	}
	if !ok || e.SubmittedAtHeight == 0 || e.SubmittedAtHeight >= h {
		return nil
	}
	old, err := at(e.SubmittedAtHeight)
	if err != nil {
		return fail(err)
	}
	if _, err := old.InputSequenceCursor(domainID); err != nil {
		return fail(err)
	}
	return nil
}

// rebuildCache discards the domain's cache for reason and opens an
// empty finalized state and index. A second index damage is an error,
// never another rebuild.
func rebuildCache(ctx context.Context, storagePath string, domainID uint32, s Settlement, rec *definition.DomainRecord, senders SenderSource, reason string, logf func(format string, args ...any)) (*state.Store, *BatchHead, *Index, error) {
	if err := requireArchive(ctx, s, domainID, readTimeout); err != nil {
		return nil, nil, nil, err
	}
	logf("gateway: domain %d: discarding the gateway cache (%s); rebuilding from batch 0", domainID, reason)
	if err := guardCache(filepath.Join(storagePath, strconv.FormatUint(uint64(domainID), 10))); err != nil {
		return nil, nil, nil, fmt.Errorf("gateway: domain %d: %w", domainID, err)
	}
	if err := discardCache(storagePath, domainID); err != nil {
		return nil, nil, nil, err
	}
	final, start, err := openFinal(ctx, storagePath, domainID, s, rec, readTimeout, logf)
	if err != nil {
		return nil, nil, nil, err
	}
	idx, err := openIndex(storagePath, domainID, senders)
	if err != nil {
		_ = final.Close()
		return nil, nil, nil, err
	}
	return final, start, idx, nil
}

// Close closes the domain's index, when it has one, and its finalized
// state. Call it once Poll has returned for good.
func (c *Chain) Close() error {
	var idxErr, finalErr error
	if c.cfg.Index != nil {
		if err := c.cfg.Index.Close(); err != nil {
			idxErr = fmt.Errorf("gateway: domain %d: close the index: %w", c.cfg.DomainID, err)
		}
	}
	if err := c.cfg.Final.Close(); err != nil {
		finalErr = fmt.Errorf("gateway: domain %d: close the finalized state: %w", c.cfg.DomainID, err)
	}
	return errors.Join(idxErr, finalErr)
}

// openSnapshot is state.OpenSnapshot. Tests set it to fail a read.
var openSnapshot = state.OpenSnapshot

// openFinal opens the finalized state for domainID and returns the
// batch it holds, nil at genesis. Each Settlement read it makes
// fails after timeout or when ctx ends. rec is the record OpenChain
// read, nil when it was not visible or the read failed; a snapshot is
// then discarded, because it has no tag to check against.
func openFinal(ctx context.Context, storagePath string, domainID uint32, s Settlement, rec *definition.DomainRecord, timeout time.Duration, logf func(format string, args ...any)) (*state.Store, *BatchHead, error) {
	p := cachePathsFor(storagePath, domainID)
	cacheRoot := filepath.Dir(p.snapshots)
	mkdirs := func() error {
		if err := guardCache(cacheRoot); err != nil {
			return fmt.Errorf("gateway: domain %d: %w", domainID, err)
		}
		for _, dir := range []string{p.snapshots} {
			if err := os.MkdirAll(dir, 0o700); err != nil {
				return fmt.Errorf("gateway: domain %d: %w", domainID, err)
			}
		}
		for _, dir := range []string{cacheRoot, p.snapshots} {
			if err := secureLeaf(dir, euid()); err != nil {
				return fmt.Errorf("gateway: domain %d: %w", domainID, err)
			}
		}
		return nil
	}
	discard := func(reason string) (*state.Store, *BatchHead, error) {
		if err := requireArchive(ctx, s, domainID, timeout); err != nil {
			return nil, nil, err
		}
		logf("gateway: domain %d: discarding the gateway cache (%s); rebuilding from batch 0", domainID, reason)
		if err := guardCache(cacheRoot); err != nil {
			return nil, nil, fmt.Errorf("gateway: domain %d: %w", domainID, err)
		}
		if err := discardCache(storagePath, domainID); err != nil {
			return nil, nil, err
		}
		if err := mkdirs(); err != nil {
			return nil, nil, err
		}
		return state.OpenEmpty(), nil, nil
	}

	if err := mkdirs(); err != nil {
		return nil, nil, err
	}
	infos, err := state.ListSnapshots(p.snapshots)
	if errors.Is(err, state.ErrSnapshotFormat) {
		return discard(err.Error())
	}
	if diskFailed(err) {
		return nil, nil, diskErr(storagePath, domainID, err)
	}
	if err != nil {
		return discard(fmt.Sprintf("the snapshot directory cannot be read: %v", err))
	}
	if len(infos) == 0 {
		return state.OpenEmpty(), nil, nil
	}
	info := infos[len(infos)-1]
	if len(info.Header.Meta) != 8 {
		return discard(fmt.Sprintf("snapshot %s carries no batch id", info.Name))
	}
	id := binary.BigEndian.Uint64(info.Header.Meta)

	if rec == nil {
		return discard("the domain record is not visible at boot")
	}
	h, err := withDeadline(ctx, timeout, s.ConfirmedHeight)
	if err != nil {
		return nil, nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
	}
	view, err := withDeadline(ctx, timeout, func() (SettlementView, error) { return s.At(h) })
	if err != nil {
		return nil, nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
	}
	tv := timedView{ctx: ctx, timeout: timeout, view: view}
	e, ok, err := tv.BatchEntry(domainID, id)
	if err != nil {
		return nil, nil, fmt.Errorf("gateway: domain %d: settlement: %w", domainID, err)
	}
	if !ok {
		return discard(fmt.Sprintf("batch %d's entry is not visible at height %d", id, h))
	}

	if err := guardCache(cacheRoot); err != nil {
		return nil, nil, fmt.Errorf("gateway: domain %d: %w", domainID, err)
	}
	store, err := openSnapshot(p.snapshots, info.Name, rec.StfSpecHash)
	if diskFailed(err) {
		return nil, nil, diskErr(storagePath, domainID, err)
	}
	if err != nil {
		return discard(err.Error())
	}
	root, err := store.Root()
	if err != nil {
		_ = store.Close()
		return nil, nil, fmt.Errorf("gateway: domain %d: %w", domainID, err)
	}
	if root != e.PostStateRoot {
		_ = store.Close()
		return discard(fmt.Sprintf("the snapshot's root %s is not batch %d's postStateRoot %s", root, id, e.PostStateRoot))
	}
	return store, &BatchHead{BatchID: id, LastInputSeq: e.LastInputSeq, PostStateRoot: e.PostStateRoot}, nil
}

// discardCache removes the domain's snapshots/ and index/ under
// storagePath, and nothing else: never storagePath, never the domain
// directory, and never a REMOTE gateway's bundles/ and receipts/.
func discardCache(storagePath string, domainID uint32) error {
	p := cachePathsFor(storagePath, domainID)
	for _, dir := range []string{p.snapshots, p.index} {
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("gateway: discard %s: %w", dir, err)
		}
	}
	return nil
}

// writeSnapshot saves final's leaf set to dir, tagged with head, and
// removes every other entry in dir.
func writeSnapshot(final *state.Store, dir string, head BatchHead, stfSpecHash types.Hash) error {
	if err := guardCache(filepath.Dir(dir)); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := secureLeaf(dir, euid()); err != nil {
		return err
	}
	name, err := final.SaveSnapshot(dir, state.SnapshotHeader{
		InputSeq:    head.LastInputSeq,
		STFSpecHash: stfSpecHash,
		Meta:        binary.BigEndian.AppendUint64(nil, head.BatchID),
	})
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.Name() == name+snapshotExt {
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

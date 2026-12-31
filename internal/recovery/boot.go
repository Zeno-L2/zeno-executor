package recovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// MaxConfirmationDepth is the largest ConfirmationDepth this package
// accepts. The recorded momentum window holds ConfirmationDepth+1
// entries and the continuity check reads that whole height range in
// one DetailedMomentumsByHeight call, which upstream serves up to 1024
// momenta (rpcMaxCountSize, internal/ledger/follower.go:18). The five
// entry points that take a Config (Boot, Commit, Rollback, Reconcile
// and ForkParent) each validate it against this bound, so the
// guarantee does not depend on the caller being runtime. The file
// readers and writers (ReadCursor, ReadMomentumWindow, PruneAbove,
// NewLayout, NewBundleStore) take no Config and have no depth to
// check.
const MaxConfirmationDepth = 1023

// ErrHalted marks a consistency fault: the executor stops and stays
// stopped until an operator acts. It is never auto-retried and never
// recovered from in-process, including by the bounded source retry,
// which returns a source error wrapping ErrHalted immediately rather
// than sleeping through its budget on a failure that cannot become
// transient.
var ErrHalted = errors.New("recovery: halted")

// ErrSourceUnavailable marks a momentum or anchor source that stayed unavailable through the
// bounded retry: read failures, or a node behind the recorded momentum window. No consistency
// fault was found; a later attempt resumes from the durable position.
var ErrSourceUnavailable = errors.New("recovery: source unavailable")

// ErrBundleMissing reports that no bundle is stored for a DAHash.
var ErrBundleMissing = errors.New("recovery: bundle missing")

// ErrBundleRead reports that the file system failed to read or stat a
// stored bundle. It is not a consistency fault: Boot and Reconcile
// return it unhalted, and a restart reads the bundle again.
var ErrBundleRead = errors.New("recovery: bundle read failed")

// Anchor is the most recent FINALIZED batch for a domain: the state
// root it committed and the last globalInputIndex it consumed.
type Anchor struct {
	PostStateRoot types.Hash
	LastInputSeq  uint64
}

// AnchorSource reads the recovery anchor from Settlement storage. ok ==
// false means no batch for the domain has ever been FINALIZED, in which
// case the anchor is genesis: the empty SMT with nothing consumed.
// "Nothing consumed" crosses this seam as ok == false and never as a
// sentinel sequence number: its on-chain representation is a Settlement
// concern. An implementation whose failure is permanent rather than
// transient wraps ErrHalted, which skips the bounded retry.
type AnchorSource interface {
	FinalizedAnchor(domainID uint32) (Anchor, bool, error)
}

// AcceptedSource reads Settlement's accepted batch entries for a
// domain: the observed nextBatchId and the entries for consecutive
// batchIds from from, each below it, at most 64. The list is empty
// only when from is at or above nextBatchId. An implementation whose
// failure is permanent wraps ErrHalted.
type AcceptedSource interface {
	AcceptedEntries(domainID uint32, from uint64) (uint64, []*definition.BatchEntry, error)
}

// RetryPolicy is the bounded-retry schedule for the two transient
// conditions the machine tolerates. A zero field takes its package
// default, so the zero RetryPolicy is the production schedule and a
// test can shrink the intervals it would otherwise sleep through. Both
// schedules shift how soon a fault is reported, never correctness,
// unlike ConfirmationDepth, which has no default at all.
type RetryPolicy struct {
	// AwaitDAAttempts/AwaitDAInterval re-check one bundle this process wrote itself, which is
	// not subject to network latency: a transient miss is a benign race with its own rename
	// completing, not a condition that benefits from waiting longer. Defaults: 5, 200ms.
	AwaitDAAttempts int
	AwaitDAInterval time.Duration
	// SourceAttempts/SourceInterval bound a znnd read failure and a
	// znnd that is behind the recorded momentum window. Defaults: 5,
	// 1s; exhaustion returns an error wrapping ErrSourceUnavailable.
	SourceAttempts int
	SourceInterval time.Duration
}

// WithDefaults returns p with every zero field replaced by its default.
func (p RetryPolicy) WithDefaults() RetryPolicy {
	if p.AwaitDAAttempts <= 0 {
		p.AwaitDAAttempts = 5
	}
	if p.AwaitDAInterval <= 0 {
		p.AwaitDAInterval = 200 * time.Millisecond
	}
	if p.SourceAttempts <= 0 {
		p.SourceAttempts = 5
	}
	if p.SourceInterval <= 0 {
		p.SourceInterval = time.Second
	}
	return p
}

// Config is everything the recovery machine reads and writes. Boot, Commit, Rollback,
// Reconcile and ForkParent each validate it before touching the tree: ConfirmationDepth must be
// in [1, MaxConfirmationDepth], and Domain, Momenta, Anchors, Accepted and Bundles must be
// non-nil for the entry points that use them.
type Config struct {
	Layout            Layout
	DomainID          uint32
	ExecutorID        string
	STFSpecHash       types.Hash
	ConfirmationDepth uint64
	Domain            domain.Domain
	Momenta           ledger.MomentumSource
	Anchors           AnchorSource
	Accepted          AcceptedSource
	Bundles           *BundleStore
	Retry             RetryPolicy
	// RollbackReorg holds the operator's -rollback-reorg hashes for
	// this domain. Boot rolls back to the fork parent only when the
	// cursor's MomentumHash is one of them and the node no longer holds
	// the cursor's momentum. Boot logs each other hash once and ignores
	// it.
	RollbackReorg []types.Hash
	// OnProgress, when set, is called while Commit writes a snapshot,
	// while Boot or a rollback loads one or removes the batch records
	// above its position, while Boot lists its directories, and while
	// Boot reads the batch records, reads the accepted entries of those
	// due for deletion, checks their bundles and deletes those of
	// finalized batches. A snapshot write or load calls it after each
	// step of the snapshot's encoding, and once more when a load
	// completes, with the snapshot header's InputSeq. A listing, the
	// removal above a position, the record read, the bundle check and
	// the deletion call it after each step of entries they list, read,
	// check or remove, and the accepted-entries read after each window
	// it reads. Boot's stale-file sweep and its removal of
	// records above the cursor pass the cursor's LastInputSeq, or 0
	// with no cursor; a rollback's removal passes the restored
	// position's; every later step passes the LastInputSeq of the
	// position Boot resumes from. Nothing calls it from a timer.
	OnProgress func(inputSeq uint64)
}

// progress returns a function that calls c.OnProgress(inputSeq), or
// nil when c.OnProgress is nil.
func (c Config) progress(inputSeq uint64) func() {
	if c.OnProgress == nil {
		return nil
	}
	return func() { c.OnProgress(inputSeq) }
}

const (
	needDomain = 1 << iota
	needMomenta
	needAnchors
	needBundles
	needAccepted
)

func (c Config) validate(need int) error {
	if c.ConfirmationDepth < 1 || c.ConfirmationDepth > MaxConfirmationDepth {
		return fmt.Errorf("recovery: ConfirmationDepth %d is outside [1, %d]", c.ConfirmationDepth, MaxConfirmationDepth)
	}
	if need&needDomain != 0 && c.Domain == nil {
		return errors.New("recovery: Config.Domain is nil")
	}
	if need&needMomenta != 0 && c.Momenta == nil {
		return errors.New("recovery: Config.Momenta is nil")
	}
	if need&needAnchors != 0 && c.Anchors == nil {
		return errors.New("recovery: Config.Anchors is nil")
	}
	if need&needBundles != 0 && c.Bundles == nil {
		return errors.New("recovery: Config.Bundles is nil")
	}
	if need&needAccepted != 0 && c.Accepted == nil {
		return errors.New("recovery: Config.Accepted is nil")
	}
	return nil
}

// Ready is the reconciled position the execution loop starts from.
type Ready struct {
	// Store is loaded from a snapshot, or empty and seeded with domain genesis.
	Store *state.Store
	// Position is where to resume; Fresh is true when nothing has been committed, in which case
	// Position is zero and reading starts at momentum height 1 with domain ordinal 0.
	Position Position
	Fresh    bool
	// Anchor is the finalized anchor this boot read; HaveAnchor is false when no batch for the
	// domain has ever been finalized. The loop keeps both for the life
	// of the run, to check its re-derived root at the anchor's index.
	Anchor     Anchor
	HaveAnchor bool
	// VerifyAnchor is set when Anchor lies ahead of Position: the loop must compare its
	// re-derived root against Anchor.PostStateRoot at exactly Anchor.LastInputSeq before going
	// past it.
	VerifyAnchor bool
	// Unfinalized holds the batch records above Anchor, or every record
	// when HaveAnchor is false, ascending by BatchID: the records Boot
	// read in its one pass over batches/. Pass it to Unfinalized.
	Unfinalized []BatchRecord
	// Recut is set when boot found recut.json: a commit that replaced
	// batch records and that the run has not reported yet. RecutFrom
	// is the lowest batch id that commit replaced.
	Recut     bool
	RecutFrom uint64
	// FirstRecord is the lowest id among the batch records below the
	// position's NextBatchID that boot keeps, valid when HaveRecords
	// is set.
	FirstRecord uint64
	HaveRecords bool
}

func halted(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrHalted, fmt.Sprintf(format, args...))
}

// asHalt makes err wrap ErrHalted unless it already does, or unless
// it wraps ErrSourceUnavailable or ErrBundleRead, which it returns
// unchanged: neither is a consistency fault.
func asHalt(err error) error {
	if err == nil || errors.Is(err, ErrHalted) || errors.Is(err, ErrSourceUnavailable) || errors.Is(err, ErrBundleRead) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrHalted, err)
}

// tmpPrefix starts the name of the temporary file writeFileAtomic
// and state.SaveSnapshot write before their rename.
const tmpPrefix = ".tmp-"

// removeStaleTemps removes every regular file whose name starts with
// tmpPrefix from the domain directory and from its snapshots,
// bundles, receipts, batches and momentum_hashes directories: the
// temporary files a write cut short by a crash leaves behind. Boot
// calls it while the worker holds the domain lock, so no write of
// this domain is in progress. It lists each directory listStep entries
// at a time, calling progress, when non-nil, after each read, and
// removes the files it found once that directory's listing ends. A
// directory it cannot list or a file it cannot remove is logged and
// left: a stale temporary file costs disk only.
func removeStaleTemps(l Layout, progress func()) {
	for _, dir := range []string{l.Root, l.Snapshots, l.Bundles, l.Receipts, l.Batches, filepath.Dir(l.Momenta)} {
		var stale []string
		err := walkDir(dir, progress, func(e os.DirEntry) {
			if strings.HasPrefix(e.Name(), tmpPrefix) && e.Type().IsRegular() {
				stale = append(stale, e.Name())
			}
		})
		if err != nil {
			log.Printf("recovery: list %s for stale temporary files: %v", dir, err)
			continue
		}
		for _, name := range stale {
			path := filepath.Join(dir, name)
			if err := os.Remove(path); err != nil {
				log.Printf("recovery: remove stale temporary file %s: %v", path, err)
			}
		}
	}
}

func enter(state string) { log.Printf("recovery: %s", state) }

// Boot runs BOOT → LOAD_SNAPSHOT → FIND_RECOVERY_ANCHOR →
// RECONCILE_FINALIZED_ROOT → REPLAY_POST_ANCHOR's local preconditions
// and returns the position to resume from. It lists its directories by
// name in steps that call OnProgress. It reads every batch record once,
// in one pass that calls OnProgress, and returns the records above the
// anchor in Ready.Unfinalized. It first finishes a commit that
// recut.json records. Once Reconcile has checked an anchor at or below
// the position, it reads Settlement's accepted entries through
// cfg.Accepted for every batch whose range ends below the anchor's
// input, and deletes those records only when each one has an entry at
// its id with its DAHash. Otherwise it keeps every record, and
// Ready.FirstRecord is the lowest. A read that fails deletes nothing.
// Every consistency fault (a substituted or unloadable snapshot, an
// anchor-root mismatch, a missing bundle for an un-finalized batch, a
// reorg that replaced the cursor's momentum unless RollbackReorg names
// the cursor's hash, or a reorg below the recorded window) returns an
// error wrapping ErrHalted. A source still unavailable through its
// retry budget returns an error wrapping ErrSourceUnavailable instead.
// A bundle the file system fails to read or stat returns an error
// wrapping ErrBundleRead instead.
func Boot(cfg Config) (Ready, error) {
	if err := cfg.validate(needDomain | needMomenta | needAnchors | needBundles | needAccepted); err != nil {
		return Ready{}, err
	}
	rdy, err := boot(cfg)
	if err != nil {
		if rdy.Store != nil {
			rdy.Store.Close()
		}
		if errors.Is(err, errDamaged) {
			err = fmt.Errorf("%w: "+resyncRemedy, err, cfg.Layout.Root)
		}
		return Ready{}, asHalt(err)
	}
	enter("READY")
	return rdy, nil
}

func boot(cfg Config) (Ready, error) {
	var rdy Ready

	enter("BOOT")
	if err := OpenMeta(cfg.Layout, Meta{DomainID: cfg.DomainID, ExecutorID: cfg.ExecutorID}); err != nil {
		return rdy, err
	}

	var j recutJournal
	recut, err := readJSON(cfg.Layout.Recut, maxRecutSize, &j)
	if err != nil {
		return rdy, err
	}
	if recut {
		if err := finishRecut(cfg, j); err != nil {
			return rdy, err
		}
	}

	enter("LOAD_SNAPSHOT")
	pos, found, err := ReadCursor(cfg.Layout)
	if err != nil {
		return rdy, err
	}
	removeStaleTemps(cfg.Layout, cfg.progress(pos.LastInputSeq))
	for _, h := range cfg.RollbackReorg {
		if !found || h != pos.MomentumHash {
			log.Printf("recovery: domain %d: -rollback-reorg %d:%s does not name the cursor's momentum; ignored", cfg.DomainID, cfg.DomainID, h)
		} else {
			log.Printf("recovery: domain %d: -rollback-reorg %d:%s names the cursor's momentum at height %d; it rolls the domain back whenever the node no longer holds that momentum; remove it once the domain has committed past it", cfg.DomainID, cfg.DomainID, h, pos.MomentumHeight)
		}
	}
	if !found {
		if err := PruneAbove(cfg.Layout, Position{}, cfg.progress(0)); err != nil {
			return rdy, err
		}
		store, err := openGenesis(cfg)
		if err != nil {
			return rdy, err
		}
		rdy = Ready{Store: store, Fresh: true}
	} else {
		if err := validatePosition(pos); err != nil {
			return rdy, halted("cursor is malformed: %v: "+resyncRemedy, err, cfg.Layout.Root)
		}
		if err := PruneAbove(cfg.Layout, pos, cfg.progress(pos.LastInputSeq)); err != nil {
			return rdy, err
		}
		height, ok, node, err := ForkParent(cfg, pos)
		if err != nil {
			return rdy, err
		}
		switch {
		case !ok:
			return rdy, halted("reorg deeper than confirmationDepth %d: domain %d: the node's momentum at the cursor's height %d is %s, not the committed %s; the fork is below every momentum height this executor still has a record of: check the node; if the chain did reorg, "+resyncRemedy,
				cfg.ConfirmationDepth, cfg.DomainID, pos.MomentumHeight, node, pos.MomentumHash, cfg.Layout.Root)
		case height == pos.MomentumHeight:
			store, err := loadSnapshot(cfg, pos)
			if err != nil {
				return rdy, err
			}
			rdy = Ready{Store: store, Position: pos}
		case !slices.Contains(cfg.RollbackReorg, pos.MomentumHash):
			return rdy, halted("reorg deeper than confirmationDepth %d: domain %d: the node's momentum at the cursor's height %d is %s, not the committed %s; the fork parent is height %d: check the node; if the chain did reorg, restart the executor with -rollback-reorg %d:%s",
				cfg.ConfirmationDepth, cfg.DomainID, pos.MomentumHeight, node, pos.MomentumHash, height, cfg.DomainID, pos.MomentumHash)
		default:
			enter("ROLLBACK")
			rdy, err = Rollback(cfg, height)
			if err != nil {
				return rdy, err
			}
		}
	}

	// The mark vouches only for records a verified prune removed. A
	// boot below it rebuilds records the mark would otherwise cover.
	if rdy.Fresh {
		if err := os.Remove(cfg.Layout.Pruned); err != nil && !errors.Is(err, os.ErrNotExist) {
			return rdy, err
		}
		if err := syncDir(cfg.Layout.Root); err != nil {
			return rdy, err
		}
	} else {
		below, ok, err := readPruneMark(cfg.Layout)
		if err != nil {
			return rdy, err
		}
		if ok && below > rdy.Position.LastInputSeq+1 {
			if err := writeJSON(cfg.Layout.Pruned, pruneMark{BelowInputSeq: rdy.Position.LastInputSeq + 1}, privateFileMode); err != nil {
				return rdy, err
			}
		}
	}

	enter("FIND_RECOVERY_ANCHOR")
	var anchor Anchor
	var haveAnchor bool
	err = withSourceRetry(cfg.Retry, "read finalized anchor", func() error {
		var err error
		anchor, haveAnchor, err = cfg.Anchors.FinalizedAnchor(cfg.DomainID)
		return err
	})
	if err != nil {
		return rdy, err
	}
	rdy.Anchor, rdy.HaveAnchor = anchor, haveAnchor

	prunable := haveAnchor && !rdy.Fresh && anchor.LastInputSeq <= rdy.Position.LastInputSeq
	beforeBatchScan()
	scan, err := scanBatches(cfg.Layout, anchor, haveAnchor, prunable, rdy.Position.NextBatchID, cfg.progress(rdy.Position.LastInputSeq))
	if err != nil {
		return rdy, err
	}
	afterBatchScan()

	enter("RECONCILE_FINALIZED_ROOT")
	verify, err := reconcile(cfg, anchor, haveAnchor, rdy.Position, rdy.Fresh, &scan)
	if err != nil {
		return rdy, err
	}
	rdy.VerifyAnchor = verify
	// A record due for deletion that Settlement did not accept as built
	// means another member's batches replaced this executor's at or
	// below the anchor, so every record is kept for the loop to follow
	// and re-cut them.
	if len(scan.below) > 0 {
		same, err := acceptedMatch(cfg, scan.belowDA, cfg.progress(rdy.Position.LastInputSeq))
		if err != nil {
			return rdy, err
		}
		if !same {
			scan.below = nil
			scan.firstRecord, scan.haveRecords = scan.lowest, scan.haveLowest
		}
	}
	if err := prune(cfg.Layout, anchor, scan.below, cfg.progress(rdy.Position.LastInputSeq)); err != nil {
		return rdy, err
	}

	enter("REPLAY_POST_ANCHOR")
	if err := checkBundles(cfg, scan.above, cfg.progress(rdy.Position.LastInputSeq)); err != nil {
		return rdy, err
	}
	rdy.Unfinalized = scan.above
	rdy.FirstRecord, rdy.HaveRecords = scan.firstRecord, scan.haveRecords
	rdy.Recut, rdy.RecutFrom = recut, j.From
	return rdy, nil
}

// acceptedMatch reports whether Settlement accepted, at every id in da,
// a batch whose DAHash is the one da maps it to. It reads the accepted
// entries from the lowest id in da to the highest, one window at a
// time, each through withSourceRetry, and calls progress, when
// non-nil, after each window. It stops at the first entry that differs
// and at the first window that is empty, which means the highest id
// has no entry. An entry at an id da does not hold is ignored.
func acceptedMatch(cfg Config, da map[uint64]types.Hash, progress func()) (bool, error) {
	var lo, hi uint64
	first := true
	for id := range da {
		if first || id < lo {
			lo = id
		}
		if first || id > hi {
			hi = id
		}
		first = false
	}
	for from := lo; from <= hi; {
		var entries []*definition.BatchEntry
		err := withSourceRetry(cfg.Retry, "read accepted entries", func() error {
			var err error
			_, entries, err = cfg.Accepted.AcceptedEntries(cfg.DomainID, from)
			return err
		})
		if err != nil {
			return false, err
		}
		if len(entries) == 0 {
			return false, nil
		}
		for _, e := range entries {
			if want, ok := da[e.BatchId]; ok && e.DaHash != want {
				return false, nil
			}
		}
		from += uint64(len(entries))
		if progress != nil {
			progress()
		}
	}
	return true, nil
}

// finishRecut completes the commit j describes when the cursor on disk
// is the one it replaced or the one it wrote, and leaves the tree as it
// is otherwise: any other cursor, or none, means a later rollback, and
// the commit is already finished or undone.
func finishRecut(cfg Config, j recutJournal) error {
	if err := validatePosition(j.Position); err != nil {
		return halted("%s is malformed: %v: "+resyncRemedy, filepath.Base(cfg.Layout.Recut), err, cfg.Layout.Root)
	}
	cur, found, err := ReadCursor(cfg.Layout)
	if err != nil {
		return err
	}
	if !found || (cur != j.Prev && cur != j.Position) {
		log.Printf("recovery: domain %d: recut.json names neither the cursor nor the one it replaced; the tree is left as it is", cfg.DomainID)
		return nil
	}
	log.Printf("recovery: domain %d: finishing the commit recut.json records", cfg.DomainID)
	// Each record is written as the file holds it, with fields this build
	// does not know, which its checksum covers.
	var raw struct {
		Records []json.RawMessage `json:"records"`
	}
	if _, err := readJSON(cfg.Layout.Recut, maxRecutSize, &raw); err != nil {
		return err
	}
	for i, rec := range j.Records {
		if err := writeJSON(batchPath(cfg.Layout, rec.BatchID), raw.Records[i], readFileMode); err != nil {
			return fmt.Errorf("recovery: write batch record %d: %w", rec.BatchID, err)
		}
	}
	if j.Window != nil {
		if err := writeMomentumWindow(cfg.Layout, j.Window); err != nil {
			return err
		}
	}
	if err := writeJSON(cfg.Layout.Cursor, j.Position, privateFileMode); err != nil {
		return fmt.Errorf("recovery: write cursor: %w", err)
	}
	return dropRenumbered(cfg.Layout, j.From, j.Position)
}

// openGenesis returns an empty store seeded with Domain.Genesis().
func openGenesis(cfg Config) (*state.Store, error) {
	init := cfg.Domain.Genesis()
	if len(init.Paths) != len(init.Values) {
		return nil, fmt.Errorf("recovery: genesis StateInit has %d paths and %d values", len(init.Paths), len(init.Values))
	}
	store := state.OpenEmpty()
	if len(init.Paths) == 0 {
		return store, nil
	}
	diff := make([]domain.StateDiffEntry, len(init.Paths))
	for i := range init.Paths {
		diff[i] = domain.StateDiffEntry{Path: init.Paths[i], Value: init.Values[i]}
	}
	if _, err := store.Apply(diff); err != nil {
		store.Close()
		return nil, fmt.Errorf("recovery: seed genesis: %w", err)
	}
	return store, nil
}

// GenesisRoot returns the state root of d's genesis StateInit: the
// root a fresh boot seeds the store with.
func GenesisRoot(d domain.Domain) (types.Hash, error) {
	store, err := openGenesis(Config{Domain: d})
	if err != nil {
		return types.Hash{}, err
	}
	defer store.Close()
	return store.Root()
}

// loadSnapshot opens the store for pos from the snapshot whose input sequence is pos's, whose
// stfSpecHash tag is the configured one and whose leaf set hashes to pos.PostStateRoot. It halts
// naming why the candidate failed: missing, tagged for another stfSpecHash, or rooted
// differently. This is the snapshot-substitution and local-corruption gate.
func loadSnapshot(cfg Config, pos Position) (*state.Store, error) {
	infos, err := state.ListSnapshots(cfg.Layout.Snapshots)
	if err != nil {
		return nil, fmt.Errorf("recovery: %w", err)
	}
	var wrongTag, wrongRoot int
	var unloadable error
	found := 0
	for _, info := range infos {
		if info.Header.InputSeq != pos.LastInputSeq {
			continue
		}
		found++
		if info.Header.STFSpecHash != cfg.STFSpecHash {
			wrongTag++
			continue
		}
		store, _, err := state.OpenSnapshotHeader(cfg.Layout.Snapshots, info.Name, cfg.STFSpecHash, cfg.progress(info.Header.InputSeq))
		if err != nil {
			unloadable = err
			continue
		}
		root, err := store.Root()
		if err == nil && root == pos.PostStateRoot {
			return store, nil
		}
		store.Close()
		wrongRoot++
	}
	switch {
	case found == 0:
		return nil, halted("no snapshot at input sequence %d: the cursor's durable state image is missing", pos.LastInputSeq)
	case wrongRoot > 0:
		return nil, halted("snapshot at input sequence %d is rooted differently from the cursor's postStateRoot %s: "+resyncRemedy, pos.LastInputSeq, pos.PostStateRoot, cfg.Layout.Root)
	case wrongTag > 0 && unloadable == nil:
		return nil, halted("snapshot at input sequence %d is tagged for another stfSpecHash than %s", pos.LastInputSeq, cfg.STFSpecHash)
	}
	return nil, haltUnloadable(cfg.Layout, pos, unloadable)
}

// haltUnloadable is the halt over pos's snapshot, which failed to load
// with err. It names the re-sync remedy unless the file system failed to
// read the file, which may then be sound.
func haltUnloadable(l Layout, pos Position, err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return halted("snapshot at input sequence %d could not be loaded: %v", pos.LastInputSeq, err)
	}
	return halted("snapshot at input sequence %d could not be loaded: %v: "+resyncRemedy, pos.LastInputSeq, err, l.Root)
}

// withSourceRetry runs fn up to policy.SourceAttempts times, SourceInterval apart. An error
// wrapping ErrHalted returns immediately. Exhaustion returns an error wrapping
// ErrSourceUnavailable and the last failure.
func withSourceRetry(p RetryPolicy, what string, fn func() error) error {
	p = p.WithDefaults()
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}
		if errors.Is(err, ErrHalted) {
			return err
		}
		if attempt >= p.SourceAttempts {
			return fmt.Errorf("%w: %s failed %d times: %w", ErrSourceUnavailable, what, attempt, err)
		}
		time.Sleep(p.SourceInterval)
	}
}

// checkBundles is AWAIT_DA: every record in records, the batch records
// above the anchor, must have its bundle stored. It calls progress,
// when non-nil, after each pruneStep records it checks. A stat failure
// wraps ErrBundleRead and is not a halt.
func checkBundles(cfg Config, records []BatchRecord, progress func()) error {
	p := cfg.Retry.WithDefaults()
	for i, rec := range records {
		present, err := cfg.Bundles.Has(rec.DAHash)
		if err != nil {
			return err
		}
		if !present {
			enter("AWAIT_DA")
			for attempt := 0; !present && attempt < p.AwaitDAAttempts; attempt++ {
				time.Sleep(p.AwaitDAInterval)
				if present, err = cfg.Bundles.Has(rec.DAHash); err != nil {
					return err
				}
			}
			if !present {
				return halted("AWAIT_DA: bundle %s of batch %d (inputs %d-%d) is missing after %d re-checks",
					rec.DAHash, rec.BatchID, rec.FirstInputSeq, rec.LastInputSeq, p.AwaitDAAttempts)
			}
		}
		if progress != nil && (i+1)%pruneStep == 0 {
			progress()
		}
	}
	return nil
}

// resyncRemedy is the operator remedy every Unfinalized halt ends with. It is formatted with
// the domain directory.
const resyncRemedy = "stop the executor, remove %s and re-sync"

// Unfinalized returns the stored commitment of each record in records,
// in order. records is Ready.Unfinalized. Its halts name l's domain
// directory in the re-sync remedy.
func Unfinalized(l Layout, records []BatchRecord) ([]codec.BatchCommitment, error) {
	var out []codec.BatchCommitment
	for _, rec := range records {
		if len(rec.Commitment) == 0 {
			return nil, halted("batch record %d has no stored commitment: "+resyncRemedy, rec.BatchID, l.Root)
		}
		c, err := codec.DecodeBatchCommitment(rec.Commitment)
		if err != nil {
			return nil, halted("batch record %d: decode stored commitment: %v: "+resyncRemedy, rec.BatchID, err, l.Root)
		}
		if c.BatchID != rec.BatchID || c.FirstInputSeq != rec.FirstInputSeq || c.LastInputSeq != rec.LastInputSeq ||
			c.PreStateRoot != rec.PreStateRoot || c.PostStateRoot != rec.PostStateRoot || c.DAHash != rec.DAHash {
			return nil, halted("batch record %d: stored commitment disagrees with the record: "+resyncRemedy, rec.BatchID, l.Root)
		}
		out = append(out, c)
	}
	return out, nil
}

// Reconcile runs RECONCILE_FINALIZED_ROOT for one position and reports
// whether the caller must still verify the anchor's root against
// re-derived state. It branches on fresh before any sequence
// comparison: a fresh Position is the zero Position, and
// globalInputIndex starts at 0, so its LastInputSeq is
// indistinguishable by value from a committed position that consumed
// exactly index 0. When the anchor lies below the position it
// verifies against the local BatchRecord whose input range contains
// the anchor's index, through that record's stored bundle. When no
// local record contains the anchor's input and that input is below
// pruned.json's mark, it accepts the anchor without a root check: a
// prune under a verified anchor deleted the records that end below the
// mark. Boot calls it once, against the rolled-back position after an
// operator rollback, which re-arms verification when the rollback
// landed below the anchor and halts when the re-derived stream
// disagrees with the finalized one at the anchor's index. A bundle the
// file system fails to read or stat returns an error wrapping
// ErrBundleRead instead.
func Reconcile(cfg Config, anchor Anchor, haveAnchor bool, pos Position, fresh bool) (verify bool, err error) {
	return reconcile(cfg, anchor, haveAnchor, pos, fresh, nil)
}

// reconcile is Reconcile. scan, when non-nil, is boot's pass over
// batches/, and reconcile takes the anchor's record from it rather than
// reading batches/ again. Its own pass collects no records above the
// anchor.
func reconcile(cfg Config, anchor Anchor, haveAnchor bool, pos Position, fresh bool, scan *batchScan) (verify bool, err error) {
	if err := cfg.validate(needBundles); err != nil {
		return false, err
	}
	switch {
	case !haveAnchor:
		return false, nil
	case fresh:
		return true, nil
	case anchor.LastInputSeq > pos.LastInputSeq:
		return true, nil
	case anchor.LastInputSeq == pos.LastInputSeq:
		if pos.PostStateRoot != anchor.PostStateRoot {
			return false, halted("local root %s at input %d differs from the finalized root %s", pos.PostStateRoot, pos.LastInputSeq, anchor.PostStateRoot)
		}
		return false, nil
	}
	if scan == nil {
		s, err := scanBatches(cfg.Layout, anchor, true, false, 0, nil)
		if err != nil {
			return false, asHalt(err)
		}
		scan = &s
	}
	return false, asHalt(verifyAgainstRecord(cfg, anchor, scan.holder))
}

// verifyAgainstRecord checks the anchor against rec, the local batch
// record whose input range contains the anchor's index, or nil, through
// that record's stored bundle. With no record, it accepts an anchor
// whose input is below pruned.json's mark and halts otherwise.
func verifyAgainstRecord(cfg Config, anchor Anchor, rec *BatchRecord) error {
	if rec == nil {
		below, ok, err := readPruneMark(cfg.Layout)
		if err != nil {
			return err
		}
		if ok && anchor.LastInputSeq < below {
			log.Printf("recovery: domain %d: no local batch record contains the finalized anchor's input %d, which is below input %d, under which a verified anchor pruned the batch records; the anchor is accepted without a root check", cfg.DomainID, anchor.LastInputSeq, below)
			return nil
		}
		return halted("no local batch record contains the finalized anchor's input %d", anchor.LastInputSeq)
	}
	bundle, err := cfg.Bundles.Get(rec.DAHash)
	if errors.Is(err, ErrBundleRead) {
		return fmt.Errorf("recovery: bundle of batch %d covering finalized input %d: %w", rec.BatchID, anchor.LastInputSeq, err)
	}
	if errors.Is(err, ErrBundleMissing) {
		return halted("bundle of batch %d covering finalized input %d: %v", rec.BatchID, anchor.LastInputSeq, err)
	}
	if err != nil {
		return halted("bundle of batch %d covering finalized input %d: %v: "+resyncRemedy, rec.BatchID, anchor.LastInputSeq, err, cfg.Layout.Root)
	}
	widest := codec.WidestRuntimeConfig()
	inputs, err := codec.DecodeBundle(bundle, widest)
	if err != nil {
		return halted("bundle of batch %d does not decode: %v", rec.BatchID, err)
	}
	for _, in := range inputs {
		if in.GlobalInputIndex != anchor.LastInputSeq {
			continue
		}
		result, err := codec.DecodeExecutionResult(in.ExecutionResult, widest)
		if err != nil {
			return halted("execution result at input %d does not decode: %v", in.GlobalInputIndex, err)
		}
		if result.PostStateRoot != anchor.PostStateRoot {
			return halted("local root %s at input %d differs from the finalized root %s", result.PostStateRoot, in.GlobalInputIndex, anchor.PostStateRoot)
		}
		return nil
	}
	return halted("bundle of batch %d has no record at the finalized anchor's input %d", rec.BatchID, anchor.LastInputSeq)
}

// anchoredWindow is the window a continuity check runs against: the recorded window when its
// last entry is exactly {pos.MomentumHeight, pos.MomentumHash}, and that single entry otherwise.
func anchoredWindow(l Layout, pos Position) ([]MomentumRef, error) {
	recorded, err := ReadMomentumWindow(l)
	if err != nil {
		return nil, err
	}
	self := MomentumRef{Height: pos.MomentumHeight, Hash: pos.MomentumHash}
	if n := len(recorded); n > 0 && recorded[n-1] == self {
		return recorded, nil
	}
	return []MomentumRef{self}, nil
}

// ForkParent returns the highest height of pos's momentum window whose hash the source still
// agrees with. height == pos.MomentumHeight means the chain still extends what was consumed; a
// lower height is the fork parent to roll back to; ok == false is a fork below every height this
// executor still has a record of, which Boot refuses with a halt. node
// is the source's hash at pos.MomentumHeight, the window's top; Boot
// prints it when it halts.
//
// The window it compares is anchored on pos, not taken from the file alone: the recorded window
// when its last entry is exactly {pos.MomentumHeight, pos.MomentumHash}, and the single entry
// {pos.MomentumHeight, pos.MomentumHash} otherwise. The fallback covers an empty file, which a
// commit interrupted before its cursor rename leaves once the next boot's PruneAbove has cut its
// window back to the cursor's height, and defensively any window that does not end at the
// cursor. pos must be a committed position; pos.MomentumHeight == 0 is a caller bug and returns
// an error.
//
// A source whose frontier is below the window's top height, or whose ranged read does not reach
// it, is unavailable rather than forked: ForkParent retries under the policy and then returns an
// error wrapping ErrSourceUnavailable that names the lag, never a fork.
func ForkParent(cfg Config, pos Position) (height uint64, ok bool, node types.Hash, err error) {
	if err := cfg.validate(needMomenta); err != nil {
		return 0, false, types.Hash{}, err
	}
	if pos.MomentumHeight == 0 {
		return 0, false, types.Hash{}, errors.New("recovery: ForkParent needs a committed position, got momentum height 0")
	}
	window, err := anchoredWindow(cfg.Layout, pos)
	if err != nil {
		return 0, false, types.Hash{}, err
	}
	top := window[len(window)-1].Height

	var byHeight map[uint64]types.Hash
	err = withSourceRetry(cfg.Retry, "continuity check", func() error {
		frontier, err := cfg.Momenta.FrontierHeight()
		if err != nil {
			return err
		}
		if frontier < top {
			return fmt.Errorf("the node's frontier %d is below the window's top height %d", frontier, top)
		}
		moms, err := cfg.Momenta.DetailedMomentumsByHeight(window[0].Height, uint64(len(window)))
		if err != nil {
			return err
		}
		got := momentumHashes(moms)
		for _, w := range window {
			if _, present := got[w.Height]; !present {
				return fmt.Errorf("ranged read of %d momenta from height %d returned nothing at height %d (frontier %d, window top %d)",
					len(window), window[0].Height, w.Height, frontier, top)
			}
		}
		byHeight = got
		return nil
	})
	if err != nil {
		return 0, false, types.Hash{}, err
	}

	for i := len(window) - 1; i >= 0; i-- {
		if byHeight[window[i].Height] == window[i].Hash {
			return window[i].Height, true, byHeight[pos.MomentumHeight], nil
		}
	}
	return 0, false, byHeight[pos.MomentumHeight], nil
}

func momentumHashes(moms []*nom.DetailedMomentum) map[uint64]types.Hash {
	out := make(map[uint64]types.Hash, len(moms))
	for _, dm := range moms {
		if dm != nil && dm.Momentum != nil {
			out[dm.Momentum.Height] = dm.Momentum.Hash
		}
	}
	return out
}

// beforeRollbackCursor runs in Rollback just before the cursor write
// or removal. Tests set it to stop Rollback at that point.
var beforeRollbackCursor = func() {}

// afterRollbackListing runs in Rollback between the snapshot listing
// and the open of the chosen file. Tests set it to change the file in
// that window.
var afterRollbackListing = func() {}

// beforeBatchScan runs in boot just before its one pass over
// batches/. Tests set it to change batches/ after PruneAbove.
var beforeBatchScan = func() {}

// afterBatchScan runs in boot just after its one pass over batches/.
// Tests set it to change batches/ after the pass.
var afterBatchScan = func() {}

// Rollback restores the executor to the newest committed position at or
// below forkParent — genesis when no snapshot qualifies, in which case
// it removes the cursor rather than writing one — rewriting the cursor,
// deleting every artifact above it, and leaving the momentum window
// anchored on that cursor: the prune's survivors when their last entry
// is already {Position.MomentumHeight, Position.MomentumHash}, and that
// single entry written over them otherwise. Rollback opens the target's
// store before it writes anything, and the cursor write (the removal,
// for genesis) is its first write: a failure or crash before it leaves
// the tree unchanged. The prune and window step follow it, and the next
// boot's PruneAbove and anchoredWindow finish them when a crash cuts
// them short. A forkParent below every snapshot selects genesis. A
// forkParent equal to the cursor's own height retracts nothing: it
// reloads the cursor's snapshot. The returned Ready carries Store,
// Position and Fresh only: it has no anchor knowledge, so the caller
// runs Reconcile against the returned position, then builds a fresh
// Follower and Driver there and re-derives forward.
//
// The window step keeps the prune's survivors only when they end at the new cursor's pair. Every
// survivor is then at or below forkParent, whose hash the source just confirmed, so the
// survivors are its canonical ancestors and checking against them is sound. A prune that leaves
// nothing, or a window that stops short of the cursor, takes the single-entry branch, which is
// the deepest tolerance that can be justified: the next commit starts refilling the window and
// it regains ConfirmationDepth+1 entries once that many momenta have been consumed, so until
// then a second reorg below the entries it holds halts rather than rolling back again.
//
// The caller builds a fresh Follower at the returned Position, so the next expected ordinal
// rolls back with the cursor.
//
// Rollback leaves a domain's local store alone.
func Rollback(cfg Config, forkParent uint64) (Ready, error) {
	if err := cfg.validate(needDomain); err != nil {
		return Ready{}, err
	}
	snaps, err := listPositioned(cfg.Layout)
	if err != nil {
		return Ready{}, err
	}
	var chosen *positioned
	for i := range snaps { // ascending: the last match is the newest
		s := &snaps[i]
		if s.pos.MomentumHeight <= forkParent && s.info.Header.STFSpecHash == cfg.STFSpecHash {
			chosen = s
		}
	}

	if chosen == nil {
		enter("ROLLBACK to genesis")
		store, err := openGenesis(cfg)
		if err != nil {
			return Ready{}, err
		}
		beforeRollbackCursor()
		if err := os.Remove(cfg.Layout.Cursor); err != nil && !errors.Is(err, os.ErrNotExist) {
			store.Close()
			return Ready{}, fmt.Errorf("recovery: remove cursor: %w", err)
		}
		// The cursor's removal is made durable before PruneAbove
		// deletes any snapshot, so a power loss cannot keep a cursor
		// whose snapshot is gone.
		if err := syncDir(filepath.Dir(cfg.Layout.Cursor)); err != nil {
			store.Close()
			return Ready{}, fmt.Errorf("recovery: sync the cursor's directory: %w", err)
		}
		if err := PruneAbove(cfg.Layout, Position{}, cfg.progress(0)); err != nil {
			store.Close()
			return Ready{}, err
		}
		return Ready{Store: store, Fresh: true}, nil
	}

	afterRollbackListing()
	// The cursor is written from the header of the bytes OpenSnapshot
	// verified against the file's name, and only when that header is
	// the listed one that drove the selection, so the store, the
	// cursor and the chosen height come from one file.
	store, hdr, err := state.OpenSnapshotHeader(cfg.Layout.Snapshots, chosen.info.Name, cfg.STFSpecHash, cfg.progress(chosen.info.Header.InputSeq))
	if err != nil {
		return Ready{}, halted("rollback snapshot %s at momentum height %d could not be loaded: %v", chosen.info.Name, chosen.pos.MomentumHeight, err)
	}
	var pos Position
	if err := json.Unmarshal(hdr.Meta, &pos); err != nil {
		store.Close()
		return Ready{}, halted("rollback snapshot %s at momentum height %d could not be loaded: its position does not decode: %v", chosen.info.Name, chosen.pos.MomentumHeight, err)
	}
	if !bytes.Equal(hdr.Meta, chosen.info.Header.Meta) {
		store.Close()
		return Ready{}, halted("rollback snapshot %s changed between listing and opening: its header is not the listed one", chosen.info.Name)
	}
	enter(fmt.Sprintf("ROLLBACK to momentum height %d", pos.MomentumHeight))
	root, err := store.Root()
	if err != nil {
		store.Close()
		return Ready{}, halted("rollback snapshot %s at momentum height %d could not be loaded: %v", chosen.info.Name, pos.MomentumHeight, err)
	}
	if root != pos.PostStateRoot {
		store.Close()
		return Ready{}, halted("rollback snapshot %s at momentum height %d is rooted differently from its header's postStateRoot %s", chosen.info.Name, pos.MomentumHeight, pos.PostStateRoot)
	}
	beforeRollbackCursor()
	if err := writeJSON(cfg.Layout.Cursor, pos, privateFileMode); err != nil {
		store.Close()
		return Ready{}, fmt.Errorf("recovery: write cursor: %w", err)
	}
	if err := PruneAbove(cfg.Layout, pos, cfg.progress(pos.LastInputSeq)); err != nil {
		store.Close()
		return Ready{}, err
	}
	survivors, err := ReadMomentumWindow(cfg.Layout)
	if err != nil {
		store.Close()
		return Ready{}, err
	}
	self := MomentumRef{Height: pos.MomentumHeight, Hash: pos.MomentumHash}
	if n := len(survivors); n == 0 || survivors[n-1] != self {
		if err := writeMomentumWindow(cfg.Layout, []MomentumRef{self}); err != nil {
			store.Close()
			return Ready{}, err
		}
	}
	return Ready{Store: store, Position: pos}, nil
}

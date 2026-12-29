package recovery

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// --- fixtures ---

var testSTF = types.Hash{0xAA}

// fakeDomain is a domain.Domain whose only behaviour is its genesis.
type fakeDomain struct{ genesis domain.StateInit }

func (d fakeDomain) Genesis() domain.StateInit { return d.genesis }
func (d fakeDomain) DecodeInput(domain.InputContext, []byte) (domain.Input, error) {
	return nil, errors.New("fakeDomain: DecodeInput is not scripted")
}
func (d fakeDomain) Apply(domain.StateAccess, domain.Input) (domain.Effects, error) {
	return domain.Effects{}, errors.New("fakeDomain: Apply is not scripted")
}

// chainSource is a MomentumSource serving a height-to-hash map, with a settable frontier.
type chainSource struct {
	hashes   map[uint64]types.Hash
	frontier uint64
	// dropReads makes DetailedMomentumsByHeight return nothing.
	dropReads bool
	// readErr, when set, fails every read.
	readErr error
	calls   int
}

func (s *chainSource) FrontierHeight() (uint64, error) {
	s.calls++
	if s.readErr != nil {
		return 0, s.readErr
	}
	return s.frontier, nil
}

func (s *chainSource) DetailedMomentumsByHeight(height, count uint64) ([]*nom.DetailedMomentum, error) {
	if s.readErr != nil {
		return nil, s.readErr
	}
	if s.dropReads {
		return nil, nil
	}
	var out []*nom.DetailedMomentum
	for h := height; h < height+count; h++ {
		hash, ok := s.hashes[h]
		if !ok {
			break
		}
		out = append(out, &nom.DetailedMomentum{Momentum: &nom.Momentum{Height: h, Hash: hash}})
	}
	return out, nil
}

// canonHash is momentum h's hash on the chain with the given salt.
func canonHash(h uint64, salt byte) types.Hash {
	var out types.Hash
	binary.BigEndian.PutUint64(out[:8], h)
	out[31] = salt
	return out
}

// newChainSource serves heights 1..top on the salt chain, frontier at top.
func newChainSource(top uint64, salt byte) *chainSource {
	s := &chainSource{hashes: map[uint64]types.Hash{}, frontier: top}
	for h := uint64(1); h <= top; h++ {
		s.hashes[h] = canonHash(h, salt)
	}
	return s
}

// rewrite replaces every hash from height `from` up to the frontier with the salt chain.
func (s *chainSource) rewrite(from uint64, salt byte) {
	for h := from; h <= s.frontier; h++ {
		s.hashes[h] = canonHash(h, salt)
	}
}

type fakeAnchors struct {
	anchor Anchor
	have   bool
	err    error
	calls  int
}

func (a *fakeAnchors) FinalizedAnchor(uint32) (Anchor, bool, error) {
	a.calls++
	return a.anchor, a.have, a.err
}

// fakeAccepted answers each read with entries for consecutive ids from
// from, each carrying the DAHash of the record stored at its id (the
// zero hash when none, or when the record does not read) and a changed
// hash at each id in diff. next is the nextBatchId it reports, and 0
// means from plus the window, so no read is ever short. perCall caps
// the window, and 0 means 64.
type fakeAccepted struct {
	l       Layout
	next    uint64
	perCall int
	diff    map[uint64]bool
	err     error
	calls   int
}

func (a *fakeAccepted) AcceptedEntries(domainID uint32, from uint64) (uint64, []*definition.BatchEntry, error) {
	a.calls++
	if a.err != nil {
		return 0, nil, a.err
	}
	window := a.perCall
	if window == 0 {
		window = 64
	}
	next := a.next
	if next == 0 {
		next = from + uint64(window)
	}
	var out []*definition.BatchEntry
	for id := from; id < next && len(out) < window; id++ {
		var da types.Hash
		if rec, ok, err := ReadBatchRecord(a.l, id); err == nil && ok {
			da = rec.DAHash
		}
		if a.diff[id] {
			da[0] ^= 0xFF
		}
		out = append(out, &definition.BatchEntry{
			BatchEntryKey: definition.BatchEntryKey{DomainId: domainID, BatchId: id},
			DaHash:        da,
		})
	}
	return next, out, nil
}

// testConfig builds a Config over a fresh tree with the shrunken retry schedule tests need.
func testConfig(t *testing.T, depth uint64) Config {
	t.Helper()
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewLayout: %v", err)
	}
	bundles, err := NewBundleStore(l.Bundles)
	if err != nil {
		t.Fatalf("NewBundleStore: %v", err)
	}
	return Config{
		Layout:            l,
		DomainID:          1,
		ExecutorID:        "exec-1",
		STFSpecHash:       testSTF,
		ConfirmationDepth: depth,
		Domain:            fakeDomain{},
		Momenta:           newChainSource(0, 0),
		Anchors:           &fakeAnchors{},
		Accepted:          &fakeAccepted{l: l},
		Bundles:           bundles,
		Retry:             RetryPolicy{AwaitDAAttempts: 2, AwaitDAInterval: 1, SourceAttempts: 2, SourceInterval: 1},
	}
}

func leafPath(b uint64) trie.Path {
	var p trie.Path
	binary.BigEndian.PutUint64(p[:8], b)
	return p
}

// committer drives Commit the way the loop does: one store, a leaf per momentum, and a ring
// that starts empty after restart.
type committer struct {
	t     *testing.T
	cfg   Config
	store *state.Store
	salt  byte
	// seqMul scales the input sequence a commit at height h records, so a second chain can carry
	// more inputs per momentum than the first.
	seqMul uint64
}

func newCommitter(t *testing.T, cfg Config, salt byte) *committer {
	t.Helper()
	store := state.OpenEmpty()
	t.Cleanup(func() { store.Close() })
	return &committer{t: t, cfg: cfg, store: store, salt: salt, seqMul: 1}
}

// committerOn is a committer over an already-open store, such as one a Rollback returned.
func committerOn(t *testing.T, cfg Config, store *state.Store, salt byte, seqMul uint64) *committer {
	t.Helper()
	t.Cleanup(func() { store.Close() })
	return &committer{t: t, cfg: cfg, store: store, salt: salt, seqMul: seqMul}
}

// ring is the follower's window when it has consumed from..to: at most D+1 trailing entries.
func (c *committer) ring(from, to uint64) []MomentumRef {
	var out []MomentumRef
	for h := from; h <= to; h++ {
		out = append(out, MomentumRef{Height: h, Hash: canonHash(h, c.salt)})
	}
	if max := int(c.cfg.ConfirmationDepth) + 1; len(out) > max {
		out = out[len(out)-max:]
	}
	return out
}

// position is the position committed at momentum height h; input sequence and batch id both
// track the height so every field strictly increases across commits.
func (c *committer) position(h uint64) Position {
	root, err := c.store.Root()
	if err != nil {
		c.t.Fatalf("Root: %v", err)
	}
	return Position{
		LastInputSeq: h * c.seqMul, PostStateRoot: root,
		MomentumHeight: h, MomentumHash: canonHash(h, c.salt),
		NextOrdinal: h + 1, NextBatchID: h + 1,
	}
}

// record is the batch record for height h, with a stored bundle that carries the store's
// current root at the record's last input.
func (c *committer) record(h uint64) BatchRecord {
	root, err := c.store.Root()
	if err != nil {
		c.t.Fatalf("Root: %v", err)
	}
	seq := h * c.seqMul
	return BatchRecord{
		BatchID: h, Status: StatusBuilt, FirstInputSeq: seq, LastInputSeq: seq,
		PostStateRoot: root, DAHash: bundleFor(c.t, c.cfg, seq, root),
	}
}

// commit applies a leaf and commits position h with the given window.
func (c *committer) commit(h uint64, window []MomentumRef) Position {
	c.t.Helper()
	if _, err := c.store.Apply([]domain.StateDiffEntry{{Path: leafPath(h), Value: []byte{byte(h)}}}); err != nil {
		c.t.Fatalf("Apply: %v", err)
	}
	pos := c.position(h)
	if err := Commit(c.cfg, c.store, pos, []BatchRecord{c.record(h)}, window); err != nil {
		c.t.Fatalf("Commit %d: %v", h, err)
	}
	return pos
}

// commitEach commits every height in [from, to] with a ring that has been consumed
// continuously from `ringStart`.
func (c *committer) commitEach(ringStart, from, to uint64) {
	for h := from; h <= to; h++ {
		c.commit(h, c.ring(ringStart, h))
	}
}

func TestRetentionDeletesADamagedSnapshot(t *testing.T) {
	cfg := testConfig(t, 4)
	c := newCommitter(t, cfg, 0)
	c.commitEach(1, 1, 7)
	name := writeSnapshotAt(t, cfg, Position{MomentumHeight: 5, MomentumHash: canonHash(5, 0), LastInputSeq: 5, NextBatchID: 5}, 0x55, testSTF)
	file := filepath.Join(cfg.Layout.Snapshots, name+snapExt)
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	body[len(body)-1] ^= 0xFF
	if err := os.WriteFile(file, body, 0o644); err != nil {
		t.Fatal(err)
	}

	c.commit(8, c.ring(4, 8))

	if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the damaged snapshot remains: %v", err)
	}
	if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3, 7, 8}) {
		t.Fatalf("snapshots = %v, want [3 7 8]", got)
	}
}

func snapshotHeights(t *testing.T, l Layout) []uint64 {
	t.Helper()
	snaps, err := listPositioned(l)
	if err != nil {
		t.Fatalf("listPositioned: %v", err)
	}
	var out []uint64
	for _, s := range snaps {
		out = append(out, s.pos.MomentumHeight)
	}
	return out
}

func windowHeights(t *testing.T, l Layout) []uint64 {
	t.Helper()
	w, err := ReadMomentumWindow(l)
	if err != nil {
		t.Fatalf("ReadMomentumWindow: %v", err)
	}
	var out []uint64
	for _, e := range w {
		out = append(out, e.Height)
	}
	return out
}

func seq(from, to uint64) []uint64 {
	var out []uint64
	for h := from; h <= to; h++ {
		out = append(out, h)
	}
	return out
}

// --- tests 8-14 ---

func TestCursorRoundTrip(t *testing.T) {
	cfg := testConfig(t, 4)
	if _, ok, err := ReadCursor(cfg.Layout); err != nil || ok {
		t.Fatalf("ReadCursor on an empty tree = ok %v, err %v", ok, err)
	}
	want := Position{LastInputSeq: 5, PostStateRoot: types.Hash{1}, MomentumHeight: 9, MomentumHash: types.Hash{2}, NextOrdinal: 11, Trail: ledger.InputTrail{ChainValue: types.Hash{3}, MomentumHeight: 9, MomentumOrdinal: 2}, NextBatchID: 3}
	if err := writeJSON(cfg.Layout.Cursor, want, privateFileMode); err != nil {
		t.Fatal(err)
	}
	got, ok, err := ReadCursor(cfg.Layout)
	if err != nil || !ok || got != want {
		t.Fatalf("ReadCursor = %+v, %v, %v; want %+v", got, ok, err, want)
	}
}

func TestBundleStore(t *testing.T) {
	cfg := testConfig(t, 4)
	data := []byte("bundle bytes")
	var daHash types.Hash
	copy(daHash[:], crypto.Hash(data))

	if ok, err := cfg.Bundles.Has(daHash); err != nil || ok {
		t.Fatalf("Has before Put = %v, %v", ok, err)
	}
	if _, err := cfg.Bundles.Get(daHash); !errors.Is(err, ErrBundleMissing) {
		t.Fatalf("Get of an unknown hash = %v, want ErrBundleMissing", err)
	}
	if err := cfg.Bundles.Put(daHash, data); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := cfg.Bundles.Put(daHash, data); err != nil {
		t.Fatalf("second Put: %v", err)
	}
	if ok, err := cfg.Bundles.Has(daHash); err != nil || !ok {
		t.Fatalf("Has after Put = %v, %v", ok, err)
	}
	got, err := cfg.Bundles.Get(daHash)
	if err != nil || string(got) != string(data) {
		t.Fatalf("Get = %q, %v", got, err)
	}

	if err := os.WriteFile(cfg.Bundles.path(daHash), []byte("altered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.Bundles.Get(daHash); err == nil || errors.Is(err, ErrBundleMissing) {
		t.Fatalf("Get of altered bytes = %v, want a non-ErrBundleMissing error", err)
	}
}

func TestBundleStorePutRejectsMismatchedHash(t *testing.T) {
	cfg := testConfig(t, 4)
	var daHash types.Hash
	copy(daHash[:], crypto.Hash([]byte("bundle bytes")))

	if err := cfg.Bundles.Put(daHash, []byte("different bytes")); err == nil {
		t.Fatalf("Put accepted bytes that do not hash to daHash")
	}
	if ok, err := cfg.Bundles.Has(daHash); err != nil || ok {
		t.Fatalf("Has after a rejected Put = %v, %v, want false", ok, err)
	}
	if _, err := cfg.Bundles.Get(daHash); !errors.Is(err, ErrBundleMissing) {
		t.Fatalf("Get after a rejected Put = %v, want ErrBundleMissing", err)
	}
}

// listRecords returns every batch record in l's batches directory,
// ascending by batchId, through boot's own pass over it.
func listRecords(l Layout) ([]BatchRecord, error) {
	scan, err := scanBatches(l, Anchor{}, false, false, math.MaxUint64, nil)
	return scan.above, err
}

func TestScanBatchesSkipsContentIDMismatch(t *testing.T) {
	cfg := testConfig(t, 4)
	for _, id := range []uint64{1, 2, 3} {
		if err := writeJSON(batchPath(cfg.Layout, id), BatchRecord{BatchID: id, Status: StatusBuilt}, readFileMode); err != nil {
			t.Fatal(err)
		}
	}
	// File named for id 2 decodes a record claiming a different BatchID: a partial overwrite or a
	// stray file must not shadow the record its name promises.
	if err := writeJSON(batchPath(cfg.Layout, 2), BatchRecord{BatchID: 99, Status: StatusBuilt}, readFileMode); err != nil {
		t.Fatal(err)
	}
	recs, err := listRecords(cfg.Layout)
	if err != nil {
		t.Fatal(err)
	}
	var got []uint64
	for _, r := range recs {
		got = append(got, r.BatchID)
	}
	if want := []uint64{1, 3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ids = %v, want %v (record at file 2 skipped)", got, want)
	}
}

func TestScanBatchesNumericOrder(t *testing.T) {
	cfg := testConfig(t, 4)
	for _, id := range []uint64{12, 3, 0, 11, 2, 10, 1, 9, 100} {
		if err := writeJSON(batchPath(cfg.Layout, id), BatchRecord{BatchID: id, Status: StatusBuilt}, readFileMode); err != nil {
			t.Fatal(err)
		}
	}
	// A leftover temporary is skipped.
	if err := os.WriteFile(filepath.Join(cfg.Layout.Batches, ".tmp-123"), []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	recs, err := listRecords(cfg.Layout)
	if err != nil {
		t.Fatal(err)
	}
	var got []uint64
	for _, r := range recs {
		got = append(got, r.BatchID)
	}
	if want := []uint64{0, 1, 2, 3, 9, 10, 11, 12, 100}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ids = %v, want %v", got, want)
	}
}

func TestCommitWritesEverything(t *testing.T) {
	cfg := testConfig(t, 4)
	c := newCommitter(t, cfg, 0)
	pos := c.commit(3, c.ring(1, 3))

	if got, ok, err := ReadCursor(cfg.Layout); err != nil || !ok || got != pos {
		t.Fatalf("cursor = %+v, %v, %v", got, ok, err)
	}
	if recs, err := listRecords(cfg.Layout); err != nil || len(recs) != 1 || recs[0].BatchID != 3 {
		t.Fatalf("records = %v, %v", recs, err)
	}
	if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(1, 3)) {
		t.Fatalf("window = %v", got)
	}
	snaps, err := listPositioned(cfg.Layout)
	if err != nil || len(snaps) != 1 || snaps[0].pos != pos || snaps[0].info.Header.InputSeq != pos.LastInputSeq ||
		snaps[0].info.Header.STFSpecHash != testSTF {
		t.Fatalf("snapshots = %+v, %v", snaps, err)
	}
}

func TestBatchRecordInputFees(t *testing.T) {
	cfg := testConfig(t, 4)
	c := newCommitter(t, cfg, 0)
	if _, err := c.store.Apply([]domain.StateDiffEntry{{Path: leafPath(1), Value: []byte{1}}}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	withFees, plain := c.record(1), c.record(2)
	withFees.InputFees = []InputFee{{InputSeq: 1, Fee: big.NewInt(5)}, {InputSeq: 7, Fee: new(big.Int).Lsh(big.NewInt(1), 200)}}
	pos := c.position(2)
	if err := Commit(cfg, c.store, pos, []BatchRecord{withFees, plain}, c.ring(1, 2)); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	got, ok, err := ReadBatchRecord(cfg.Layout, 1)
	if err != nil || !ok || !reflect.DeepEqual(got, withFees) {
		t.Fatalf("ReadBatchRecord(1) = %+v, %v, %v, want %+v", got, ok, err, withFees)
	}
	raw, err := os.ReadFile(batchPath(cfg.Layout, 2))
	if err != nil {
		t.Fatalf("read record: %v", err)
	}
	if bytes.Contains(raw, []byte("inputFees")) {
		t.Fatalf("a record with no fees lists inputFees: %s", raw)
	}
	if got, _, _ := ReadBatchRecord(cfg.Layout, 2); got.InputFees != nil {
		t.Fatalf("InputFees of a record with none = %v, want nil", got.InputFees)
	}
}

func TestRetentionLadder(t *testing.T) {
	t.Run("D=4 one commit per momentum", func(t *testing.T) {
		cfg := testConfig(t, 4)
		c := newCommitter(t, cfg, 0)
		want := map[uint64][]uint64{
			8:  {3, 7, 8},
			9:  {3, 7, 9},
			10: {3, 7, 10},
			11: {7, 11},
			12: {7, 11, 12},
		}
		for h := uint64(1); h <= 12; h++ {
			c.commit(h, c.ring(1, h))
			got := snapshotHeights(t, cfg.Layout)
			if len(got) > 3 {
				t.Fatalf("Hc=%d: %d snapshots survive: %v", h, len(got), got)
			}
			if got[len(got)-1] != h {
				t.Fatalf("Hc=%d: cursor snapshot missing from %v", h, got)
			}
			if w, ok := want[h]; ok && !reflect.DeepEqual(got, w) {
				t.Fatalf("Hc=%d: snapshots %v, want %v", h, got, w)
			}
		}
	})

	t.Run("commit at least every D momenta", func(t *testing.T) {
		const depth = 4
		cfg := testConfig(t, depth)
		c := newCommitter(t, cfg, 0)
		for h := uint64(3); h <= 40; h += 3 {
			c.commit(h, c.ring(1, h))
			got := snapshotHeights(t, cfg.Layout)
			if len(got) > 3 {
				t.Fatalf("Hc=%d: %d snapshots survive: %v", h, len(got), got)
			}
			if got[len(got)-1] != h {
				t.Fatalf("Hc=%d: cursor snapshot missing from %v", h, got)
			}
			if h > 2*depth && got[0] > h-depth {
				t.Fatalf("Hc=%d: no floor at or below %d in %v", h, h-depth, got)
			}
		}
	})
}

func TestCommitWindowReconciliation(t *testing.T) {
	const depth = 4

	t.Run("a: restart merges", func(t *testing.T) {
		cfg := testConfig(t, depth)
		c := newCommitter(t, cfg, 0)
		c.commit(3, c.ring(1, 3))
		c.commit(5, c.ring(4, 5)) // fresh ring one above the committed height
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(1, 5)) {
			t.Fatalf("after first restart: %v", got)
		}
		c.commit(9, c.ring(6, 9))
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(5, 9)) {
			t.Fatalf("after second restart: %v, want %v (D+1 entries)", got, seq(5, 9))
		}
	})

	t.Run("b: gap replaces", func(t *testing.T) {
		cfg := testConfig(t, depth)
		c := newCommitter(t, cfg, 0)
		c.commit(9, c.ring(5, 9))
		c.commit(19, c.ring(15, 19))
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(15, 19)) {
			t.Fatalf("window = %v, want %v", got, seq(15, 19))
		}
	})

	t.Run("c: overlap merges without duplicates", func(t *testing.T) {
		cfg := testConfig(t, depth)
		c := newCommitter(t, cfg, 0)
		c.commit(9, c.ring(5, 9))
		c.commit(11, c.ring(8, 11))
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(7, 11)) {
			t.Fatalf("window = %v, want %v", got, seq(7, 11))
		}
	})

	t.Run("d: empty recorded takes the argument, empty argument leaves it", func(t *testing.T) {
		cfg := testConfig(t, depth)
		c := newCommitter(t, cfg, 0)
		c.commit(6, c.ring(4, 6))
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(4, 6)) {
			t.Fatalf("empty recorded window did not take the argument: %v", got)
		}
		c.commit(8, nil)
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(4, 6)) {
			t.Fatalf("an empty argument changed the recorded window: %v", got)
		}

		// The recorded window now ends below the cursor, so ForkParent falls back to the
		// cursor's own entry.
		pos, _, _ := ReadCursor(cfg.Layout)
		agree := newChainSource(8, 0)
		cfg.Momenta = agree
		if h, ok, _, err := ForkParent(cfg, pos); err != nil || !ok || h != 8 {
			t.Fatalf("ForkParent on an agreeing chain = %d, %v, %v", h, ok, err)
		}
		forked := newChainSource(8, 0)
		forked.rewrite(8, 1)
		cfg.Momenta = forked
		if _, ok, _, err := ForkParent(cfg, pos); err != nil || ok {
			t.Fatalf("ForkParent on a chain forked at the cursor = ok %v, err %v; want ok false", ok, err)
		}
	})

	t.Run("e: invalid windows write nothing", func(t *testing.T) {
		cfg := testConfig(t, depth)
		c := newCommitter(t, cfg, 0)
		c.commit(6, c.ring(4, 6))

		snapshot := func() any {
			cur, _, _ := ReadCursor(cfg.Layout)
			recs, _ := listRecords(cfg.Layout)
			w, _ := ReadMomentumWindow(cfg.Layout)
			return []any{cur, recs, w, snapshotHeights(t, cfg.Layout)}
		}
		before := snapshot()

		if _, err := c.store.Apply([]domain.StateDiffEntry{{Path: leafPath(7), Value: []byte{7}}}); err != nil {
			t.Fatal(err)
		}
		pos := c.position(7)
		gapped := []MomentumRef{{Height: 5, Hash: canonHash(5, 0)}, {Height: 7, Hash: canonHash(7, 0)}}
		wrongEnd := c.ring(5, 7)
		wrongEnd[len(wrongEnd)-1].Hash = types.Hash{0xEE}
		belowPos := c.ring(4, 6)
		for name, w := range map[string][]MomentumRef{"gapped": gapped, "hash differs": wrongEnd, "ends below pos": belowPos} {
			if err := Commit(cfg, c.store, pos, []BatchRecord{c.record(7)}, w); err == nil {
				t.Fatalf("%s: Commit succeeded", name)
			}
			if after := snapshot(); !reflect.DeepEqual(before, after) {
				t.Fatalf("%s: tree changed: %v -> %v", name, before, after)
			}
		}
	})

	t.Run("f: one-entry recorded window", func(t *testing.T) {
		cfg := testConfig(t, depth)
		c := newCommitter(t, cfg, 0)
		c.commit(7, []MomentumRef{{Height: 7, Hash: canonHash(7, 0)}})

		c.commit(9, c.ring(8, 9)) // untrimmed fresh ring: merges
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(7, 9)) {
			t.Fatalf("merge result = %v, want %v", got, seq(7, 9))
		}

		cfg2 := testConfig(t, depth)
		c2 := newCommitter(t, cfg2, 0)
		c2.commit(7, []MomentumRef{{Height: 7, Hash: canonHash(7, 0)}})
		c2.commit(14, c2.ring(8, 14)) // trimmed ring, starts above top+1: replaces
		if got := windowHeights(t, cfg2.Layout); !reflect.DeepEqual(got, seq(10, 14)) {
			t.Fatalf("replace result = %v, want %v", got, seq(10, 14))
		}
	})
}

func TestCommitRejectsMalformedPosition(t *testing.T) {
	cfg := testConfig(t, 4)
	store := state.OpenEmpty()
	defer store.Close()

	for name, pos := range map[string]Position{
		"zero position":      {},
		"zero momentum hash": {MomentumHeight: 1, LastInputSeq: 1, PostStateRoot: types.Hash{1}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := Commit(cfg, store, pos, nil, nil); err == nil {
				t.Fatalf("Commit accepted %+v", pos)
			}
			if _, ok, err := ReadCursor(cfg.Layout); err != nil || ok {
				t.Fatalf("cursor after rejected Commit: ok %v, err %v, want no cursor written", ok, err)
			}
		})
	}
}

// TestCommitAcceptsZeroRootAtNonzeroSeq pins that an empty domain state, whose root is the zero
// hash, is a committable position at any input sequence.
func TestCommitAcceptsZeroRootAtNonzeroSeq(t *testing.T) {
	cfg := testConfig(t, 4)
	store := state.OpenEmpty()
	defer store.Close()

	pos := Position{MomentumHeight: 1, MomentumHash: types.Hash{1}, LastInputSeq: 3}
	if err := Commit(cfg, store, pos, nil, nil); err != nil {
		t.Fatalf("Commit rejected a zero root at a non-zero input sequence: %v", err)
	}
	if got, ok, err := ReadCursor(cfg.Layout); err != nil || !ok || got != pos {
		t.Fatalf("ReadCursor = %+v, %v, %v; want %+v", got, ok, err, pos)
	}
}

// TestReadCursorRejectsOmittedRoot pins that a cursor file without a postStateRoot field is
// refused, while the same file with the field present at its zero value is read back.
func TestReadCursorRejectsOmittedRoot(t *testing.T) {
	zero := types.Hash{}
	zeroJSON, err := json.Marshal(zero)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		body   string
		wantOK bool
	}{
		"field omitted":      {body: `{"lastInputSeq":3,"momentumHeight":1,"momentumHash":` + string(mustMarshal(t, types.Hash{1})) + `}`},
		"null file":          {body: "null"},
		"field null":         {body: `{"lastInputSeq":3,"postStateRoot":null,"momentumHeight":1}`},
		"field present zero": {body: `{"lastInputSeq":3,"postStateRoot":` + string(zeroJSON) + `,"momentumHeight":1}`, wantOK: true},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(t, 4)
			if err := os.WriteFile(cfg.Layout.Cursor, []byte(tc.body), 0o644); err != nil {
				t.Fatal(err)
			}
			_, ok, err := ReadCursor(cfg.Layout)
			if tc.wantOK {
				if err != nil || !ok {
					t.Fatalf("ReadCursor = ok %v, err %v; want accepted", ok, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ReadCursor accepted %s", tc.body)
			}
		})
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestWriteFileAtomicSyncsDirectory exercises writeFileAtomic's rename-then-sync-directory path
// directly: a write must land at path and the directory sync it performs after the rename must
// not itself fail on an ordinary directory.
func TestWriteFileAtomicSyncsDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "target")
	if err := writeFileAtomic(path, []byte("first"), privateFileMode); err != nil {
		t.Fatalf("writeFileAtomic: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "first" {
		t.Fatalf("read back = %q, %v", got, err)
	}
	// A second write exercises the rename-over-existing-file path the same directory sync guards.
	if err := writeFileAtomic(path, []byte("second"), privateFileMode); err != nil {
		t.Fatalf("second writeFileAtomic: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "second" {
		t.Fatalf("read back after overwrite = %q, %v", got, err)
	}
	if err := syncDir(dir); err != nil {
		t.Fatalf("syncDir on the directory writeFileAtomic just synced: %v", err)
	}
}

func TestSyncDirMissingDirectory(t *testing.T) {
	if err := syncDir(filepath.Join(t.TempDir(), "does-not-exist")); err == nil {
		t.Fatalf("syncDir on a missing directory succeeded")
	}
}

func TestPruneAbove(t *testing.T) {
	cfg := testConfig(t, 4)
	c := newCommitter(t, cfg, 0)
	c.commitEach(1, 1, 5) // leaves snapshots at 3 and 5

	// Snapshots are written by hand for the two shapes no commit sequence produces.
	writeSnap := func(pos Position, leaf byte) {
		t.Helper()
		s := state.OpenEmpty()
		defer s.Close()
		if _, err := s.Apply([]domain.StateDiffEntry{{Path: leafPath(uint64(leaf)), Value: []byte{leaf}}}); err != nil {
			t.Fatal(err)
		}
		meta, _ := jsonBytes(pos)
		if _, err := s.SaveSnapshot(cfg.Layout.Snapshots, state.SnapshotHeader{InputSeq: pos.LastInputSeq, STFSpecHash: testSTF, Meta: meta}); err != nil {
			t.Fatal(err)
		}
	}
	base := Position{LastInputSeq: 3, MomentumHeight: 3, NextBatchID: 4}
	writeSnap(Position{LastInputSeq: 3, MomentumHeight: 9, NextBatchID: 4}, 0x71) // same seq, higher height
	writeSnap(Position{LastInputSeq: 8, MomentumHeight: 3, NextBatchID: 4}, 0x72) // same height, higher seq

	if err := PruneAbove(cfg.Layout, base, nil); err != nil {
		t.Fatalf("PruneAbove: %v", err)
	}
	recs, _ := listRecords(cfg.Layout)
	var ids []uint64
	for _, r := range recs {
		ids = append(ids, r.BatchID)
	}
	if want := []uint64{1, 2, 3}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("records after prune = %v, want %v", ids, want)
	}
	if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(1, 3)) {
		t.Fatalf("window after prune = %v", got)
	}
	if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3}) {
		t.Fatalf("snapshot heights after prune = %v, want only the one at height 3", got)
	}

	if err := PruneAbove(cfg.Layout, Position{}, nil); err != nil {
		t.Fatal(err)
	}
	recs, _ = listRecords(cfg.Layout)
	if len(recs) != 0 || len(windowHeights(t, cfg.Layout)) != 0 || len(snapshotHeights(t, cfg.Layout)) != 0 {
		t.Fatalf("zero-position prune left artifacts behind")
	}
}

// bundleFor stores a one-record bundle whose execution result carries postRoot at index, and
// returns its DAHash.
func bundleFor(t *testing.T, cfg Config, index uint64, postRoot types.Hash) types.Hash {
	t.Helper()
	res, err := codec.ExecutionResult{Version: codec.ExecutionResultVersion, GlobalInputIndex: index, PostStateRoot: postRoot}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode result: %v", err)
	}
	bundle, err := codec.EncodeBundle([]codec.BundleInputRecord{{GlobalInputIndex: index, ExecutionResult: res}}, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode bundle: %v", err)
	}
	var daHash types.Hash
	copy(daHash[:], crypto.Hash(bundle))
	if err := cfg.Bundles.Put(daHash, bundle); err != nil {
		t.Fatal(err)
	}
	return daHash
}

func jsonBytes(v any) ([]byte, error) { return json.Marshal(v) }

func TestResolveLayout(t *testing.T) {
	dir := t.TempDir()
	storage := filepath.Join(dir, "s")
	got := ResolveLayout(storage, 7)
	if _, err := os.Stat(storage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ResolveLayout created %s: %v", storage, err)
	}
	want, err := NewLayout(storage, 7)
	if err != nil {
		t.Fatalf("NewLayout: %v", err)
	}
	if got != want {
		t.Fatalf("ResolveLayout = %+v, NewLayout = %+v", got, want)
	}
}

// NewLayout creates exactly the directories the executor writes to. A
// domain tree has no state/ directory: the leaf set lives in memory
// and snapshots/ holds its only durable image.
func TestNewLayoutCreatesNoStateDirectory(t *testing.T) {
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewLayout: %v", err)
	}
	entries, err := os.ReadDir(l.Root)
	if err != nil {
		t.Fatalf("read %s: %v", l.Root, err)
	}
	got := map[string]bool{}
	for _, e := range entries {
		got[e.Name()] = true
	}
	want := map[string]bool{"snapshots": true, "bundles": true, "receipts": true, "batches": true, "momentum_hashes": true}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("domain tree entries = %v, want %v", got, want)
	}
}

func TestReadBatchRecord(t *testing.T) {
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewLayout: %v", err)
	}
	if _, ok, err := ReadBatchRecord(l, 3); ok || err != nil {
		t.Fatalf("absent record: ok %v, err %v", ok, err)
	}
	want := BatchRecord{BatchID: 3, DAHash: types.Hash{1}}
	if err := writeJSON(batchPath(l, 3), want, readFileMode); err != nil {
		t.Fatalf("write record: %v", err)
	}
	got, ok, err := ReadBatchRecord(l, 3)
	if err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Fatalf("read back: %+v, ok %v, err %v", got, ok, err)
	}
	if err := writeJSON(batchPath(l, 4), BatchRecord{BatchID: 5}, readFileMode); err != nil {
		t.Fatalf("write record: %v", err)
	}
	if _, ok, err := ReadBatchRecord(l, 4); ok || err != nil {
		t.Fatalf("mismatched batchId: ok %v, err %v", ok, err)
	}
	missing := ResolveLayout(filepath.Join(t.TempDir(), "none"), 1)
	if _, ok, err := ReadBatchRecord(missing, 0); ok || err != nil {
		t.Fatalf("missing directory: ok %v, err %v", ok, err)
	}
}

func TestStorePathsMatchHelpers(t *testing.T) {
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewLayout: %v", err)
	}
	bundles, err := NewBundleStore(l.Bundles)
	if err != nil {
		t.Fatalf("NewBundleStore: %v", err)
	}
	b := []byte("bundle bytes")
	var h types.Hash
	copy(h[:], crypto.Hash(b))
	if err := bundles.Put(h, b); err != nil {
		t.Fatalf("Put bundle: %v", err)
	}
	if _, err := os.Stat(BundlePath(l.Bundles, h)); err != nil {
		t.Fatalf("bundle file: %v", err)
	}
	receipts, err := NewReceiptStore(l.Receipts)
	if err != nil {
		t.Fatalf("NewReceiptStore: %v", err)
	}
	sidecar, root := sidecarFor(t, 1)
	if err := receipts.Put(h, root, sidecar); err != nil {
		t.Fatalf("Put receipts: %v", err)
	}
	if _, err := os.Stat(ReceiptsPath(l.Receipts, h)); err != nil {
		t.Fatalf("receipt file: %v", err)
	}
}

func recordIDs(t *testing.T, l Layout) []uint64 {
	t.Helper()
	records, err := listRecords(l)
	if err != nil {
		t.Fatalf("listRecords: %v", err)
	}
	ids := []uint64{}
	for _, r := range records {
		ids = append(ids, r.BatchID)
	}
	return ids
}

// finalizedSetup returns a layout whose batches/ holds three records
// (inputs 0-3, 4-9 and 12-20), a file whose content names another batch
// id, a file that is not a batch id and a directory named like one.
func finalizedSetup(t *testing.T) Layout {
	l := testConfig(t, 4).Layout
	for _, r := range []BatchRecord{
		{BatchID: 0, Status: StatusBuilt, FirstInputSeq: 0, LastInputSeq: 3},
		{BatchID: 1, Status: StatusBuilt, FirstInputSeq: 4, LastInputSeq: 9},
		{BatchID: 2, Status: StatusBuilt, FirstInputSeq: 12, LastInputSeq: 20},
	} {
		if err := writeJSON(batchPath(l, r.BatchID), r, readFileMode); err != nil {
			t.Fatal(err)
		}
	}
	// A file whose content names another batch id, a file that is not
	// a batch id and a directory named like a batch id stay in place.
	other := BatchRecord{BatchID: 6, FirstInputSeq: 0, LastInputSeq: 1}
	if err := writeJSON(batchPath(l, 5), other, readFileMode); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(l.Batches, "notes.json"), []byte("{}"), readFileMode); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(batchPath(l, 7), 0o755); err != nil {
		t.Fatal(err)
	}
	return l
}

func TestPruneFinalized(t *testing.T) {
	setup := finalizedSetup
	// run scans and prunes under input a and checks the holder, the ids
	// above, the surviving ids and the mark.
	run := func(t *testing.T, l Layout, a uint64, holder *uint64, above, ids []uint64, mark *uint64) {
		t.Helper()
		scan, err := scanBatches(l, Anchor{LastInputSeq: a}, true, true, math.MaxUint64, nil)
		if err != nil {
			t.Fatalf("scanBatches: %v", err)
		}
		switch {
		case holder == nil && scan.holder != nil:
			t.Fatalf("holder = %d, want none", scan.holder.BatchID)
		case holder != nil && (scan.holder == nil || scan.holder.BatchID != *holder):
			t.Fatalf("holder = %v, want %d", scan.holder, *holder)
		}
		gotAbove := []uint64{}
		for _, r := range scan.above {
			gotAbove = append(gotAbove, r.BatchID)
		}
		if !reflect.DeepEqual(gotAbove, above) {
			t.Fatalf("above = %v, want %v", gotAbove, above)
		}
		if err := prune(l, Anchor{LastInputSeq: a}, scan.below, nil); err != nil {
			t.Fatalf("prune: %v", err)
		}
		checkState(t, l, ids, mark)
	}
	u := func(v uint64) *uint64 { return &v }

	for _, tc := range []struct {
		name   string
		a      uint64
		holder *uint64
		above  []uint64
		ids    []uint64
		mark   *uint64
	}{
		{"anchor 0", 0, u(0), []uint64{0, 1, 2}, []uint64{0, 1, 2}, nil},
		{"first input of a record", 4, u(1), []uint64{1, 2}, []uint64{1, 2}, u(4)},
		{"last input of a record", 9, u(1), []uint64{2}, []uint64{1, 2}, u(9)},
		{"between two records", 10, nil, []uint64{2}, []uint64{2}, u(10)},
		{"above every record", 21, nil, []uint64{}, []uint64{}, u(21)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run(t, setup(t), tc.a, tc.holder, tc.above, tc.ids, tc.mark)
		})
	}

	t.Run("the mark is never lowered", func(t *testing.T) {
		l := setup(t)
		if err := writeJSON(l.Pruned, pruneMark{BelowInputSeq: 21}, privateFileMode); err != nil {
			t.Fatal(err)
		}
		run(t, l, 4, u(1), []uint64{1, 2}, []uint64{1, 2}, u(21))
	})

	t.Run("a mark that cannot be written deletes nothing", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("file modes do not restrict the root user")
		}
		l := setup(t)
		if err := os.Chmod(l.Root, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(l.Root, 0o711) })
		run(t, l, 10, nil, []uint64{2}, []uint64{0, 1, 2}, nil)
	})

	t.Run("a mark that cannot be read deletes nothing", func(t *testing.T) {
		l := setup(t)
		if err := os.Mkdir(l.Pruned, 0o700); err != nil {
			t.Fatal(err)
		}
		scan, err := scanBatches(l, Anchor{LastInputSeq: 10}, true, true, math.MaxUint64, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := prune(l, Anchor{LastInputSeq: 10}, scan.below, nil); err == nil {
			t.Fatal("prune returned nil, want an error")
		}
		if got := recordIDs(t, l); !reflect.DeepEqual(got, []uint64{0, 1, 2}) {
			t.Fatalf("ids = %v, want [0 1 2]", got)
		}
		checkLeftovers(t, l)
	})

	t.Run("no batches directory", func(t *testing.T) {
		scan, err := scanBatches(ResolveLayout(t.TempDir(), 1), Anchor{LastInputSeq: 3}, true, true, math.MaxUint64, nil)
		if err != nil || scan.holder != nil || len(scan.below) != 0 || len(scan.above) != 0 {
			t.Fatalf("scan = %+v, %v", scan, err)
		}
	})

	aboveIDs := func(scan batchScan) []uint64 {
		ids := []uint64{}
		for _, r := range scan.above {
			ids = append(ids, r.BatchID)
		}
		return ids
	}

	t.Run("no anchor", func(t *testing.T) {
		scan, err := scanBatches(setup(t), Anchor{LastInputSeq: 21}, false, true, math.MaxUint64, nil)
		if err != nil {
			t.Fatal(err)
		}
		if scan.holder != nil || len(scan.below) != 0 {
			t.Fatalf("holder = %v, below = %v, want neither", scan.holder, scan.below)
		}
		if got := aboveIDs(scan); !reflect.DeepEqual(got, []uint64{0, 1, 2}) {
			t.Fatalf("above = %v, want [0 1 2]", got)
		}
	})

	t.Run("above stops below next", func(t *testing.T) {
		scan, err := scanBatches(setup(t), Anchor{LastInputSeq: 21}, false, false, 2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := aboveIDs(scan); !reflect.DeepEqual(got, []uint64{0, 1}) {
			t.Fatalf("above = %v, want [0 1]", got)
		}
	})

	t.Run("not prunable", func(t *testing.T) {
		scan, err := scanBatches(setup(t), Anchor{LastInputSeq: 10}, true, false, math.MaxUint64, nil)
		if err != nil {
			t.Fatal(err)
		}
		if scan.holder != nil || len(scan.below) != 0 {
			t.Fatalf("holder = %v, below = %v, want neither", scan.holder, scan.below)
		}
		if got := aboveIDs(scan); !reflect.DeepEqual(got, []uint64{2}) {
			t.Fatalf("above = %v, want [2]", got)
		}
	})
}

// checkState checks the surviving record ids, the mark (nil: no file)
// and the files prune must leave alone.
func checkState(t *testing.T, l Layout, ids []uint64, mark *uint64) {
	t.Helper()
	if got := recordIDs(t, l); !reflect.DeepEqual(got, ids) {
		t.Fatalf("ids = %v, want %v", got, ids)
	}
	got, ok, err := readPruneMark(l)
	switch {
	case err != nil:
		t.Fatalf("readPruneMark: %v", err)
	case mark == nil && ok:
		t.Fatalf("mark = %d, want none", got)
	case mark != nil && (!ok || got != *mark):
		t.Fatalf("mark = %d, %v, want %d", got, ok, *mark)
	}
	checkLeftovers(t, l)
}

func checkLeftovers(t *testing.T, l Layout) {
	t.Helper()
	for _, p := range []string{batchPath(l, 5), filepath.Join(l.Batches, "notes.json"), batchPath(l, 7)} {
		if _, err := os.Lstat(p); err != nil {
			t.Fatalf("%s: %v", filepath.Base(p), err)
		}
	}
}

func TestPruneProgressCadence(t *testing.T) {
	if pruneStep != 4096 {
		t.Fatalf("pruneStep = %d, want 4096", pruneStep)
	}
	for _, tc := range []struct {
		records, list, remove int
	}{
		{0, 0, 0},
		{4095, 1, 0},
		{4096, 1, 1},
		{4097, 2, 1},
		{8193, 3, 2},
	} {
		l := testConfig(t, 4).Layout
		for i := 0; i < tc.records; i++ {
			b, err := json.Marshal(BatchRecord{BatchID: uint64(i), FirstInputSeq: uint64(i), LastInputSeq: uint64(i)})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(batchPath(l, uint64(i)), b, readFileMode); err != nil {
				t.Fatal(err)
			}
		}
		var listed, removed int
		anchor := Anchor{LastInputSeq: uint64(tc.records) + 1}
		scan, err := scanBatches(l, anchor, true, true, math.MaxUint64, func() { listed++ })
		if err != nil {
			t.Fatal(err)
		}
		if len(scan.below) != tc.records {
			t.Fatalf("%d records: below = %d", tc.records, len(scan.below))
		}
		if err := prune(l, anchor, scan.below, func() { removed++ }); err != nil {
			t.Fatal(err)
		}
		if listed != tc.list || removed != tc.remove {
			t.Fatalf("%d records: list calls %d, removal calls %d, want %d and %d", tc.records, listed, removed, tc.list, tc.remove)
		}
		if got := recordIDs(t, l); len(got) != 0 {
			t.Fatalf("%d records: %d survive", tc.records, len(got))
		}
	}
}

func TestPruneAboveListsInSteps(t *testing.T) {
	saved := listStep
	t.Cleanup(func() { listStep = saved })
	listStep = 2
	l := testConfig(t, 4).Layout
	for id := uint64(0); id <= 4; id++ {
		if err := writeJSON(batchPath(l, id), BatchRecord{BatchID: id}, readFileMode); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(l.Batches, "notes.json"), []byte("{}"), readFileMode); err != nil {
		t.Fatal(err)
	}
	calls := 0
	if err := PruneAbove(l, Position{NextBatchID: 3}, func() { calls++ }); err != nil {
		t.Fatal(err)
	}
	if calls != 4 {
		t.Fatalf("progress calls = %d, want 4 (3 listing reads, 1 after 2 removals)", calls)
	}
	if got := recordIDs(t, l); !reflect.DeepEqual(got, []uint64{0, 1, 2}) {
		t.Fatalf("record ids = %v, want [0 1 2]", got)
	}
	if _, err := os.Stat(filepath.Join(l.Batches, "notes.json")); err != nil {
		t.Fatalf("notes.json: %v", err)
	}
}

func TestRemoveStaleTempsListsInSteps(t *testing.T) {
	saved := listStep
	t.Cleanup(func() { listStep = saved })
	listStep = 2
	l := testConfig(t, 4).Layout
	files := map[string][]string{
		l.Bundles:  {".tmp-a", ".tmp-b", "x.bundle"},
		l.Receipts: {".tmp-c", "y.receipts"},
	}
	for dir, names := range files {
		for _, name := range names {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), readFileMode); err != nil {
				t.Fatal(err)
			}
		}
	}
	calls := 0
	removeStaleTemps(l, func() { calls++ })
	if calls != 6 {
		t.Fatalf("progress calls = %d, want 6 (root 3, bundles 2, receipts 1)", calls)
	}
	for _, name := range []string{".tmp-a", ".tmp-b", ".tmp-c"} {
		for _, dir := range []string{l.Bundles, l.Receipts} {
			if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
				t.Fatalf("%s in %s still exists", name, dir)
			}
		}
	}
	for _, p := range []string{filepath.Join(l.Bundles, "x.bundle"), filepath.Join(l.Receipts, "y.receipts")} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
	}
}

func TestScanBatchesReadsRecordsWithACap(t *testing.T) {
	t.Run("a record above the cap", func(t *testing.T) {
		l := finalizedSetup(t)
		data, err := json.Marshal(BatchRecord{BatchID: 1, Status: StatusBuilt, FirstInputSeq: 4, LastInputSeq: 9})
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, bytes.Repeat([]byte(" "), MaxBatchRecordSize)...)
		if err := os.WriteFile(batchPath(l, 1), data, readFileMode); err != nil {
			t.Fatal(err)
		}
		_, err = scanBatches(l, Anchor{}, false, false, math.MaxUint64, nil)
		if !errors.Is(err, ErrTooLarge) {
			t.Fatalf("scanBatches error = %v, want ErrTooLarge", err)
		}
	})

	t.Run("a record that is a symlink", func(t *testing.T) {
		l := finalizedSetup(t)
		target := filepath.Join(t.TempDir(), "rec2.json")
		data, err := json.Marshal(BatchRecord{BatchID: 2, Status: StatusBuilt, FirstInputSeq: 12, LastInputSeq: 20})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, data, readFileMode); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(batchPath(l, 2)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, batchPath(l, 2)); err != nil {
			t.Fatal(err)
		}
		if _, err := scanBatches(l, Anchor{}, false, false, math.MaxUint64, nil); err == nil {
			t.Fatal("scanBatches followed a symlinked record")
		}
	})
}

// paddedRecord returns a valid batch record JSON document of exactly
// size bytes.
func paddedRecord(t *testing.T, id uint64, size int) []byte {
	t.Helper()
	data, err := json.Marshal(BatchRecord{BatchID: id, Status: StatusBuilt, FirstInputSeq: 12, LastInputSeq: 20})
	if err != nil {
		t.Fatal(err)
	}
	return append(data, bytes.Repeat([]byte(" "), size-len(data))...)
}

func TestScanBatchesRecordSizeBoundary(t *testing.T) {
	t.Run("a record of exactly the cap is read", func(t *testing.T) {
		l := finalizedSetup(t)
		if err := os.WriteFile(batchPath(l, 2), paddedRecord(t, 2, MaxBatchRecordSize), readFileMode); err != nil {
			t.Fatal(err)
		}
		scan, err := scanBatches(l, Anchor{}, false, false, math.MaxUint64, nil)
		if err != nil {
			t.Fatalf("scanBatches: %v", err)
		}
		if n := len(scan.above); n != 3 {
			t.Fatalf("above holds %d records, want 3", n)
		}
	})

	t.Run("a record one byte above the cap is refused", func(t *testing.T) {
		l := finalizedSetup(t)
		if err := os.WriteFile(batchPath(l, 2), paddedRecord(t, 2, MaxBatchRecordSize+1), readFileMode); err != nil {
			t.Fatal(err)
		}
		_, err := scanBatches(l, Anchor{}, false, false, math.MaxUint64, nil)
		if !errors.Is(err, ErrTooLarge) {
			t.Fatalf("scanBatches error = %v, want ErrTooLarge", err)
		}
	})

	t.Run("a record that is a FIFO is refused without blocking", func(t *testing.T) {
		l := finalizedSetup(t)
		if err := os.Remove(batchPath(l, 2)); err != nil {
			t.Fatal(err)
		}
		if err := syscall.Mkfifo(batchPath(l, 2), 0o600); err != nil {
			t.Skipf("mkfifo: %v", err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := scanBatches(l, Anchor{}, false, false, math.MaxUint64, nil)
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("scanBatches read a FIFO record")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("scanBatches blocked on a FIFO record")
		}
	})
}

func TestPruneAboveRemovesOnlyAfterListing(t *testing.T) {
	saved := listStep
	t.Cleanup(func() { listStep = saved })
	listStep = 3
	l := testConfig(t, 4).Layout
	const total = 20
	for id := uint64(0); id < total; id++ {
		if err := writeJSON(batchPath(l, id), BatchRecord{BatchID: id}, readFileMode); err != nil {
			t.Fatal(err)
		}
	}
	// Records 5..19 are above the position: 15 removals, more than
	// four listing chunks.
	var present []int
	count := func() int {
		entries, err := os.ReadDir(l.Batches)
		if err != nil {
			t.Fatal(err)
		}
		return len(entries)
	}
	listing := (total + listStep - 1) / listStep
	calls := 0
	err := PruneAbove(l, Position{NextBatchID: 5}, func() {
		calls++
		if calls <= listing {
			present = append(present, count())
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, n := range present {
		if n != total {
			t.Fatalf("progress call %d during listing saw %d records, want %d", i, n, total)
		}
	}
	if len(present) != listing {
		t.Fatalf("listing progress calls = %d, want %d", len(present), listing)
	}
	if got := recordIDs(t, l); !reflect.DeepEqual(got, []uint64{0, 1, 2, 3, 4}) {
		t.Fatalf("record ids = %v, want [0 1 2 3 4]", got)
	}
}

func TestRemoveStaleTempsRemovesEveryTempOfAMultiChunkDirectory(t *testing.T) {
	saved := listStep
	t.Cleanup(func() { listStep = saved })
	listStep = 2
	l := testConfig(t, 4).Layout
	for i := 0; i < 9; i++ {
		for _, name := range []string{fmt.Sprintf(".tmp-%d", i), fmt.Sprintf("keep-%d.bundle", i)} {
			if err := os.WriteFile(filepath.Join(l.Bundles, name), []byte("x"), readFileMode); err != nil {
				t.Fatal(err)
			}
		}
	}
	calls := 0
	removeStaleTemps(l, func() {
		calls++
		if n := countPrefixed(t, l.Bundles, ".tmp-"); n != 9 {
			t.Fatalf("progress call %d saw %d temporary files, want 9", calls, n)
		}
	})
	if n := countPrefixed(t, l.Bundles, ".tmp-"); n != 0 {
		t.Fatalf("%d temporary files remain", n)
	}
	if n := countPrefixed(t, l.Bundles, "keep-"); n != 9 {
		t.Fatalf("%d bundles remain, want 9", n)
	}
}

func countPrefixed(t *testing.T, dir, prefix string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), prefix) {
			n++
		}
	}
	return n
}

func TestRootFilesReadAsCappedRegularFiles(t *testing.T) {
	cfg := testConfig(t, 4)
	c := newCommitter(t, cfg, 0)
	c.commit(3, c.ring(1, 3))
	meta := Meta{DomainID: 1, ExecutorID: "x"}
	if err := OpenMeta(cfg.Layout, meta); err != nil {
		t.Fatalf("OpenMeta: %v", err)
	}
	if err := writeJSON(cfg.Layout.Pruned, pruneMark{BelowInputSeq: 1}, privateFileMode); err != nil {
		t.Fatalf("write prune mark: %v", err)
	}

	files := []struct {
		name string
		path string
		read func() error
	}{
		{"cursor", cfg.Layout.Cursor, func() error { _, _, err := ReadCursor(cfg.Layout); return err }},
		{"meta.json", cfg.Layout.Meta, func() error { return OpenMeta(cfg.Layout, meta) }},
		{"window.json", cfg.Layout.Momenta, func() error { _, err := ReadMomentumWindow(cfg.Layout); return err }},
		{"pruned.json", cfg.Layout.Pruned, func() error { _, _, err := readPruneMark(cfg.Layout); return err }},
	}
	for _, f := range files {
		t.Run(f.name, func(t *testing.T) {
			orig, err := os.ReadFile(f.path)
			if err != nil {
				t.Fatal(err)
			}
			restore := func() {
				t.Helper()
				if err := os.RemoveAll(f.path); err != nil {
					t.Fatal(err)
				}
				if err := os.RemoveAll(f.path + ".real"); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(f.path, orig, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			padded := func(n int) []byte {
				return append(append([]byte{}, orig...), bytes.Repeat([]byte{' '}, n-len(orig))...)
			}

			if err := f.read(); err != nil {
				t.Fatalf("read of the file as written: %v", err)
			}

			if err := os.WriteFile(f.path, padded(maxRootFileSize), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := f.read(); err != nil {
				t.Fatalf("read of a file of exactly maxRootFileSize: %v", err)
			}
			if err := os.WriteFile(f.path, padded(maxRootFileSize+1), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := f.read(); !errors.Is(err, ErrTooLarge) {
				t.Fatalf("read of a file above maxRootFileSize = %v, want ErrTooLarge", err)
			}
			restore()

			if err := os.Rename(f.path, f.path+".real"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Base(f.path)+".real", f.path); err != nil {
				t.Fatal(err)
			}
			if err := f.read(); err == nil {
				t.Fatal("read followed a symlink")
			}
			restore()

			if err := os.Remove(f.path); err != nil {
				t.Fatal(err)
			}
			if err := syscall.Mkfifo(f.path, 0o600); err != nil {
				t.Logf("mkfifo: %v", err)
				restore()
				return
			}
			done := make(chan error, 1)
			go func() { done <- f.read() }()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("read of a FIFO succeeded")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("read blocked on a FIFO")
			}
			restore()
		})
	}
}

func TestBundleStoreGetReadsCappedRegularFile(t *testing.T) {
	cfg := testConfig(t, 4)
	bundle := []byte("bundle bytes")
	var daHash types.Hash
	copy(daHash[:], crypto.Hash(bundle))
	if err := cfg.Bundles.Put(daHash, bundle); err != nil {
		t.Fatalf("Put: %v", err)
	}
	path := BundlePath(cfg.Layout.Bundles, daHash)

	if got, err := cfg.Bundles.Get(daHash); err != nil || !bytes.Equal(got, bundle) {
		t.Fatalf("Get = %q, %v, want the bundle", got, err)
	}

	_, err := cfg.Bundles.get(daHash, int64(len(bundle))-1)
	if !errors.Is(err, ErrBundleRead) || !errors.Is(err, ErrTooLarge) {
		t.Fatalf("get above the ceiling = %v, want ErrBundleRead and ErrTooLarge", err)
	}
	if got, err := cfg.Bundles.get(daHash, int64(len(bundle))); err != nil || !bytes.Equal(got, bundle) {
		t.Fatalf("get at the ceiling = %q, %v, want the bundle", got, err)
	}

	if err := os.Rename(path, path+".real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Base(path)+".real", path); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.Bundles.Get(daHash); !errors.Is(err, ErrBundleRead) {
		t.Fatalf("Get through a symlink = %v, want ErrBundleRead", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := cfg.Bundles.Get(daHash)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrBundleRead) {
			t.Fatalf("Get of a FIFO = %v, want ErrBundleRead", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Get blocked on a FIFO")
	}
}

// countingReader counts the bytes its underlying reader returns.
type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

func TestReadAtMost(t *testing.T) {
	const maxSize = 4096
	errRead := errors.New("read failed")
	tests := []struct {
		name      string
		r         io.Reader
		size      int64
		want      []byte
		wantErr   string
		tooLarge  bool
		wantIsErr error
		wantRead  int
	}{
		{name: "the file as Stat saw it", r: bytes.NewReader(bytes.Repeat([]byte("a"), 3000)), size: 3000, want: bytes.Repeat([]byte("a"), 3000)},
		{name: "an empty file", r: bytes.NewReader(nil), size: 0, want: []byte{}},
		{name: "a file that grew to the limit", r: iotest.OneByteReader(bytes.NewReader(bytes.Repeat([]byte("b"), maxSize))), size: 1, want: bytes.Repeat([]byte("b"), maxSize)},
		{name: "a file that grew past the limit", r: iotest.OneByteReader(bytes.NewReader(make([]byte, maxSize+1))), size: 1, wantErr: "f is too large: it grew past the 4096 byte limit", tooLarge: true},
		{name: "a file that grew far past the limit", r: bytes.NewReader(make([]byte, 8<<20)), size: 1, wantErr: "f is too large: it grew past the 4096 byte limit", tooLarge: true, wantRead: maxSize + 1},
		{name: "a read error", r: io.MultiReader(bytes.NewReader([]byte("ab")), iotest.ErrReader(errRead)), size: 2, wantIsErr: errRead},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cr := &countingReader{r: tc.r}
			data, err := readAtMost(cr, "f", tc.size, maxSize)
			switch {
			case tc.wantIsErr != nil:
				if !errors.Is(err, tc.wantIsErr) || data != nil {
					t.Fatalf("got %q, %v; want nil, %v", data, err, tc.wantIsErr)
				}
			case tc.wantErr != "":
				if data != nil || err == nil || err.Error() != tc.wantErr || errors.Is(err, ErrTooLarge) != tc.tooLarge {
					t.Fatalf("got %q, %v; want nil, %q wrapping ErrTooLarge", data, err, tc.wantErr)
				}
			default:
				if err != nil || data == nil || !bytes.Equal(data, tc.want) {
					t.Fatalf("got %d bytes, %v; want %d bytes", len(data), err, len(tc.want))
				}
			}
			if tc.wantRead != 0 && cr.n != tc.wantRead {
				t.Fatalf("read %d bytes, want %d", cr.n, tc.wantRead)
			}
		})
	}
}

// TestPruneCutShortLeavesNoHole looks at what is left after each removal of
// a prune, whose ids come in the order of the directory listing, and after
// one that fails.
func TestPruneCutShortLeavesNoHole(t *testing.T) {
	defer func(n int) { pruneStep = n }(pruneStep)
	pruneStep = 1
	for _, stuck := range []bool{false, true} {
		l := testConfig(t, 4).Layout
		for id := range uint64(9) {
			if err := writeJSON(batchPath(l, id), BatchRecord{BatchID: id}, readFileMode); err != nil {
				t.Fatal(err)
			}
		}
		if stuck { // a directory with a file in it cannot be removed
			if err := errors.Join(os.Remove(batchPath(l, 4)), os.MkdirAll(filepath.Join(batchPath(l, 4), "x"), 0o700)); err != nil {
				t.Fatal(err)
			}
		}
		removed := uint64(0)
		left := func() {
			t.Helper()
			for id := range uint64(9) {
				if _, err := os.Stat(batchPath(l, id)); (err == nil) != (id >= removed) {
					t.Errorf("record %d after %d removals: %v", id, removed, err)
				}
			}
		}
		if err := prune(l, Anchor{LastInputSeq: 7}, []uint64{3, 0, 6, 1, 5, 4, 2}, func() { removed++; left() }); err != nil {
			t.Fatal(err)
		}
		if want := map[bool]uint64{false: 7, true: 4}[stuck]; removed != want {
			t.Errorf("%d removals, want %d", removed, want)
		}
		left()
	}
}

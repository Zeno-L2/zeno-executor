package recovery

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"syscall"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
)

// replaceFixture is a tree whose commit A (height 5) wrote batch
// records 0 to 2, and the records and position of a commit B (height
// 9, at least ConfirmationDepth above A) that replaces records 0 and 1.
type replaceFixture struct {
	cfg        Config
	c          *committer
	posA, posB Position
	recordsB   []BatchRecord
	windowB    []MomentumRef
}

func newReplaceFixture(t *testing.T) *replaceFixture {
	t.Helper()
	f := &replaceFixture{cfg: testConfig(t, 4)}
	f.c = newCommitter(t, f.cfg, 0)
	f.cfg.Momenta = newChainSource(12, 0)

	rec := func(id, first, last uint64) BatchRecord {
		root, err := f.c.store.Root()
		if err != nil {
			t.Fatalf("Root: %v", err)
		}
		return BatchRecord{
			BatchID: id, Status: StatusBuilt, FirstInputSeq: first, LastInputSeq: last,
			PostStateRoot: root, DAHash: bundleFor(t, f.cfg, last, root),
		}
	}
	position := func(h, lastSeq, next uint64) Position {
		root, err := f.c.store.Root()
		if err != nil {
			t.Fatalf("Root: %v", err)
		}
		return Position{
			LastInputSeq: lastSeq, PostStateRoot: root,
			MomentumHeight: h, MomentumHash: canonHash(h, 0),
			NextOrdinal: h + 1, NextBatchID: next,
		}
	}
	apply := func(h uint64) {
		if _, err := f.c.store.Apply([]domain.StateDiffEntry{{Path: leafPath(h), Value: []byte{byte(h)}}}); err != nil {
			t.Fatalf("Apply: %v", err)
		}
	}

	apply(5)
	f.posA = position(5, 5, 3)
	recordsA := []BatchRecord{rec(0, 0, 1), rec(1, 2, 3), rec(2, 4, 5)}
	if err := Commit(f.cfg, f.c.store, f.posA, recordsA, f.c.ring(1, 5)); err != nil {
		t.Fatalf("Commit A: %v", err)
	}

	apply(9)
	f.posB = position(9, 7, 2)
	f.recordsB = []BatchRecord{rec(0, 0, 3), rec(1, 4, 7)}
	f.windowB = f.c.ring(5, 9)
	return f
}

func (f *replaceFixture) commitB(t *testing.T) error {
	t.Helper()
	return Commit(f.cfg, f.c.store, f.posB, f.recordsB, f.windowB)
}

func readJournal(t *testing.T, l Layout) recutJournal {
	t.Helper()
	var j recutJournal
	found, err := readJSON(l.Recut, maxRecutSize, &j)
	if err != nil || !found {
		t.Fatalf("read recut.json: found %v, %v", found, err)
	}
	return j
}

func TestCommitThatReplacesRecords(t *testing.T) {
	f := newReplaceFixture(t)
	if err := f.commitB(t); err != nil {
		t.Fatalf("Commit B: %v", err)
	}

	for _, want := range f.recordsB {
		got, ok, err := ReadBatchRecord(f.cfg.Layout, want.BatchID)
		if err != nil || !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("record %d = %+v, %v, %v, want %+v", want.BatchID, got, ok, err, want)
		}
	}
	if _, ok, _ := ReadBatchRecord(f.cfg.Layout, 2); ok {
		t.Fatal("record 2 survived a commit whose NextBatchID is 2")
	}
	if got, ok, err := ReadCursor(f.cfg.Layout); err != nil || !ok || got != f.posB {
		t.Fatalf("cursor = %+v, %v, %v, want B's position", got, ok, err)
	}

	window, err := ReadMomentumWindow(f.cfg.Layout)
	if err != nil {
		t.Fatalf("ReadMomentumWindow: %v", err)
	}
	want := recutJournal{From: 0, Prev: f.posA, Position: f.posB, Window: window, Records: f.recordsB}
	if got := readJournal(t, f.cfg.Layout); !reflect.DeepEqual(got, want) {
		t.Fatalf("recut.json = %+v, want %+v", got, want)
	}
	if got := snapshotHeights(t, f.cfg.Layout); !reflect.DeepEqual(got, []uint64{9}) {
		t.Fatalf("snapshot heights = %v, want only B's at 9", got)
	}

	if err := ClearRecut(f.cfg.Layout); err != nil {
		t.Fatalf("ClearRecut: %v", err)
	}
	if _, err := os.Stat(f.cfg.Layout.Recut); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recut.json after ClearRecut: %v", err)
	}
	if err := ClearRecut(f.cfg.Layout); err != nil {
		t.Fatalf("ClearRecut of a missing file: %v", err)
	}

	if _, err := f.c.store.Apply([]domain.StateDiffEntry{{Path: leafPath(10), Value: []byte{10}}}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	root, err := f.c.store.Root()
	if err != nil {
		t.Fatalf("Root: %v", err)
	}
	posC := Position{LastInputSeq: 9, PostStateRoot: root, MomentumHeight: 10, MomentumHash: canonHash(10, 0), NextOrdinal: 11, NextBatchID: 3}
	recC := BatchRecord{BatchID: 2, Status: StatusBuilt, FirstInputSeq: 8, LastInputSeq: 9, PostStateRoot: root, DAHash: bundleFor(t, f.cfg, 9, root)}
	if err := Commit(f.cfg, f.c.store, posC, []BatchRecord{recC}, f.c.ring(6, 10)); err != nil {
		t.Fatalf("Commit C: %v", err)
	}
	if _, err := os.Stat(f.cfg.Layout.Recut); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a commit that replaces nothing wrote recut.json: %v", err)
	}
}

func TestReplacingCommitSyncsSnapshotsAfterDroppingRenumbered(t *testing.T) {
	f := newReplaceFixture(t)
	saved := syncDir
	t.Cleanup(func() { syncDir = saved })
	syncedAfterDrop := false
	syncDir = func(dir string) error {
		if dir == f.cfg.Layout.Snapshots && !slices.Contains(snapshotHeights(t, f.cfg.Layout), 5) {
			syncedAfterDrop = true
		}
		return saved(dir)
	}
	if err := f.commitB(t); err != nil {
		t.Fatalf("Commit B: %v", err)
	}
	if !syncedAfterDrop {
		t.Fatal("snapshots/ was not synced after the renumbered snapshot was removed")
	}
}

// TestBootSyncsSnapshotsAfterAnEarlierFailedSync stops a replacing commit
// after its records, then fails the sync that follows the removal of the
// renumbered snapshot. The next boot finds nothing to remove and still has
// to sync.
func TestBootSyncsSnapshotsAfterAnEarlierFailedSync(t *testing.T) {
	f := newReplaceFixture(t)
	boom := errors.New("write stopped")
	afterReplacedRecord = func(uint64) error { return boom }
	t.Cleanup(func() { afterReplacedRecord = func(uint64) error { return nil } })
	if err := f.commitB(t); !errors.Is(err, boom) {
		t.Fatalf("Commit B = %v, want the hook's error", err)
	}
	f.c.store.Close()

	saved := syncDir
	t.Cleanup(func() { syncDir = saved })
	syncDir = func(dir string) error {
		if dir == f.cfg.Layout.Snapshots && !slices.Contains(snapshotHeights(t, f.cfg.Layout), 5) {
			return &os.PathError{Op: "sync", Path: dir, Err: syscall.EIO}
		}
		return saved(dir)
	}
	if _, err := Boot(f.cfg); !errors.Is(err, syscall.EIO) || errors.Is(err, ErrHalted) {
		t.Fatalf("Boot = %v, want the disk's error and no halt", err)
	}
	if slices.Contains(snapshotHeights(t, f.cfg.Layout), 5) {
		t.Fatal("setup: the renumbered snapshot is still there")
	}

	synced := false
	syncDir = func(dir string) error {
		synced = synced || dir == f.cfg.Layout.Snapshots
		return saved(dir)
	}
	if rdy := mustBoot(t, f.cfg); rdy.Position != f.posB {
		t.Fatalf("Position = %+v, want B's", rdy.Position)
	}
	if !synced {
		t.Fatal("snapshots/ was not synced after the removal")
	}
}

// TestBootSyncsTheJournalBeforeItFinishesTheCommit fails the directory sync
// after recut.json was renamed. The next boot finds the journal and must
// not write a record before the journal is durable: without it, the cursor
// would go with records of another numbering.
func TestBootSyncsTheJournalBeforeItFinishesTheCommit(t *testing.T) {
	f := newReplaceFixture(t)
	// A domain that has booted before has its meta.json, whose write syncs
	// the domain directory too.
	if err := OpenMeta(f.cfg.Layout, Meta{DomainID: f.cfg.DomainID, ExecutorID: f.cfg.ExecutorID}); err != nil {
		t.Fatal(err)
	}
	saved := syncDir
	t.Cleanup(func() { syncDir = saved })
	syncDir = func(dir string) error {
		if _, err := os.Lstat(f.cfg.Layout.Recut); err == nil && dir == f.cfg.Layout.Root {
			return &os.PathError{Op: "sync", Path: dir, Err: syscall.EIO}
		}
		return saved(dir)
	}
	if err := f.commitB(t); !errors.Is(err, syscall.EIO) {
		t.Fatalf("Commit B = %v, want EIO", err)
	}
	f.c.store.Close()

	var order []string
	syncDir = func(dir string) error {
		order = append(order, filepath.Base(dir))
		return saved(dir)
	}
	if rdy := mustBoot(t, f.cfg); rdy.Position != f.posB {
		t.Fatalf("Position = %+v, want B's", rdy.Position)
	}
	root, batches := slices.Index(order, filepath.Base(f.cfg.Layout.Root)), slices.Index(order, filepath.Base(f.cfg.Layout.Batches))
	if root < 0 || batches < 0 || root > batches {
		t.Fatalf("directories synced in the order %q, want the domain directory before batches/", order)
	}
}

func TestBootFinishesAReplacingCommit(t *testing.T) {
	f := newReplaceFixture(t)
	boom := errors.New("write stopped")
	afterReplacedRecord = func(id uint64) error {
		if id == 0 {
			return boom
		}
		return nil
	}
	t.Cleanup(func() { afterReplacedRecord = func(uint64) error { return nil } })
	if err := f.commitB(t); !errors.Is(err, boom) {
		t.Fatalf("Commit B = %v, want the hook's error", err)
	}
	if got, _, _ := ReadBatchRecord(f.cfg.Layout, 1); got.LastInputSeq != 3 {
		t.Fatalf("setup: record 1 ends at input %d, want A's 3", got.LastInputSeq)
	}
	f.c.store.Close()

	rdy := mustBoot(t, f.cfg)
	if rdy.Position != f.posB || !rdy.Recut || rdy.RecutFrom != 0 {
		t.Fatalf("Ready = position %+v, recut %v from %d, want B's position and a recut from 0", rdy.Position, rdy.Recut, rdy.RecutFrom)
	}
	for _, want := range f.recordsB {
		got, ok, err := ReadBatchRecord(f.cfg.Layout, want.BatchID)
		if err != nil || !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("record %d = %+v, %v, %v, want %+v", want.BatchID, got, ok, err, want)
		}
	}
	if _, ok, _ := ReadBatchRecord(f.cfg.Layout, 2); ok {
		t.Fatal("record 2 survived the boot")
	}
	if ids := recordIDsOf(rdy.Unfinalized); !reflect.DeepEqual(ids, []uint64{0, 1}) {
		t.Fatalf("Unfinalized ids = %v, want [0 1]", ids)
	}
	window, err := ReadMomentumWindow(f.cfg.Layout)
	if err != nil {
		t.Fatalf("ReadMomentumWindow: %v", err)
	}
	if want := readJournal(t, f.cfg.Layout).Window; !reflect.DeepEqual(window, want) {
		t.Fatalf("recorded window = %v, want the journal's %v", window, want)
	}
	if got := snapshotHeights(t, f.cfg.Layout); !reflect.DeepEqual(got, []uint64{9}) {
		t.Fatalf("snapshot heights = %v, want only B's at 9", got)
	}
}

func TestBootKeepsATreeRolledBackAfterAJournal(t *testing.T) {
	f := newReplaceFixture(t)
	if err := f.commitB(t); err != nil {
		t.Fatalf("Commit B: %v", err)
	}
	f.c.store.Close()
	rdy, err := Rollback(f.cfg, 0)
	if err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	rdy.Store.Close()

	rdy = mustBoot(t, f.cfg)
	if !rdy.Fresh || !rdy.Recut || rdy.RecutFrom != 0 {
		t.Fatalf("Ready = fresh %v, recut %v from %d, want a fresh tree with a recut from 0", rdy.Fresh, rdy.Recut, rdy.RecutFrom)
	}
	if recs, err := listRecords(f.cfg.Layout); err != nil || len(recs) != 0 {
		t.Fatalf("records after the boot = %v, %v, want none", recs, err)
	}
	if _, ok, _ := ReadCursor(f.cfg.Layout); ok {
		t.Fatal("boot wrote a cursor from the journal over a rolled-back tree")
	}
}

// diskState is the bytes of the files a replacing commit writes or
// removes, by path.
type diskState map[string][]byte

func saveTree(t *testing.T, l Layout) diskState {
	t.Helper()
	out := diskState{}
	for _, dir := range []string{l.Batches, l.Snapshots} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read %s: %v", dir, err)
		}
		for _, e := range entries {
			data, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				t.Fatalf("read %s: %v", e.Name(), err)
			}
			out[filepath.Join(dir, e.Name())] = data
		}
	}
	for _, p := range []string{l.Cursor, l.Momenta} {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		out[p] = data
	}
	return out
}

// restore writes back every saved file for which keep reports true.
func (d diskState) restore(t *testing.T, keep func(path string) bool) {
	t.Helper()
	for p, data := range d {
		if keep(p) {
			if err := os.WriteFile(p, data, 0o600); err != nil {
				t.Fatalf("restore %s: %v", p, err)
			}
		}
	}
}

// TestBootFinishesAReplacingCommitAtEveryCrashPoint covers each place a
// replacing commit can stop: after the journal, after each batch
// record, after the window, after the cursor and after the removals.
func TestBootFinishesAReplacingCommitAtEveryCrashPoint(t *testing.T) {
	inDir := func(l Layout, dir string) func(string) bool {
		return func(p string) bool { return filepath.Dir(p) == dir }
	}
	type crash struct {
		name string
		// hook, when set, fails the commit after that record.
		hook *uint64
		// undo restores the tree A left, after a commit that ran in
		// full.
		undo func(l Layout, a diskState)
	}
	id0, id1 := uint64(0), uint64(1)
	crashes := []crash{
		{name: "after the journal", undo: func(l Layout, a diskState) {
			a.restore(t, func(p string) bool { return p != "" })
		}},
		{name: "after the first record", hook: &id0},
		{name: "after the last record", hook: &id1},
		{name: "after the window", undo: func(l Layout, a diskState) {
			a.restore(t, func(p string) bool {
				return p == l.Cursor || inDir(l, l.Snapshots)(p) || p == filepath.Join(l.Batches, filepath.Base(batchPath(l, 2)))
			})
		}},
		{name: "after the cursor", undo: func(l Layout, a diskState) {
			a.restore(t, func(p string) bool {
				return inDir(l, l.Snapshots)(p) || p == batchPath(l, 2)
			})
		}},
		{name: "after the removals", undo: func(Layout, diskState) {}},
	}
	for _, tc := range crashes {
		t.Run(tc.name, func(t *testing.T) {
			f := newReplaceFixture(t)
			a := saveTree(t, f.cfg.Layout)
			if tc.hook != nil {
				afterReplacedRecord = func(id uint64) error {
					if id == *tc.hook {
						return errors.New("write stopped")
					}
					return nil
				}
				t.Cleanup(func() { afterReplacedRecord = func(uint64) error { return nil } })
				if err := f.commitB(t); err == nil {
					t.Fatal("Commit B succeeded past its hook")
				}
			} else {
				if err := f.commitB(t); err != nil {
					t.Fatalf("Commit B: %v", err)
				}
				tc.undo(f.cfg.Layout, a)
			}
			f.c.store.Close()

			rdy := mustBoot(t, f.cfg)
			if rdy.Position != f.posB || !rdy.Recut || rdy.RecutFrom != 0 {
				t.Fatalf("Ready = position %+v, recut %v from %d, want B's position and a recut from 0", rdy.Position, rdy.Recut, rdy.RecutFrom)
			}
			if got, want := recordIDsOf(rdy.Unfinalized), []uint64{0, 1}; !reflect.DeepEqual(got, want) {
				t.Fatalf("Unfinalized ids = %v, want %v", got, want)
			}
			for _, want := range f.recordsB {
				if got, ok, err := ReadBatchRecord(f.cfg.Layout, want.BatchID); err != nil || !ok || !reflect.DeepEqual(got, want) {
					t.Fatalf("record %d = %+v, %v, %v, want %+v", want.BatchID, got, ok, err, want)
				}
			}
			if _, ok, _ := ReadBatchRecord(f.cfg.Layout, 2); ok {
				t.Fatal("record 2 survived the boot")
			}
			if got := snapshotHeights(t, f.cfg.Layout); !reflect.DeepEqual(got, []uint64{9}) {
				t.Fatalf("snapshot heights = %v, want only B's at 9", got)
			}
			want := readJournal(t, f.cfg.Layout).Window
			if got, err := ReadMomentumWindow(f.cfg.Layout); err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("recorded window = %v, %v, want the journal's %v", got, err, want)
			}
		})
	}
}

func recordIDsOf(records []BatchRecord) []uint64 {
	var ids []uint64
	for _, r := range records {
		ids = append(ids, r.BatchID)
	}
	return ids
}

func TestBootReportsTheFirstKeptRecord(t *testing.T) {
	t.Run("every record is kept without an anchor", func(t *testing.T) {
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(8, 0)
		if rdy := mustBoot(t, cfg); !rdy.HaveRecords || rdy.FirstRecord != 1 {
			t.Fatalf("Ready = first %d have %v, want record 1", rdy.FirstRecord, rdy.HaveRecords)
		}
	})

	t.Run("an anchor that prunes records", func(t *testing.T) {
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(8, 0)
		rec4 := bootRecord(t, cfg, 4)
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec4.LastInputSeq, PostStateRoot: rec4.PostStateRoot}, have: true}
		if rdy := mustBoot(t, cfg); !rdy.HaveRecords || rdy.FirstRecord != 4 {
			t.Fatalf("Ready = first %d have %v, want record 4", rdy.FirstRecord, rdy.HaveRecords)
		}
	})

	t.Run("an anchor above the position prunes nothing", func(t *testing.T) {
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(8, 0)
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: 99, PostStateRoot: types.Hash{0xEE}}, have: true}
		if rdy := mustBoot(t, cfg); !rdy.HaveRecords || rdy.FirstRecord != 1 {
			t.Fatalf("Ready = first %d have %v, want record 1", rdy.FirstRecord, rdy.HaveRecords)
		}
	})

	t.Run("no records", func(t *testing.T) {
		cfg := testConfig(t, 4)
		if rdy := mustBoot(t, cfg); rdy.HaveRecords {
			t.Fatalf("Ready.HaveRecords = true with first %d, want false", rdy.FirstRecord)
		}
	})
}

// TestBootIgnoresAJournalOverANewerCursor leaves recut.json in place
// after a later commit moved the cursor on. The boot reports the
// journal but writes nothing from it.
func TestBootIgnoresAJournalOverANewerCursor(t *testing.T) {
	f := newReplaceFixture(t)
	if err := f.commitB(t); err != nil {
		t.Fatalf("Commit B: %v", err)
	}
	if _, err := f.c.store.Apply([]domain.StateDiffEntry{{Path: leafPath(10), Value: []byte{10}}}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	root, err := f.c.store.Root()
	if err != nil {
		t.Fatalf("Root: %v", err)
	}
	posC := Position{LastInputSeq: 9, PostStateRoot: root, MomentumHeight: 10, MomentumHash: canonHash(10, 0), NextOrdinal: 11, NextBatchID: 3}
	recC := BatchRecord{BatchID: 2, Status: StatusBuilt, FirstInputSeq: 8, LastInputSeq: 9, PostStateRoot: root, DAHash: bundleFor(t, f.cfg, 9, root)}
	if err := Commit(f.cfg, f.c.store, posC, []BatchRecord{recC}, f.c.ring(6, 10)); err != nil {
		t.Fatalf("Commit C: %v", err)
	}
	f.c.store.Close()

	rdy := mustBoot(t, f.cfg)
	if rdy.Position != posC || !rdy.Recut || rdy.RecutFrom != 0 {
		t.Fatalf("Ready = position %+v, recut %v from %d, want C's position and a recut from 0", rdy.Position, rdy.Recut, rdy.RecutFrom)
	}
	if got, ok, err := ReadCursor(f.cfg.Layout); err != nil || !ok || got != posC {
		t.Fatalf("cursor = %+v, %v, %v, want C's position", got, ok, err)
	}
	if got, ok, err := ReadBatchRecord(f.cfg.Layout, 2); err != nil || !ok || !reflect.DeepEqual(got, recC) {
		t.Fatalf("record 2 = %+v, %v, %v, want C's", got, ok, err)
	}
	if got := snapshotHeights(t, f.cfg.Layout); !slices.Contains(got, 10) {
		t.Fatalf("snapshot heights = %v, want C's at 10 kept", got)
	}
	if got, err := ReadMomentumWindow(f.cfg.Layout); err != nil || got[len(got)-1].Height != 10 {
		t.Fatalf("recorded window = %v, %v, want one ending at 10", got, err)
	}
}

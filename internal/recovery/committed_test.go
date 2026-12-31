package recovery

import (
	"errors"
	"reflect"
	"testing"
)

// TestBootKeepsTheRecordsOfTheLastCommit boots under an anchor at each
// batch, with positions that name none, one, some and more than all of the
// batches below them.
func TestBootKeepsTheRecordsOfTheLastCommit(t *testing.T) {
	const n = 6 // batches 1 to 6, one an input
	for _, tc := range []struct {
		committed uint64
		anchor    uint64
		want      []uint64 // reported
		kept      []uint64 // on disk after the boot
	}{
		// A position of an earlier build: only what is above the anchor.
		{0, 4, []uint64{5, 6}, []uint64{4, 5, 6}},
		{0, 6, nil, []uint64{6}},
		{1, 4, []uint64{5, 6}, []uint64{4, 5, 6}},
		{1, 6, []uint64{6}, []uint64{6}},
		{3, 4, []uint64{4, 5, 6}, []uint64{4, 5, 6}},
		{3, 6, []uint64{4, 5, 6}, []uint64{4, 5, 6}},
		{4, 5, []uint64{3, 4, 5, 6}, []uint64{3, 4, 5, 6}},
		{99, 6, []uint64{1, 2, 3, 4, 5, 6}, []uint64{1, 2, 3, 4, 5, 6}},
	} {
		cfg := buildTree(t, 4, n)
		cfg.Momenta = newChainSource(n+3, 0)
		pos, _, err := ReadCursor(cfg.Layout)
		if err != nil {
			t.Fatal(err)
		}
		pos.Committed = tc.committed
		if err := writeJSON(cfg.Layout.Cursor, pos, privateFileMode); err != nil {
			t.Fatal(err)
		}
		at := bootRecord(t, cfg, tc.anchor)
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: at.LastInputSeq, PostStateRoot: at.PostStateRoot}, have: true}
		rdy := mustBoot(t, cfg)
		if got := unfinalizedIDs(rdy); !reflect.DeepEqual(got, append([]uint64{}, tc.want...)) {
			t.Errorf("committed %d, anchor %d: reports %v, want %v", tc.committed, tc.anchor, got, tc.want)
		}
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, tc.kept) {
			t.Errorf("committed %d, anchor %d: keeps %v, want %v", tc.committed, tc.anchor, got, tc.kept)
		}
		if !rdy.HaveRecords || rdy.FirstRecord != tc.kept[0] {
			t.Errorf("committed %d, anchor %d: first record %d (%v), want %d", tc.committed, tc.anchor, rdy.FirstRecord, rdy.HaveRecords, tc.kept[0])
		}
	}
}

// TestBootFinishesARecutThatKnowsNoCommitted has 0.1.1 start a re-cut over
// a cursor of this build and end in the middle: the cursor it copied into
// recut.json has lost its Committed.
func TestBootFinishesARecutThatKnowsNoCommitted(t *testing.T) {
	f := newReplaceFixture(t)
	defer func(old func(uint64) error) { afterReplacedRecord = old }(afterReplacedRecord)
	cut := errors.New("cut short")
	afterReplacedRecord = func(uint64) error { return cut }
	if err := f.commitB(t); !errors.Is(err, cut) {
		t.Fatalf("Commit B: %v", err)
	}
	cursor := f.posA
	cursor.Committed = 3
	if err := writeJSON(f.cfg.Layout.Cursor, cursor, privateFileMode); err != nil {
		t.Fatal(err)
	}
	mustBoot(t, f.cfg)
	if got, ok, err := ReadCursor(f.cfg.Layout); err != nil || !ok || got != f.posB {
		t.Fatalf("cursor = %+v, %v, %v, want B's position %+v", got, ok, err, f.posB)
	}
	if got := recordIDs(t, f.cfg.Layout); !reflect.DeepEqual(got, []uint64{0, 1}) {
		t.Fatalf("records %v, want B's", got)
	}

	// Any other cursor still means that the commit is over.
	other := cursor
	other.LastInputSeq++
	if err := writeJSON(f.cfg.Layout.Cursor, other, privateFileMode); err != nil {
		t.Fatal(err)
	}
	if err := finishRecut(f.cfg, readJournal(t, f.cfg.Layout)); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := ReadCursor(f.cfg.Layout); got != other {
		t.Fatalf("cursor = %+v, want it left at %+v", got, other)
	}
}

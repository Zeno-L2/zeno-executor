package runtime

import (
	"os"
	"testing"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// supersededAndFinalized stops an executor holding two own batches, 0
// (heights 1..2) and 1 (heights 3..4). Another pillar's batch 0 over
// heights 1..4 is then accepted and finalized, so the finalized anchor
// ends at own batch 1's last input with the same root. It returns the
// accepted batch and the stopped run's config, cursor and source.
func supersededAndFinalized(t *testing.T) (codec.BatchCommitment, Config, *fakeCursor, *chainSource) {
	t.Helper()
	paired := naturalPaired(t)
	whole := naturalRun(t, variedChain(15), 4)
	if len(whole) != 1 {
		t.Fatalf("natural run made %d batches, want 1", len(whole))
	}
	if whole[0].LastInputSeq != paired[1].LastInputSeq || whole[0].PostStateRoot != paired[1].PostStateRoot {
		t.Fatalf("the accepted batch must end where own batch 1 ends, with its root")
	}
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(1, othersOf(whole))
	cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: whole[0].LastInputSeq, PostStateRoot: whole[0].PostStateRoot}, true}
	return whole[0], cfg, cur, l.src
}

// bundleStored reports whether the bundle of c is in cfg's store.
func bundleStored(t *testing.T, cfg Config, c codec.BatchCommitment) bool {
	t.Helper()
	_, err := os.Stat(recovery.BundlePath(layoutOf(t, cfg).Bundles, c.DAHash))
	return err == nil
}

// requireRecordInputs fails unless batch record id holds exactly the
// inputs of want.
func requireRecordInputs(t *testing.T, cfg Config, id uint64, want codec.BatchCommitment) {
	t.Helper()
	got, ok := recordAt(t, cfg, id)
	if !ok || got.FirstInputSeq != want.FirstInputSeq || got.LastInputSeq != want.LastInputSeq {
		t.Fatalf("record %d = %t inputs %d-%d, want inputs %d-%d", id, ok, got.FirstInputSeq, got.LastInputSeq, want.FirstInputSeq, want.LastInputSeq)
	}
}

// TestFollowAfterRestartPastAFinalizedForeignBatch restarts with no
// further input: the executor re-cuts its batch 0 to the accepted
// entry, storing that batch's bundle.
func TestFollowAfterRestartPastAFinalizedForeignBatch(t *testing.T) {
	accepted, cfg, _, src := supersededAndFinalized(t)
	l := startRun(t, cfg, src, &countingDomain{})
	l.waitFor("the accepted batch 0's bundle stored", func() bool { return bundleStored(t, cfg, accepted) })
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// TestFollowAfterRestartPastAFinalizedForeignBatchNextInput restarts
// and adds the next momentum's inputs: batch 0 becomes the accepted
// entry and those inputs form batch 1, Settlement's next batch.
func TestFollowAfterRestartPastAFinalizedForeignBatchNextInput(t *testing.T) {
	nat := naturalPerMomentum(t)
	accepted, cfg, _, src := supersededAndFinalized(t)
	l := startRun(t, cfg, src, &countingDomain{})
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	requireExactRecord(t, cfg, 0, accepted)
	requireRecordInputs(t, cfg, 1, nat[4])
	if got := nextBatchIDOf(t, cfg); got != 2 {
		t.Fatalf("cursor NextBatchID = %d, want 2", got)
	}
}

// TestFollowAfterRestartBeforeTheForeignBatchFinalizes is the control:
// the same restart while the foreign batch is accepted but not yet
// finalized (no anchor) re-cuts batch 0 to the accepted entry.
func TestFollowAfterRestartBeforeTheForeignBatchFinalizes(t *testing.T) {
	accepted, cfg, _, src := supersededAndFinalized(t)
	cfg.Anchors = noAnchor{}
	l := startRun(t, cfg, src, &countingDomain{})
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	requireExactRecord(t, cfg, 0, accepted)
}

// TestFollowAfterRestartPastAFinalizedForeignBatchCommitsWithTheNextInput
// restarts twice. The first restart stores the accepted bundle and
// leaves own record 0 in place, because the re-cut commits only with
// the next input. The second restart repeats the re-cut and commits it
// with that input.
func TestFollowAfterRestartPastAFinalizedForeignBatchCommitsWithTheNextInput(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	accepted, cfg, _, src := supersededAndFinalized(t)
	l := startRun(t, cfg, src, &countingDomain{})
	l.waitFor("the accepted batch 0's bundle stored", func() bool { return bundleStored(t, cfg, accepted) })
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if c0, ok := recordAt(t, cfg, 0); !ok || c0.LastInputSeq != paired[0].LastInputSeq {
		t.Fatalf("record 0 = %t ending at input %d, want own batch 0 ending at %d", ok, c0.LastInputSeq, paired[0].LastInputSeq)
	}
	if got := nextBatchIDOf(t, cfg); got != 2 {
		t.Fatalf("cursor NextBatchID = %d, want 2", got)
	}

	l = startRun(t, cfg, src, &countingDomain{})
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	requireExactRecord(t, cfg, 0, accepted)
	requireRecordInputs(t, cfg, 1, nat[4])
	if got := nextBatchIDOf(t, cfg); got != 2 {
		t.Fatalf("cursor NextBatchID = %d, want 2", got)
	}
}

// TestFollowAfterRestartPastFinalizedForeignBatchesSplitDifferently
// holds own batches 0 (heights 1..2) and 1 (heights 3..4) against
// another pillar's finalized 0 (height 1) and 1 (heights 2..4). The
// anchor's batch has own batch 1's id, last input and root, and the
// executor re-cuts both batches to the accepted ones.
func TestFollowAfterRestartPastFinalizedForeignBatchesSplitDifferently(t *testing.T) {
	paired := naturalPaired(t)
	foreign := naturalRun(t, variedChain(15), 1, 4)
	if len(foreign) != 2 {
		t.Fatalf("natural run made %d batches, want 2", len(foreign))
	}
	if foreign[1].LastInputSeq != paired[1].LastInputSeq || foreign[1].PostStateRoot != paired[1].PostStateRoot {
		t.Fatalf("foreign batch 1 must end where own batch 1 ends, with its root")
	}
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(2, othersOf(foreign))
	cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: foreign[1].LastInputSeq, PostStateRoot: foreign[1].PostStateRoot}, true}

	l = startRun(t, cfg, l.src, &countingDomain{})
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	requireExactRecord(t, cfg, 0, foreign[0])
	requireExactRecord(t, cfg, 1, foreign[1])
	requireRecordInputs(t, cfg, 2, naturalPerMomentum(t)[4])
	if got := nextBatchIDOf(t, cfg); got != 3 {
		t.Fatalf("cursor NextBatchID = %d, want 3", got)
	}
}

// TestFollowAfterRestartPastFinalizedForeignBatchesBelowTheAnchor holds
// own batches 0 (height 1), 1 (heights 2..3) and 2 (height 4) against
// another pillar's finalized 0 (heights 1..2), 1 (height 3) and 2
// (height 4). Own batch 2 matches the anchor's batch, so the split
// lies wholly below it, and the executor still re-cuts 0 and 1 and
// stores their bundles.
func TestFollowAfterRestartPastFinalizedForeignBatchesBelowTheAnchor(t *testing.T) {
	src := &chainSource{}
	cfg := validConfig(t, src)
	cur := &fakeCursor{}
	cfg.Cursor = cur
	chain := variedChain(15)
	l := startRun(t, cfg, src, &countingDomain{})
	for _, c := range []uint64{1, 3, 4} {
		l.step(chain, c+cfg.ConfirmationDepth)
	}
	waitNextBatchID(t, cfg, 3)
	own2, ok := recordAt(t, cfg, 2)
	if !ok {
		t.Fatal("own batch record 2 does not exist")
	}

	foreign := naturalRun(t, variedChain(15), 2, 3, 4)
	if len(foreign) != 3 {
		t.Fatalf("natural run made %d batches, want 3", len(foreign))
	}
	if foreign[2].LastInputSeq != own2.LastInputSeq || foreign[2].PostStateRoot != own2.PostStateRoot {
		t.Fatalf("foreign batch 2 must end where own batch 2 ends, with its root")
	}
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(3, othersOf(foreign))
	cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: foreign[2].LastInputSeq, PostStateRoot: foreign[2].PostStateRoot}, true}

	l = startRun(t, cfg, src, &countingDomain{})
	l.waitFor("the bundles of foreign batches 0 and 1 stored", func() bool {
		return bundleStored(t, cfg, foreign[0]) && bundleStored(t, cfg, foreign[1])
	})
	l.step(chain, 5+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	requireExactRecord(t, cfg, 0, foreign[0])
	requireExactRecord(t, cfg, 1, foreign[1])
	if got := nextBatchIDOf(t, cfg); got != 4 {
		t.Fatalf("cursor NextBatchID = %d, want 4", got)
	}
}

// TestBootPrunesRecordsSettlementAcceptedAsBuilt holds own batches 0
// to 4, one momentum each, which Settlement accepted as built. Under
// an anchor at batch 3, boot deletes records 0, 1 and 2.
func TestBootPrunesRecordsSettlementAcceptedAsBuilt(t *testing.T) {
	src := &chainSource{}
	cfg := validConfig(t, src)
	cur := &fakeCursor{}
	cfg.Cursor = cur
	chain := variedChain(15)
	l := startRun(t, cfg, src, scriptDomain{})
	for h := uint64(1); h <= 5; h++ {
		l.step(chain, h+cfg.ConfirmationDepth)
	}
	waitNextBatchID(t, cfg, 5)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	nat := naturalPerMomentum(t)
	cur.accept(5, othersOf(nat[:5]))
	cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: nat[3].LastInputSeq, PostStateRoot: nat[3].PostStateRoot}, true}
	l = startRun(t, cfg, src, scriptDomain{})
	l.waitFor("record 0 deleted", func() bool {
		_, ok := recordAt(t, cfg, 0)
		return !ok
	})
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	for _, id := range []uint64{0, 1, 2} {
		requireNoRecord(t, cfg, id)
	}
	requireExactRecord(t, cfg, 3, nat[3])
	requireExactRecord(t, cfg, 4, nat[4])
	cur.mu.Lock()
	reads := cur.acceptedCalls
	cur.mu.Unlock()
	if reads < 1 {
		t.Fatalf("accepted reads = %d, want at least 1", reads)
	}
}

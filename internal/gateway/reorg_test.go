package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// fork gives the momenta of s from height up other hashes, marked with
// mark: a reorg replaces them.
func fork(s *fakeSettlement, height uint64, mark byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hashAt == nil {
		s.hashAt = map[uint64]types.Hash{}
	}
	for h := height; h <= 100; h++ {
		s.hashAt[h] = types.Hash{mark, byte(h)}
	}
}

// swapSends exchanges the sends of the inputs with global indexes a and b.
func swapSends(list []admittedInput, a, b uint64) {
	at := func(g uint64) int {
		return slices.IndexFunc(list, func(in admittedInput) bool { return in.gidx == g })
	}
	i, j := at(a), at(b)
	list[i].send, list[j].send = list[j].send, list[i].send
}

// countingAt counts the views it opens, by height, and fails those in
// fail.
type countingAt struct {
	*fakeSettlement
	n    int
	fail map[uint64]error
}

func (c *countingAt) At(h uint64) (SettlementView, error) {
	c.n++
	if err := c.fail[h]; err != nil {
		return nil, err
	}
	return c.fakeSettlement.At(h)
}

// TestChainTakesBackAReorg replaces the momentum the last poll read
// Settlement at, as a reorg deeper than confirmationDepth does.
func TestChainTakesBackAReorg(t *testing.T) {
	pristine, cs := buildA(t)
	// start verifies batches 0 to 2, which momenta 2, 6 and 8 accepted,
	// at height 10, and leaves 3 and 4 pending.
	start := func(t *testing.T) (string, *rig, *fakeSettlement) {
		t.Helper()
		dir := t.TempDir()
		copyDir(t, pristine, dir)
		s := newFakeSettlement()
		s.height = 10
		s.admitted = honestA()
		s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 8, 3: 12}
		fork(s, 1, 0xA0)
		s.accept(cs[0], 20)
		s.accept(cs[1], 5000)
		s.accept(cs[2], 5000)
		r := newIndexedChain(t, dir, s)
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		return dir, r, s
	}
	// other is the history whose batch 2 has other effects.
	otherDir := t.TempDir()
	hist := historyA()
	hist[2][1].effects = success(put(pC, "other"))
	other := buildHistory(t, otherDir, nil, hist)
	// likeNew requires r's index to hold what a new gateway's does.
	likeNew := func(t *testing.T, dir string, r *rig, s *fakeSettlement) {
		t.Helper()
		fresh := newIndexedChain(t, dir, s)
		doPoll(t, fresh)
		senders := func(key string) bool { return strings.HasPrefix(key, pfxSender) } // kept for good
		if a, b := indexEntries(t, r.idx, senders), indexEntries(t, fresh.idx, senders); !maps.Equal(a, b) {
			t.Fatalf("the index holds\n%v\na new one\n%v", a, b)
		}
	}
	retracted := func(r *rig, kind string, id int) int {
		return r.log.count(fmt.Sprintf("%s batch %d retracted", kind, id))
	}

	t.Run("another batch at the same height", func(t *testing.T) {
		_, r, s := start(t)
		fork(s, 7, 0xB0)
		s.accept(other[2], 5000)
		requireTags(t, doPoll(t, r), 1, 1, -1, StatusSyncing)
	})

	t.Run("another batch", func(t *testing.T) {
		dir, r, s := start(t)
		fork(s, 7, 0xB0)
		s.height = 12
		s.accept(other[2], 5000)
		// The executor has not re-cut yet.
		requireTags(t, doPoll(t, r), 1, 1, -1, StatusSyncing)
		if n := retracted(r, "accepted", 2); n != 1 || r.log.count("WARN", "had read Settlement at") != 1 {
			t.Fatalf("batch 2 was retracted %d times:\n%s", n, r.log.dump())
		}
		copyBatch(t, otherDir, dir, other[2])
		copyBatch(t, otherDir, dir, other[3])
		removeRecord(t, dir, 4)
		h := doPoll(t, r)
		requireTags(t, h, 3, 2, -1, StatusOK)
		if h.Latest.PostStateRoot != other[2].PostStateRoot {
			t.Fatalf("latest has root %s, want %s", h.Latest.PostStateRoot, other[2].PostStateRoot)
		}
		likeNew(t, dir, r, s)
		if r.log.count("ALARM") != 0 {
			t.Fatalf("an alarm:\n%s", r.log.dump())
		}
	})

	t.Run("the same batch, accepted later", func(t *testing.T) {
		dir, r, s := start(t)
		fork(s, 7, 0xB0)
		s.height, s.acceptAt[2] = 11, 12
		s.next, s.hidden[2] = 2, true
		h := doPoll(t, r)
		requireTags(t, h, 4, 1, -1, StatusOK)
		if isVerified(h, 2) {
			t.Fatal("batch 2 is verified without an entry")
		}
		s.height, s.next, s.hidden[2] = 12, 3, false
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		likeNew(t, dir, r, s)
	})

	t.Run("the same batch over other inputs", func(t *testing.T) {
		// The entry is the same on the new chain, and the inputs are not.
		_, r, s := start(t)
		fork(s, 7, 0xB0)
		s.height = 12
		swapSends(s.admitted, 4, 6)
		h := doPoll(t, r)
		if h.Status != StatusInconsistent || *h.InconsistentAt != 2 || !isVerified(h, 1) || isVerified(h, 2) {
			t.Fatalf("head = %+v, want INCONSISTENT at 2", h)
		}
	})

	t.Run("a correct batch over other inputs", func(t *testing.T) {
		// Batch 2 is pending and the last one checked, so its inputs are
		// kept.
		dir := t.TempDir()
		copyDir(t, pristine, dir)
		removeRecord(t, dir, 3)
		removeRecord(t, dir, 4)
		s := newFakeSettlement()
		s.height = 10
		s.admitted = honestA()
		fork(s, 1, 0xA0)
		s.accept(cs[0], 5000)
		s.accept(cs[1], 5000)
		r := newTestChain(t, dir, s)
		requireTags(t, doPoll(t, r), 2, 1, -1, StatusOK)

		fork(s, 3, 0xB0)
		s.height = 12
		swapSends(s.admitted, 4, 6)
		// The executor has not re-cut yet, and the record it has is not
		// the inputs of this chain.
		if err := r.c.Poll(context.Background()); !errors.Is(err, errNotAdmitted) {
			t.Fatalf("Poll = %v, want an error wrapping errNotAdmitted", err)
		}
		requireTags(t, r.c.Head(), 1, 1, -1, StatusOK)
		hist := historyA()
		hist[2][0].send, hist[2][1].send = hashOfIndex(6), hashOfIndex(4)
		from := t.TempDir()
		re := buildHistory(t, from, nil, hist)
		copyBatch(t, from, dir, re[2])
		s.accept(re[2], 5000)
		requireTags(t, doPoll(t, r), 2, 2, -1, StatusOK)
	})

	t.Run("a pending record refused on the other chain", func(t *testing.T) {
		dir := t.TempDir()
		copyDir(t, pristine, dir)
		s := newFakeSettlement()
		s.height = 10
		s.admitted = honestA()
		swapSends(s.admitted, 4, 6)
		fork(s, 1, 0xA0)
		s.accept(cs[0], 5000)
		s.accept(cs[1], 5000)
		r := newTestChain(t, dir, s)
		if err := r.c.Poll(context.Background()); !errors.Is(err, errNotAdmitted) {
			t.Fatalf("Poll = %v, want an error wrapping errNotAdmitted", err)
		}
		fork(s, 3, 0xB0)
		s.height = 12
		swapSends(s.admitted, 4, 6)
		requireTags(t, doPoll(t, r), 4, 1, -1, StatusOK)
	})

	t.Run("another finality", func(t *testing.T) {
		_, r, s := start(t)
		fork(s, 2, 0xB0)
		s.edit(0, func(e *definition.BatchEntry) { e.FinalizeAtHeight = 30 })
		s.height = 20
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		s.height = 30
		requireTags(t, doPoll(t, r), 4, 2, 0, StatusOK)
	})

	t.Run("another runtimeConfig", func(t *testing.T) {
		_, r, s := start(t)
		cfg := codec.Phase1RuntimeConfig()
		cfg.MaxCallPayload++
		fork(s, 2, 0xB0)
		s.height = 12
		s.record = &definition.DomainRecord{StfSpecHash: types.Hash{0x77}, RuntimeConfig: cfg.Encode()}
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if got, _ := r.c.runtimeConfig(); got != cfg || r.c.domainRecord().StfSpecHash != (types.Hash{0x77}) || r.c.configs.base != cfg {
			t.Fatalf("the engine goes on under the other chain's record: %+v, timeline %+v", got, r.c.configs)
		}
	})

	t.Run("from the first replaced batch", func(t *testing.T) {
		for _, tc := range []struct {
			height uint64 // of the reorg
			kind   string
			id     int // -1 when it replaced no batch
		}{{19, "", -1}, {17, "", -1}, {15, "", -1}, {14, "accepted", 3}, {9, "accepted", 3}, {8, "accepted", 2}, {7, "accepted", 2}, {6, "accepted", 1}, {3, "accepted", 1}, {2, "accepted", 0}} {
			dir, r, s := start(t)
			// Batch 3 was pending, and a poll at 14 found it accepted.
			s.accept(cs[3], 5000)
			s.height = 14
			requireTags(t, doPoll(t, r), 4, 3, -1, StatusOK)
			s.height = 18
			requireTags(t, doPoll(t, r), 4, 3, -1, StatusOK)
			fork(s, tc.height, 0xB0)
			s.height = 19
			requireTags(t, doPoll(t, r), 4, 3, -1, StatusOK)
			if n, want := r.log.count("WARN", "had read Settlement at"), min(1, int(18/tc.height)); n != want {
				t.Fatalf("reorg from %d: %d lines say so, want %d", tc.height, n, want)
			}
			if n := r.log.count("retracted"); tc.id < 0 && n != 0 || tc.id >= 0 && (n != 1 || retracted(r, tc.kind, tc.id) != 1) {
				t.Fatalf("reorg from %d, want %s batch %d retracted:\n%s", tc.height, tc.kind, tc.id, r.log.dump())
			}
			likeNew(t, dir, r, s)
			// The next poll goes on from the new chain.
			lines := r.log.count("WARN", "had read Settlement at")
			doPoll(t, r)
			if n := r.log.count("WARN", "had read Settlement at"); n != lines {
				t.Fatalf("reorg from %d: the next poll takes it back again", tc.height)
			}
		}
	})

	t.Run("a node below the last poll", func(t *testing.T) {
		dir, r, s := start(t)
		now := time.Unix(1_000_000, 0)
		r.c.now = func() time.Time { return now }
		// It serves the other chain, where batch 2 is another.
		before, was := s.hashAt, s.entries[2]
		s.hashAt = nil
		fork(s, 1, 0xB0)
		s.height = 9
		s.accept(other[2], 5000)
		copyBatch(t, otherDir, dir, other[2])
		below := func(lines int) {
			t.Helper()
			begin := now
			for ; now.Sub(begin) < 12*time.Minute; now = now.Add(20 * time.Second) {
				h := doPoll(t, r)
				status, want := StatusOK, lines
				if d := now.Sub(begin); d >= 11*time.Minute {
					status, want = StatusSyncing, lines+2
				} else if d >= time.Minute {
					status, want = StatusSyncing, lines+1
				}
				requireTags(t, h, 4, 2, -1, status)
				if h.Latest.PostStateRoot != cs[2].PostStateRoot {
					t.Fatal("a batch of the other chain was accepted")
				}
				if n := r.log.count("WARN", "confirmed height is"); n != want {
					t.Fatalf("after %s: %d lines about the height, want %d", now.Sub(begin), n, want)
				}
			}
		}
		below(0)
		// Back on the first chain nothing has happened.
		s.hashAt, s.entries[2] = before, was
		s.height = 12
		copyBatch(t, pristine, dir, cs[2])
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := r.log.count("retracted"); n != 0 {
			t.Fatalf("%d retractions:\n%s", n, r.log.dump())
		}
		s.height = 11
		below(2)
	})

	t.Run("a read that fails", func(t *testing.T) {
		_, r, s := start(t)
		boom := errors.New("boom")
		w := &countingAt{fakeSettlement: s}
		r.c.cfg.Settlement = w
		fork(s, 7, 0xB0)
		s.height, s.next, s.hidden[2] = 12, 2, true
		// The last poll's momentum, and then the one that accepted batch 1.
		for _, h := range []uint64{10, 6} {
			w.fail = map[uint64]error{h: boom}
			for range 2 {
				if err := r.c.Poll(context.Background()); !errors.Is(err, boom) {
					t.Fatalf("height %d fails: Poll = %v", h, err)
				}
				requireTags(t, r.c.Head(), 4, 2, -1, StatusOK)
			}
		}
		if n := r.log.count("WARN"); n != 0 {
			t.Fatalf("%d warnings before anything is known:\n%s", n, r.log.dump())
		}
		w.fail = nil
		requireTags(t, doPoll(t, r), 4, 1, -1, StatusOK)
	})

	t.Run("an index write that fails", func(t *testing.T) {
		dir := t.TempDir()
		copyDir(t, pristine, dir)
		s := newFakeSettlement()
		s.height = 10
		s.admitted = honestA()
		s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 8}
		fork(s, 1, 0xA0)
		for i := range 3 {
			s.accept(cs[i], 5000)
		}
		storage := t.TempDir()
		open := func() *Index {
			x, err := openIndex(storage, 1, &fakeSenders{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = x.Close() })
			return x
		}
		r := newTestChain(t, dir, s)
		r.idx = open()
		r.c.cfg.Index = r.idx
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)

		fork(s, 7, 0xB0)
		s.height = 12
		s.accept(other[2], 5000)
		copyBatch(t, otherDir, dir, other[2])
		copyBatch(t, otherDir, dir, other[3])
		removeRecord(t, dir, 4)
		if err := r.idx.Close(); err != nil {
			t.Fatal(err)
		}
		if err := r.c.Poll(context.Background()); err == nil {
			t.Fatal("Poll went on over an index it cannot write")
		}
		r.idx = open()
		r.c.cfg.Index = r.idx
		requireTags(t, doPoll(t, r), 3, 2, -1, StatusOK)
		likeNew(t, dir, r, s)
	})

	for _, ahead := range []bool{false, true} {
		t.Run(fmt.Sprintf("while a restarted gateway catches up, its index final above the snapshot %v", ahead), func(t *testing.T) {
			dir := t.TempDir()
			copyDir(t, pristine, dir)
			s := newFakeSettlement()
			s.height = 10
			s.admitted = honestA()
			s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 8}
			fork(s, 1, 0xA0)
			for i := range 3 {
				s.accept(cs[i], 5000)
			}
			storage := t.TempDir()
			c, _ := openTestChain(t, storage, dir, s)
			requireTags(t, doPollChain(t, c), 4, 2, -1, StatusOK)
			closeChain(t, c)

			// Its index holds batch 2 as accepted, and it has come to batch 0.
			c, _ = openTestChain(t, storage, dir, s)
			bundle := recovery.BundlePath(layoutOf(dir).Bundles, cs[1].DAHash)
			if err := os.Rename(bundle, bundle+".away"); err != nil {
				t.Fatal(err)
			}
			requireTags(t, doPollChain(t, c), 0, 0, -1, StatusSyncing)
			if err := os.Rename(bundle+".away", bundle); err != nil {
				t.Fatal(err)
			}
			if ahead {
				if err := c.index().finalize(1); err != nil {
					t.Fatal(err)
				}
			}
			fork(s, 7, 0xB0)
			s.height = 12
			s.accept(other[2], 5000)
			copyBatch(t, otherDir, dir, other[2])
			copyBatch(t, otherDir, dir, other[3])
			removeRecord(t, dir, 4)
			requireTags(t, doPollChain(t, c), 3, 2, -1, StatusOK)
		})
	}

	t.Run("a send with another input", func(t *testing.T) {
		// A chunked input's arguments come from the attempt its finalize
		// consumed, which can be another one on the new chain.
		_, r, s := start(t)
		r.senders.fail = func(h types.Hash) error {
			if h == hashOfIndex(6) {
				return fmt.Errorf("another attempt: %w", errNotDomainInput)
			}
			return nil
		}
		fork(s, 7, 0xB0)
		s.height = 12
		if h := doPoll(t, r); h.Status != StatusInconsistent || *h.InconsistentAt != 2 {
			t.Fatalf("head = %+v, want INCONSISTENT at 2", h)
		}
	})

	t.Run("no proven read right after it", func(t *testing.T) {
		_, r, s := start(t)
		fork(s, 7, 0xB0)
		s.height, s.pruned = 12, 100
		if err := r.c.Poll(context.Background()); err == nil {
			t.Fatal("Poll went on")
		}
		requireTags(t, r.c.Head(), 1, 1, -1, StatusSyncing)
	})

	t.Run("an old momentum without a state root", func(t *testing.T) {
		dir, r, s := start(t)
		for id := range uint64(5) {
			removeRecord(t, dir, id)
		}
		fork(s, 1, 0xB0)
		s.stateRootFrom, s.height = 11, 14
		s.next, s.hidden = 0, map[uint64]bool{0: true, 1: true, 2: true}
		requireTags(t, doPoll(t, r), -1, -1, -1, StatusOK)
	})

	t.Run("a batch the index holds as finalized", func(t *testing.T) {
		_, r, s := start(t)
		if err := r.idx.finalize(1); err != nil {
			t.Fatal(err)
		}
		fork(s, 2, 0xB0)
		s.height = 12
		if h := doPoll(t, r); h.Status != StatusInconsistent || *h.InconsistentAt != 0 {
			t.Fatalf("head = %+v, want INCONSISTENT at 0", h)
		}
	})

	t.Run("readers", func(t *testing.T) {
		_, r, s := start(t)
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for {
					select {
					case <-stop:
						return
					default:
					}
					l, p := r.c.readTag(tag{name: "latest"}), r.c.readTag(tag{name: "pending"})
					if !l.kept || !p.kept || p.root != p.version.Root() {
						t.Errorf("torn read: %+v %+v", l, p)
						return
					}
				}
			})
		}
		for i := range 20 {
			fork(s, 7, byte(i))
			requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		}
		close(stop)
		wg.Wait()
	})
}

// TestChainReorgReadsFewMomenta finds the first replaced batch of many.
func TestChainReorgReadsFewMomenta(t *testing.T) {
	const n = 40
	var hist [][]fixtureInput
	for i := range n {
		hist = append(hist, []fixtureInput{{index: uint64(i + 1), effects: success()}})
	}
	dir := t.TempDir()
	cs := buildHistory(t, dir, nil, hist)
	s := newFakeSettlement()
	s.height = 60
	s.acceptAt = map[uint64]uint64{}
	fork(s, 1, 0xA0)
	for i, c := range cs {
		s.acceptAt[uint64(i)] = uint64(2 + i)
		s.accept(c, 5000)
	}
	r := newTestChain(t, dir, s)
	w := &countingAt{fakeSettlement: s}
	r.c.cfg.Settlement = w
	requireTags(t, doPoll(t, r), n-1, n-1, -1, StatusOK)
	reads := func(height uint64) int {
		w.n, s.height = 0, height
		requireTags(t, doPoll(t, r), n-1, n-1, -1, StatusOK)
		return w.n
	}
	if got := reads(60); got != 1 {
		t.Fatalf("a poll at the same height read %d momenta, want 1", got)
	}
	if got := reads(61); got != 2 {
		t.Fatalf("a poll at the next height read %d momenta, want 2", got)
	}
	fork(s, 50, 0xB0)
	if got := reads(62); got > 2+6 {
		t.Fatalf("a reorg above %d batches read %d momenta, want at most 8", n, got)
	}
}

// TestChainReorgKeepsWhatIsBelow promotes a batch with a momentum above
// the one that accepted the batch after it. A reorg between the two
// changes neither, and a later one must not go back to them.
func TestChainReorgKeepsWhatIsBelow(t *testing.T) {
	dir, cs := buildA(t)
	for id := uint64(3); id < 5; id++ {
		removeRecord(t, dir, id)
	}
	s := newFakeSettlement()
	s.height = 10
	s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 11, 3: 12, 4: 30}
	fork(s, 1, 0xA0)
	s.accept(cs[0], 5000)
	s.accept(cs[1], 5000)
	r := newTestChain(t, dir, s)
	requireTags(t, doPoll(t, r), 2, 1, -1, StatusOK)
	s.height = 20
	s.accept(cs[2], 5000)
	s.accept(cs[3], 5000)
	pristine, _ := buildA(t)
	copyRecord(t, pristine, dir, 3)
	requireTags(t, doPoll(t, r), 3, 3, -1, StatusOK)
	for i, b := range r.c.batches[:3] {
		if next := r.c.batches[i+1]; b.in.height > next.in.height {
			t.Fatalf("batch %d rests on height %d, batch %d on %d", i, b.in.height, i+1, next.in.height)
		}
	}
	for _, height := range []uint64{15, 13} {
		fork(s, height, byte(height))
		s.height++
		requireTags(t, doPoll(t, r), 3, 3, -1, StatusOK)
	}
	if n := r.log.count("retracted"); n != 0 {
		t.Fatalf("%d retractions:\n%s", n, r.log.dump())
	}
}

// movingNode is a node whose views fail, as settlement.View does, once
// it has another momentum at their height. onEntry runs after each
// entry read.
type movingNode struct {
	*fakeSettlement
	onEntry func(id uint64)
}

type movingView struct {
	SettlementView
	n    *movingNode
	h    uint64
	hash types.Hash
}

func (n *movingNode) At(h uint64) (SettlementView, error) {
	v, err := n.fakeSettlement.At(h)
	if err != nil {
		return nil, err
	}
	_, _, hash := v.Momentum()
	return movingView{v, n, h, hash}, nil
}

func (v movingView) moved() error {
	v.n.mu.Lock()
	defer v.n.mu.Unlock()
	if v.n.hashOfView(v.h) != v.hash {
		return fmt.Errorf("the node has another momentum at height %d", v.h)
	}
	return nil
}

func (v movingView) Momentum() (uint64, uint64, types.Hash) { return v.h, 0, v.hash }

func (v movingView) InputSequenceCursor(d uint32) (*definition.InputSequenceCursor, error) {
	if err := v.moved(); err != nil {
		return nil, err
	}
	return v.SettlementView.InputSequenceCursor(d)
}

func (v movingView) DomainInputOrdinal(d uint32, o uint64) (*definition.DomainInputOrdinal, bool, error) {
	if err := v.moved(); err != nil {
		return nil, false, err
	}
	return v.SettlementView.DomainInputOrdinal(d, o)
}

func (v movingView) BatchEntry(d uint32, id uint64) (*definition.BatchEntry, bool, error) {
	if err := v.moved(); err != nil {
		return nil, false, err
	}
	e, ok, err := v.SettlementView.BatchEntry(d, id)
	if v.n.onEntry != nil {
		v.n.onEntry(id)
	}
	return e, ok, err
}

// TestChainReorgInsideAccept replaces the chain between the read of
// batch 1's entry and the reads that find its accepting momentum. Batch
// 1 is the same on both chains, and batch 0 has other inputs on the new
// one.
func TestChainReorgInsideAccept(t *testing.T) {
	dir, cs := buildA(t)
	for id := range uint64(5) {
		removeRecord(t, dir, id)
	}
	s := newFakeSettlement()
	s.height = 10
	s.admitted = honestA()
	s.acceptAt = map[uint64]uint64{0: 6, 1: 8}
	fork(s, 1, 0xA0)
	s.accept(cs[0], 5000)
	n := &movingNode{fakeSettlement: s}
	r := newTestChain(t, dir, s)
	r.c.cfg.Settlement = n
	requireTags(t, doPoll(t, r), 0, 0, -1, StatusOK)

	s.accept(cs[1], 5000)
	s.height = 12
	n.onEntry = func(id uint64) {
		if id == 1 {
			n.onEntry = nil
			fork(s, 3, 0xB0)
			swapSends(s.admitted, 1, 2)
		}
	}
	if err := r.c.Poll(context.Background()); err == nil {
		t.Fatal("Poll went on over two chains")
	}
	requireTags(t, r.c.Head(), 0, 0, -1, StatusSyncing)
	if h := doPoll(t, r); h.Status != StatusInconsistent || *h.InconsistentAt != 0 {
		t.Fatalf("head = %+v, want INCONSISTENT at 0", h)
	}
}

// TestSubscribeReorg requires an events subscription with the default
// tag to hear that an accepted batch is taken back.
func TestSubscribeReorg(t *testing.T) {
	_, _, cs, s, r, srv := subRig(t)
	fork(s, 1, 0xA0)
	s.acceptAt = map[uint64]uint64{0: 2, 1: 6}
	s.accept(cs[0], 5000)
	s.accept(cs[1], 5000)
	_, addr := serveHTTP(t, srv, nil)
	c := newWSClient(t, addr)
	c.subscribeOK(`["events",{"domainId":1}]`)
	rc := newWSClient(t, addr)
	receipt := rc.subscribeOK(fmt.Sprintf(`["receipt","%s"]`, hashOfIndex(1)))
	doPoll(t, r)
	requireEventsNote(t, c, 0, cs[0].DAHash, true, false, 1)
	requireReceiptNote(t, rc, receipt, 0, cs[0].DAHash, hashOfIndex(1), "latest", true, false)
	fork(s, 2, 0xB0)
	s.height, s.next, s.hidden = 12, 0, map[uint64]bool{0: true, 1: true}
	doPoll(t, r)
	requireEventsNote(t, c, 0, cs[0].DAHash, false, true, 0)
	requireEventsNote(t, c, 1, cs[1].DAHash, false, true, 0)
	requireReceiptNote(t, rc, receipt, 0, cs[0].DAHash, hashOfIndex(1), "pending", false, true)
	s.height, s.next, s.hidden = 13, 2, map[uint64]bool{}
	doPoll(t, r)
	requireEventsNote(t, c, 0, cs[0].DAHash, true, false, 1)
	c.none(100 * time.Millisecond)
}

// TestRemoteTakesBackAReorg follows a REMOTE domain over a reorg that
// takes back its newest batch for one poll.
func TestRemoteTakesBackAReorg(t *testing.T) {
	u := newHonestUpstream(t)
	s := u.remoteSettle(2)
	s.height = 10
	s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 8}
	fork(s, 1, 0xA0)
	c, _, _ := openRemote(t, t.TempDir(), s, u.url)
	requireTags(t, doPollChain(t, c), 2, 2, -1, StatusOK)
	fork(s, 7, 0xB0)
	s.height, s.next, s.hidden[2] = 11, 2, true
	requireTags(t, doPollChain(t, c), 1, 1, -1, StatusOK)
	s.height, s.next, s.hidden[2] = 12, 3, false
	requireTags(t, doPollChain(t, c), 2, 2, -1, StatusOK)
}

// TestBootTakesBackAReorg replaces momenta while the gateway is stopped.
func TestBootTakesBackAReorg(t *testing.T) {
	pristine, cs := buildA(t)
	hist := historyA()
	hist[2][1].effects = success(put(pC, "other"))
	otherDir := t.TempDir()
	other := buildHistory(t, otherDir, nil, hist)

	type setup struct {
		exec, storage string
		s             *fakeSettlement
		c             *Chain
	}
	// start verifies batches 0 to 2, which momenta 2, 6 and 8 accepted, at
	// height 10, leaves 3 and 4 pending, and stops.
	start := func(t *testing.T) *setup {
		t.Helper()
		u := &setup{exec: t.TempDir(), storage: t.TempDir(), s: newFakeSettlement()}
		copyDir(t, pristine, u.exec)
		s := u.s
		s.height = 10
		s.admitted = honestA()
		s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 8, 3: 12}
		fork(s, 1, 0xA0)
		s.accept(cs[0], 20)
		s.accept(cs[1], 5000)
		s.accept(cs[2], 5000)
		u.c, _ = openTestChain(t, u.storage, u.exec, s)
		if err := u.c.Poll(context.Background()); err != nil {
			t.Fatal(err)
		}
		requireTags(t, u.c.Head(), 4, 2, -1, StatusOK)
		closeChain(t, u.c)
		return u
	}
	poll := func(t *testing.T, c *Chain) Head {
		t.Helper()
		if err := c.Poll(context.Background()); err != nil {
			t.Fatal(err)
		}
		return c.Head()
	}
	// likeNew requires c's index to hold what a new gateway's does.
	likeNew := func(t *testing.T, u *setup, c *Chain) {
		t.Helper()
		fresh, _ := openTestChain(t, t.TempDir(), u.exec, u.s)
		poll(t, fresh)
		if a, b := indexDump(t, c.cfg.Index), indexDump(t, fresh.cfg.Index); !maps.Equal(a, b) {
			t.Fatalf("the index holds\n%v\na new one\n%v", a, b)
		}
	}
	// recut makes batch 2 the other one, in Settlement and with the
	// executor.
	recut := func(t *testing.T, u *setup) {
		t.Helper()
		u.s.accept(other[2], 5000)
		copyBatch(t, otherDir, u.exec, other[2])
		copyBatch(t, otherDir, u.exec, other[3])
		removeRecord(t, u.exec, 4)
	}

	t.Run("another batch", func(t *testing.T) {
		u := start(t)
		fork(u.s, 7, 0xB0)
		u.s.height = 12
		recut(t, u)
		c, log := openTestChain(t, u.storage, u.exec, u.s)
		if log.count("WARN", "while the gateway was stopped; batch 2 and") != 1 {
			t.Fatalf("boot lines:\n%s", log.dump())
		}
		requireMarker(t, c.cfg.Index, 1)
		h := poll(t, c)
		requireTags(t, h, 3, 2, -1, StatusOK)
		if h.Latest.PostStateRoot != other[2].PostStateRoot {
			t.Fatalf("latest has root %s, want %s", h.Latest.PostStateRoot, other[2].PostStateRoot)
		}
		likeNew(t, u, c)
	})

	t.Run("no batch yet", func(t *testing.T) {
		// Settlement has no batch 2 any more, and the executor cut it anew.
		u := start(t)
		fork(u.s, 7, 0xB0)
		u.s.height, u.s.next, u.s.hidden[2] = 12, 2, true
		copyBatch(t, otherDir, u.exec, other[2])
		copyBatch(t, otherDir, u.exec, other[3])
		removeRecord(t, u.exec, 4)
		c, _ := openTestChain(t, u.storage, u.exec, u.s)
		requireTags(t, poll(t, c), 3, 1, -1, StatusOK)
		likeNew(t, u, c)
	})

	t.Run("pending batches only", func(t *testing.T) {
		u := start(t)
		fork(u.s, 9, 0xB0)
		u.s.height = 12
		c, log := openTestChain(t, u.storage, u.exec, u.s)
		if log.count("WARN", "batch 3 and") != 1 {
			t.Fatalf("boot lines:\n%s", log.dump())
		}
		requireMarker(t, c.cfg.Index, 2)
		requireTags(t, poll(t, c), 4, 2, -1, StatusOK)
		likeNew(t, u, c)
	})

	t.Run("accepted after it was pending", func(t *testing.T) {
		// Batch 2 was checked at height 7, and momentum 8 accepted it. The
		// reorg replaces only the second.
		u := &setup{exec: t.TempDir(), storage: t.TempDir(), s: newFakeSettlement()}
		copyDir(t, pristine, u.exec)
		s := u.s
		s.height, s.next, s.hidden[2] = 7, 2, true
		s.admitted = honestA()
		s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 8, 3: 12}
		fork(s, 1, 0xA0)
		s.accept(cs[0], 5000)
		s.accept(cs[1], 5000)
		c, _ := openTestChain(t, u.storage, u.exec, s)
		if h := poll(t, c); h.Pending == nil || h.Pending.BatchID < 2 {
			t.Fatalf("setup: head = %+v, want batch 2 pending", h)
		}
		s.accept(cs[2], 5000)
		s.height, s.hidden[2] = 10, false
		requireTags(t, poll(t, c), 4, 2, -1, StatusOK)
		closeChain(t, c)
		fork(s, 8, 0xB0)
		s.height = 12
		recut(t, u)
		if c, _ = openTestChain(t, u.storage, u.exec, s); c.Head().Status == StatusInconsistent {
			t.Fatal("INCONSISTENT at boot")
		}
		requireTags(t, poll(t, c), 3, 2, -1, StatusOK)
		likeNew(t, u, c)
	})

	t.Run("no reorg", func(t *testing.T) {
		u := start(t)
		u.s.height = 12
		c, log := openTestChain(t, u.storage, u.exec, u.s)
		if log.count("WARN") != 0 {
			t.Fatalf("boot lines:\n%s", log.dump())
		}
		requireMarker(t, c.cfg.Index, 4)
		requireTags(t, poll(t, c), 4, 2, -1, StatusOK)
	})

	t.Run("between the boot and the first poll", func(t *testing.T) {
		u := start(t)
		c, _ := openTestChain(t, u.storage, u.exec, u.s)
		requireMarker(t, c.cfg.Index, 4)
		fork(u.s, 7, 0xB0)
		u.s.height = 12
		recut(t, u)
		requireTags(t, poll(t, c), 3, 2, -1, StatusOK)
		likeNew(t, u, c)
	})

	t.Run("the node is behind", func(t *testing.T) {
		// It has another batch 2, and is not where the gateway was. Only at
		// height 10 can it say whether that is a reorg.
		u := start(t)
		fork(u.s, 7, 0xB0)
		u.s.height, u.s.frontier = 9, 9
		recut(t, u)
		c, log := openTestChain(t, u.storage, u.exec, u.s)
		requireMarker(t, c.cfg.Index, 4)
		if h := poll(t, c); h.Status == StatusInconsistent || h.Latest != nil {
			t.Fatalf("head = %+v, want no batch and no verdict", h)
		}
		u.s.height, u.s.frontier = 12, 12
		requireTags(t, poll(t, c), 3, 2, -1, StatusOK)
		if log.count("ALARM") != 0 {
			t.Fatalf("an alarm:\n%s", log.dump())
		}
		likeNew(t, u, c)
	})

	t.Run("a manifest of an earlier build", func(t *testing.T) {
		// It does not say which momentum it rests on.
		u := start(t)
		x, err := openIndex(u.storage, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		for id := uint64(0); id <= 4; id++ {
			m, ok := manifestOf(t, x, id)
			if !ok {
				t.Fatalf("no manifest %d", id)
			}
			m.Height, m.Momentum = 0, types.Hash{}
			b, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if err := x.db.Put(ikey(pfxManifest, be64(id)), b, syncWrite); err != nil {
				t.Fatal(err)
			}
		}
		if err := x.Close(); err != nil {
			t.Fatal(err)
		}
		fork(u.s, 7, 0xB0)
		u.s.height = 12
		recut(t, u)
		c, _ := openTestChain(t, u.storage, u.exec, u.s)
		if h := c.Head(); h.Status != StatusInconsistent || *h.InconsistentAt != 2 {
			t.Fatalf("head = %+v, want INCONSISTENT at 2", h)
		}
	})
}

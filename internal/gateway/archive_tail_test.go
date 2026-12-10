package gateway

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
)

// A rebuild whose oldest read the node pruned leaves the cache on disk
// and fails with the archive-node requirement.
func TestRebuildNeedsAnArchiveNode(t *testing.T) {
	pristine, cs := buildA(t)
	exec := t.TempDir()
	copyDir(t, pristine, exec)

	boot := func(t *testing.T, pruned uint64) (*Chain, error, *logSink, string) {
		storage := t.TempDir()
		snaps := cachePathsFor(storage, 1).snapshots
		snapshotAt(t, snaps, []domain.StateDiffEntry{put(pD, "wrong")}, fixtureSTF, metaOf(2), cs[2].LastInputSeq)
		s := newFakeSettlement()
		s.height = 30
		acceptFinal(s, cs, 2)
		s.pruned = pruned
		sink := &logSink{}
		c, err := OpenChain(context.Background(), storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: exec}, s, &fakeSenders{}, sink.logf)
		if c != nil {
			t.Cleanup(func() { _ = c.Close() })
		}
		return c, err, sink, snaps
	}

	t.Run("a snapshot the rebuild would discard", func(t *testing.T) {
		c, err, sink, snaps := boot(t, fakeSubmittedAt+1)
		if c != nil || !errors.Is(err, settlement.ErrStateNotRetained) || !strings.Contains(err.Error(), "StateTreeArchive") {
			t.Fatalf("OpenChain = %v, %v; want ErrStateNotRetained naming StateTreeArchive", c, err)
		}
		if names := snapNames(t, snaps); len(names) != 1 || sink.count("discarding") != 0 {
			t.Fatalf("snapshots/ = %v, want the old snapshot kept\n%s", names, sink.dump())
		}
	})

	t.Run("a node that keeps the oldest height", func(t *testing.T) {
		c, err, sink, snaps := boot(t, fakeSubmittedAt)
		if err != nil || c == nil {
			t.Fatalf("OpenChain = %v, %v; want a chain", c, err)
		}
		if names := snapNames(t, snaps); len(names) != 0 || sink.count("discarding") != 1 {
			t.Fatalf("snapshots/ = %v, want the cache discarded\n%s", names, sink.dump())
		}
	})

	t.Run("an index rebuild", func(t *testing.T) {
		storage := t.TempDir()
		for _, f := range []string{"1/snapshots/a", "1/index/b"} {
			mkfile(t, filepath.Join(storage, f))
		}
		s := newFakeSettlement()
		s.height = 30
		acceptFinal(s, cs, 2)
		s.pruned = fakeSubmittedAt + 1
		sink := &logSink{}
		_, _, _, err := rebuildCache(context.Background(), storage, 1, s, s.record, &fakeSenders{}, "test", sink.logf)
		if !errors.Is(err, settlement.ErrStateNotRetained) {
			t.Fatalf("rebuildCache = %v, want ErrStateNotRetained", err)
		}
		for _, f := range []string{"1/snapshots/a", "1/index/b"} {
			if !exists(filepath.Join(storage, f)) {
				t.Errorf("%s was removed", f)
			}
		}
	})
}

// At most one AdmittedBefore runs per accepting momentum and batch,
// however many polls abandon it.
func TestAdmittedBeforeRunsOnceWhileAbandoned(t *testing.T) {
	r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) { s.admittedAt = map[uint64]uint64{6: 2} })
	fs := &faultSettlement{fakeSettlement: s}
	r.c.cfg.Settlement = fs
	r.c.readTimeout = 50 * time.Millisecond
	release := make(chan struct{})
	var started atomic.Int64
	hook := func(op string) {
		if op == "before" {
			started.Add(1)
			<-release
		}
	}
	fs.hook.Store(&hook)

	for i := 0; i < 3; i++ {
		if err := r.c.Poll(context.Background()); !errors.Is(err, errNoAnswer) {
			t.Fatalf("Poll %d = %v, want errNoAnswer", i, err)
		}
	}
	if n := started.Load(); n != 1 {
		t.Fatalf("%d AdmittedBefore reads started, want 1", n)
	}
	close(release)
	r.c.readTimeout = 30 * time.Second
	requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
	if n := started.Load(); n != 1 {
		t.Fatalf("%d AdmittedBefore reads started after the release, want 1", n)
	}
}

// A node that serves a different momentum below the accepting one, or
// a different entry at it, is a retry, never a verdict.
func TestAcceptedInputsNodeSkew(t *testing.T) {
	noVerdict := func(t *testing.T, r *rig) {
		t.Helper()
		if h := r.c.Head(); h.Status == StatusInconsistent {
			t.Fatalf("status %s, want a healthy domain\n%s", h.Status, r.log.dump())
		}
		if n := r.log.count("ALARM"); n != 0 {
			t.Fatalf("%d ALARM lines, want none:\n%s", n, r.log.dump())
		}
	}

	t.Run("the momentum below is not the parent, with no tail read", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) { s.parent = map[uint64]types.Hash{2: {9}} })
		err := r.c.Poll(context.Background())
		if err == nil || errors.Is(err, errNotAdmitted) || !strings.Contains(err.Error(), "parent") {
			t.Fatalf("Poll = %v, want a plain error naming the parent", err)
		}
		requireTags(t, r.c.Head(), -1, -1, -1, StatusSyncing)
		noVerdict(t, r)
		s.mu.Lock()
		s.parent = nil
		s.mu.Unlock()
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
	})

	t.Run("the entry at the accepting momentum differs", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			s.entryAt = func(h uint64, e *definition.BatchEntry) {
				if h == 2 {
					e.PostStateRoot = types.Hash{0xAB}
				}
			}
		})
		err := r.c.Poll(context.Background())
		if err == nil || errors.Is(err, errNotAdmitted) || !strings.Contains(err.Error(), "differs from the one at the confirmed height") {
			t.Fatalf("Poll = %v, want a plain error naming the entry", err)
		}
		requireTags(t, r.c.Head(), -1, -1, -1, StatusSyncing)
		noVerdict(t, r)
		s.mu.Lock()
		s.entryAt = nil
		s.mu.Unlock()
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
	})

	t.Run("a kept tail is not reused for another momentum below", func(t *testing.T) {
		failed := false
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			s.admittedAt = map[uint64]uint64{4: 2, 6: 2}
			s.ordinalFail = func(o uint64) error {
				if o == 4 && s.beforeCalls >= 1 && !failed {
					failed = true
					return errors.New("boom")
				}
				return nil
			}
		})
		if err := r.c.Poll(context.Background()); err == nil {
			t.Fatal("Poll = nil, want the ordinal read's error")
		}
		s.mu.Lock()
		s.hashAt = map[uint64]types.Hash{1: {7}}
		s.mu.Unlock()
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := beforeCallCount(s); n != 2 {
			t.Fatalf("AdmittedBefore called %d times, want 2", n)
		}
	})
}

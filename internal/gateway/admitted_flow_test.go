package gateway

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// allAdmittedAt makes momentum r the one that admitted every input of
// honestA.
func allAdmittedAt(r uint64) map[uint64]uint64 {
	m := make(map[uint64]uint64)
	for _, in := range honestA() {
		m[in.gidx] = r
	}
	return m
}

func TestAdmittedPromotionReadsNothing(t *testing.T) {
	boom := errors.New("boom")
	r, s, cs := admittedRig(t, historyA(), 2, nil)
	requireTags(t, doPoll(t, r), 4, 1, -1, StatusOK)

	s.mu.Lock()
	s.ordinalFail = func(uint64) error { return boom }
	s.beforeErr = boom
	s.mu.Unlock()
	reads, calls := ordinalReadCount(s), beforeCallCount(s)
	s.accept(cs[2], 100)
	requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
	if n := ordinalReadCount(s); n != reads {
		t.Fatalf("the promotion read %d ordinals, want none", n-reads)
	}
	if n := beforeCallCount(s); n != calls {
		t.Fatalf("the promotion called AdmittedBefore %d times, want none", n-calls)
	}
}

func TestAcceptedInputsAcrossMomenta(t *testing.T) {
	t.Run("every input is admitted in the accepting momentum", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) { s.admittedAt = allAdmittedAt(2) })
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := beforeCallCount(s); n != 3 {
			t.Fatalf("AdmittedBefore called %d times, want 3", n)
		}
	})

	t.Run("a refused input among those admitted in the accepting momentum", func(t *testing.T) {
		r, _, cs := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			l := honestA()
			l[3].send = types.Hash{0x66}
			s.admitted = l
			s.admittedAt = allAdmittedAt(2)
		})
		doPoll(t, r)
		requireFrozenAt1(t, r, cs, "not the ones Settlement admitted")
	})

	two := func(s *fakeSettlement) {
		s.acceptAt = map[uint64]uint64{0: 2, 1: 3, 2: 3}
		s.admittedAt = map[uint64]uint64{3: 3, 4: 3, 6: 3}
	}

	t.Run("batches accepted in two momenta, inputs admitted in the later one", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, two)
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := beforeCallCount(s); n != 2 {
			t.Fatalf("AdmittedBefore called %d times, want 2", n)
		}
	})

	t.Run("a refused input in the later momentum of two", func(t *testing.T) {
		r, _, cs := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			two(s)
			l := honestA()
			l[4].send = types.Hash{0x66}
			s.admitted = l
		})
		doPoll(t, r)
		requireFrozenAt1(t, r, cs, "not the ones Settlement admitted")
	})
}

// faultSettlement runs hook, when set, at the start of each read the
// engine makes of the new Settlement state, named "before", "ordinal",
// "counter" or "received".
type faultSettlement struct {
	*fakeSettlement
	hook atomic.Pointer[func(op string)]
}

func (f *faultSettlement) fault(op string) {
	if h := f.hook.Load(); h != nil {
		(*h)(op)
	}
}

func (f *faultSettlement) AdmittedBefore(d uint32, h uint64, hash, prev types.Hash, id uint64) ([]settlement.AdmittedInput, error) {
	f.fault("before")
	return f.fakeSettlement.AdmittedBefore(d, h, hash, prev, id)
}

func (f *faultSettlement) At(h uint64) (SettlementView, error) {
	v, err := f.fakeSettlement.At(h)
	if err != nil {
		return nil, err
	}
	return faultView{v, f}, nil
}

type faultView struct {
	SettlementView
	f *faultSettlement
}

func (v faultView) DomainInputOrdinal(d uint32, o uint64) (*definition.DomainInputOrdinal, bool, error) {
	v.f.fault("ordinal")
	return v.SettlementView.DomainInputOrdinal(d, o)
}

func (v faultView) DomainInputCounter(d uint32) (uint64, error) {
	v.f.fault("counter")
	return v.SettlementView.DomainInputCounter(d)
}

func (v faultView) ReceivedInputCounter() (uint64, error) {
	v.f.fault("received")
	return v.SettlementView.ReceivedInputCounter()
}

// A node that hangs or panics on a read of the admission state only
// delays the batch: the error is plain, the domain stays healthy, and
// the next poll indexes the batch once the node answers.
func TestAdmittedNodeFaultsOnlyDelay(t *testing.T) {
	cases := []struct {
		name    string
		op      string
		accept  int
		edit    func(*fakeSettlement)
		pending int64
		latest  int64
	}{
		{"AdmittedBefore", "before", 3, func(s *fakeSettlement) { s.admittedAt = map[uint64]uint64{6: 2} }, 4, 2},
		{"the domain counter", "counter", 3, func(s *fakeSettlement) { s.admittedAt = map[uint64]uint64{6: 2} }, 4, 2},
		{"an ordinal", "ordinal", 3, nil, 4, 2},
		{"the received counter", "received", 2, nil, 4, 1},
	}
	faults := []struct {
		name string
		hook func(release chan struct{}) func(string)
	}{
		{"hangs", func(release chan struct{}) func(string) {
			return func(string) { <-release }
		}},
		{"panics", func(chan struct{}) func(string) {
			return func(string) { panic("malformed answer") }
		}},
	}
	for _, tc := range cases {
		for _, fl := range faults {
			t.Run(tc.name+" "+fl.name, func(t *testing.T) {
				dir := t.TempDir()
				cs := buildHistory(t, dir, nil, historyA())
				base := newFakeSettlement()
				base.height = 10
				for i := 0; i < tc.accept; i++ {
					base.accept(cs[i], 100)
				}
				if tc.edit != nil {
					tc.edit(base)
				}
				s := &faultSettlement{fakeSettlement: base}
				release := make(chan struct{})
				var once sync.Once
				unhang := func() { once.Do(func() { close(release) }) }
				t.Cleanup(unhang)
				final := state.OpenEmpty()
				t.Cleanup(func() { _ = final.Close() })
				sink := &logSink{}
				pin := codec.Phase1RuntimeConfig()
				c := NewChain(ChainConfig{
					DomainID:      1,
					Source:        NewLocalSource(dir, 1),
					Settlement:    s,
					Final:         final,
					Snapshots:     cachePathsFor(t.TempDir(), 1).snapshots,
					RuntimeConfig: &pin,
					Logf:          sink.logf,
				})
				c.readTimeout = 100 * time.Millisecond

				hook := fl.hook(release)
				armed := func(op string) {
					if op == tc.op {
						hook(op)
					}
				}
				s.hook.Store(&armed)
				if err := c.Poll(context.Background()); err == nil {
					t.Fatal("Poll = nil, want an error")
				}
				if h := c.Head(); h.Status == StatusInconsistent {
					t.Fatalf("status %s, want a healthy domain\n%s", h.Status, sink.dump())
				}
				if n := sink.count("ALARM"); n != 0 {
					t.Fatalf("%d ALARM lines, want none:\n%s", n, sink.dump())
				}

				s.hook.Store(nil)
				if tc.op == "before" {
					// The retry waits on the abandoned AdmittedBefore
					// instead of starting another, so it needs that
					// read to end.
					unhang()
				}
				if err := c.Poll(context.Background()); err != nil {
					t.Fatalf("retry Poll: %v", err)
				}
				requireTags(t, c.Head(), tc.pending, tc.latest, -1, StatusOK)
			})
		}
	}
}

// Each record's two state roots are bound for batch 0, whose first
// record chains from the empty genesis.
func TestCheckBatchRecordRootsInBatchZero(t *testing.T) {
	dir, cs := buildA(t)
	cfg := codec.Phase1RuntimeConfig()
	src := NewLocalSource(dir, 1)
	bundle, err := src.Bundle(cs[0].DAHash)
	if err != nil {
		t.Fatal(err)
	}
	sidecar, err := src.Receipts(cs[0].DAHash)
	if err != nil {
		t.Fatal(err)
	}
	wrong := types.Hash{0xAB}

	cases := []struct {
		name string
		rec  int
		edit func(*codec.ExecutionResult)
		want error
		sub  string
	}{
		{"first record pre-state root", 0, func(er *codec.ExecutionResult) { er.PreStateRoot = wrong }, errGenesisNotEmpty, ""},
		{"first record post-state root", 0, func(er *codec.ExecutionResult) { er.PostStateRoot = wrong }, nil, "check 3: record 0: postStateRoot"},
		{"second record pre-state root", 1, func(er *codec.ExecutionResult) { er.PreStateRoot = wrong }, nil, "check 3: record 1: preStateRoot"},
		{"second record post-state root", 1, func(er *codec.ExecutionResult) { er.PostStateRoot = wrong }, nil, "check 3: record 1: postStateRoot"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			records, err := codec.DecodeBundle(bundle, cfg)
			if err != nil {
				t.Fatal(err)
			}
			er, err := codec.DecodeExecutionResult(records[tc.rec].ExecutionResult, cfg)
			if err != nil {
				t.Fatal(err)
			}
			tc.edit(&er)
			if records[tc.rec].ExecutionResult, err = er.Encode(cfg); err != nil {
				t.Fatal(err)
			}
			edited, err := codec.EncodeBundle(records, cfg)
			if err != nil {
				t.Fatal(err)
			}
			want := commitmentExpect(cs[0])
			want.daHash = types.NewHash(edited)
			_, err = checkBatch(state.Version{}, want, edited, sidecar, math.MaxInt64, oneConfig(cfg))
			switch {
			case tc.want != nil && !errors.Is(err, tc.want):
				t.Fatalf("checkBatch = %v, want %v", err, tc.want)
			case tc.want == nil && (err == nil || errors.Is(err, errGenesisNotEmpty) || !strings.Contains(err.Error(), tc.sub)):
				t.Fatalf("checkBatch = %v, want an error containing %q", err, tc.sub)
			}
		})
	}
}

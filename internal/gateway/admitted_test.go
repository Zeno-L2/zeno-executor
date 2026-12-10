package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// honestA returns history A's admitted inputs.
func honestA() []admittedInput {
	var out []admittedInput
	for _, g := range []uint64{1, 2, 3, 4, 6, 7, 8} {
		out = append(out, admittedInput{g, hashOfIndex(g)})
	}
	return out
}

// ordinalReadCount returns how many ordinal reads s has served.
func ordinalReadCount(s *fakeSettlement) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ordinalReads
}

func beforeCallCount(s *fakeSettlement) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.beforeCalls
}

// admittedRig builds hist into a fresh directory, accepts cs[0:n] at
// finalizeAt 100 on a fake at height 10 and returns an engine over it.
func admittedRig(t *testing.T, hist [][]fixtureInput, n int, edit func(*fakeSettlement)) (*rig, *fakeSettlement, []codec.BatchCommitment) {
	t.Helper()
	dir := t.TempDir()
	cs := buildHistory(t, dir, nil, hist)
	s := newFakeSettlement()
	s.height = 10
	for i := 0; i < n; i++ {
		s.accept(cs[i], 100)
	}
	if edit != nil {
		edit(s)
	}
	return newTestChain(t, dir, s), s, cs
}

func TestChainAdmittedInputs(t *testing.T) {
	cases := []struct {
		name string
		hist func() [][]fixtureInput
		list func() []admittedInput
	}{
		{"refused", historyA, func() []admittedInput {
			l := honestA()
			l[4].send = types.Hash{0x66}
			return l
		}},
		{"repeated", func() [][]fixtureInput {
			h := historyA()
			h[2][1].send = hashOfIndex(4)
			return h
		}, honestA},
		{"reordered", func() [][]fixtureInput {
			h := historyA()
			h[2][0].send = hashOfIndex(6)
			h[2][1].send = hashOfIndex(4)
			return h
		}, honestA},
		{"omitted", historyA, func() []admittedInput {
			l := honestA()
			return append(l[:4:4], append([]admittedInput{{5, hashOfIndex(5)}}, l[4:]...)...)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("accepted", func(t *testing.T) {
				r, _, cs := admittedRig(t, tc.hist(), 3, func(s *fakeSettlement) { s.admitted = tc.list() })
				doPoll(t, r)
				requireFrozenAt1(t, r, cs, "not the ones Settlement admitted")
			})
			t.Run("pending", func(t *testing.T) {
				r, s, _ := admittedRig(t, tc.hist(), 2, func(s *fakeSettlement) { s.admitted = tc.list() })
				err := r.c.Poll(context.Background())
				if !errors.Is(err, errNotAdmitted) {
					t.Fatalf("Poll = %v, want an error wrapping errNotAdmitted", err)
				}
				requireTags(t, r.c.Head(), 1, 1, -1, StatusOK)
				if n := r.log.count("ALARM"); n != 0 {
					t.Fatalf("%d ALARM lines, want none:\n%s", n, r.log.dump())
				}
				reads := ordinalReadCount(s)
				if err := r.c.Poll(context.Background()); err != nil {
					t.Fatalf("second Poll = %v, want nil", err)
				}
				requireTags(t, r.c.Head(), 1, 1, -1, StatusOK)
				if n := ordinalReadCount(s); n != reads {
					t.Fatalf("second Poll read %d ordinals, want none", n-reads)
				}
			})
		})
	}
}

func TestChainAdmittedInputsWait(t *testing.T) {
	boom := errors.New("boom")
	noAlarm := func(t *testing.T, r *rig) {
		t.Helper()
		if n := r.log.count("ALARM"); n != 0 {
			t.Fatalf("%d ALARM lines, want none:\n%s", n, r.log.dump())
		}
	}

	t.Run("an accepted batch's ordinal Settlement holds nowhere", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) { s.absent = map[uint64]bool{4: true} })
		err := r.c.Poll(context.Background())
		if !errors.Is(err, errOrdinalAbsent) || !strings.Contains(err.Error(), "ordinal 4") {
			t.Fatalf("Poll = %v, want errOrdinalAbsent naming ordinal 4", err)
		}
		requireTags(t, r.c.Head(), 1, 1, -1, StatusSyncing)
		noAlarm(t, r)
		if n := beforeCallCount(s); n != 1 {
			t.Fatalf("AdmittedBefore called %d times, want 1", n)
		}
		s.mu.Lock()
		s.absent = nil
		s.mu.Unlock()
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
	})

	t.Run("an accepted batch's ordinal read fails", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			s.ordinalFail = func(uint64) error { return boom }
		})
		err := r.c.Poll(context.Background())
		if !errors.Is(err, boom) {
			t.Fatalf("Poll = %v, want boom", err)
		}
		requireTags(t, r.c.Head(), -1, -1, -1, StatusSyncing)
		noAlarm(t, r)
		s.mu.Lock()
		s.ordinalFail = nil
		s.mu.Unlock()
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
	})

	t.Run("a pending batch whose last input is not admitted yet", func(t *testing.T) {
		six := uint64(6)
		r, s, _ := admittedRig(t, historyA(), 2, func(s *fakeSettlement) { s.received = &six })
		requireTags(t, doPoll(t, r), 1, 1, -1, StatusOK)
		nine := uint64(9)
		s.mu.Lock()
		s.received = &nine
		s.mu.Unlock()
		requireTags(t, doPoll(t, r), 4, 1, -1, StatusOK)
	})

	t.Run("a pending ordinal absent below the counter", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 2, func(s *fakeSettlement) { s.absent = map[uint64]bool{4: true} })
		err := r.c.Poll(context.Background())
		if !errors.Is(err, errOrdinalAbsent) {
			t.Fatalf("Poll = %v, want errOrdinalAbsent", err)
		}
		requireTags(t, r.c.Head(), 1, 1, -1, StatusOK)
		noAlarm(t, r)
		reads := ordinalReadCount(s)
		if err := r.c.Poll(context.Background()); err != nil {
			t.Fatalf("second Poll = %v, want nil", err)
		}
		if n := ordinalReadCount(s); n != reads {
			t.Fatalf("second Poll read %d ordinals, want none", n-reads)
		}
	})

	t.Run("a pending read error backs off", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 2, func(s *fakeSettlement) {
			s.ordinalFail = func(o uint64) error {
				if o == 3 {
					return boom
				}
				return nil
			}
		})
		now := time.Unix(1_000_000, 0)
		r.c.now = func() time.Time { return now }
		err := r.c.Poll(context.Background())
		if !errors.Is(err, boom) {
			t.Fatalf("Poll = %v, want boom", err)
		}
		requireTags(t, r.c.Head(), 1, 1, -1, StatusOK)
		reads := ordinalReadCount(s)
		if err := r.c.Poll(context.Background()); err != nil {
			t.Fatalf("second Poll = %v, want nil", err)
		}
		if n := ordinalReadCount(s); n != reads {
			t.Fatalf("second Poll read %d ordinals, want none", n-reads)
		}
		s.mu.Lock()
		s.ordinalFail = nil
		s.mu.Unlock()
		now = now.Add(senderRetryInterval)
		requireTags(t, doPoll(t, r), 4, 1, -1, StatusOK)
	})
}

func TestAcceptedInputs(t *testing.T) {
	boom := errors.New("boom")
	noAlarm := func(t *testing.T, r *rig) {
		t.Helper()
		if n := r.log.count("ALARM"); n != 0 {
			t.Fatalf("%d ALARM lines, want none:\n%s", n, r.log.dump())
		}
	}

	t.Run("an input admitted in the accepting momentum binds", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) { s.admittedAt = map[uint64]uint64{6: 2} })
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := beforeCallCount(s); n != 1 {
			t.Fatalf("AdmittedBefore called %d times, want 1", n)
		}
	})

	t.Run("an input admitted in the accepting momentum that does not match", func(t *testing.T) {
		r, s, cs := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			l := honestA()
			l[4].send = types.Hash{0x66}
			s.admitted = l
			s.admittedAt = map[uint64]uint64{6: 2}
		})
		doPoll(t, r)
		requireFrozenAt1(t, r, cs, "not the ones Settlement admitted")
		if n := beforeCallCount(s); n != 1 {
			t.Fatalf("AdmittedBefore called %d times, want 1", n)
		}
	})

	t.Run("the accepting momentum's receives cannot be read", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			s.admittedAt = map[uint64]uint64{6: 2}
			s.beforeErr = boom
		})
		err := r.c.Poll(context.Background())
		if !errors.Is(err, boom) {
			t.Fatalf("Poll = %v, want boom", err)
		}
		requireTags(t, r.c.Head(), 1, 1, -1, StatusSyncing)
		noAlarm(t, r)
		s.mu.Lock()
		s.beforeErr = nil
		s.mu.Unlock()
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
	})

	t.Run("the accepting momentum's inputs are kept across polls", func(t *testing.T) {
		dir := t.TempDir()
		cs := buildHistory(t, dir, nil, historyA())
		s := newFakeSettlement()
		s.height = 10
		for i := 0; i < 3; i++ {
			s.accept(cs[i], 100)
		}
		s.admittedAt = map[uint64]uint64{6: 2}
		r := newIndexedChain(t, dir, s)
		r.senders.fail = func(h types.Hash) error {
			if h == hashOfIndex(6) {
				return boom
			}
			return nil
		}
		err := r.c.Poll(context.Background())
		if !errors.Is(err, boom) {
			t.Fatalf("Poll = %v, want boom", err)
		}
		requireTags(t, r.c.Head(), 1, 1, -1, StatusSyncing)
		if n := beforeCallCount(s); n != 1 {
			t.Fatalf("AdmittedBefore called %d times, want 1", n)
		}
		r.senders.mu.Lock()
		r.senders.fail = nil
		r.senders.mu.Unlock()
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := beforeCallCount(s); n != 1 {
			t.Fatalf("AdmittedBefore called %d times after the retry, want 1", n)
		}
	})

	t.Run("the accepting momentum's inputs are kept when a later read fails", func(t *testing.T) {
		failed := false
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			s.admittedAt = map[uint64]uint64{4: 2, 6: 2}
			s.ordinalFail = func(o uint64) error {
				if o == 4 && s.beforeCalls >= 1 && !failed {
					failed = true
					return boom
				}
				return nil
			}
		})
		err := r.c.Poll(context.Background())
		if !errors.Is(err, boom) {
			t.Fatalf("Poll = %v, want boom", err)
		}
		requireTags(t, r.c.Head(), 1, 1, -1, StatusSyncing)
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := beforeCallCount(s); n != 1 {
			t.Fatalf("AdmittedBefore called %d times, want 1", n)
		}
	})

	t.Run("batches that share the accepting momentum's inputs", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			s.admittedAt = map[uint64]uint64{3: 2, 4: 2, 6: 2}
		})
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := beforeCallCount(s); n != 2 {
			t.Fatalf("AdmittedBefore called %d times, want 2", n)
		}
	})

	t.Run("a lagging acceptance is found and proven below it", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 3, func(s *fakeSettlement) {
			s.acceptAt = map[uint64]uint64{0: 2, 1: 3, 2: 4}
			s.admittedAt = map[uint64]uint64{6: 3}
		})
		requireTags(t, doPoll(t, r), 4, 2, -1, StatusOK)
		if n := beforeCallCount(s); n != 0 {
			t.Fatalf("AdmittedBefore called %d times, want 0", n)
		}
	})

	t.Run("an acceptance at its own submittedAtHeight", func(t *testing.T) {
		r, _, _ := admittedRig(t, historyA(), 2, func(s *fakeSettlement) {
			s.acceptAt = map[uint64]uint64{0: 1, 1: 1}
		})
		err := r.c.Poll(context.Background())
		if err == nil || !strings.Contains(err.Error(), "below the momentum") {
			t.Fatalf("Poll = %v, want an error containing \"below the momentum\"", err)
		}
		requireTags(t, r.c.Head(), -1, -1, -1, StatusSyncing)
	})

	t.Run("an entry with no submittedAtHeight", func(t *testing.T) {
		r, s, _ := admittedRig(t, historyA(), 2, nil)
		s.edit(1, func(e *definition.BatchEntry) { e.SubmittedAtHeight = 0 })
		err := r.c.Poll(context.Background())
		if err == nil || !strings.Contains(err.Error(), "submittedAtHeight 0") {
			t.Fatalf("Poll = %v, want an error containing \"submittedAtHeight 0\"", err)
		}
		requireTags(t, r.c.Head(), 0, 0, -1, StatusSyncing)
	})
}

func TestCheckAdmitted(t *testing.T) {
	boom := errors.New("boom")
	hA, hB, hC := types.Hash{0xA1}, types.Hash{0xB1}, types.Hash{0xC1}
	setup := func(t *testing.T) (*rig, *fakeSettlement, ordinalReader) {
		s := newFakeSettlement()
		s.height = 10
		s.admitted = []admittedInput{{4, hA}, {6, hB}, {7, hC}}
		r := newTestChain(t, t.TempDir(), s)
		return r, s, viewOrdinals(fakeView{f: s, h: 10}, 1)
	}
	records := func(t *testing.T, in ...admittedInput) []batchInput {
		var out []batchInput
		for _, a := range in {
			out = append(out, synthInput(t, a.gidx, a.send, 0, codec.StatusSuccess, types.Hash{}, nil))
		}
		return out
	}

	t.Run("indexes that do not rise", func(t *testing.T) {
		r, s, read := setup(t)
		err := r.c.checkAdmitted(read, 0, records(t, admittedInput{6, hB}, admittedInput{4, hA}))
		if !errors.Is(err, errNotAdmitted) || !strings.Contains(err.Error(), "not above record 0's input 6") {
			t.Fatalf("checkAdmitted = %v, want errNotAdmitted naming record 0's input 6", err)
		}
		if n := ordinalReadCount(s); n != 0 {
			t.Fatalf("%d ordinal reads, want none", n)
		}
	})

	t.Run("a repeated index", func(t *testing.T) {
		r, s, read := setup(t)
		err := r.c.checkAdmitted(read, 0, records(t, admittedInput{4, hA}, admittedInput{4, hA}))
		if !errors.Is(err, errNotAdmitted) {
			t.Fatalf("checkAdmitted = %v, want errNotAdmitted", err)
		}
		if n := ordinalReadCount(s); n != 0 {
			t.Fatalf("%d ordinal reads, want none", n)
		}
	})

	t.Run("keeps the proven run", func(t *testing.T) {
		r, s, read := setup(t)
		s.ordinalFail = func(o uint64) error {
			if o == 2 {
				return boom
			}
			return nil
		}
		all := records(t, admittedInput{4, hA}, admittedInput{6, hB}, admittedInput{7, hC})
		if err := r.c.checkAdmitted(read, 0, all); !errors.Is(err, boom) {
			t.Fatalf("checkAdmitted = %v, want boom", err)
		}
		if n := ordinalReadCount(s); n != 3 || len(r.c.admitted.inputs) != 2 {
			t.Fatalf("%d ordinal reads and %d kept records, want 3 and 2", n, len(r.c.admitted.inputs))
		}
		s.ordinalFail = nil
		if err := r.c.checkAdmitted(read, 0, all); err != nil {
			t.Fatalf("checkAdmitted = %v, want nil", err)
		}
		if n := ordinalReadCount(s); n != 4 {
			t.Fatalf("%d ordinal reads, want 4", n)
		}
		if err := r.c.checkAdmitted(read, 1, all[1:]); err != nil {
			t.Fatalf("checkAdmitted at start 1 = %v, want nil", err)
		}
		if n := ordinalReadCount(s); n != 6 {
			t.Fatalf("%d ordinal reads, want 6", n)
		}
	})

	t.Run("an absent ordinal", func(t *testing.T) {
		r, s, read := setup(t)
		s.absent = map[uint64]bool{1: true}
		err := r.c.checkAdmitted(read, 0, records(t, admittedInput{4, hA}, admittedInput{6, hB}))
		if !errors.Is(err, errOrdinalAbsent) || !strings.Contains(err.Error(), "ordinal 1") {
			t.Fatalf("checkAdmitted = %v, want errOrdinalAbsent naming ordinal 1", err)
		}
	})
}

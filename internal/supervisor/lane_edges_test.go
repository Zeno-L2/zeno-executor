package supervisor

import (
	"errors"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
)

// restartSubmitter replaces h's submitter with a new one, as a restart
// does, and returns it. It starts on lg, resumed.
func restartSubmitter(h *submitHarness, lg *memLog) {
	h.t.Helper()
	sub := newSubmitter(h.sup)
	sub.warnEvery = 0
	sub.now = func() time.Time { return h.clock }
	h.sup.sub = sub
	h.sub = sub
	sub.resume(lg, nil, nil)
}

// bothLanes returns a harness at fusion price 1000 whose relay is
// published at height 1 and whose batch is published at height 2.
func bothLanes(t *testing.T) *submitHarness {
	t.Helper()
	h, _ := newRelayHarness(t, 1, twoMsgs()...)
	h.node.momentum = testMomentum(3, 1000)
	h.step()
	h.wantPublished(1)
	h.hold(1, 1)
	h.step()
	h.wantPublished(2)
	return h
}

func TestLaneEdgesRefusedReplacement(t *testing.T) {
	t.Run("a refused replacement of the lower send keeps the upper send", func(t *testing.T) {
		h := bothLanes(t)
		h.node.publish = func(*nom.AccountBlock) error { return errors.New("node refused") }
		h.atMomentum(3, 1500, 43)
		h.step()
		if h.logHas("was dropped by the replacement") {
			t.Fatalf("log = %q, want no replacement drop", h.out.String())
		}
		p := h.sub.pending[laneBatch]
		if p == nil || p.r.Outcome != "" {
			t.Fatalf("batch lane = %+v, want the batch send still pending", p)
		}
		if h.sub.retry[1] != nil {
			t.Fatalf("retry = %+v, want no batch backoff", h.sub.retry[1])
		}
	})

	t.Run("a refused replacement is not repeated within a momentum", func(t *testing.T) {
		h := bothLanes(t)
		h.node.publish = func(*nom.AccountBlock) error { return errors.New("node refused") }
		h.atMomentum(3, 1500, 43)
		h.step()
		n := len(h.node.published)
		h.step()
		h.wantPublished(n)
		h.atMomentum(3, 1500, 44)
		h.step()
		if len(h.node.published) == n {
			t.Fatal("no replacement attempt at the next momentum")
		}
	})
}

func TestLaneEdgesLowerSendEnds(t *testing.T) {
	t.Run("a superseded lower send leaves each lane its own backoff", func(t *testing.T) {
		h := bothLanes(t)
		foreign := &nom.AccountBlock{Hash: types.Hash{0xf0}, Height: 1, Address: harnessExecutor, ToAddress: types.SettlementContract, Data: []byte{9}}
		h.node.blocks = map[uint64]*nom.AccountBlock{}
		h.node.put(foreign)
		h.node.frontier = foreign
		h.step()
		if h.sub.pending[laneWithdrawal] != nil || h.sub.pending[laneBatch] != nil {
			t.Fatalf("pending = %+v, want both lanes free", h.sub.pending)
		}
		if h.logHas("was dropped by the replacement") {
			t.Fatalf("log = %q, want no replacement drop", h.out.String())
		}
		if rr := h.sub.relayRetry[1]; rr == nil || rr.rejections != 0 {
			t.Fatalf("relayRetry = %+v, want a backoff with no rejection", rr)
		}
		if rs := h.sub.retry[1]; rs == nil || rs.dropped != 2 {
			t.Fatalf("retry = %+v, want the batch dropped at height 2", rs)
		}
		h.step()
		h.wantPublished(2)
		h.advance(10 * time.Second)
		h.step()
		h.wantPublished(3)
		if b := h.lastBlock(); b.Height != 2 || b.PreviousHash != foreign.Hash {
			t.Fatalf("rebuilt send = height %d previous %s, want height 2 after the block at height 1", b.Height, b.PreviousHash)
		}
	})
}

func TestLaneEdgesRelayPauseDuringRejections(t *testing.T) {
	m := twoMsgs()
	h, _ := newRelayHarness(t, 1, m...)
	for k := 0; k < 4; k++ {
		publishAndReject(h)
		h.advance(80 * time.Second)
	}
	h.relayPauseEnd[1] = 42
	publishAndReject(h)
	if r, _ := h.last(); r.Outcome != OutcomeRelayPaused {
		t.Fatalf("outcome = %q, want %q", r.Outcome, OutcomeRelayPaused)
	}
	if rr := h.sub.relayRetry[1]; rr == nil || rr.rejections != 4 {
		t.Fatalf("relayRetry = %+v, want the 4 rejections kept", rr)
	}
	if len(h.sub.skipped[1]) != 0 || h.sup.Status()[0].RelayError != "" {
		t.Fatalf("skipped = %v, RelayError = %q; want no skip", h.sub.skipped[1], h.sup.Status()[0].RelayError)
	}
	h.advance(80 * time.Second)
	h.relayPauseEnd[1] = 41
	publishAndReject(h)
	if !h.sub.skipped[1][relayIDOf(1, 0, m[0])] {
		t.Fatalf("skipped = %v, want withdrawal 0 skipped by the next rejection", h.sub.skipped[1])
	}
}

func TestLaneEdgesSkipAcrossRestart(t *testing.T) {
	m := twoMsgs()
	id0 := relayIDOf(1, 0, m[0])

	t.Run("a skipped withdrawal is tried five more times after a restart", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, m...)
		for k := 0; k < 5; k++ {
			publishAndReject(h)
			h.advance(80 * time.Second)
		}
		if !h.sub.skipped[1][id0] {
			t.Fatalf("skipped = %v, want withdrawal 0 skipped", h.sub.skipped[1])
		}
		restartSubmitter(h, &memLog{})
		h.step()
		h.wantPublished(6)
		if want := packRelay(t, 1, 0, b.Withdrawals[0]); string(h.lastBlock().Data) != string(want) {
			t.Fatalf("Data = %x, want withdrawal 0 again", h.lastBlock().Data)
		}
		h.receiveSend(h.lastBlock())
		h.step()
		for k := 0; k < 3; k++ {
			h.advance(80 * time.Second)
			publishAndReject(h)
		}
		if h.sub.skipped[1][id0] {
			t.Fatalf("skipped = %v, want no skip before the fifth rejection after the restart", h.sub.skipped[1])
		}
		h.advance(80 * time.Second)
		publishAndReject(h)
		if !h.sub.skipped[1][id0] {
			t.Fatalf("skipped = %v, want withdrawal 0 skipped by the fifth rejection after the restart", h.sub.skipped[1])
		}
	})

	t.Run("a send unresolved at a restart counts as the first rejection", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, m...)
		for k := 0; k < 4; k++ {
			publishAndReject(h)
			h.advance(80 * time.Second)
		}
		h.step()
		h.wantPublished(5)
		sent := h.lastBlock()
		r, _ := h.last()
		lg := &memLog{}
		lg.Sent(r)
		restartSubmitter(h, lg)
		h.node.put(sent)
		h.receiveSend(sent)
		h.step()
		if o, _ := h.last(); o.Outcome != OutcomeRejected {
			t.Fatalf("outcome = %q, want rejected", o.Outcome)
		}
		if rr := h.sub.relayRetry[1]; rr == nil || rr.rejections != 1 {
			t.Fatalf("relayRetry = %+v, want one rejection", rr)
		}
		if len(h.sub.skipped[1]) != 0 || h.sup.Status()[0].RelayError != "" {
			t.Fatalf("skipped = %v, RelayError = %q; want no skip", h.sub.skipped[1], h.sup.Status()[0].RelayError)
		}
	})
}

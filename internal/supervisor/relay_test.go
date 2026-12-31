package supervisor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

var relayRecipient = types.Address{0x0A}

// relayMsg is a kind 1 outbox message.
func relayMsg(input uint64, outbox uint32, amount byte, to types.Address) codec.OutboxMessage {
	return codec.OutboxMessage{
		SourceContract: types.Hash{0x04},
		InputIndex:     input,
		OutboxIndex:    outbox,
		Target:         codec.L1Withdrawal{RecipientL1: to, Asset: assetN(1), Amount: u256Of(uint64(amount))},
	}
}

// storeRelayBatch stores domain d's batch id as a verified file holding
// msgs, whose leaves root on the commitment h.commitment builds, and
// returns it.
func (h *submitHarness) storeRelayBatch(d uint32, id uint64, msgs ...codec.OutboxMessage) StoredBatch {
	h.t.Helper()
	c := h.commitment(d, id, 10*(id+1))
	ws := withdrawalBatch(h.t, &c, msgs)
	b := StoredBatch{DomainID: d, BatchID: id, Verified: true, OutboxRoot: c.OutboxRoot}
	for _, w := range ws {
		b.Withdrawals = append(b.Withdrawals, StoredWithdrawal{Message: w.Message, Proof: w.Proof})
	}
	if err := h.st(d).withdrawals.Put(b); err != nil {
		h.t.Fatal(err)
	}
	return b
}

// finalized makes Settlement's entry for domain d's batch id carry root
// and finalize at height at.
func (h *submitHarness) finalized(d uint32, id uint64, root types.Hash, at uint64) {
	h.finalizedBy(d, id, root, at, testPillar)
}

// finalizedBy is finalized for a batch pillar submitted.
func (h *submitHarness) finalizedBy(d uint32, id uint64, root types.Hash, at uint64, pillar string) {
	h.entries[entryKey{d, id}] = &definition.BatchEntry{OutboxRoot: root, FinalizeAtHeight: at, ExecutorPillar: pillar}
}

// newRelayHarness returns a harness whose domain d has accepted batch 0
// of msgs, finalized, stored and not yet relayed.
func newRelayHarness(t *testing.T, d uint32, msgs ...codec.OutboxMessage) (*submitHarness, StoredBatch) {
	t.Helper()
	h := newSubmitHarness(t, d)
	h.setTip(d, 1)
	h.setMark(d, 1)
	b := h.storeRelayBatch(d, 0, msgs...)
	h.finalized(d, 0, b.OutboxRoot, 100)
	return h, b
}

// relayBurn is a kind 2 outbox message of amount in asset 1.
func relayBurn(input uint64, outbox uint32, amount byte) codec.OutboxMessage {
	return codec.OutboxMessage{
		SourceContract: types.Hash{0x04},
		InputIndex:     input,
		OutboxIndex:    outbox,
		Target:         codec.L1Burn{Asset: assetN(1), Amount: u256Of(uint64(amount))},
	}
}

func twoMsgs() []codec.OutboxMessage {
	return []codec.OutboxMessage{relayMsg(0, 0, 5, relayRecipient), relayMsg(1, 0, 6, relayRecipient)}
}

func relayIDOf(d uint32, batch uint64, m codec.OutboxMessage) types.Hash {
	return codec.OutboxID(d, batch, m.InputIndex, m.OutboxIndex)
}

func packRelay(t *testing.T, d uint32, batch uint64, w StoredWithdrawal) []byte {
	t.Helper()
	data, err := definition.ABISettlement.PackMethod(definition.SettlementRelayMessageMethodName, d, batch, w.Message, w.Proof)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func packRelease(t *testing.T, d uint32) []byte {
	t.Helper()
	data, err := definition.ABISettlement.PackMethod(definition.SettlementReleaseWithdrawalsMethodName, d)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// receiveSend makes the node report b received at height 90.
func (h *submitHarness) receiveSend(b *nom.AccountBlock) {
	h.node.statuses[b.Hash] = znnd.SendStatus{Block: b, Received: true, ReceiveHeight: 90}
}

// lastMethod returns the method of the latest record.
func (h *submitHarness) lastMethod() string {
	r, _ := h.last()
	return r.Method
}

func TestRelayAndReleaseCycle(t *testing.T) {
	h, b := newRelayHarness(t, 1, twoMsgs()...)
	m := twoMsgs()
	id0, id1 := relayIDOf(1, 0, m[0]), relayIDOf(1, 0, m[1])

	h.step()
	h.wantPublished(1)
	b0 := h.lastBlock()
	if want := packRelay(t, 1, 0, b.Withdrawals[0]); !bytes.Equal(b0.Data, want) {
		t.Fatalf("Data = %x, want the packed RelayMessage of withdrawal 0 %x", b0.Data, want)
	}
	if r, _ := h.last(); r.Method != definition.SettlementRelayMessageMethodName || r.DomainID != 1 || r.BatchID != 0 || r.OutboxID != id0 || r.Outcome != "" {
		t.Fatalf("record = %+v, want an unresolved relay of withdrawal 0", r)
	}
	if h.unresolved(1) != nil {
		t.Fatal("a relay marked the worker's batch unresolved")
	}

	h.receiveSend(b0)
	h.processed[id0] = true
	h.queue[1] = 1
	h.step()
	if r, _ := h.last(); r.Outcome != OutcomeAccepted || !h.logHas("registered") {
		t.Fatalf("record = %+v, want accepted and logged registered", r)
	}
	h.wantPublished(1)
	h.step()
	h.wantPublished(2)
	b1 := h.lastBlock()
	if want := packRelay(t, 1, 0, b.Withdrawals[1]); !bytes.Equal(b1.Data, want) {
		t.Fatalf("Data = %x, want the relay of withdrawal 1 %x, not a release", b1.Data, want)
	}

	h.receiveSend(b1)
	h.processed[id1] = true
	h.queue[1] = 2
	h.step()
	if r, _ := h.last(); r.Outcome != OutcomeAccepted {
		t.Fatalf("record = %+v, want accepted", r)
	}
	h.step()
	h.wantPublished(3)
	rel := h.lastBlock()
	if !bytes.Equal(rel.Data, packRelease(t, 1)) {
		t.Fatalf("Data = %x, want the packed ReleaseWithdrawals", rel.Data)
	}
	if refs := h.st(1).withdrawals.Batches(); len(refs) != 0 {
		t.Fatalf("stored batches = %v, want the file removed", refs)
	}
	if r, _ := h.last(); r.Method != definition.SettlementReleaseWithdrawalsMethodName || r.BatchID != 0 || r.OutboxID != (types.Hash{}) {
		t.Fatalf("record = %+v, want a release record", r)
	}

	h.receiveSend(rel)
	h.setTipHeight(1, 89)
	h.step()
	if r, _ := h.last(); r.Outcome != "" {
		t.Fatalf("outcome = %q at view height 89, want pending", r.Outcome)
	}
	h.setTipHeight(1, 100)
	h.step()
	if r, _ := h.last(); r.Outcome != OutcomeReceived {
		t.Fatalf("outcome = %q, want received", r.Outcome)
	}

	h.queue[1] = 0
	h.step()
	h.wantPublished(3)

	t.Run("a full queue is released ahead of a ready relay", func(t *testing.T) {
		h2, _ := newRelayHarness(t, 1, twoMsgs()...)
		h2.queue[1] = 16
		h2.step()
		h2.wantPublished(1)
		if !bytes.Equal(h2.lastBlock().Data, packRelease(t, 1)) {
			t.Fatalf("Data = %x, want the packed ReleaseWithdrawals", h2.lastBlock().Data)
		}
	})

	t.Run("a queue below 16 with no stored batch is released", func(t *testing.T) {
		h2 := newSubmitHarness(t, 1)
		h2.queue[1] = 1
		h2.step()
		h2.wantPublished(1)
		if h2.lastMethod() != definition.SettlementReleaseWithdrawalsMethodName {
			t.Fatalf("method = %q, want ReleaseWithdrawals", h2.lastMethod())
		}
	})
}

func TestRelayGates(t *testing.T) {
	t.Run("relay pause", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.relayPaused[1] = true
		h.queue[1] = 16
		h.step()
		h.wantPublished(0)
		if !h.logHas("relay pause is set") {
			t.Fatalf("log = %q, want the pause warning", h.out.String())
		}
	})

	t.Run("entry not finalized", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, twoMsgs()...)
		h.finalized(1, 0, b.OutboxRoot, 101)
		h.step()
		h.wantPublished(0)
	})

	t.Run("view below the batch", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.setTip(1, 0)
		h.step()
		h.wantPublished(0)
		if f := h.fault(1); f != "" {
			t.Fatalf("fault = %q, want none", f)
		}
	})

	t.Run("unverified batch", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, twoMsgs()...)
		b.Verified, b.OutboxRoot = false, types.Hash{}
		if err := h.st(1).withdrawals.Put(b); err != nil {
			t.Fatal(err)
		}
		h.step()
		h.wantPublished(0)
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 1 {
			t.Fatalf("stored batches = %v, want the unverified file kept", refs)
		}
	})

	t.Run("halted domain", func(t *testing.T) {
		for _, queue := range []uint64{0, 16} {
			h, _ := newRelayHarness(t, 1, twoMsgs()...)
			h.queue[1] = queue
			st := h.st(1)
			st.mu.Lock()
			st.fault = "halted"
			st.mu.Unlock()
			h.step()
			h.wantPublished(0)
		}
	})
}

func TestRelaySkips(t *testing.T) {
	t.Run("a processed withdrawal is skipped", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, twoMsgs()...)
		h.processed[relayIDOf(1, 0, twoMsgs()[0])] = true
		h.step()
		h.wantPublished(1)
		if want := packRelay(t, 1, 0, b.Withdrawals[1]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatalf("Data = %x, want the relay of withdrawal 1 %x", h.lastBlock().Data, want)
		}
	})

	t.Run("zero-amount and embedded recipients are never relayed", func(t *testing.T) {
		msgs := []codec.OutboxMessage{
			relayMsg(0, 0, 0, relayRecipient),
			relayMsg(1, 0, 5, types.PlasmaContract),
			relayMsg(2, 0, 7, relayRecipient),
		}
		h, b := newRelayHarness(t, 1, msgs...)
		h.step()
		h.wantPublished(1)
		if want := packRelay(t, 1, 0, b.Withdrawals[2]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatalf("Data = %x, want the relay of withdrawal 2 %x", h.lastBlock().Data, want)
		}
		h.receiveSend(h.lastBlock())
		h.processed[relayIDOf(1, 0, msgs[2])] = true
		h.step()
		h.step()
		h.wantPublished(1)
		if got := strings.Count(h.out.String(), "its amount is zero"); got != 1 {
			t.Fatalf("%d zero-amount lines, want 1", got)
		}
		if got := strings.Count(h.out.String(), "is an embedded contract"); got != 1 {
			t.Fatalf("%d embedded-recipient lines, want 1", got)
		}
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 0 {
			t.Fatalf("stored batches = %v, want the file removed once the relayable withdrawal is registered", refs)
		}
	})

	t.Run("a batch with nothing relayable is removed", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, relayMsg(0, 0, 0, relayRecipient))
		h.step()
		h.wantPublished(0)
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 0 {
			t.Fatalf("stored batches = %v, want the file removed", refs)
		}
	})
}

func TestRelayBurns(t *testing.T) {
	t.Run("a zero-amount burn is skipped and the rest relay in order", func(t *testing.T) {
		msgs := []codec.OutboxMessage{relayBurn(0, 0, 0), relayBurn(1, 0, 5), relayMsg(2, 0, 6, relayRecipient)}
		h, b := newRelayHarness(t, 1, msgs...)
		h.step()
		h.wantPublished(1)
		if want := packRelay(t, 1, 0, b.Withdrawals[1]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatalf("Data = %x, want the relay of the 5-unit burn %x", h.lastBlock().Data, want)
		}
		if got := strings.Count(h.out.String(), "its amount is zero"); got != 1 {
			t.Fatalf("%d zero-amount lines, want 1", got)
		}
		h.receiveSend(h.lastBlock())
		h.processed[relayIDOf(1, 0, msgs[1])] = true
		h.step()
		h.step()
		h.wantPublished(2)
		if want := packRelay(t, 1, 0, b.Withdrawals[2]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatalf("Data = %x, want the relay of the withdrawal %x", h.lastBlock().Data, want)
		}
	})

	// The Token contract's refusal of a burn comes after Settlement's receive, which keeps the
	// outbox id recorded. The relay walk reads only that record.
	t.Run("a refused burn is not relayed again", func(t *testing.T) {
		msg := relayBurn(0, 0, 5)
		h, _ := newRelayHarness(t, 1, msg)
		h.step()
		h.wantPublished(1)
		h.receiveSend(h.lastBlock())
		h.processed[relayIDOf(1, 0, msg)] = true
		h.step()
		if r, _ := h.last(); r.Outcome != OutcomeAccepted || !h.logHas("registered") {
			t.Fatalf("record = %+v, want accepted and logged registered", r)
		}
		for i := 0; i < 3; i++ {
			h.step()
		}
		h.wantPublished(1)
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 0 {
			t.Fatalf("stored batches = %v, want the file removed", refs)
		}
	})
}

func TestRelayRootMismatch(t *testing.T) {
	t.Run("this pillar's entry halts", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.finalized(1, 0, types.Hash{0xee}, 0)
		h.step()
		h.wantPublished(0)
		if f := h.fault(1); !strings.Contains(f, "outbox root") || !strings.Contains(f, "remove the domain directory and "+h.st(1).withdrawals.dir+", and re-sync") {
			t.Fatalf("fault = %q, want the outbox root mismatch and its remedy", f)
		}
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 1 {
			t.Fatalf("stored batches = %v, want the file kept", refs)
		}
	})

	t.Run("another pillar's entry removes the file", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.finalizedBy(1, 0, types.Hash{0xee}, 0, "pillar-b")
		h.step()
		h.wantPublished(0)
		if f := h.fault(1); f != "" {
			t.Fatalf("fault = %q, want none", f)
		}
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 0 {
			t.Fatalf("stored batches = %v, want none", refs)
		}
		if !h.logHas("the file is removed") {
			t.Fatalf("log = %q, want the removal line", h.out.String())
		}
	})

	t.Run("a file stored since the batch was loaded is kept", func(t *testing.T) {
		h, old := newRelayHarness(t, 1, twoMsgs()...)
		h.relayPaused[1] = true
		h.step()
		fresh := h.storeRelayBatch(1, 0, relayMsg(0, 0, 7, relayRecipient))
		if fresh.OutboxRoot == old.OutboxRoot {
			t.Fatal("the stored files share a root")
		}
		h.finalizedBy(1, 0, fresh.OutboxRoot, 0, "pillar-b")
		h.relayPaused[1] = false
		h.step()
		h.wantPublished(0)
		b, ok, err := h.st(1).withdrawals.Batch(0)
		if err != nil || !ok || b.OutboxRoot != fresh.OutboxRoot {
			t.Fatalf("stored batch 0 = (%v, %v, %v), want the file stored under the entry's root", b.OutboxRoot, ok, err)
		}
	})

	t.Run("this pillar's entry over a lagging re-cut's file removes it", func(t *testing.T) {
		h := newSubmitHarness(t, 1)
		h.setTip(1, 2)
		h.setMark(1, 2)
		h.storeRelayBatch(1, 1, twoMsgs()...)
		h.finalizedBy(1, 0, types.Hash{0x01}, 0, "pillar-b")
		h.finalized(1, 1, types.Hash{0xee}, 0)
		h.step()
		h.wantPublished(0)
		if f := h.fault(1); f != "" {
			t.Fatalf("fault = %q, want none", f)
		}
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 0 {
			t.Fatalf("stored batches = %v, want none", refs)
		}
	})
}

// publishAndReject publishes the next send and has Settlement
// receive it without processing the withdrawal, then resolves it.
func publishAndReject(h *submitHarness) {
	h.t.Helper()
	n := len(h.node.published)
	h.step()
	h.wantPublished(n + 1)
	h.receiveSend(h.lastBlock())
	h.step()
}

func TestRelayRejectionAndBackoff(t *testing.T) {
	m := twoMsgs()

	t.Run("a rejected relay waits out the backoff", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, m...)
		publishAndReject(h)
		if r, _ := h.last(); r.Outcome != OutcomeRejected {
			t.Fatalf("outcome = %q, want rejected", r.Outcome)
		}
		h.step()
		h.wantPublished(1)
		h.advance(10 * time.Second)
		h.step()
		h.wantPublished(2)
		if want := packRelay(t, 1, 0, b.Withdrawals[0]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatalf("Data = %x, want the same withdrawal again", h.lastBlock().Data)
		}
	})

	published := func(h *submitHarness, data []byte) int {
		n := 0
		for _, b := range h.node.published {
			if bytes.Equal(b.Data, data) {
				n++
			}
		}
		return n
	}

	t.Run("the fifth rejection skips the withdrawal", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, m...)
		for k := 0; k < 5; k++ {
			publishAndReject(h)
			h.advance(80 * time.Second)
		}
		if got := h.sup.Status()[0].RelayError; !strings.Contains(got, "no longer relays it") {
			t.Fatalf("RelayError = %q, want the skip text", got)
		}
		if !h.logHas("ERROR: Settlement rejected the relay of") {
			t.Fatalf("log = %q, want the ERROR line", h.out.String())
		}
		id0 := relayIDOf(1, 0, m[0])
		if h.sub.relayRetry[1] != nil || !h.sub.skipped[1][id0] {
			t.Fatalf("relayRetry = %+v, skipped = %v; want no backoff and withdrawal 0 skipped", h.sub.relayRetry[1], h.sub.skipped[1])
		}
		relay0, relay1 := packRelay(t, 1, 0, b.Withdrawals[0]), packRelay(t, 1, 0, b.Withdrawals[1])

		h.step()
		h.wantPublished(5)
		h.step()
		h.wantPublished(6)
		if !bytes.Equal(h.lastBlock().Data, relay1) {
			t.Fatalf("Data = %x, want the relay of withdrawal 1", h.lastBlock().Data)
		}
		want := h.sup.Status()[0].RelayError
		h.receiveSend(h.lastBlock())
		h.processed[relayIDOf(1, 0, m[1])] = true
		h.step()
		if r, _ := h.last(); r.Outcome != OutcomeAccepted {
			t.Fatalf("outcome = %q, want the relay of withdrawal 1 accepted", r.Outcome)
		}
		h.step()
		if got := h.sup.Status()[0].RelayError; got != want {
			t.Fatalf("RelayError = %q, want it unchanged", got)
		}
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 1 || refs[0].BatchID != 0 || !refs[0].Verified {
			t.Fatalf("stored batches = %v, want exactly batch 0, verified", refs)
		}
		if n := strings.Count(h.out.String(), "withdrawals file is kept"); n != 1 {
			t.Fatalf("log has %d file-kept lines, want 1: %q", n, h.out.String())
		}
		if n := published(h, relay0); n != 5 {
			t.Fatalf("withdrawal 0 was published %d times, want 5", n)
		}

		b1 := h.storeRelayBatch(1, 1, relayMsg(2, 0, 7, relayRecipient))
		h.finalized(1, 1, b1.OutboxRoot, 100)
		h.setTip(1, 2)
		h.setMark(1, 2)
		h.step()
		if want := packRelay(t, 1, 1, b1.Withdrawals[0]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatalf("Data = %x, want the relay of batch 1's withdrawal", h.lastBlock().Data)
		}
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 2 {
			t.Fatalf("stored batches = %v, want batch 0's file still stored", refs)
		}
	})

	t.Run("a restart proves a passed-over batch registered and removes its file", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, m...)
		for k := 0; k < 5; k++ {
			publishAndReject(h)
			h.advance(80 * time.Second)
		}
		h.step()
		h.step()
		h.receiveSend(h.lastBlock())
		h.processed[relayIDOf(1, 0, m[1])] = true
		h.step()
		h.step()
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 1 {
			t.Fatalf("stored batches = %v, want the file kept", refs)
		}
		n := len(h.node.published)

		h.processed[relayIDOf(1, 0, m[0])] = true
		restartSubmitter(h, &memLog{})
		h.step()
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 0 {
			t.Fatalf("stored batches = %v, want the file removed", refs)
		}
		h.wantPublished(n)
	})

	t.Run("a registration before the fifth rejection skips nothing", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, m...)
		for k := 0; k < 4; k++ {
			publishAndReject(h)
			h.advance(80 * time.Second)
		}
		h.processed[relayIDOf(1, 0, m[0])] = true
		h.step()
		h.wantPublished(5)
		if want := packRelay(t, 1, 0, b.Withdrawals[1]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatalf("Data = %x, want the relay of withdrawal 1", h.lastBlock().Data)
		}
		if got := h.sup.Status()[0].RelayError; got != "" {
			t.Fatalf("RelayError = %q, want none", got)
		}
		if len(h.sub.skipped[1]) != 0 {
			t.Fatalf("skipped = %v, want none", h.sub.skipped[1])
		}
	})

	t.Run("a rejection while a relay pause overlapped the send never counts", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, m...)
		h.relayPauseEnd[1] = 42
		for k := 0; k < 5; k++ {
			publishAndReject(h)
			if r, _ := h.last(); r.Outcome != OutcomeRelayPaused {
				t.Fatalf("outcome %d = %q, want %q", k, r.Outcome, OutcomeRelayPaused)
			}
			if rr := h.sub.relayRetry[1]; rr == nil || rr.rejections != 0 {
				t.Fatalf("relayRetry = %+v, want a backoff with no rejections", rr)
			}
			h.advance(80 * time.Second)
		}
		if got := h.sup.Status()[0].RelayError; got != "" {
			t.Fatalf("RelayError = %q, want none", got)
		}
		if !h.logHas("not counted as a rejection") {
			t.Fatalf("log = %q, want the paused line", h.out.String())
		}
		h.step()
		h.wantPublished(6)
		if want := packRelay(t, 1, 0, b.Withdrawals[0]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatalf("Data = %x, want withdrawal 0 again", h.lastBlock().Data)
		}

		h.relayPauseEnd[1] = 41
		h.receiveSend(h.lastBlock())
		h.step()
		if r, _ := h.last(); r.Outcome != OutcomeRejected {
			t.Fatalf("outcome = %q, want rejected", r.Outcome)
		}
		if rr := h.sub.relayRetry[1]; rr == nil || rr.rejections != 1 {
			t.Fatalf("relayRetry = %+v, want one rejection", rr)
		}
	})

	t.Run("a dropped relay backs off without counting", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, m...)
		h.node.publish = func(*nom.AccountBlock) error { return errors.New("node refused") }
		h.step()
		h.wantPublished(1)
		h.step()
		if r, _ := h.last(); r.Outcome != OutcomeDropped {
			t.Fatalf("outcome = %q, want dropped", r.Outcome)
		}
		if rr := h.sub.relayRetry[1]; rr == nil || rr.rejections != 0 || rr.delay != 10*time.Second {
			t.Fatalf("relayRetry = %+v, want 10s with no rejections", rr)
		}
		h.step()
		h.wantPublished(1)
		h.advance(10 * time.Second)
		h.step()
		h.wantPublished(2)
	})

	t.Run("a relay that cannot be built backs off without counting", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, m...)
		h.node.req.AvailablePlasma = 0
		h.step()
		h.wantPublished(0)
		calls := h.node.plasmaCalls
		if calls == 0 {
			t.Fatal("the build did not run")
		}
		h.step()
		if h.node.plasmaCalls != calls {
			t.Fatal("RequiredPlasma was called before the backoff ended")
		}
		if rr := h.sub.relayRetry[1]; rr == nil || rr.rejections != 0 {
			t.Fatalf("relayRetry = %+v, want a backoff with no rejections", rr)
		}
	})

	t.Run("a release that cannot be built backs off", func(t *testing.T) {
		h := newSubmitHarness(t, 1)
		h.queue[1] = 16
		h.node.req.AvailablePlasma = 0
		h.step()
		h.wantPublished(0)
		calls := h.node.plasmaCalls
		if calls == 0 {
			t.Fatal("the build did not run")
		}
		h.step()
		if h.node.plasmaCalls != calls {
			t.Fatal("RequiredPlasma was called before the backoff ended")
		}
		if rr := h.sub.releaseRetry[1]; rr == nil || rr.delay != 10*time.Second {
			t.Fatalf("releaseRetry = %+v, want a 10s backoff", rr)
		}
		h.node.req.AvailablePlasma = 100000
		h.advance(10 * time.Second)
		h.step()
		h.wantPublished(1)
		if h.sub.releaseRetry[1] != nil {
			t.Fatal("the release backoff outlived a built release")
		}
	})
}

func TestSubmitterLanes(t *testing.T) {
	methods := func(h *submitHarness, n int, accept func(h *submitHarness, b *nom.AccountBlock)) []string {
		t.Helper()
		var out []string
		for k := 0; k < n; k++ {
			h.step()
			h.wantPublished(k + 1)
			out = append(out, h.lastMethod())
			accept(h, h.lastBlock())
			h.step()
			if r, _ := h.last(); r.Outcome == "" {
				t.Fatalf("send %d was not resolved", k)
			}
		}
		return out
	}

	// lagging makes the node's next account frontier read return first,
	// and every later one nil, as an endpoint that has not seen the
	// other lane's send does.
	lagging := func(h *submitHarness, first *nom.AccountBlock) {
		base := h.node.frontierCalls
		h.node.frontierFn = func(call int) *nom.AccountBlock {
			if call == base+1 {
				return first
			}
			return nil
		}
	}
	method := func(b *nom.AccountBlock) string {
		t.Helper()
		var name string
		for _, m := range []string{
			definition.SettlementSubmitBatchMethodName,
			definition.SettlementRelayMessageMethodName,
			definition.SettlementReleaseWithdrawalsMethodName,
		} {
			if bytes.HasPrefix(b.Data, definition.ABISettlement.Methods[m].Id()) {
				name = m
			}
		}
		return name
	}
	both := func(h *submitHarness) bool {
		return h.sub.pending[laneBatch] != nil && h.sub.pending[laneWithdrawal] != nil
	}

	t.Run("a pending relay does not hold back a batch", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.step()
		h.wantPublished(1)
		rb := h.lastBlock()
		if method(rb) != definition.SettlementRelayMessageMethodName || rb.Height != 1 {
			t.Fatalf("first send = %s at height %d, want the relay at 1", method(rb), rb.Height)
		}

		c := h.hold(1, 1)
		h.step()
		h.wantPublished(2)
		bb := h.lastBlock()
		if method(bb) != definition.SettlementSubmitBatchMethodName || bb.Height != 2 || bb.PreviousHash != rb.Hash {
			t.Fatalf("second send = %s at height %d after %s, want the batch at 2 after the relay", method(bb), bb.Height, bb.PreviousHash)
		}
		if !both(h) {
			t.Fatalf("pending = %+v, want both lanes", h.sub.pending)
		}

		h.accept(c, bb)
		h.step()
		if r, _ := h.sub.log.Last(); r.Hash != bb.Hash || r.Outcome != OutcomeAccepted {
			t.Fatalf("Last = %+v, want the batch accepted", r)
		}
		if h.sub.pending[laneBatch] != nil || h.sub.pending[laneWithdrawal] == nil {
			t.Fatalf("pending = %+v, want only the relay", h.sub.pending)
		}

		h.receiveSend(rb)
		h.processed[relayIDOf(1, 0, twoMsgs()[0])] = true
		h.step()
		if h.sub.pending[laneWithdrawal] != nil {
			t.Fatal("the relay was not resolved")
		}
		for _, r := range h.sub.log.(*memLog).lanes {
			if r.Outcome != OutcomeAccepted {
				t.Fatalf("lane record = %+v, want accepted", r)
			}
		}
	})

	t.Run("a pending batch does not hold back a relay", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.hold(1, 1)
		h.step()
		h.wantPublished(1)
		if bb := h.lastBlock(); method(bb) != definition.SettlementSubmitBatchMethodName || bb.Height != 1 {
			t.Fatalf("step 1 sent %s at height %d, want the batch at 1", method(bb), bb.Height)
		}
		h.step()
		h.wantPublished(2)
		if rb := h.lastBlock(); method(rb) != definition.SettlementRelayMessageMethodName || rb.Height != 2 {
			t.Fatalf("step 2 sent %s at height %d, want the relay at 2", method(rb), rb.Height)
		}
		if !both(h) {
			t.Fatalf("pending = %+v, want both lanes", h.sub.pending)
		}
	})

	t.Run("the batch goes first when both are ready", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.hold(1, 1)
		h.step()
		h.wantPublished(1)
		if method(h.lastBlock()) != definition.SettlementSubmitBatchMethodName {
			t.Fatalf("step 1 sent %s, want the batch", method(h.lastBlock()))
		}
	})

	t.Run("a frontier below the pending relay builds no batch", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.step()
		h.wantPublished(1)
		rb := h.lastBlock()
		h.hold(1, 1)
		lagging(h, rb)
		h.step()
		h.wantPublished(1)
		if !h.logHas("below the unresolved send at height 1") {
			t.Fatalf("log = %q, want the lane-frontier line", h.out.String())
		}
		if h.sub.pending[laneBatch] != nil {
			t.Fatal("a batch send was recorded")
		}
		h.node.frontierFn = nil
		h.step()
		h.wantPublished(2)
		if bb := h.lastBlock(); method(bb) != definition.SettlementSubmitBatchMethodName || bb.Height != 2 {
			t.Fatalf("sent %s at height %d, want the batch at 2", method(bb), bb.Height)
		}
	})

	t.Run("a frontier below the pending batch builds no relay", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.hold(1, 1)
		h.step()
		h.wantPublished(1)
		bb := h.lastBlock()
		lagging(h, bb)
		h.step()
		h.wantPublished(1)
		if !h.logHas("below the unresolved send at height 1") {
			t.Fatalf("log = %q, want the lane-frontier line", h.out.String())
		}
		if h.sub.pending[laneWithdrawal] != nil {
			t.Fatal("a relay send was recorded")
		}
		h.node.frontierFn = nil
		h.step()
		h.wantPublished(2)
		if rb := h.lastBlock(); method(rb) != definition.SettlementRelayMessageMethodName || rb.Height != 2 {
			t.Fatalf("sent %s at height %d, want the relay at 2", method(rb), rb.Height)
		}
	})

	// plasmaHeld runs the first steps of the plasma hold tests: the
	// relay of withdrawal 0 is published, batch 1 is held and has no
	// plasma to build with, and the relay then resolves accepted.
	plasmaHeld := func(t *testing.T) *submitHarness {
		t.Helper()
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.step()
		h.wantPublished(1)
		rb := h.lastBlock()
		h.hold(1, 1)
		h.node.req.AvailablePlasma = 0
		h.step()
		h.wantPublished(1)
		if rs := h.sub.retry[1]; rs == nil || !rs.plasma {
			t.Fatalf("retry = %+v, want a backoff after a build without plasma", rs)
		}
		h.receiveSend(rb)
		h.processed[relayIDOf(1, 0, twoMsgs()[0])] = true
		h.node.req.AvailablePlasma = 100000
		h.step()
		h.step()
		if r, _ := h.last(); r.Hash != rb.Hash || r.Outcome != OutcomeAccepted {
			t.Fatalf("Last = %+v, want the relay accepted", r)
		}
		h.wantPublished(1)
		return h
	}

	t.Run("a batch that lacks plasma holds new relays", func(t *testing.T) {
		h := plasmaHeld(t)
		h.advance(10 * time.Second)
		h.step()
		h.wantPublished(2)
		if bb := h.lastBlock(); method(bb) != definition.SettlementSubmitBatchMethodName {
			t.Fatalf("sent %s, want the batch", method(bb))
		}
	})

	t.Run("the plasma hold ends with the backoff", func(t *testing.T) {
		h := plasmaHeld(t)
		g := h.gate
		g.Primary = "pillar-b"
		h.gateBy[1] = g
		h.advance(10 * time.Second)
		h.step()
		h.wantPublished(2)
		if rb := h.lastBlock(); method(rb) != definition.SettlementRelayMessageMethodName {
			t.Fatalf("sent %s, want the relay of withdrawal 1", method(rb))
		}
	})

	t.Run("a later backoff ends the plasma hold", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, twoMsgs()...)
		h.relayPaused[1] = true
		h.hold(1, 1)
		h.node.req.AvailablePlasma = 0
		h.step()
		h.wantPublished(0)
		h.node.req.AvailablePlasma = 100000
		h.advance(10 * time.Second)
		h.step()
		h.wantPublished(1)
		bb := h.lastBlock()
		h.reject(1, bb, 1)
		h.step()
		if r, _ := h.last(); r.Outcome != OutcomeRejected {
			t.Fatalf("Last = %+v, want the batch rejected", r)
		}
		h.relayPaused[1] = false
		h.step()
		h.wantPublished(2)
		if rb := h.lastBlock(); method(rb) != definition.SettlementRelayMessageMethodName {
			t.Fatalf("sent %s during the rejection backoff, want the relay", method(rb))
		}
	})

	t.Run("two batch sends follow each other with no withdrawal ready", func(t *testing.T) {
		h := newSubmitHarness(t, 1)
		c0, c1 := h.hold(1, 0), h.hold(1, 1)
		got := methods(h, 2, func(h *submitHarness, blk *nom.AccountBlock) {
			c := c0
			if h.tips[1].NextBatchID == 1 {
				c = c1
			}
			h.accept(c, blk)
		})
		for _, m := range got {
			if m != definition.SettlementSubmitBatchMethodName {
				t.Fatalf("methods = %v, want two SubmitBatch", got)
			}
		}
	})

	t.Run("two relays follow each other with no batch ready", func(t *testing.T) {
		msgs := twoMsgs()
		h, _ := newRelayHarness(t, 1, msgs...)
		k := 0
		got := methods(h, 2, func(h *submitHarness, blk *nom.AccountBlock) {
			h.receiveSend(blk)
			h.processed[relayIDOf(1, 0, msgs[k])] = true
			k++
		})
		for _, m := range got {
			if m != definition.SettlementRelayMessageMethodName {
				t.Fatalf("methods = %v, want two RelayMessage", got)
			}
		}
	})
}

func TestRelayRestart(t *testing.T) {
	msgs := twoMsgs()

	setup := func(t *testing.T, path string, harness func() *submitHarness) (*submitHarness, *fileLog) {
		t.Helper()
		h := harness()
		lg, err := openSendLog(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { lg.Close() })
		h.sub.resume(lg, lg.accepted, lg.unreadable)
		return h, lg
	}

	t.Run("a pending relay is followed, not sent again", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.submissions.jsonl")
		fresh := func() *submitHarness {
			h, _ := newRelayHarness(t, 1, msgs...)
			return h
		}
		h1, lg1 := setup(t, path, fresh)
		h1.step()
		h1.wantPublished(1)
		b := h1.lastBlock()
		lg1.Close()

		h2, _ := setup(t, path, fresh)
		h2.sup.src.Node = h1.node
		h2.node = h1.node
		h2.step()
		h1.wantPublished(1)
		if h1.node.statusCount(b.Hash) == 0 {
			t.Fatal("the restored relay was not checked")
		}
		h2.receiveSend(b)
		h2.processed[relayIDOf(1, 0, msgs[0])] = true
		h2.step()
		if r, _ := h2.last(); r.Outcome != OutcomeAccepted {
			t.Fatalf("record = %+v, want accepted", r)
		}
		h2.step()
		h2.step()
		sent := 0
		for _, p := range h1.node.published {
			if bytes.Equal(p.Data, b.Data) {
				sent++
			}
		}
		if sent != 1 {
			t.Fatalf("the relay of withdrawal 0 was published %d times, want 1", sent)
		}
	})

	t.Run("a pending release is followed to received", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.submissions.jsonl")
		fresh := func() *submitHarness {
			h := newSubmitHarness(t, 1)
			h.queue[1] = 16
			return h
		}
		h1, lg1 := setup(t, path, fresh)
		h1.step()
		h1.wantPublished(1)
		b := h1.lastBlock()
		lg1.Close()

		h2, _ := setup(t, path, fresh)
		h2.sup.src.Node = h1.node
		h2.node = h1.node
		h2.step()
		h1.wantPublished(1)
		if h1.node.statusCount(b.Hash) == 0 {
			t.Fatal("the restored release was not checked")
		}
		h2.receiveSend(b)
		h2.step()
		if r, _ := h2.last(); r.Outcome != OutcomeReceived || r.Method != definition.SettlementReleaseWithdrawalsMethodName {
			t.Fatalf("record = %+v, want a received release", r)
		}
	})

	t.Run("a relay never published is dropped, then sent once", func(t *testing.T) {
		h, b := newRelayHarness(t, 1, msgs...)
		data := packRelay(t, 1, 0, b.Withdrawals[0])
		r := SendRecord{
			DomainID: 1, Method: definition.SettlementRelayMessageMethodName, BatchID: 0,
			Height: 5, Hash: types.Hash{0xb5}, DataHash: types.NewHash(data), OutboxID: relayIDOf(1, 0, msgs[0]),
		}
		lg := &memLog{}
		lg.Sent(r)
		h.node.put(&nom.AccountBlock{Height: 4, Hash: types.Hash{0x04}, Data: []byte{1}})
		h.sub.resume(lg, nil, nil)
		h.step()
		h.wantPublished(0)
		if got, _ := h.last(); got.Outcome != OutcomeDropped {
			t.Fatalf("record = %+v, want dropped", got)
		}
		h.step()
		h.wantPublished(0)
		h.advance(10 * time.Second)
		h.step()
		h.wantPublished(1)
		if !bytes.Equal(h.lastBlock().Data, data) {
			t.Fatalf("Data = %x, want the relay of withdrawal 0", h.lastBlock().Data)
		}
		h.step()
		h.wantPublished(1)
	})
}

func TestResolveRelayAndReleaseOutcomes(t *testing.T) {
	relayFixture := func(t *testing.T) *resolveFixture {
		f := newResolveFixture(t)
		f.data = packRelay(t, 1, 3, StoredWithdrawal{Message: []byte{1}, Proof: []byte{2}})
		f.blk.Data = f.data
		f.r = SendRecord{
			DomainID: 1, Method: definition.SettlementRelayMessageMethodName, BatchID: 3,
			Height: 5, Hash: f.blk.Hash, DataHash: types.NewHash(f.data), OutboxID: types.Hash{0x0d},
		}
		f.received()
		return f
	}
	releaseFixture := func(t *testing.T) *resolveFixture {
		f := newResolveFixture(t)
		f.data = packRelease(t, 1)
		f.blk.Data = f.data
		f.r = SendRecord{
			DomainID: 1, Method: definition.SettlementReleaseWithdrawalsMethodName,
			Height: 5, Hash: f.blk.Hash, DataHash: types.NewHash(f.data),
		}
		f.received()
		return f
	}

	t.Run("a relay is pending while the view is below the receive", func(t *testing.T) {
		f := relayFixture(t)
		f.relay = settlement.RelayState{Height: 89, Processed: 1}
		f.mustResolve(sendCheck{})
	})

	t.Run("a processed id is accepted", func(t *testing.T) {
		f := relayFixture(t)
		f.relay = settlement.RelayState{Height: 100, Processed: 1}
		f.mustResolve(sendCheck{Outcome: OutcomeAccepted})
	})

	t.Run("an id that is not processed is rejected", func(t *testing.T) {
		f := relayFixture(t)
		f.relay = settlement.RelayState{Height: 100}
		f.mustResolve(sendCheck{Outcome: OutcomeRejected})
	})

	t.Run("a missing entry does not change the outcome", func(t *testing.T) {
		f := relayFixture(t)
		f.relay = settlement.RelayState{Height: 90, Processed: 1}
		f.mustResolve(sendCheck{Outcome: OutcomeAccepted})
		f.relay = settlement.RelayState{Height: 90}
		f.mustResolve(sendCheck{Outcome: OutcomeRejected})
	})

	t.Run("a release is pending below the receive and received at it", func(t *testing.T) {
		f := releaseFixture(t)
		f.relay = settlement.RelayState{Height: 89}
		f.mustResolve(sendCheck{})
		f.relay = settlement.RelayState{Height: 90}
		f.mustResolve(sendCheck{Outcome: OutcomeReceived})
	})

	t.Run("a halted read is a fault naming the send", func(t *testing.T) {
		for _, f := range []*resolveFixture{relayFixture(t), releaseFixture(t)} {
			f.relayErr = fmt.Errorf("proof failed: %w", recovery.ErrHalted)
			got, err := f.resolve()
			if err != nil || !errors.Is(got.Fault, ErrInconsistent) || !strings.Contains(got.Fault.Error(), sendLabel(f.r)) {
				t.Fatalf("resolveSend = %+v, %v; want a consistency fault naming %q", got, err, sendLabel(f.r))
			}
		}
	})

	t.Run("a plain read error is returned", func(t *testing.T) {
		for _, f := range []*resolveFixture{relayFixture(t), releaseFixture(t)} {
			f.relayErr = errors.New("node down")
			if _, err := f.resolve(); err == nil || err.Error() != "node down" {
				t.Fatalf("resolveSend err = %v, want the read error", err)
			}
		}
	})
}

func TestRelayWindow(t *testing.T) {
	var msgs []codec.OutboxMessage
	for i := uint64(0); i < 66; i++ {
		msgs = append(msgs, relayMsg(i, 0, 5, relayRecipient))
	}
	h, b := newRelayHarness(t, 1, msgs...)
	for i := 0; i <= 64; i++ {
		h.processed[relayIDOf(1, 0, msgs[i])] = true
	}
	h.step()
	h.wantPublished(0)
	h.step()
	h.wantPublished(1)
	if want := packRelay(t, 1, 0, b.Withdrawals[65]); !bytes.Equal(h.lastBlock().Data, want) {
		t.Fatalf("Data = %x, want the relay of withdrawal 65", h.lastBlock().Data)
	}
}

func TestRelayShutdownAndResumeMarks(t *testing.T) {
	msgs := twoMsgs()

	t.Run("a context that ends during the relay read sends and records nothing", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, msgs...)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fa := h.sup.src.Anchors.(fakeAnchors)
		read := fa.relay
		fa.relay = func(d uint32, q *settlement.RelayQuery) (settlement.RelayState, error) {
			rs, err := read(d, q)
			cancel()
			return rs, err
		}
		h.sup.src.Anchors = fa
		h.sub.step(ctx)
		h.wantPublished(0)
		if _, ok := h.last(); ok {
			t.Fatal("a send was recorded")
		}
	})

	t.Run("resuming a relay or a release leaves the batch send unmarked", func(t *testing.T) {
		for _, r := range []SendRecord{
			{DomainID: 1, Method: definition.SettlementRelayMessageMethodName, BatchID: 0, Height: 5, Hash: types.Hash{0xb5}, DataHash: types.Hash{0x01}, OutboxID: types.Hash{0x0d}},
			{DomainID: 1, Method: definition.SettlementReleaseWithdrawalsMethodName, Height: 5, Hash: types.Hash{0xb6}, DataHash: types.Hash{0x02}},
		} {
			h := newSubmitHarness(t, 1)
			lg := &memLog{}
			lg.Sent(r)
			h.sub.resume(lg, nil, nil)
			if h.sub.pending[lane(r)] == nil || h.sub.pending[lane(r)].r != r {
				t.Fatalf("%s: pending = %+v, want the record followed", r.Method, h.sub.pending[lane(r)])
			}
			if u := h.unresolved(1); u != nil {
				t.Fatalf("%s: unresolved = %+v, want nil", r.Method, u)
			}
		}
	})
}

func TestReleaseDroppedWaitsBeforeSendingAgain(t *testing.T) {
	h := newSubmitHarness(t, 1)
	h.queue[1] = 1
	attempts := 0
	h.node.publish = func(*nom.AccountBlock) error {
		attempts++
		return errors.New("node refused")
	}

	h.step()
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
	h.step()
	if r, _ := h.last(); r.Method != definition.SettlementReleaseWithdrawalsMethodName || r.Outcome != OutcomeDropped {
		t.Fatalf("record = %+v, want a dropped release", r)
	}
	if !h.logHas("sending again in") {
		t.Fatalf("the dropped release was not logged with its wait:\n%s", h.out.String())
	}
	calls := h.node.plasmaCalls
	h.step()
	h.step()
	if attempts != 1 || h.node.plasmaCalls != calls {
		t.Fatalf("attempts = %d, plasma calls %d -> %d; want no work before the wait ends", attempts, calls, h.node.plasmaCalls)
	}

	h.advance(10 * time.Second)
	h.step()
	if attempts != 2 {
		t.Fatalf("attempts = %d after the wait, want 2", attempts)
	}
}

func TestPickSkipsTheSecondPassAfterALogFailure(t *testing.T) {
	h := newSubmitHarness(t, 1, 2)
	h.hold(1, 0)
	h.setTip(2, 1)
	h.setMark(2, 1)
	b := h.storeRelayBatch(2, 0, twoMsgs()...)
	h.finalized(2, 0, b.OutboxRoot, 100)
	h.sub.log = &failingLog{sentErr: errors.New("disk full")}

	h.step()
	h.wantPublished(0)
	if h.node.plasmaCalls != 1 || h.relayCalls != 0 {
		t.Fatalf("plasma calls = %d, relay reads = %d; want 1 and 0, the withdrawal pass must not run after the log failed", h.node.plasmaCalls, h.relayCalls)
	}
}

func TestRelayTakeover(t *testing.T) {
	m := twoMsgs()
	// takeoverHarness holds batch 0 as another pillar's, finalized at
	// 100.
	takeoverHarness := func(t *testing.T) (*submitHarness, StoredBatch) {
		h, b := newRelayHarness(t, 1, m...)
		h.finalizedBy(1, 0, b.OutboxRoot, 100, "pillar-b")
		return h, b
	}
	// relayed has the next relay published, received and registered.
	relayed := func(h *submitHarness, id types.Hash) {
		h.t.Helper()
		n := len(h.node.published)
		h.step()
		h.wantPublished(n + 1)
		h.receiveSend(h.lastBlock())
		h.processed[id] = true
		h.step()
	}
	at := func(h *submitHarness, height uint64) {
		h.setTipHeight(1, height)
		h.step()
	}

	t.Run("waits for the takeover delay", func(t *testing.T) {
		h, b := takeoverHarness(t)
		at(h, 100)
		at(h, 119)
		h.wantPublished(0)
		at(h, 120)
		h.wantPublished(1)
		if want := packRelay(t, 1, 0, b.Withdrawals[0]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatal("the takeover did not relay withdrawal 0")
		}
		if !h.logHas("stayed unregistered for 20 momenta") {
			t.Fatalf("log = %q, want the takeover line", h.out.String())
		}
	})

	t.Run("a read below the recorded walk height logs no wrapped wait", func(t *testing.T) {
		h, _ := takeoverHarness(t)
		h.sub.stalled[1] = "pillar-b"
		h.sub.leftAt[1] = 500
		at(h, 150)
		h.wantPublished(1)
		if !h.logHas("(the batch has waited 0)") {
			t.Fatalf("log = %q, want a wait of 0 momenta", h.out.String())
		}
	})

	t.Run("a batch nobody touched is timed from its finality", func(t *testing.T) {
		h, b := takeoverHarness(t)
		at(h, 130)
		h.wantPublished(1)
		if want := packRelay(t, 1, 0, b.Withdrawals[0]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatal("the takeover did not relay withdrawal 0")
		}
	})

	t.Run("a batch reached after the previous one waits from then", func(t *testing.T) {
		h, _ := newRelayHarness(t, 1, m...)
		h.setTip(1, 2)
		h.setMark(1, 2)
		b1 := h.storeRelayBatch(1, 1, m...)
		h.finalizedBy(1, 1, b1.OutboxRoot, 100, "pillar-b")
		h.processed[relayIDOf(1, 0, m[0])] = true
		h.processed[relayIDOf(1, 0, m[1])] = true
		at(h, 140)
		if refs := h.st(1).withdrawals.Batches(); len(refs) != 1 || refs[0].BatchID != 1 {
			t.Fatalf("stored batches = %v, want batch 0's file removed", refs)
		}
		at(h, 140)
		at(h, 159)
		h.wantPublished(0)
		at(h, 160)
		h.wantPublished(1)
		if want := packRelay(t, 1, 1, b1.Withdrawals[0]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatal("the takeover did not relay batch 1's withdrawal 0")
		}
	})

	t.Run("progress restarts the wait", func(t *testing.T) {
		h, b := takeoverHarness(t)
		at(h, 100)
		h.processed[relayIDOf(1, 0, m[0])] = true
		at(h, 110)
		h.wantPublished(0)
		at(h, 129)
		h.wantPublished(0)
		at(h, 130)
		h.wantPublished(1)
		if want := packRelay(t, 1, 0, b.Withdrawals[1]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatal("the takeover did not relay withdrawal 1")
		}
	})

	t.Run("a member that relays one withdrawal per wait does not hold the takeover past the bound", func(t *testing.T) {
		var five []codec.OutboxMessage
		for i := uint64(0); i < 5; i++ {
			five = append(five, relayMsg(i, 0, byte(5+i), relayRecipient))
		}
		h, b := newRelayHarness(t, 1, five...)
		h.finalizedBy(1, 0, b.OutboxRoot, 100, "pillar-b")
		at(h, 100)
		for i, height := range []uint64{115, 130, 145, 159} {
			h.processed[relayIDOf(1, 0, five[i])] = true
			at(h, height)
			h.wantPublished(0)
		}
		at(h, 160)
		h.wantPublished(1)
		if want := packRelay(t, 1, 0, b.Withdrawals[4]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatal("the takeover did not relay withdrawal 4")
		}
	})

	t.Run("a relay pause restarts the wait", func(t *testing.T) {
		h, _ := takeoverHarness(t)
		at(h, 100)
		h.relayPaused[1] = true
		at(h, 115)
		h.relayPaused[1] = false
		at(h, 115)
		at(h, 134)
		h.wantPublished(0)
		at(h, 135)
		h.wantPublished(1)
	})

	t.Run("a taken-over batch relays its next withdrawal at once", func(t *testing.T) {
		h, b := takeoverHarness(t)
		h.setTipHeight(1, 120)
		relayed(h, relayIDOf(1, 0, m[0]))
		h.step()
		h.wantPublished(2)
		if want := packRelay(t, 1, 0, b.Withdrawals[1]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatal("the next relay is not withdrawal 1")
		}
	})

	// twoBatches holds batches 0 and 1 as pillar-b's, with batch 0
	// taken over at height 120 and both its relays registered.
	twoBatches := func(t *testing.T, finalizeOne uint64) (*submitHarness, StoredBatch) {
		h, _ := takeoverHarness(t)
		h.setTip(1, 2)
		h.setMark(1, 2)
		b1 := h.storeRelayBatch(1, 1, m...)
		h.finalizedBy(1, 1, b1.OutboxRoot, finalizeOne, "pillar-b")
		h.setTipHeight(1, 120)
		relayed(h, relayIDOf(1, 0, m[0]))
		relayed(h, relayIDOf(1, 0, m[1]))
		return h, b1
	}

	t.Run("a stalled pillar's next overdue batch is taken over at once", func(t *testing.T) {
		h, b1 := twoBatches(t, 100)
		h.step()
		h.wantPublished(2)
		n := len(h.node.published)
		h.step()
		h.wantPublished(n + 1)
		if want := packRelay(t, 1, 1, b1.Withdrawals[0]); !bytes.Equal(h.lastBlock().Data, want) {
			t.Fatal("the first step into batch 1 did not relay its withdrawal 0")
		}
	})

	t.Run("the pillar's progress clears the stalled mark", func(t *testing.T) {
		h, _ := twoBatches(t, 120)
		h.step()
		h.step()
		h.wantPublished(2)
		if h.sub.stalled[1] != "pillar-b" {
			t.Fatalf("stalled = %v, want pillar-b marked while it waits", h.sub.stalled)
		}
		h.processed[relayIDOf(1, 1, m[0])] = true
		h.step()
		if got := h.sub.stalled[1]; got != "" {
			t.Fatalf("stalled = %q, want the mark cleared", got)
		}
	})
}

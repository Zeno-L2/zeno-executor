package supervisor

import (
	"fmt"
	"testing"

	"github.com/Zeno-L2/zeno-executor/internal/ipc"
)

// TestReportAfterAReorgReplacedTheEntry has a reorg deeper than
// confirmationDepth put another member's batch in the place of this
// executor's batch 1 after the supervisor has read and kept its entry. The
// worker follows the new batch and reports it, and its withdrawals have to
// replace the stored ones.
func TestReportAfterAReorgReplacedTheEntry(t *testing.T) {
	for name, foreignBelow := range map[string]bool{"another member's batch below it": true, "none below it": false} {
		t.Run(name, func(t *testing.T) {
			captureLog(t)
			h := newCursorHarness(t)
			c, cws, f, fws := followedBatches(h)
			h.handOff(ipc.Committed{Commitment: c}, cws...)
			h.sync()
			below, _ := h.batch(0, 1, nil)
			h.chain.set(func(ch *chainFake) {
				ch.next = 2
				ch.entries[0] = entryFor(t, below)
				if foreignBelow {
					ch.entries[0] = otherEntry(t, below)
				}
				ch.entries[1] = entryFor(t, c)
			})
			h.cursor()
			h.send(ipc.Retract{FromBatchID: 2})
			h.handOff(ipc.Recovered{Commitment: c}, cws...)
			h.sync()
			h.wantReads(1)

			h.chain.set(func(ch *chainFake) { ch.entries[1] = otherEntry(t, f) })
			h.send(ipc.Retract{FromBatchID: 1})
			h.handOff(ipc.Committed{Commitment: f}, fws...)
			h.sync()
			if b := h.wantStored(1, true); b.OutboxRoot != f.OutboxRoot {
				t.Fatalf("the stored withdrawals have outbox root %s, want the followed batch's %s", b.OutboxRoot, f.OutboxRoot)
			}
			h.finish()
		})
	}
}

// TestRetryAfterAReorgReplacedTheEntry has the same reorg while the
// followed batch's file is unverified. The entry of the chain before is the
// kept one, or that of a read that timed out and has finished since.
func TestRetryAfterAReorgReplacedTheEntry(t *testing.T) {
	for _, late := range []bool{false, true} {
		for _, own := range []bool{false, true} {
			t.Run(fmt.Sprintf("late read %v, of this executor %v", late, own), func(t *testing.T) { retryAfterAReorg(t, late, own) })
		}
	}
}

func retryAfterAReorg(t *testing.T, late, own bool) {
	captureLog(t)
	h := newCursorHarness(t)
	c, _, f, fws := followedBatches(h)
	old := otherEntry(t, c)
	if own {
		old = entryFor(t, c)
	}
	stored := make([]StoredWithdrawal, len(fws))
	for i, w := range fws {
		stored[i] = StoredWithdrawal{Message: w.Message, Proof: w.Proof}
	}
	if err := h.st.withdrawals.Put(StoredBatch{DomainID: f.DomainID, BatchID: 1, Withdrawals: stored}); err != nil {
		t.Fatal(err)
	}
	h.chain.set(func(ch *chainFake) {
		ch.next = 2
		ch.entries[0] = entryFor(t, h.commitment(0, 1))
		ch.entries[1] = otherEntry(t, f)
	})
	h.st.mu.Lock()
	if late {
		read := make(chan entryResult, 1)
		read <- entryResult{e: old}
		h.st.verify.pending = read
	} else {
		h.st.accepted = old
	}
	h.st.mu.Unlock()
	h.cursor()
	h.dueNow()
	h.sync()
	if b := h.wantStored(1, true); b.OutboxRoot != f.OutboxRoot {
		t.Fatalf("the stored withdrawals have outbox root %s, want the followed batch's %s", b.OutboxRoot, f.OutboxRoot)
	}
	h.finish()
}

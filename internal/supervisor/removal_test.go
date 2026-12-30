package supervisor

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/workerproc"
)

// failDirSyncs makes every sync of a withdrawal directory fail until the
// returned function is called.
func failDirSyncs(t *testing.T) (heal func()) {
	t.Helper()
	saved := syncFile
	t.Cleanup(func() { syncFile = saved })
	syncFile = func(f *os.File) error {
		if fi, err := f.Stat(); err == nil && fi.IsDir() {
			return &os.PathError{Op: "sync", Path: f.Name(), Err: syscall.EIO}
		}
		return saved(f)
	}
	return func() { syncFile = saved }
}

// TestRelayWalkAfterAFailedSync leaves batch 0, whose removal is not synced,
// for batch 1 of another pillar. The walk has to wait for that pillar from
// then on, as it does when the sync succeeds.
func TestRelayWalkAfterAFailedSync(t *testing.T) {
	for _, fails := range []bool{false, true} {
		m := twoMsgs()
		h, _ := newRelayHarness(t, 1, m...)
		h.setTip(1, 2)
		h.setMark(1, 2)
		b1 := h.storeRelayBatch(1, 1, m...)
		h.finalizedBy(1, 1, b1.OutboxRoot, 100, "pillar-b")
		h.processed[relayIDOf(1, 0, m[0])] = true
		h.processed[relayIDOf(1, 0, m[1])] = true
		heal := func() {}
		if fails {
			heal = failDirSyncs(t)
		}
		h.setTipHeight(1, 140)
		h.step()
		heal()
		if refs := h.st(1).withdrawals.Batches(); !fails && (len(refs) != 1 || refs[0].BatchID != 1) {
			t.Fatalf("stored batches = %v", refs)
		}
		h.step()
		h.setTipHeight(1, 159)
		h.step()
		if n := len(h.node.published); n != 0 {
			t.Errorf("sync fails %v: the executor relays the other pillar's batch 19 momenta after it reached it, want 20; leftAt = %d", fails, h.sub.leftAt[1])
		}
		if !h.logHas("its withdrawals file is removed") {
			t.Errorf("sync fails %v: no line says that batch 0 is done:\n%s", fails, h.out.String())
		}
	}
}

// TestRelaysGoOnAfterAFailedSync has another member's batch in the place of
// batch 0. The removal of its file is not synced. Batch 1 is this pillar's
// and has withdrawals.
func TestRelaysGoOnAfterAFailedSync(t *testing.T) {
	m := twoMsgs()
	h, _ := newRelayHarness(t, 1, m...)
	h.setTip(1, 2)
	h.setMark(1, 2)
	h.finalizedBy(1, 0, types.Hash{0xee}, 0, "pillar-b")
	b1 := h.storeRelayBatch(1, 1, m...)
	h.finalized(1, 1, b1.OutboxRoot, 100)
	heal := failDirSyncs(t)
	h.step()
	heal()
	for range 50 {
		h.step()
	}
	if len(h.node.published) != 1 {
		t.Fatalf("50 passes later no relay is sent:\n%s", h.out.String())
	}
	if want := packRelay(t, 1, 1, b1.Withdrawals[0]); !bytes.Equal(h.lastBlock().Data, want) {
		t.Fatal("the relay is not batch 1's")
	}
}

// TestNoCrashLoopAfterAFailedSync removes a stale unverified file, and the
// sync fails. Then the worker reports the batch at each of its starts.
func TestNoCrashLoopAfterAFailedSync(t *testing.T) {
	h, c, ws, logs := unverifiedHarness(t)
	holdRetries(h.st, false)
	h.chain.set(func(ch *chainFake) {
		ch.entryErr = nil
		o := c
		o.OutboxRoot = types.Hash{0x77}
		ch.entries[1] = otherEntry(t, o)
	})
	heal := failDirSyncs(t)
	h.sync()
	heal()
	if _, err := os.Stat(h.st.withdrawals.path(1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("setup: the file is there: %v", err)
	}
	if !strings.Contains(logs.String(), "the file is removed") {
		t.Errorf("the file is gone and the log says only:\n%s", logs.String())
	}
	h.finish()

	var b Backoff
	p := Policy{}.WithDefaults()
	for run := 1; run <= 10; run++ {
		st, chain := h.st, h.chain
		next := newCursorHarness(t, func(n *cursorHarness) { n.st, n.chain = st, chain })
		next.handOff(ipc.Recovered{Commitment: c}, ws...)
		_ = next.wEnd.Close()
		err := waitServe(t, next.done)
		if err == nil {
			continue
		}
		var action Action
		action, _, b = p.Next(b, RunEnd{Exit: workerproc.Exit{Code: -1}, Ran: time.Second})
		if action == ActionCrashLoop {
			t.Fatalf("run %d: HALTED as a crash loop; the last run ended with %v", run, err)
		}
	}
}

// TestRetryScheduleAfterAFailedSync looks at the retry schedule once no
// unverified batch is left: a later failure of another one has to be logged.
func TestRetryScheduleAfterAFailedSync(t *testing.T) {
	h, c, _, _ := unverifiedHarness(t)
	holdRetries(h.st, false)
	h.chain.set(func(ch *chainFake) {
		ch.entryErr = nil
		o := c
		o.OutboxRoot = types.Hash{0x77}
		ch.entries[1] = otherEntry(t, o)
	})
	heal := failDirSyncs(t)
	h.sync()
	heal()
	holdRetries(h.st, false)
	h.sync()
	h.finish()
	if h.schedule().failing {
		t.Error("no unverified batch is left, but the retry counts as failing, so the next failure of another batch is not logged")
	}
}

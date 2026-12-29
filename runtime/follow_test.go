package runtime

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// othersOf is entriesOf with every entry naming another pillar than
// the one validConfig runs as.
func othersOf(cs []codec.BatchCommitment) []*definition.BatchEntry {
	entries := entriesOf(cs)
	for _, e := range entries {
		e.ExecutorPillar = "dev2"
	}
	return entries
}

// countingDomain is scriptDomain that counts the DecodeInput calls of
// each GlobalInputIndex. The driver decodes once per execution.
type countingDomain struct {
	mu     sync.Mutex
	counts map[uint64]int
}

func (d *countingDomain) Genesis() domain.StateInit { return scriptDomain{}.Genesis() }

func (d *countingDomain) DecodeInput(ctx domain.InputContext, payload []byte) (domain.Input, error) {
	d.mu.Lock()
	if d.counts == nil {
		d.counts = map[uint64]int{}
	}
	d.counts[ctx.GlobalInputIndex]++
	d.mu.Unlock()
	return scriptDomain{}.DecodeInput(ctx, payload)
}

func (d *countingDomain) Apply(acc domain.StateAccess, in domain.Input) (domain.Effects, error) {
	return scriptDomain{}.Apply(acc, in)
}

// maxCount is the highest number of executions any one input had.
func (d *countingDomain) maxCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	most := 0
	for _, n := range d.counts {
		most = max(most, n)
	}
	return most
}

// followLog records OnRecover and OnCommit calls in call order, as
// "recover <from> <ids>" and "commit <ids>", and keeps each call's
// commitments. commitErr, when set, is consulted after a commit call is
// recorded and its error is returned.
type followLog struct {
	mu        sync.Mutex
	events    []string
	calls     [][]codec.BatchCommitment
	commitErr func(cs []codec.BatchCommitment) error
}

func (e *followLog) attach(cfg *Config) {
	cfg.OnRecover = func(from uint64, cs []codec.BatchCommitment, _ Withdrawals) error {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.events = append(e.events, fmt.Sprintf("recover %d %v", from, callIDs(cs)))
		e.calls = append(e.calls, append([]codec.BatchCommitment(nil), cs...))
		return nil
	}
	cfg.OnCommit = func(cs []codec.BatchCommitment, _ Withdrawals) error {
		e.mu.Lock()
		e.events = append(e.events, fmt.Sprintf("commit %v", callIDs(cs)))
		e.calls = append(e.calls, append([]codec.BatchCommitment(nil), cs...))
		hook := e.commitErr
		e.mu.Unlock()
		if hook != nil {
			return hook(cs)
		}
		return nil
	}
}

func (e *followLog) snapshot() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.events...)
}

func (e *followLog) has(event string) bool {
	for _, got := range e.snapshot() {
		if got == event {
			return true
		}
	}
	return false
}

// requireSendOrder replays the events as the supervisor sees them: a
// recover call makes its first id the next one expected, and a commit
// call must start at the next id expected and hold consecutive ids. It
// returns the next id expected at the end.
func (e *followLog) requireSendOrder(t *testing.T) uint64 {
	t.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	var next uint64
	for i, event := range e.events {
		if strings.HasPrefix(event, "recover ") {
			if _, err := fmt.Sscanf(event, "recover %d", &next); err != nil {
				t.Fatalf("event %q: %v", event, err)
			}
			continue
		}
		for _, id := range callIDs(e.calls[i]) {
			if id != next {
				t.Fatalf("events %v: %q holds batch %d where batch %d is next", e.events, event, id, next)
			}
			next++
		}
	}
	return next
}

// recordAt is the commitment of the stored batch record id.
func recordAt(t *testing.T, cfg Config, id uint64) (codec.BatchCommitment, bool) {
	t.Helper()
	l := layoutOf(t, cfg)
	rec, ok, err := recovery.ReadBatchRecord(l, id)
	if err != nil {
		t.Fatalf("read record %d: %v", id, err)
	}
	if !ok {
		return codec.BatchCommitment{}, false
	}
	cs, err := recovery.Unfinalized(l, []recovery.BatchRecord{rec})
	if err != nil {
		t.Fatalf("record %d: %v", id, err)
	}
	return cs[0], true
}

// requireRecord fails unless batch record id exists and has the input
// range, roots and daHash of want. It compares no id-dependent field.
func requireRecord(t *testing.T, cfg Config, id uint64, want codec.BatchCommitment) {
	t.Helper()
	got, ok := recordAt(t, cfg, id)
	if !ok {
		t.Fatalf("batch record %d does not exist", id)
	}
	if got.BatchID != id || got.FirstInputSeq != want.FirstInputSeq || got.LastInputSeq != want.LastInputSeq ||
		got.PreStateRoot != want.PreStateRoot || got.PostStateRoot != want.PostStateRoot || got.DAHash != want.DAHash {
		t.Fatalf("batch record %d = inputs %d-%d daHash %s, want inputs %d-%d daHash %s",
			id, got.FirstInputSeq, got.LastInputSeq, got.DAHash, want.FirstInputSeq, want.LastInputSeq, want.DAHash)
	}
}

// requireExactRecord fails unless batch record id equals want.
func requireExactRecord(t *testing.T, cfg Config, id uint64, want codec.BatchCommitment) {
	t.Helper()
	got, ok := recordAt(t, cfg, id)
	if !ok {
		t.Fatalf("batch record %d does not exist", id)
	}
	gotEnc, err := got.Encode()
	if err != nil {
		t.Fatalf("encode record %d: %v", id, err)
	}
	wantEnc, err := want.Encode()
	if err != nil {
		t.Fatalf("encode want: %v", err)
	}
	if !bytes.Equal(gotEnc, wantEnc) {
		t.Fatalf("batch record %d = %+v, want %+v", id, got, want)
	}
}

func requireNoRecord(t *testing.T, cfg Config, id uint64) {
	t.Helper()
	if _, ok := recordAt(t, cfg, id); ok {
		t.Fatalf("batch record %d exists", id)
	}
}

func recutPresent(t *testing.T, cfg Config) bool {
	t.Helper()
	_, err := os.Stat(layoutOf(t, cfg).Recut)
	return err == nil
}

// accept makes the cursor answer next with entries.
func (f *fakeCursor) accept(next uint64, entries []*definition.BatchEntry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next, f.entries = next, entries
}

// pairedRun is two own batches built over an empty accepted chain:
// batch 0 is heights 1..2 and batch 1 is heights 3..4. It returns the
// run, still going, with its config, cursor, events and domain.
func pairedRun(t *testing.T) (*live, Config, *fakeCursor, *followLog, *countingDomain) {
	t.Helper()
	src := &chainSource{}
	cfg := validConfig(t, src)
	cur := &fakeCursor{}
	cfg.Cursor = cur
	var events followLog
	events.attach(&cfg)
	dom := &countingDomain{}
	l := startRun(t, cfg, src, dom)
	chain := variedChain(15)
	l.step(chain, 2+cfg.ConfirmationDepth)
	l.step(chain, 4+cfg.ConfirmationDepth)
	waitNextBatchID(t, cfg, 2)
	return l, cfg, cur, &events, dom
}

func TestFollowRecutsInsideExecutedInputs(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	l, cfg, cur, events, dom := pairedRun(t)
	cur.accept(2, othersOf(nat[:2]))
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	waitNextBatchID(t, cfg, 4)
	l.waitFor("the replacement and its commit reported and recut.json removed", func() bool {
		return events.has("commit [0 1 2 3]") && !recutPresent(t, cfg)
	})
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	requireExactRecord(t, cfg, 0, nat[0])
	requireExactRecord(t, cfg, 1, nat[1])
	requireRecord(t, cfg, 2, paired[1])
	requireRecord(t, cfg, 3, nat[4])
	requireNoRecord(t, cfg, 4)
	if got := nextBatchIDOf(t, cfg); got != 4 {
		t.Fatalf("cursor NextBatchID = %d, want 4", got)
	}
	got := events.snapshot()
	if n := len(got); n < 2 || got[n-2] != "recover 0 []" || got[n-1] != "commit [0 1 2 3]" {
		t.Fatalf("events = %v, want them to end with %q and %q", got, "recover 0 []", "commit [0 1 2 3]")
	}
	if n := dom.maxCount(); n != 1 {
		t.Fatalf("an input was executed %d times, want 1", n)
	}
	if next := events.requireSendOrder(t); next != 4 {
		t.Fatalf("events end with batch %d next, want 4", next)
	}
}

func TestFollowContinuesAnAcceptedBatchAcrossARestart(t *testing.T) {
	triple := naturalRun(t, variedChain(15), ceilingsTo(6, 3)...)
	if len(triple) != 2 {
		t.Fatalf("natural run made %d batches, want 2", len(triple))
	}
	src := &chainSource{}
	cfg := validConfig(t, src)
	cur := &fakeCursor{}
	cfg.Cursor = cur
	dom := &countingDomain{}
	chain := variedChain(15)

	l := startRun(t, cfg, src, dom)
	l.step(chain, 2+cfg.ConfirmationDepth)
	waitNextBatchID(t, cfg, 1)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(1, othersOf(triple[:1]))

	var events followLog
	events.attach(&cfg)
	l = startRun(t, cfg, src, dom)
	l.step(chain, 3+cfg.ConfirmationDepth)
	l.waitFor("batch 0 over height 3", func() bool {
		c, ok := recordAt(t, cfg, 0)
		return ok && c.LastInputSeq == triple[0].LastInputSeq && events.has("commit [0]") && !recutPresent(t, cfg)
	})
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	requireExactRecord(t, cfg, 0, triple[0])
	want := []string{"recover 1 [0]", "recover 0 []", "commit [0]"}
	if got := events.snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if next := events.requireSendOrder(t); next != 1 {
		t.Fatalf("events end with batch %d next, want 1", next)
	}
	if n := dom.maxCount(); n != 1 {
		t.Fatalf("an input was executed %d times, want 1", n)
	}
}

func TestFollowHaltsOnADifferingBatchOfItsOwnPillar(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	l, cfg, cur, _, _ := pairedRun(t)
	entries := othersOf(nat[:2])
	for _, e := range entries {
		e.ExecutorPillar = "dev1"
	}
	cur.accept(2, entries)
	haltNames(t, l.exit(), "batch 0", "lastInputSeq", layoutOf(t, cfg).Root)
	requireExactRecord(t, cfg, 0, paired[0])
	requireExactRecord(t, cfg, 1, paired[1])
}

func TestFollowHaltsWhenARebuiltBatchDiffers(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	for _, tc := range []struct {
		name   string
		mutate func(entries []*definition.BatchEntry)
		want   []string
	}{
		{"postStateRoot of the first", func(es []*definition.BatchEntry) { es[0].PostStateRoot[0] ^= 1 }, []string{"batch 0", "postStateRoot"}},
		{"daHash of the second", func(es []*definition.BatchEntry) { es[1].DaHash[0] ^= 1 }, []string{"batch 1", "daHash"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, cfg, cur, _, _ := pairedRun(t)
			entries := othersOf(nat[:2])
			tc.mutate(entries)
			cur.accept(2, entries)
			haltNames(t, l.exit(), tc.want...)
			requireExactRecord(t, cfg, 0, paired[0])
			requireExactRecord(t, cfg, 1, paired[1])
			if recutPresent(t, cfg) {
				t.Fatal("recut.json exists after a halt before any commit")
			}
		})
	}
}

func TestFollowRepeatsAFailedReplacementReport(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	src := &chainSource{}
	cfg := validConfig(t, src)
	cur := &fakeCursor{}
	cfg.Cursor = cur
	boom := errors.New("supervisor is gone")
	var first followLog
	first.attach(&cfg)
	first.commitErr = func(cs []codec.BatchCommitment) error {
		for _, c := range cs {
			if c.BatchID == 3 {
				return boom
			}
		}
		return nil
	}
	chain := variedChain(15)
	l := startRun(t, cfg, src, &countingDomain{})
	l.step(chain, 2+cfg.ConfirmationDepth)
	l.step(chain, 4+cfg.ConfirmationDepth)
	waitNextBatchID(t, cfg, 2)
	cur.accept(2, othersOf(nat[:2]))
	l.src.set(chain, 5+cfg.ConfirmationDepth)

	err := l.exit()
	if !errors.Is(err, boom) || errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("Run = %v, want the report error and no halt", err)
	}
	if !recutPresent(t, cfg) {
		t.Fatal("recut.json is gone although its commit was not reported")
	}
	requireExactRecord(t, cfg, 0, nat[0])
	requireExactRecord(t, cfg, 1, nat[1])
	requireRecord(t, cfg, 2, paired[1])
	requireRecord(t, cfg, 3, nat[4])

	var second followLog
	second.attach(&cfg)
	l = startRun(t, cfg, src, &countingDomain{})
	l.waitFor("recut.json removed", func() bool { return !recutPresent(t, cfg) })
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	got := second.snapshot()
	if len(got) < 2 || got[0] != "recover 0 []" || got[1] != "commit [0 1 2 3]" {
		t.Fatalf("events = %v, want them to start with %q and %q", got, "recover 0 []", "commit [0 1 2 3]")
	}
	if next := second.requireSendOrder(t); next != 4 {
		t.Fatalf("events end with batch %d next, want 4", next)
	}
}

func TestFollowAfterDowntimePastThePosition(t *testing.T) {
	nat := naturalPerMomentum(t)
	for _, perCall := range []int{0, 2} {
		t.Run(fmt.Sprintf("entries per call %d", perCall), func(t *testing.T) {
			src := &chainSource{}
			cfg := validConfig(t, src)
			cur := &fakeCursor{perCall: perCall}
			cfg.Cursor = cur
			dom := &countingDomain{}
			chain := variedChain(15)

			l := startRun(t, cfg, src, dom)
			l.step(chain, 2+cfg.ConfirmationDepth)
			l.step(chain, 4+cfg.ConfirmationDepth)
			waitNextBatchID(t, cfg, 2)
			if err := l.stop(); err != nil {
				t.Fatalf("Run: %v", err)
			}

			cur.accept(5, othersOf(nat[:5]))
			cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: nat[4].LastInputSeq, PostStateRoot: nat[4].PostStateRoot}, true}
			l = startRun(t, cfg, src, dom)
			l.step(chain, 5+cfg.ConfirmationDepth)
			l.waitFor("record 4", func() bool {
				_, ok := recordAt(t, cfg, 4)
				return ok
			})
			if err := l.stop(); err != nil {
				t.Fatalf("Run: %v", err)
			}
			for i := uint64(0); i < 5; i++ {
				requireExactRecord(t, cfg, i, nat[i])
			}
			if n := dom.maxCount(); n != 1 {
				t.Fatalf("an input was executed %d times, want 1", n)
			}
		})
	}
}

// TestFollowRecutsBatchesAlreadySent re-cuts after the supervisor was
// told about three own batches, so the replacing commit retracts
// batches it had already received.
func TestFollowRecutsBatchesAlreadySent(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	l, cfg, cur, events, dom := pairedRun(t)
	chain := variedChain(15)
	l.step(chain, 5+cfg.ConfirmationDepth)
	waitNextBatchID(t, cfg, 3)
	l.waitFor("batch 2 sent", func() bool { return events.has("commit [2]") })

	cur.accept(2, othersOf(nat[:2]))
	l.step(chain, 6+cfg.ConfirmationDepth)
	l.waitFor("the replacement sent and recut.json removed", func() bool {
		_, ok := recordAt(t, cfg, 4)
		return ok && !recutPresent(t, cfg) && events.has("recover 0 []")
	})
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	requireExactRecord(t, cfg, 0, nat[0])
	requireExactRecord(t, cfg, 1, nat[1])
	requireRecord(t, cfg, 2, paired[1])
	requireRecord(t, cfg, 3, nat[4])
	requireRecord(t, cfg, 4, nat[5])
	requireNoRecord(t, cfg, 5)
	if next := events.requireSendOrder(t); next != 5 {
		t.Fatalf("events end with batch %d next, want 5", next)
	}
	if n := dom.maxCount(); n != 1 {
		t.Fatalf("an input was executed %d times, want 1", n)
	}
}

// TestFollowHaltsWhenTheRecordsItNeedsAreGone covers a re-cut whose own
// batches cannot be rebuilt: the records below the anchor's are gone,
// or a batch's receipt sidecar is missing. Each halts with
// the re-sync remedy and leaves the stored records as they were.
func TestFollowHaltsWhenTheRecordsItNeedsAreGone(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	t.Run("the oldest kept record starts after the accepted batch", func(t *testing.T) {
		l, cfg, cur, _, _ := pairedRun(t)
		if err := l.stop(); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if err := os.Remove(filepath.Join(layoutOf(t, cfg).Batches, fmt.Sprintf("%020d.json", 0))); err != nil {
			t.Fatalf("remove record 0: %v", err)
		}
		cur.accept(2, othersOf(nat[:2]))
		cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: paired[1].LastInputSeq, PostStateRoot: paired[1].PostStateRoot}, true}
		l = startRun(t, cfg, &chainSource{}, &countingDomain{})
		l.step(variedChain(15), 4+cfg.ConfirmationDepth)
		haltNames(t, l.exit(), "batch 1", "start", "re-sync", layoutOf(t, cfg).Root)
		requireNoRecord(t, cfg, 0)
		requireExactRecord(t, cfg, 1, paired[1])
	})

	t.Run("a batch has no receipt sidecar", func(t *testing.T) {
		l, cfg, cur, _, _ := pairedRun(t)
		if err := l.stop(); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if err := os.Remove(recovery.ReceiptsPath(layoutOf(t, cfg).Receipts, paired[0].DAHash)); err != nil {
			t.Fatalf("remove sidecar: %v", err)
		}
		cur.accept(2, othersOf(nat[:2]))
		l = startRun(t, cfg, &chainSource{}, &countingDomain{})
		l.step(variedChain(15), 4+cfg.ConfirmationDepth)
		haltNames(t, l.exit(), "batch 0", "re-sync", layoutOf(t, cfg).Root)
		requireExactRecord(t, cfg, 0, paired[0])
		requireExactRecord(t, cfg, 1, paired[1])
	})
}

// TestFollowRebuildsFromTheStoredInputFees gives record 0 an input fee
// its batch's feeTotal does not hold. The rebuild reads the fee from
// the record, so it halts with the re-sync remedy instead of
// re-cutting.
func TestFollowRebuildsFromTheStoredInputFees(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	layout := layoutOf(t, cfg)
	rec, ok, err := recovery.ReadBatchRecord(layout, 0)
	if err != nil || !ok {
		t.Fatalf("read record 0: %v, %v", ok, err)
	}
	rec.InputFees = []recovery.InputFee{{InputSeq: rec.FirstInputSeq, Fee: big.NewInt(5)}}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("encode record: %v", err)
	}
	files, err := os.ReadDir(layout.Batches)
	if err != nil || len(files) == 0 {
		t.Fatalf("list records: %v", err)
	}
	if err := os.WriteFile(filepath.Join(layout.Batches, files[0].Name()), data, 0o600); err != nil {
		t.Fatalf("write record 0: %v", err)
	}

	cur.accept(2, othersOf(nat[:2]))
	l = startRun(t, cfg, &chainSource{}, &countingDomain{})
	l.step(variedChain(15), 4+cfg.ConfirmationDepth)
	haltNames(t, l.exit(), "batch 0", "input fees", "re-sync", layout.Root)
	requireRecord(t, cfg, 1, paired[1])
}

// TestFollowReturnsAnUnreadableRecordUnhalted replaces the record of
// batch 0 by a directory after its commit. The re-cut reads the record
// and fails with the file system error, which is not a halt. A restart
// with the record restored reads the accepted entries and runs on
// without a halt.
func TestFollowReturnsAnUnreadableRecordUnhalted(t *testing.T) {
	nat := naturalPerMomentum(t)
	l, cfg, cur, _, _ := pairedRun(t)
	files, err := os.ReadDir(layoutOf(t, cfg).Batches)
	if err != nil || len(files) == 0 {
		t.Fatalf("list records: %v", err)
	}
	path := filepath.Join(layoutOf(t, cfg).Batches, files[0].Name())
	saved := path + ".saved"
	if err := os.Rename(path, saved); err != nil {
		t.Fatalf("move record 0: %v", err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("replace record 0 by a directory: %v", err)
	}
	cur.accept(2, othersOf(nat[:2]))
	_ = l.advance(variedChain(15), 5+cfg.ConfirmationDepth)
	err = l.exit()
	if err == nil || errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("Run = %v, want an error that does not wrap ErrHalted", err)
	}

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove directory: %v", err)
	}
	if err := os.Rename(saved, path); err != nil {
		t.Fatalf("restore record 0: %v", err)
	}
	cur.mu.Lock()
	calls := cur.acceptedCalls
	cur.mu.Unlock()
	l = startRun(t, cfg, &chainSource{}, &countingDomain{})
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	l.waitFor("the accepted entries read", func() bool {
		cur.mu.Lock()
		defer cur.mu.Unlock()
		return cur.acceptedCalls > calls
	})
	if err := l.stop(); err != nil {
		t.Fatalf("Run after the restart: %v", err)
	}
	if got := nextBatchIDOf(t, cfg); got < 2 {
		t.Fatalf("cursor NextBatchID = %d after the restart, want at least 2", got)
	}
}

// TestFollowAfterRestartReportsTheRestOfItsBatches restarts an executor
// that holds batches 0 (heights 1..2) and 1 (heights 3..4) after
// Settlement accepted another member's batch 0 over height 1. The
// re-cut leaves batches 1 (height 2) and 2 (heights 3..4), which this
// executor may have to send. The chain does not go on, so nothing but
// the re-cut itself can report them.
func TestFollowAfterRestartReportsTheRestOfItsBatches(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(1, othersOf(nat[:1]))
	var events followLog
	events.attach(&cfg)
	l = startRun(t, cfg, l.src, &countingDomain{})
	l.waitFor("the re-cut reported", func() bool { return events.has("commit [0 1 2]") && !recutPresent(t, cfg) })
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	requireExactRecord(t, cfg, 0, nat[0])
	requireRecord(t, cfg, 1, nat[1])
	requireRecord(t, cfg, 2, paired[1])
	requireRecord(t, cfg, 3, nat[4])
	if next := events.requireSendOrder(t); next != 4 {
		t.Fatalf("events end with batch %d next, want 4", next)
	}
}

// TestFollowAfterRestartCommitsBeforeItBuilds is
// TestFollowAfterRestartReportsTheRestOfItsBatches with heights 5 to 8
// confirmed and room for two batches above Settlement's nextBatchId. The
// re-cut takes that room, so it is committed alone and nothing is built.
func TestFollowAfterRestartCommitsBeforeItBuilds(t *testing.T) {
	nat := naturalPerMomentum(t)
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(1, othersOf(nat[:1]))
	cfg.MaxPendingBatches = 2
	var events followLog
	events.attach(&cfg)
	l.src.set(variedChain(15), 8+cfg.ConfirmationDepth)
	l = startRun(t, cfg, l.src, &countingDomain{})
	l.waitFor("the re-cut reported", func() bool { return events.has("commit [0 1 2]") && !recutPresent(t, cfg) })
	requireNoFurtherBatch(t, l, cur, 3)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// TestFollowAfterRestartWaitsForTheRestOfAnAcceptedBatch restarts an
// executor that holds batches 0 (heights 1..2) and 1 (heights 3..4)
// after Settlement accepted another member's batches 0 (height 1) and 1
// (heights 2..6). Heights 5 and 6 are not confirmed yet, so the re-cut
// is not whole and must not be committed.
func TestFollowAfterRestartWaitsForTheRestOfAnAcceptedBatch(t *testing.T) {
	foreign := naturalRun(t, variedChain(15), 1, 6)
	if len(foreign) != 2 {
		t.Fatalf("natural run made %d batches, want 2", len(foreign))
	}
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(2, othersOf(foreign))
	var events followLog
	events.attach(&cfg)
	l = startRun(t, cfg, l.src, &countingDomain{})
	l.waitFor("the accepted batch 0's bundle stored", func() bool { return bundleStored(t, cfg, foreign[0]) })
	for range 3 {
		l.settle()
	}
	if got := events.snapshot(); len(got) != 1 {
		t.Fatalf("events = %v, want only the report of the start", got)
	}
	l.step(variedChain(15), 6+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	requireExactRecord(t, cfg, 0, foreign[0])
	requireExactRecord(t, cfg, 1, foreign[1])
}

// TestFollowComesBeforeAnAlignedBatch has Settlement accept another
// member's batches 0 to 3 (one height each) between the two reads of
// the accepted entries a start makes: the first finds none, and the
// second finds batch 2, the id this executor builds next. Its own
// batches 0 (heights 1..2) and 1 (heights 3..4) are followed first.
func TestFollowComesBeforeAnAlignedBatch(t *testing.T) {
	nat := naturalPerMomentum(t)
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	reads := 0
	cur.onAccepted = func(uint64) {
		if reads++; reads == 2 {
			cur.accept(4, othersOf(nat[:4]))
		}
	}
	l = startRun(t, cfg, l.src, &countingDomain{})
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	for id, want := range nat[:4] {
		requireExactRecord(t, cfg, uint64(id), want)
	}
	requireRecord(t, cfg, 4, nat[4])
}

// TestFollowWithoutRoomForABatch restarts an executor that holds
// batches 0 (heights 1..2) and 1 (heights 3..4) with room for one batch
// above Settlement's nextBatchId, which another member's batch 0 over
// height 1 made 1. There is no room for a further batch, and following
// the accepted one must not wait for it: until the re-cut, no batch this
// executor holds can be sent. It must not build a further one either.
func TestFollowWithoutRoomForABatch(t *testing.T) {
	nat, paired := naturalPerMomentum(t), naturalPaired(t)
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(1, othersOf(nat[:1]))
	cfg.MaxPendingBatches = 1
	var events followLog
	events.attach(&cfg)
	l.src.set(variedChain(15), 8+cfg.ConfirmationDepth)
	l = startRun(t, cfg, l.src, &countingDomain{})
	l.waitFor("the re-cut reported", func() bool { return events.has("commit [0 1 2]") && !recutPresent(t, cfg) })
	requireNoFurtherBatch(t, l, cur, 3)
	requireExactRecord(t, cfg, 0, nat[0])
	requireRecord(t, cfg, 1, nat[1])
	requireRecord(t, cfg, 2, paired[1])

	// The rest of its own batches are accepted, so there is room again.
	c1, _ := recordAt(t, cfg, 1)
	c2, _ := recordAt(t, cfg, 2)
	cur.accept(3, append(othersOf(nat[:1]), entriesOf([]codec.BatchCommitment{c1, c2})...))
	waitNextBatchID(t, cfg, 4)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// requireNoFurtherBatch lets the run ask for Settlement's nextBatchId
// three more times and fails unless the cursor's is still next.
func requireNoFurtherBatch(t *testing.T, l *live, cur *fakeCursor, next uint64) {
	t.Helper()
	calls := func() int {
		cur.mu.Lock()
		defer cur.mu.Unlock()
		return cur.calls
	}
	base := calls()
	l.waitFor("three more reads of nextBatchId", func() bool { return calls() >= base+3 })
	if got := nextBatchIDOf(t, l.cfg); got != next {
		t.Fatalf("cursor NextBatchID = %d without room for a further batch, want %d", got, next)
	}
}

// TestFollowMakesRoomForABatch is TestFollowWithoutRoomForABatch with
// another member's batch 0 over heights 1 to 4. The re-cut leaves this
// executor nothing above Settlement's nextBatchId, so it goes on with
// its next input.
func TestFollowMakesRoomForABatch(t *testing.T) {
	nat := naturalPerMomentum(t)
	accepted, cfg, _, src := supersededAndFinalized(t)
	cfg.MaxPendingBatches = 1
	l := startRun(t, cfg, src, &countingDomain{})
	waitNextBatchID(t, cfg, 1)
	requireExactRecord(t, cfg, 0, accepted)
	l.step(variedChain(15), 5+cfg.ConfirmationDepth)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	requireRecordInputs(t, cfg, 1, nat[4])
}

// TestRestartsWithoutRoomBuildNothing restarts an executor three times
// at its limit, with its own batch 0 accepted and further inputs
// confirmed. Each start compares batch 0 with the accepted entry and
// must then wait for room.
func TestRestartsWithoutRoomBuildNothing(t *testing.T) {
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	c0, _ := recordAt(t, cfg, 0)
	cur.accept(1, entriesOf([]codec.BatchCommitment{c0}))
	cfg.MaxPendingBatches = 1
	l.src.set(variedChain(15), 10+cfg.ConfirmationDepth)
	for range 3 {
		l = startRun(t, cfg, l.src, &countingDomain{})
		requireNoFurtherBatch(t, l, cur, 2)
		if err := l.stop(); err != nil {
			t.Fatalf("Run: %v", err)
		}
	}
}

// TestFollowWithoutRoomKeepsTheRetryBudget fails every read of the
// accepted entries while the reads of nextBatchId before them succeed.
func TestFollowWithoutRoomKeepsTheRetryBudget(t *testing.T) {
	nat := naturalPerMomentum(t)
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cur.accept(1, othersOf(nat[:1]))
	cur.acceptedErr = errors.New("znnd down")
	cfg.MaxPendingBatches = 1
	l = startRun(t, cfg, l.src, &countingDomain{})
	if err := l.exit(); !errors.Is(err, recovery.ErrSourceUnavailable) || errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("Run = %v, want ErrSourceUnavailable", err)
	}
}

// TestWaitingForRoomForgetsAFailedRead fails every second read of
// nextBatchId of an executor without room. No two in a row fail, so its
// budget of two never runs out.
func TestWaitingForRoomForgetsAFailedRead(t *testing.T) {
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	cfg.MaxPendingBatches = 1
	base := cur.calls
	cur.errOn = func(call int) error {
		if (call-base)%2 == 1 {
			return errors.New("znnd down")
		}
		return nil
	}
	l = startRun(t, cfg, l.src, &countingDomain{})
	requireNoFurtherBatch(t, l, cur, 2)
	requireNoFurtherBatch(t, l, cur, 2)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// supervised answers as the supervisor does, from what cur has: the highest
// nextBatchId it has seen, and an outage for an empty answer below it.
type supervised struct {
	*fakeCursor
	mark atomic.Uint64
}

func (s *supervised) seen(next uint64) uint64 {
	if next > s.mark.Load() {
		s.mark.Store(next)
	}
	return s.mark.Load()
}

func (s *supervised) NextBatchID(domainID uint32) (uint64, error) {
	next, err := s.fakeCursor.NextBatchID(domainID)
	return s.seen(next), err
}

func (s *supervised) AcceptedEntries(domainID uint32, from uint64) (uint64, []*definition.BatchEntry, error) {
	next, entries, err := s.fakeCursor.AcceptedEntries(domainID, from)
	if err != nil {
		return 0, nil, err
	}
	if len(entries) == 0 && from < s.seen(next) {
		return 0, nil, fmt.Errorf("batch %d is below the observed nextBatchId, and the node reports %d", from, next)
	}
	return s.seen(next), entries, nil
}

// ownAccepted is a stopped executor whose own batches 0 (heights 1..2) and
// 1 (heights 3..4) are accepted.
func ownAccepted(t *testing.T) (*live, Config, *fakeCursor) {
	t.Helper()
	l, cfg, cur, _, _ := pairedRun(t)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	c0, _ := recordAt(t, cfg, 0)
	c1, _ := recordAt(t, cfg, 1)
	own := entriesOf([]codec.BatchCommitment{c0, c1})
	for _, e := range own {
		e.ExecutorPillar = cfg.PillarName
	}
	cur.accept(2, own)
	cfg.Cursor = &supervised{fakeCursor: cur}
	return l, cfg, cur
}

// TestAReorgAheadOfTheExecutorDoesNotHalt starts an executor behind the
// confirmed height. Once it has compared its batches with the accepted ones,
// a reorg replaces the momenta those were accepted at. It has consumed none
// of them, so it rolls nothing back. Another member's batches of one height
// each are accepted there. Whenever the first of them comes that does not
// fit, the run ends, and the next start follows them.
func TestAReorgAheadOfTheExecutorDoesNotHalt(t *testing.T) {
	nat := naturalPerMomentum(t)
	for _, tc := range []struct {
		name  string
		first int  // how many are accepted at once
		built bool // after this executor has built batch 2
	}{
		{"one is where it builds next", 3, false},
		{"one is where it has built", 2, true},
		{"fewer than before at first", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, cfg, cur := ownAccepted(t)
			reads := 0
			cur.onAccepted = func(uint64) {
				if reads++; reads == 2 {
					cur.accept(uint64(tc.first), othersOf(nat[:tc.first]))
				}
			}
			l.src.set(variedChain(15), 5+cfg.ConfirmationDepth)
			l = startRun(t, cfg, l.src, &countingDomain{})
			if tc.built {
				waitNextBatchID(t, cfg, 3)
				cur.accept(4, othersOf(nat[:4]))
				l.src.set(variedChain(15), 6+cfg.ConfirmationDepth)
			}
			if err := l.exit(); !errors.Is(err, errReplaced) {
				t.Fatalf("Run = %v, want errReplaced", err)
			}
			cur.accept(4, othersOf(nat[:4]))
			l = startRun(t, cfg, l.src, &countingDomain{})
			l.waitFor("the accepted batches", func() bool {
				c, ok := recordAt(t, cfg, 3)
				return ok && c.LastInputSeq == nat[3].LastInputSeq && !recutPresent(t, cfg)
			})
			if err := l.stop(); err != nil {
				t.Fatalf("Run after it: %v", err)
			}
			for id, want := range nat[:4] {
				requireExactRecord(t, cfg, uint64(id), want)
			}
		})
	}
}

// TestAReorgUnderTheAcceptedBatchDoesNotHalt syncs a new executor, and
// replaces the momenta from height 5 on, with the inputs there and the
// batches over them, while it holds the entries accepted before.
func TestAReorgUnderTheAcceptedBatchDoesNotHalt(t *testing.T) {
	nat := naturalPerMomentum(t)
	other := buildShape(1, 15, saltFrom(5, 1), func(h uint64) int {
		if h < 5 {
			return varied(h)
		}
		return 1
	})
	natOther := naturalRun(t, other, ceilingsTo(8, 1)...)
	src := &chainSource{}
	cfg, cur, _ := resyncConfig(t, src, nat[:6], 0)
	src.set(variedChain(15), 6+cfg.ConfirmationDepth)
	var once sync.Once
	cfg.OnProgress = func(input uint64) {
		if input >= nat[2].LastInputSeq {
			once.Do(func() {
				src.set(other, 8+cfg.ConfirmationDepth)
				cur.accept(6, othersOf(natOther[:6]))
			})
		}
	}
	l := startRun(t, cfg, src, &countingDomain{})
	if err := l.exit(); !errors.Is(err, errReplaced) {
		t.Fatalf("Run = %v, want errReplaced", err)
	}
	l = startRun(t, cfg, src, &countingDomain{})
	waitNextBatchID(t, cfg, 7)
	if err := l.stop(); err != nil {
		t.Fatalf("Run after it: %v", err)
	}
	for id, want := range natOther[:6] {
		requireExactRecord(t, cfg, uint64(id), want)
	}
}

// TestAnAcceptedBatchThatNeverFitsHalts has no reorg: the first batch is
// still the accepted one when the second does not fit. A read of the first
// that fails now and then changes nothing. When it fails for good, or the
// record cannot be read, there is no reason to halt, and none to go on.
func TestAnAcceptedBatchThatNeverFitsHalts(t *testing.T) {
	nat := naturalPerMomentum(t)
	for _, tc := range []struct {
		name  string
		fails int // reads of the accepted entries after the first
		lost  bool
		want  error
	}{
		{"read again", 0, false, recovery.ErrHalted},
		{"one read fails", 1, false, recovery.ErrHalted},
		{"every read fails", 1000, false, recovery.ErrSourceUnavailable},
		{"the record cannot be read", 0, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, cfg, cur := ownAccepted(t)
			entries := append([]*definition.BatchEntry{cur.entries[0]}, othersOf(nat[1:2])...)
			entries[1].ExecutorPillar = cfg.PillarName
			cur.accept(2, entries)
			record := filepath.Join(layoutOf(t, cfg).Batches, "00000000000000000000.json")
			reads := 0
			cur.onAccepted = func(uint64) {
				reads++
				cur.mu.Lock()
				defer cur.mu.Unlock()
				cur.acceptedErr = nil
				if reads > 1 && reads <= 1+tc.fails {
					cur.acceptedErr = errors.New("znnd down")
				}
				if reads == 2 && tc.lost {
					if err := errors.Join(os.Remove(record), os.Mkdir(record, 0o700)); err != nil {
						t.Error(err)
					}
				}
			}
			l = startRun(t, cfg, l.src, &countingDomain{})
			err := l.exit()
			switch {
			case errors.Is(tc.want, recovery.ErrHalted):
				haltNames(t, err, "batch 1", layoutOf(t, cfg).Root)
			case err == nil || errors.Is(err, recovery.ErrHalted) || tc.want != nil && !errors.Is(err, tc.want):
				t.Fatalf("Run = %v, want %v and no halt", err, tc.want)
			}
		})
	}
}

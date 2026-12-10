//go:build devnet

package devnet

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/recovery/recoverytest"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/supervisor"
)

const (
	// roundStartOffset is the latest offset into a fee epoch at which
	// a round starts, so its deposits and submit pause land in the
	// epoch of the primary it stops.
	roundStartOffset = 35
	// liftOffset is the latest offset into a fee epoch at which a
	// round lifts its pause, so the primary's batches are accepted,
	// and the fallback cannot open, before the epoch ends.
	liftOffset = 30
	// liftSlack is how many momenta past liftOffset plus the
	// confirmation depth the lift's receive may land.
	liftSlack = 5
)

// runner is one executor-set member's executor in phase 8: its
// identity, its files under the artifact directory, its running
// process and the LOCAL gateway on its storage.
type runner struct {
	pillar  string
	address types.Address
	config  string       // its configuration file
	storage string       // its storagePath
	prefix  string       // its executor logs are <prefix>-<n>.log
	starts  int          // how many times it has been started
	exec    *executor    // the running process; nil while stopped
	local   *gatewayProc // the LOCAL gateway on storage
}

// round is what one phase 8 round leaves: the executor whose batches
// Settlement accepted, the one that followed them, and their entries
// in batch id order.
type round struct {
	winner, loser *runner
	entries       []*definition.BatchEntry
}

// start starts r's next executor process on r.config.
func (d *devnet) start(r *runner, bin string) {
	d.t.Helper()
	r.starts++
	r.exec = d.startExecutor(fmt.Sprintf("%s-%d", r.prefix, r.starts), bin, r.config)
}

// stop stops r's executor.
func (r *runner) stop() {
	r.exec.stop()
	r.exec = nil
}

// records returns r's batch records by batch id, decoded. A read that
// races a commit returns an error.
func (d *devnet) records(r *runner) (map[uint64]codec.BatchCommitment, error) {
	recs, err := recoverytest.BatchRecords(recovery.ResolveLayout(r.storage, domainID))
	if err != nil {
		return nil, err
	}
	out := make(map[uint64]codec.BatchCommitment, len(recs))
	for _, rec := range recs {
		c, err := codec.DecodeBatchCommitment(rec.Commitment)
		if err != nil {
			return nil, fmt.Errorf("decode the commitment of batch %d: %w", rec.BatchID, err)
		}
		out[rec.BatchID] = c
	}
	return out, nil
}

// confirmedView returns the view at the confirmed height.
func (d *devnet) confirmedView() (*settlement.View, error) {
	h, err := d.r.ConfirmedHeight(confirmationDepth)
	if err != nil {
		return nil, err
	}
	return d.r.At(h)
}

// recordsMatch returns an error unless recs holds every id in ids and
// each of those records matches its entry in v.
func recordsMatch(v *settlement.View, recs map[uint64]codec.BatchCommitment, ids []uint64) error {
	for _, id := range ids {
		c, ok := recs[id]
		if !ok {
			return fmt.Errorf("no record of batch %d", id)
		}
		e, ok, err := v.BatchEntry(domainID, id)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("no entry of batch %d at height %d", id, v.Height)
		}
		if err := settlement.EntryMatches(e, c); err != nil {
			return fmt.Errorf("record of batch %d: %w", id, err)
		}
	}
	return nil
}

// batchIDs returns the batch ids of entries.
func batchIDs(entries []*definition.BatchEntry) []uint64 {
	var ids []uint64
	for _, e := range entries {
		ids = append(ids, e.BatchId)
	}
	return ids
}

// primaryAt waits until Gates at the confirmed height lies at most
// maxOffset momenta into a fee epoch and names a primary other than
// avoid, and returns it.
func (d *devnet) primaryAt(maxOffset uint64, avoid string) settlement.Gates {
	d.t.Helper()
	var out settlement.Gates
	d.waitFor(fmt.Sprintf("a primary other than %q at most %d momenta into a fee epoch", avoid, maxOffset), momenta(2*constants.FeeEpochMomentums), func() (bool, string, error) {
		g, err := settlement.NewAnchorSource(d.r, confirmationDepth).Gates(domainID, pillarName, executorAddress)
		if err != nil {
			return false, "", err
		}
		done := g.Height%constants.FeeEpochMomentums <= maxOffset && g.Primary != "" && g.Primary != avoid
		if done {
			out = g
		}
		return done, fmt.Sprintf("height %d, primary %q", g.Height, g.Primary), nil
	})
	return out
}

// followPhase is phase 8: pillar dev2's executor joins p1's, and two
// rounds each have one executor re-cut its batches into the other's.
// It returns the executor left running.
func (d *devnet) followPhase(p1 *runner, remote *gatewayProc, executorBin, workerBin, gatewayBin string) *executor {
	t := d.t
	t.Helper()

	t.Logf("phase 8: reading the state before the second executor registers")
	// The executor removes a batch's withdrawals file once the batch is
	// final, withdrawalDelay and confirmationDepth momenta after its
	// acceptance, so phase 7's last batch may still hold its file.
	v := d.viewWithin(momenta(withdrawalDelay+confirmationDepth+10), 0, "no backlog and no unreleased withdrawal", func(v *settlement.View) (bool, string, error) {
		cur, err := v.InputSequenceCursor(domainID)
		if err != nil {
			return false, "", err
		}
		n, err := v.DomainInputCounter(domainID)
		if err != nil {
			return false, "", err
		}
		q, err := v.ReleaseQueueMeta(domainID)
		if err != nil {
			return false, "", err
		}
		files := withdrawalFiles(t, p1.storage)
		return n == cur.ConsumedInputCount && files == 0 && q.Head == q.Tail,
			fmt.Sprintf("input counter %d, consumed %d, withdrawal files %d, release queue %d-%d", n, cur.ConsumedInputCount, files, q.Head, q.Tail), nil
	})
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		t.Fatalf("input sequence cursor: %v", err)
	}
	q, err := v.ReleaseQueueMeta(domainID)
	if err != nil {
		t.Fatalf("release queue meta: %v", err)
	}
	next, tail0 := cur.NextBatchId, q.Tail
	phaseFrom := len(sendLog(t, p1.storage))
	// logSince returns r's submission log from the start of phase 8.
	logSince := func(r *runner) []supervisor.SendRecord {
		recs := sendLogOf(t, r.storage, r.address)
		if r == p1 {
			return recs[phaseFrom:]
		}
		return recs
	}

	t.Logf("phase 8: registering pillar %q's executor %s", pillar2Name, executor2Address)
	d.fuse(executor2Address)
	d.fuse(producer2Address)
	d.view(0, "pillar dev2's producer address has plasma", func(v *settlement.View) (bool, string, error) {
		req, err := d.c.RequiredPlasma(producer2Address, adminAddress, nil)
		if err != nil {
			return false, "", err
		}
		return req.AvailablePlasma > 0, fmt.Sprintf("producer plasma %d", req.AvailablePlasma), nil
	})
	reg, err := definition.ABISettlement.PackMethod(definition.SettlementRegisterExecutorMethodName, executor2Address)
	if err != nil {
		t.Fatalf("pack %s: %v", definition.SettlementRegisterExecutorMethodName, err)
	}
	h := d.received(d.producerSend(keyPair(t, producer2Seed, producer2Address), types.SettlementContract, reg))
	d.view(h, "pillar dev2's executor registered", func(v *settlement.View) (bool, string, error) {
		member, memberOK, err := v.ExecutorSetMember(pillar2Name)
		if err != nil {
			return false, "", err
		}
		active, err := v.PillarActive(pillar2Name)
		if err != nil {
			return false, "", err
		}
		req, err := d.c.RequiredPlasma(executor2Address, adminAddress, nil)
		if err != nil {
			return false, "", err
		}
		return memberOK && member.ExecutorAddress == executor2Address && member.Status == definition.ExecutorStatusActive && active && req.AvailablePlasma > 0,
			fmt.Sprintf("member present %v; pillar active %v; executor plasma %d", memberOK, active, req.AvailablePlasma), nil
	})

	t.Logf("phase 8: starting pillar %q's executor and catching it up to batch %d", pillar2Name, next)
	dir2 := filepath.Join(d.dir, "dev2")
	if err := os.MkdirAll(dir2, 0o700); err != nil {
		t.Fatalf("create %s: %v", dir2, err)
	}
	config2, storage2 := writeConfig(t, dir2, workerBin, executor2Seed, executor2Address, pillar2Name)
	p2 := &runner{pillar: pillar2Name, address: executor2Address, config: config2, storage: storage2, prefix: "executor-dev2"}
	d.start(p2, executorBin)
	var caughtUp []uint64
	for id := uint64(0); id < next; id++ {
		caughtUp = append(caughtUp, id)
	}
	d.waitFor(fmt.Sprintf("pillar dev2's records of batches 0 to %d", next-1), momenta(60), func() (bool, string, error) {
		recs, err := d.records(p2)
		if err != nil {
			return false, "", err
		}
		v, err := d.confirmedView()
		if err != nil {
			return false, "", err
		}
		if err := recordsMatch(v, recs, caughtUp); err != nil {
			return false, err.Error(), nil
		}
		return true, "", nil
	})
	p2.local = d.startGateway("gateway-local-dev2", gatewayBin, writeGatewayConfig(t, d.dir, "gateway-local-dev2", map[string]any{
		"domainId": domainID, "source": "LOCAL", "executorStoragePath": p2.storage, "workerBinary": workerBin,
	}))
	d.waitHeadOK(p2.local, momenta(5))

	r1 := d.followRound(1, false, "", p1, p2, executorBin)
	r2 := d.followRound(2, true, r1.winner.pillar, p1, p2, executorBin)
	if r2.winner == r1.winner {
		t.Fatalf("phase 8: both rounds' batches come from pillar %q", r1.winner.pillar)
	}
	epoch1 := r1.entries[0].SubmittedAtHeight / constants.FeeEpochMomentums
	epoch2 := r2.entries[0].SubmittedAtHeight / constants.FeeEpochMomentums
	if epoch1 >= epoch2 {
		t.Fatalf("phase 8: round 1's batch %d was accepted in fee epoch %d, round 2's batch %d in fee epoch %d, want a later epoch",
			r1.entries[0].BatchId, epoch1, r2.entries[0].BatchId, epoch2)
	}
	t.Logf("phase 8: pillar %q's batches %v in fee epoch %d, pillar %q's batches %v in fee epoch %d",
		r1.winner.pillar, batchIDs(r1.entries), epoch1, r2.winner.pillar, batchIDs(r2.entries), epoch2)

	// The winner of round 2 must be stopped before its batches
	// finalize, or it relays them itself.
	if now, fin := d.height(), r2.entries[0].FinalizeAtHeight; now+confirmationDepth >= fin {
		t.Fatalf("phase 8: round 2's batch %d finalizes at momentum %d and %q was still running at momentum %d",
			r2.entries[0].BatchId, fin, r2.winner.pillar, now)
	}
	r2.winner.stop()
	t.Logf("phase 8: %q stopped; %q relays its own batches and takes over %q's", r2.winner.pillar, r1.winner.pillar, r2.winner.pillar)
	round1, round2 := batchIDs(r1.entries), batchIDs(r2.entries)
	d.waitFor("both rounds' withdrawals relayed by the remaining executor and released", momenta(withdrawalDelay+4*10*confirmationDepth), func() (bool, string, error) {
		v, err := d.confirmedView()
		if err != nil {
			return false, "", err
		}
		relayed := map[types.Hash]uint64{}
		for _, rec := range logSince(r1.winner) {
			if rec.Method == definition.SettlementRelayMessageMethodName && rec.Outcome == supervisor.OutcomeAccepted {
				relayed[rec.OutboxID] = rec.BatchID
			}
		}
		var n1, n2 int
		for id, batch := range relayed {
			switch {
			case slices.Contains(round1, batch):
				n1++
			case slices.Contains(round2, batch):
				n2++
			default:
				t.Fatalf("phase 8: the executor of pillar %q relayed outbox %s of batch %d, which is in neither round", r1.winner.pillar, id, batch)
			}
			processed, err := v.OutboxProcessed(id)
			if err != nil {
				return false, "", err
			}
			if !processed {
				return false, fmt.Sprintf("outbox %s of batch %d not processed at height %d", id, batch, v.Height), nil
			}
		}
		meta, err := v.ReleaseQueueMeta(domainID)
		if err != nil {
			return false, "", err
		}
		files := withdrawalFilesOf(t, r1.winner.storage, r1.winner.address)
		return n1 == 2 && n2 == 2 && meta.Head == tail0+4 && meta.Tail == tail0+4 && files == 0,
			fmt.Sprintf("relays of round 1's batches %d, of round 2's %d, release queue %d-%d (want %d), withdrawal files %d", n1, n2, meta.Head, meta.Tail, tail0+4, files), nil
	})
	takeover := regexp.MustCompile(fmt.Sprintf(`supervisor: domain %d batch %d: withdrawal [0-9a-f]+ of pillar %q's batch stayed unregistered for`, domainID, r2.entries[0].BatchId, r2.winner.pillar))
	if b, err := os.ReadFile(r1.winner.exec.log); err != nil || !takeover.Match(b) {
		t.Fatalf("phase 8: %s does not log %q taking over batch %d (read error %v)", r1.winner.exec.name, r1.winner.pillar, r2.entries[0].BatchId, err)
	}
	for _, rec := range logSince(r2.winner) {
		if rec.Method == definition.SettlementRelayMessageMethodName {
			t.Fatalf("phase 8: the stopped executor of pillar %q sent a relay since the phase began: %+v", r2.winner.pillar, rec)
		}
	}

	t.Logf("phase 8: comparing both executors' records and gateways with Settlement")
	v, err = d.confirmedView()
	if err != nil {
		t.Fatalf("confirmed view: %v", err)
	}
	for _, r := range []*runner{p1, p2} {
		recs, err := d.records(r)
		if err != nil {
			t.Fatalf("records of pillar %q: %v", r.pillar, err)
		}
		held := slices.Sorted(maps.Keys(recs))
		for _, id := range round2 {
			if !slices.Contains(held, id) {
				t.Fatalf("pillar %q holds no record of batch %d, it holds %v", r.pillar, id, held)
			}
		}
		if err := recordsMatch(v, recs, held); err != nil {
			t.Fatalf("pillar %q: %v", r.pillar, err)
		}
		var top uint64
		for _, rec := range sendLogOf(t, r.storage, r.address) {
			top = max(top, rec.Height)
		}
		if h := d.accountHeight(r.address); h != top {
			t.Fatalf("account %s is at height %d, its submission log ends at height %d", r.address, h, top)
		}
	}
	last := r2.entries[len(r2.entries)-1].BatchId
	d.compareGateways(p1.local, remote, last)
	d.compareGateways(p2.local, remote, last)
	p2.local.stop()
	return r1.winner.exec
}

// followRound runs round n over the two runners and returns what it
// left. global selects the global submit pause; avoid is the pillar
// whose executor must not win.
//
// The primary's executor S stops before the round's first deposit,
// so the other executor R cuts one batch per deposit. The pause holds
// both batches back, and S restarts and cuts both deposits into one
// batch. The pause lifts under a primary W, whose batches Settlement
// accepts; the other executor L re-cuts its batches into them.
func (d *devnet) followRound(n int, global bool, avoid string, a, b *runner, bin string) round {
	t := d.t
	t.Helper()
	pre := fmt.Sprintf("phase 8: round %d: ", n)
	pause := d.setDomainPause
	if global {
		pause = d.setGlobalPause
	}

	t.Logf("%sreading the state before the deposits", pre)
	v := d.view(0, "no backlog", func(v *settlement.View) (bool, string, error) {
		cur, err := v.InputSequenceCursor(domainID)
		if err != nil {
			return false, "", err
		}
		count, err := v.DomainInputCounter(domainID)
		if err != nil {
			return false, "", err
		}
		return count == cur.ConsumedInputCount, fmt.Sprintf("input counter %d, consumed %d", count, cur.ConsumedInputCount), nil
	})
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		t.Fatalf("%sinput sequence cursor: %v", pre, err)
	}
	count, err := v.DomainInputCounter(domainID)
	if err != nil {
		t.Fatalf("%sinput counter: %v", pre, err)
	}
	k := cur.NextBatchId

	g := d.primaryAt(roundStartOffset, "")
	s, r := a, b
	if g.Primary == b.pillar {
		s, r = b, a
	}
	from := map[*runner]int{
		a: len(sendLogOf(t, a.storage, a.address)),
		b: len(sendLogOf(t, b.storage, b.address)),
	}
	rExec := r.exec
	rStarted := logCount(rExec.log, fmt.Sprintf("supervisor: domain %d worker started:", domainID))
	rEnded := logCount(rExec.log, fmt.Sprintf("supervisor: domain %d attempt ended", domainID))
	t.Logf("%s%q is the primary at momentum %d; its executor stops before batch %d's inputs", pre, g.Primary, g.Height, k)
	s.stop()

	i1 := d.sendDeposit()
	h1 := d.received(i1)
	var rk codec.BatchCommitment
	d.waitFor(fmt.Sprintf("pillar %q's batch %d over the first deposit", r.pillar, k), momenta(10), func() (bool, string, error) {
		recs, err := d.records(r)
		if err != nil {
			return false, "", err
		}
		c, ok := recs[k]
		if ok && c.FirstInputSeq == c.LastInputSeq {
			rk = c
		}
		return ok && c.FirstInputSeq == c.LastInputSeq, fmt.Sprintf("record of batch %d present %v", k, ok), nil
	})

	i2 := d.sendDeposit()
	d.received(i2)
	p := pause(true)
	v = d.view(p, "the state when the submit pause holds", func(*settlement.View) (bool, string, error) { return true, "", nil })
	cur, err = v.InputSequenceCursor(domainID)
	if err != nil {
		t.Fatalf("%sinput sequence cursor: %v", pre, err)
	}
	if cur.NextBatchId != k {
		t.Fatalf("%sbatch %d was accepted before the submit pause held at momentum %d (deposit %s received at %d, fallback delay %d)",
			pre, k, p, i1, h1, constants.FallbackDelayMax)
	}
	if got, err := v.DomainInputCounter(domainID); err != nil || got != count+2 {
		t.Fatalf("%sinput counter is %d (error %v) when the pause holds, want %d", pre, got, err, count+2)
	}

	var rk1 codec.BatchCommitment
	d.waitFor(fmt.Sprintf("pillar %q's batch %d over the second deposit", r.pillar, k+1), momenta(10), func() (bool, string, error) {
		recs, err := d.records(r)
		if err != nil {
			return false, "", err
		}
		c, ok := recs[k+1]
		done := ok && c.FirstInputSeq == c.LastInputSeq && c.LastInputSeq > rk.LastInputSeq
		if done {
			rk1 = c
		}
		return done, fmt.Sprintf("record of batch %d present %v", k+1, ok), nil
	})
	d.start(s, bin)
	var sk codec.BatchCommitment
	d.waitFor(fmt.Sprintf("pillar %q's batch %d over both deposits", s.pillar, k), momenta(20), func() (bool, string, error) {
		recs, err := d.records(s)
		if err != nil {
			return false, "", err
		}
		c, ok := recs[k]
		done := ok && c.FirstInputSeq == rk.FirstInputSeq && c.LastInputSeq == rk1.LastInputSeq
		if done {
			sk = c
		}
		return done, fmt.Sprintf("record of batch %d present %v", k, ok), nil
	})

	if rv := d.waitReceipt(r.local, i1, "pending", "VALIDATION_FAILED", momenta(10)); rv.BatchID != k {
		t.Fatalf("%spillar %q's gateway puts the first deposit in batch %d, want %d", pre, r.pillar, rv.BatchID, k)
	}
	if rv := d.waitReceipt(r.local, i2, "pending", "VALIDATION_FAILED", momenta(10)); rv.BatchID != k+1 {
		t.Fatalf("%spillar %q's gateway puts the second deposit in batch %d, want %d", pre, r.pillar, rv.BatchID, k+1)
	}
	for _, dep := range []types.Hash{i1, i2} {
		if rv := d.waitReceipt(s.local, dep, "pending", "VALIDATION_FAILED", momenta(10)); rv.BatchID != k {
			t.Fatalf("%spillar %q's gateway puts deposit %s in batch %d, want %d", pre, s.pillar, dep, rv.BatchID, k)
		}
	}

	g2 := d.primaryAt(liftOffset, avoid)
	w, l := a, b
	if g2.Primary == b.pillar {
		w, l = b, a
	}
	t.Logf("%slifting the pause with %q the primary at momentum %d; %q follows", pre, w.pillar, g2.Height, l.pillar)
	pl := pause(false)
	if pl/constants.FeeEpochMomentums != g2.Height/constants.FeeEpochMomentums || pl%constants.FeeEpochMomentums > liftOffset+confirmationDepth+liftSlack {
		t.Fatalf("%sthe lift landed at momentum %d, %d momenta into the fee epoch", pre, pl, pl%constants.FeeEpochMomentums)
	}

	ids := []uint64{k}
	if w == r {
		ids = append(ids, k+1)
	}
	var entries []*definition.BatchEntry
	for _, id := range ids {
		_, e := d.acceptedEntry(id)
		if e.ExecutorPillar != w.pillar {
			t.Fatalf("%sSettlement accepted pillar %q's batch %d, want %q, the primary when the pause lifted at momentum %d", pre, e.ExecutorPillar, id, w.pillar, pl)
		}
		entries = append(entries, e)
	}
	wRecords := []codec.BatchCommitment{sk}
	lk := rk
	if w == r {
		wRecords = []codec.BatchCommitment{rk, rk1}
		lk = sk
	}
	for i, c := range wRecords {
		if err := settlement.EntryMatches(entries[i], c); err != nil {
			t.Fatalf("%spillar %q's own batch %d differs from Settlement's entry: %v", pre, w.pillar, ids[i], err)
		}
	}
	if err := settlement.EntryMatches(entries[0], lk); err == nil {
		t.Fatalf("%spillar %q's own batch %d matches Settlement's entry, want a different input range", pre, l.pillar, k)
	}
	// Deposits to depositTarget reach no contract and leave the state
	// unchanged, so the roots agree whatever the cut; the entries
	// above are the evidence of the cut.
	lastEntry := entries[len(entries)-1]
	if lastEntry.PostStateRoot != rk1.PostStateRoot || lastEntry.PostStateRoot != sk.PostStateRoot {
		t.Fatalf("%sbatch %d's post-state root %s differs from the executors' roots %s and %s", pre, lastEntry.BatchId, lastEntry.PostStateRoot, rk1.PostStateRoot, sk.PostStateRoot)
	}

	e0 := entries[0]
	recut := fmt.Sprintf("runtime: domain %d: Settlement accepted pillar %q's batch %d over inputs %d-%d; this executor re-cut its batches from %d into %d batches",
		domainID, w.pillar, k, e0.FirstInputSeq, e0.LastInputSeq, k, len(ids))
	d.waitFor(fmt.Sprintf("pillar %q's re-cut into batches %v", l.pillar, ids), momenta(confirmationDepth+10), func() (bool, string, error) {
		if !logHas(l.exec.log, recut) {
			return false, "the re-cut is not logged", nil
		}
		recs, err := d.records(l)
		if err != nil {
			return false, "", err
		}
		for id := range recs {
			if id > ids[len(ids)-1] {
				return false, fmt.Sprintf("a record of batch %d above the last accepted", id), nil
			}
		}
		v, err := d.confirmedView()
		if err != nil {
			return false, "", err
		}
		if err := recordsMatch(v, recs, ids); err != nil {
			return false, err.Error(), nil
		}
		return true, "", nil
	})

	for _, x := range []*runner{a, b} {
		if rv := d.waitReceipt(x.local, i1, "latest", "VALIDATION_FAILED", momenta(confirmationDepth+10)); rv.BatchID != ids[0] {
			t.Fatalf("%spillar %q's gateway serves the first deposit in batch %d, want %d", pre, x.pillar, rv.BatchID, ids[0])
		}
		if rv := d.waitReceipt(x.local, i2, "latest", "VALIDATION_FAILED", momenta(confirmationDepth+10)); rv.BatchID != ids[len(ids)-1] {
			t.Fatalf("%spillar %q's gateway serves the second deposit in batch %d, want %d", pre, x.pillar, rv.BatchID, ids[len(ids)-1])
		}
	}
	retracted := fmt.Sprintf("gateway: domain %d: pending batch %d retracted", domainID, k)
	d.waitFor(fmt.Sprintf("pillar %q's gateway retracts batch %d", l.pillar, k), momenta(10), func() (bool, string, error) {
		return logHas(l.local.log, retracted), "the retraction is not logged", nil
	})
	d.waitHeadOK(a.local, momenta(5))
	d.waitHeadOK(b.local, momenta(5))

	d.waitFor(fmt.Sprintf("pillar %q's sends of batches %v accepted", w.pillar, ids), momenta(10), func() (bool, string, error) {
		sent, accepted := map[uint64]bool{}, map[uint64]bool{}
		for _, rec := range sendLogOf(t, w.storage, w.address)[from[w]:] {
			if rec.Method != definition.SettlementSubmitBatchMethodName {
				continue
			}
			if !slices.Contains(ids, rec.BatchID) {
				t.Fatalf("%spillar %q sent batch %d, want only batches %v: %+v", pre, w.pillar, rec.BatchID, ids, rec)
			}
			sent[rec.BatchID] = true
			if rec.Outcome == supervisor.OutcomeAccepted {
				accepted[rec.BatchID] = true
			}
		}
		for _, rec := range sendLogOf(t, l.storage, l.address)[from[l]:] {
			if rec.Method == definition.SettlementSubmitBatchMethodName {
				t.Fatalf("%spillar %q sent batch %d although it follows: %+v", pre, l.pillar, rec.BatchID, rec)
			}
		}
		return len(sent) == len(ids) && len(accepted) == len(ids), fmt.Sprintf("sent %v, accepted %v", sent, accepted), nil
	})

	if got := logCount(r.exec.log, fmt.Sprintf("supervisor: domain %d worker started:", domainID)); got != rStarted {
		t.Fatalf("%s%s logs %d worker starts, want %d", pre, r.exec.name, got, rStarted)
	}
	if got := logCount(r.exec.log, fmt.Sprintf("supervisor: domain %d attempt ended", domainID)); got != rEnded {
		t.Fatalf("%s%s logs %d ended attempts, want %d", pre, r.exec.name, got, rEnded)
	}
	if got := logCount(s.exec.log, fmt.Sprintf("supervisor: domain %d worker started:", domainID)); got != 1 {
		t.Fatalf("%s%s logs %d worker starts, want 1", pre, s.exec.name, got)
	}
	if got := logCount(s.exec.log, fmt.Sprintf("supervisor: domain %d attempt ended", domainID)); got != 0 {
		t.Fatalf("%s%s logs %d ended attempts, want 0", pre, s.exec.name, got)
	}

	t.Logf("%s%q followed %q's batches %v with a re-cut", pre, l.pillar, w.pillar, ids)
	return round{winner: w, loser: l, entries: entries}
}

// TestFollowHelpers checks the pure helpers of phase 8.
func TestFollowHelpers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	if err := os.WriteFile(path, []byte("a worker started\nb\nworker started\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		path, s string
		want    int
	}{
		{path, "worker started", 2},
		{path, "attempt ended", 0},
		{filepath.Join(t.TempDir(), "missing"), "worker started", 0},
	} {
		if got := logCount(c.path, c.s); got != c.want {
			t.Errorf("logCount(%q, %q) is %d, want %d", c.path, c.s, got, c.want)
		}
	}
	entries := []*definition.BatchEntry{{BatchEntryKey: definition.BatchEntryKey{BatchId: 4}}, {BatchEntryKey: definition.BatchEntryKey{BatchId: 5}}}
	if got := batchIDs(entries); !slices.Equal(got, []uint64{4, 5}) {
		t.Errorf("batchIDs is %v, want [4 5]", got)
	}
	if got := batchIDs(nil); got != nil {
		t.Errorf("batchIDs(nil) is %v, want none", got)
	}
}

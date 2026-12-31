package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

type stopped struct {
	exec, storage string
	s             *fakeSettlement
	senders       *fakeSenders
	cs, other     []codec.BatchCommitment
	otherDir      string
}

// newStopped verifies batches 0 to 2, which momenta 2, 6 and 8 accepted, at
// height 10, and leaves 3 and 4 pending. other is the history whose batch
// from has other effects.
func newStopped(t *testing.T, from int) *stopped {
	t.Helper()
	u := &stopped{exec: t.TempDir(), storage: t.TempDir(), s: newFakeSettlement(), senders: &fakeSenders{}, otherDir: t.TempDir()}
	pristine, cs := buildA(t)
	u.cs = cs
	hist := historyA()
	hist[from][len(hist[from])-1].effects = success(put(pC, "other"))
	u.other = buildHistory(t, u.otherDir, nil, hist)
	copyDir(t, pristine, u.exec)
	s := u.s
	s.height = 10
	s.admitted = honestA()
	s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 8, 3: 12}
	fork(s, 1, 0xA0)
	s.accept(cs[0], 5000)
	s.accept(cs[1], 5000)
	s.accept(cs[2], 5000)
	return u
}

func (u *stopped) open(t *testing.T) (*Chain, *logSink) {
	t.Helper()
	return openTestChainWith(t, u.storage, u.exec, u.s, u.senders)
}

func pollOnce(t *testing.T, c *Chain) Head {
	t.Helper()
	if err := c.Poll(context.Background()); err != nil {
		t.Fatalf("Poll: %v", err)
	}
	return c.Head()
}

// strip removes the momentum from the manifests ids names, as 0.1.1 leaves
// them when it writes or accepts a batch.
func (u *stopped) strip(t *testing.T, ids ...uint64) {
	t.Helper()
	x, err := openIndex(u.storage, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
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
}

// TestReplacedHead looks for the first replaced momentum among accepted and
// pending heads.
func TestReplacedHead(t *testing.T) {
	s := newFakeSettlement()
	fork(s, 1, 0xA0)
	at := func(h uint64) manifestHead {
		return manifestHead{Accepted: true, Height: h, Momentum: types.Hash{0xA0, byte(h)}}
	}
	pending := func(h uint64) manifestHead {
		return manifestHead{Height: h, Momentum: types.Hash{0xA0, byte(h)}}
	}
	fork(s, 5, 0xB0) // replaces 5 and up
	for name, heads := range map[string][]manifestHead{
		"accepted":          {at(2), at(6), at(8), at(9)},
		"the first":         {at(6), at(8)},
		"the last":          {at(2), at(4), at(6)},
		"a pending one":     {at(2), at(4), pending(6), pending(6)},
		"both":              {at(2), at(6), pending(8)},
		"pending ones only": {pending(4), pending(6)},
		"none":              {at(2), pending(4)},
	} {
		first := 0
		for first < len(heads) && heads[first].Height < 6 {
			first++
		}
		k, err := replacedHead(context.Background(), s, readTimeout, heads)
		if err != nil {
			t.Fatal(err)
		}
		if k != first {
			t.Errorf("%s: keeps %d heads, want %d", name, k, first)
		}
	}
}

// TestBootAfterADowngrade opens an index that this build wrote, then an
// earlier one, then this one again.
func TestBootAfterADowngrade(t *testing.T) {
	u := newStopped(t, 1)
	u.s.acceptAt = map[uint64]uint64{0: 2, 1: 6, 2: 8, 3: 9}
	u.s.accept(u.cs[3], 5000)
	c, _ := u.open(t)
	requireTags(t, pollOnce(t, c), 4, 3, -1, StatusOK)
	closeChain(t, c)
	u.strip(t, 2, 3, 4) // 0.1.1 wrote these
	fork(u.s, 5, 0xB0)
	u.s.height = 12
	for id := 1; id <= 3; id++ {
		u.s.accept(u.other[id], 5000)
		copyBatch(t, u.otherDir, u.exec, u.other[id])
	}
	removeRecord(t, u.exec, 4)
	c, log := u.open(t)
	if h := c.Head(); h.Status == StatusInconsistent {
		t.Errorf("INCONSISTENT at %d, though the manifest of batch 1 names a replaced momentum:\n%s", *h.InconsistentAt, log.dump())
	}
}

// TestBootAfterAnUpgrade opens an index that an earlier build wrote, after a
// reorg that this build cannot see from it. On the new chain Settlement has
// another batch 2, or none yet, and the executor has written its files anew.
func TestBootAfterAnUpgrade(t *testing.T) {
	for _, polled := range []bool{false, true} {
		for _, accepted := range []bool{false, true} {
			t.Run(fmt.Sprintf("polled %v, accepted %v", polled, accepted), func(t *testing.T) {
				u := newStopped(t, 2)
				c, _ := u.open(t)
				requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
				closeChain(t, c)
				u.strip(t, 0, 1, 2, 3, 4)
				if polled { // this build ran before the reorg
					c, _ = u.open(t)
					requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
					for id := uint64(0); id <= 4; id++ {
						if m, _ := manifestOf(t, c.cfg.Index, id); m.Height == 0 {
							t.Errorf("batch %d was checked again, and its manifest names no momentum", id)
						}
					}
					closeChain(t, c)
				}
				fork(u.s, 7, 0xB0)
				u.s.height = 12
				latest := int64(1)
				if accepted {
					u.s.accept(u.other[2], 5000)
					latest = 2
				} else {
					u.s.next, u.s.hidden[2] = 2, true
				}
				for id := 2; id <= 4; id++ {
					copyBatch(t, u.otherDir, u.exec, u.other[id])
				}
				c, log := u.open(t)
				requireTags(t, pollOnce(t, c), 4, latest, -1, StatusOK)
				if n := log.count("an earlier build checked batch 0"); n != 0 == polled {
					t.Errorf("%d lines about an earlier build:\n%s", n, log.dump())
				}
			})
		}
	}
}

// TestAnUpgradeDropsTheSenders opens an index of an earlier build after a
// reorg that accepted the same batches again. Send 6 made another input there,
// and the sender that the earlier build kept hides it.
func TestAnUpgradeDropsTheSenders(t *testing.T) {
	u := newStopped(t, 2)
	c, _ := u.open(t)
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	if err := c.cfg.Index.db.Delete([]byte(keyMetaSenders), syncWrite); err != nil {
		t.Fatal(err)
	}
	closeChain(t, c)
	u.strip(t, 0, 1, 2, 3, 4)
	fork(u.s, 7, 0xB0)
	u.s.height = 12
	u.anotherAttempt(6)
	c, _ = u.open(t)
	if h := pollOnce(t, c); h.Status != StatusInconsistent {
		t.Errorf("status %s, latest %d: batch 2 holds an input that its send did not make on this chain", h.Status, tagID(h.Latest))
	}
}

// TestBootWithMoreConfirmations boots below the height the index was checked
// at, on a node that has the momentum. The domain need not wait.
func TestBootWithMoreConfirmations(t *testing.T) {
	u := newStopped(t, 2)
	c, _ := u.open(t)
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	closeChain(t, c)
	u.s.height = 9
	c, log := u.open(t)
	h := pollOnce(t, c)
	if h.Latest == nil {
		t.Errorf("one more confirmation: no latest until the confirmed height is 10 again: %+v\n%s", h, log.dump())
	}

	// The same, but at the boot the node did not have the momentum yet.
	u = newStopped(t, 2)
	c, _ = u.open(t)
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	closeChain(t, c)
	u.s.height, u.s.frontier = 9, 9
	c, _ = u.open(t)
	if h := pollOnce(t, c); h.Latest != nil {
		t.Fatalf("head = %+v, want no batch while the node cannot tell", h)
	}
	u.s.frontier = 12
	if h := pollOnce(t, c); h.Latest == nil || h.Status != StatusOK {
		t.Errorf("the node has the momentum again: head = %+v", h)
	}
}

// TestBootAfterAReorgInARun takes back a reorg in a poll, which keeps the
// accepted batches. The next boot must find nothing.
func TestBootAfterAReorgInARun(t *testing.T) {
	u := newStopped(t, 2)
	// Batch 2 is pending first and accepted by the poll at height 10.
	u.s.height, u.s.next, u.s.hidden[2] = 7, 2, true
	c, _ := u.open(t)
	pollOnce(t, c)
	u.s.height, u.s.next, u.s.hidden[2] = 10, 3, false
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	closeChain(t, c)
	c, _ = u.open(t)
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	fork(u.s, 9, 0xB0)
	u.s.height = 12
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	closeChain(t, c)
	_, log := u.open(t)
	if n := log.count("WARN", "while the gateway was stopped"); n != 0 {
		t.Errorf("no momentum was replaced while the gateway was stopped:\n%s", log.dump())
	}
}

// anotherAttempt makes send 6 (batch 2) another input on the new chain.
func (u *stopped) anotherAttempt(g uint64) {
	u.senders.fail = func(h types.Hash) error {
		if h == hashOfIndex(g) {
			return fmt.Errorf("another attempt: %w", errNotDomainInput)
		}
		return nil
	}
}

// dieInTakeBack takes back batch id and leaves the index as a process that
// ended after the first write of it does.
func (u *stopped) dieInTakeBack(t *testing.T, id uint64) {
	t.Helper()
	x, err := openIndex(u.storage, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	logs, err := filepath.Glob(filepath.Join(cachePathsFor(u.storage, 1).index, "*.log"))
	if err != nil || len(logs) != 1 {
		t.Fatal(logs, err)
	}
	fi, err := os.Stat(logs[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := x.takeBack(id); err != nil {
		t.Fatal(err)
	}
	if err := x.Close(); err != nil {
		t.Fatal(err)
	}
	// The journal is chunks of a checksum, a length and a type, in blocks of
	// 32 KiB. The first write ends with its first full or last chunk.
	data, err := os.ReadFile(logs[0])
	if err != nil {
		t.Fatal(err)
	}
	end := int(fi.Size())
	for {
		if left := 32<<10 - end%(32<<10); left < 7 {
			end += left
		}
		kind := data[end+6]
		end += 7 + int(binary.LittleEndian.Uint16(data[end+4:]))
		if kind == 1 || kind == 4 {
			break
		}
	}
	if end >= len(data) {
		t.Fatal("takeBack was one write")
	}
	if err := os.Truncate(logs[0], int64(end)); err != nil {
		t.Fatal(err)
	}
}

// TestDeathInsideTakeBack ends the process between the two synced writes of
// takeBack.
func TestDeathInsideTakeBack(t *testing.T) {
	for _, died := range []bool{false, true} {
		t.Run(fmt.Sprint(died), func(t *testing.T) {
			u := newStopped(t, 2)
			c, _ := u.open(t)
			requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
			closeChain(t, c)
			fork(u.s, 7, 0xB0)
			u.s.height = 12
			u.anotherAttempt(6)
			if died {
				u.dieInTakeBack(t, 2)
			}
			c, _ = u.open(t)
			if h := pollOnce(t, c); h.Status != StatusInconsistent {
				t.Errorf("status %s, latest %d: batch 2 holds an input that its send did not make on this chain", h.Status, tagID(h.Latest))
			}
		})
	}
}

// TestBootDropsTheSendersOfAReplacedMomentum retracts a pending batch before
// the gateway stops. Its senders stay, and no manifest names the momentum
// they were read at.
func TestBootDropsTheSendersOfAReplacedMomentum(t *testing.T) {
	u := newStopped(t, 2)
	c, _ := u.open(t)
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	copyBatch(t, u.exec, u.otherDir, u.cs[3])
	removeRecord(t, u.exec, 3)
	removeRecord(t, u.exec, 4)
	requireTags(t, pollOnce(t, c), 2, 2, -1, StatusOK)
	closeChain(t, c)
	fork(u.s, 9, 0xB0)
	u.s.height = 13
	copyBatch(t, u.otherDir, u.exec, u.cs[3])
	u.s.accept(u.cs[3], 5000)
	u.anotherAttempt(7)
	c, _ = u.open(t)
	if h := pollOnce(t, c); h.Status != StatusInconsistent {
		t.Errorf("status %s, latest %d: batch 3 holds an input that its send did not make on this chain", h.Status, tagID(h.Latest))
	}
}

// lowered stops a gateway that has read at height 10 and boots it with more
// confirmations: the node has momentum 10, but only 7 is confirmed. At 7
// Settlement has neither batch 2 nor its inputs.
func lowered(t *testing.T) (*stopped, *Chain) {
	t.Helper()
	u := newStopped(t, 2)
	c, _ := u.open(t)
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	closeChain(t, c)
	received := uint64(4)
	u.s.height, u.s.frontier, u.s.next, u.s.hidden[2], u.s.received = 7, 14, 2, true, &received
	c, _ = u.open(t)
	requireTags(t, pollOnce(t, c), 1, 1, -1, StatusOK)
	return u, c
}

// TestReorgAboveALoweredHeight replaces momenta 8 and up, none of them
// confirmed now. The index held batch 2 as accepted by the old momentum 8.
func TestReorgAboveALoweredHeight(t *testing.T) {
	u, c := lowered(t)
	fork(u.s, 8, 0xB0)
	u.s.height, u.s.frontier, u.s.next, u.s.hidden[2], u.s.received = 12, 19, 3, false, nil
	u.s.accept(u.other[2], 5000)
	copyBatch(t, u.otherDir, u.exec, u.other[2])
	copyBatch(t, u.otherDir, u.exec, u.other[3])
	removeRecord(t, u.exec, 4)
	if h := pollOnce(t, c); h.Status == StatusInconsistent {
		t.Fatalf("INCONSISTENT at %d over a batch that only the old chain had", *h.InconsistentAt)
	} else {
		requireTags(t, h, 3, 2, -1, StatusOK)
	}
}

// TestSendersAboveALoweredHeight has the same reorg. Batch 2 is the same, but
// its send made another input.
func TestSendersAboveALoweredHeight(t *testing.T) {
	u, c := lowered(t)
	fork(u.s, 8, 0xB0)
	u.s.height, u.s.frontier, u.s.next, u.s.hidden[2], u.s.received = 12, 19, 3, false, nil
	u.anotherAttempt(6)
	if h := pollOnce(t, c); h.Status != StatusInconsistent {
		t.Fatalf("status %s, latest %d: batch 2 holds an input that its send did not make on this chain", h.Status, tagID(h.Latest))
	}
}

// TestPollBelowWithEveryBatchFinal moves the confirmed height down and up
// again while the engine holds no batch above the finalized one.
func TestPollBelowWithEveryBatchFinal(t *testing.T) {
	u := newStopped(t, 2)
	for i := range 3 {
		u.s.accept(u.cs[i], 9)
	}
	removeRecord(t, u.exec, 3)
	removeRecord(t, u.exec, 4)
	c, log := u.open(t)
	requireTags(t, pollOnce(t, c), 2, 2, 2, StatusOK)
	for _, h := range []uint64{9, 7, 5, 1, 10, 12} {
		u.s.height, u.s.next = h, 3
		if h < 8 {
			u.s.next = 2
		}
		if h < 6 {
			u.s.next = 1
		}
		if h < 2 {
			u.s.next = 0
		}
		requireTags(t, pollOnce(t, c), 2, 2, 2, StatusOK)
	}
	if n := log.count("WARN") + log.count("ALARM"); n != 0 {
		t.Fatalf("lines:\n%s", log.dump())
	}
}

// TestBootRebuildsOverDamagedSenders damages a block of kept senders. A boot
// reads them only to delete them after a reorg, and has to rebuild the cache
// then, not to fail each time.
func TestBootRebuildsOverDamagedSenders(t *testing.T) {
	u := newStopped(t, 2)
	c, _ := u.open(t)
	requireTags(t, pollOnce(t, c), 4, 2, -1, StatusOK)
	// The senders of a longer history, in many blocks.
	rng := rand.New(rand.NewSource(1))
	var middle types.Hash
	for i := range 2000 {
		var h types.Hash
		rng.Read(h[:])
		h[0] = byte(i >> 3)
		if i == 1000 {
			middle = h
		}
		v := make([]byte, types.AddressSize+types.HashSize)
		rng.Read(v)
		if err := c.cfg.Index.db.Put(ikey(pfxSender, h[:]), v, nil); err != nil {
			t.Fatal(err)
		}
	}
	closeChain(t, c)
	c, _ = u.open(t) // the journal becomes a table
	closeChain(t, c)

	tables, err := filepath.Glob(filepath.Join(cachePathsFor(u.storage, 1).index, "*.ldb"))
	if err != nil {
		t.Fatal(err)
	}
	hit := false
	for _, p := range tables {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if at := bytes.Index(data, middle[4:20]); at >= 0 {
			data[at] ^= 0xFF
			hit = true
			if err := os.WriteFile(p, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !hit {
		t.Fatal("setup: no table holds the sender")
	}
	fork(u.s, 7, 0xB0)
	u.s.height = 12
	_, log := u.open(t)
	if log.count("discarding", "the index is damaged") != 1 {
		t.Fatalf("boot lines:\n%s", log.dump())
	}
}

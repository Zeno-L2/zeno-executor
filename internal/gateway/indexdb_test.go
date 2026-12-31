package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	mrand "math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/storage"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// fullDisk is the storage of an index whose writes fail while fail holds an
// error: the next n of them, or all for a negative n.
type fullDisk struct {
	storage.Storage
	fail *diskFault
}

type diskFault struct {
	err  atomic.Pointer[os.PathError]
	sync bool // fail the fsync and not the write
	read bool // fail each read of a table instead
	n    atomic.Int64

	wrote atomic.Int64 // bytes
}

func (f *diskFault) set(errno syscall.Errno, n int64) {
	f.n.Store(n)
	f.err.Store(&os.PathError{Op: "write", Path: "index", Err: errno})
}

func (f *diskFault) next(sync bool) error {
	err := f.err.Load()
	if err == nil || f.read || sync != f.sync || f.n.Load() == 0 {
		return nil
	}
	f.n.Add(-1)
	return err
}

func (d fullDisk) Create(fd storage.FileDesc) (storage.Writer, error) {
	w, err := d.Storage.Create(fd)
	if err != nil {
		return nil, err
	}
	return fullDiskFile{w, d.fail}, nil
}

func (d fullDisk) Open(fd storage.FileDesc) (storage.Reader, error) {
	if err := d.fail.err.Load(); err != nil && d.fail.read && fd.Type == storage.TypeTable {
		return nil, err
	}
	return d.Storage.Open(fd)
}

type fullDiskFile struct {
	storage.Writer
	fail *diskFault
}

func (f fullDiskFile) Write(b []byte) (int, error) {
	if err := f.fail.next(false); err != nil {
		return 0, err
	}
	f.fail.wrote.Add(int64(len(b)))
	return f.Writer.Write(b)
}

func (f fullDiskFile) Sync() error {
	if err := f.fail.next(true); err != nil {
		return err
	}
	return f.Writer.Sync()
}

func onFullDisk(t *testing.T, sync bool) *diskFault {
	t.Helper()
	fault := &diskFault{sync: sync}
	saved := indexStorage
	t.Cleanup(func() { indexStorage = saved })
	indexStorage = func(dir string) (storage.Storage, error) {
		s, err := saved(dir)
		if err != nil {
			return nil, err
		}
		return fullDisk{s, fault}, nil
	}
	return fault
}

// returns fails the test when f does not return.
func returns(t *testing.T, what string, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		t.Fatalf("%s does not return", what)
		return nil
	}
}

// TestPollGoesOnAfterAFullDisk fails one write, or one fsync, of the index
// in a poll. The next poll has to index the same batches as a gateway whose
// disk never failed.
func TestPollGoesOnAfterAFullDisk(t *testing.T) {
	for name, sync := range map[string]bool{"write": false, "fsync": true} {
		t.Run(name, func(t *testing.T) {
			fault := onFullDisk(t, sync)
			exec, cs := buildA(t)
			s := newFakeSettlement()
			s.height = 30
			for i, at := range []uint64{20, 21, 22, 40} {
				s.accept(cs[i], at)
			}
			c, _ := openTestChain(t, t.TempDir(), exec, s)
			fault.set(syscall.ENOSPC, 1)
			if err := c.Poll(context.Background()); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("Poll on a full disk = %v, want ENOSPC", err)
			}
			if err := returns(t, "Poll", func() error { return c.Poll(context.Background()) }); err != nil {
				t.Fatalf("Poll with room again: %v", err)
			}
			requireTags(t, c.Head(), 4, 3, 2, StatusOK)

			want, _ := openTestChain(t, t.TempDir(), exec, s)
			if err := want.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			if !maps.Equal(indexDump(t, c.cfg.Index), indexDump(t, want.cfg.Index)) {
				t.Fatal("the index differs from that of a gateway whose disk never failed")
			}
		})
	}
}

// TestIndexServesWhileTheDiskIsFull keeps the disk full over several polls.
// The batches indexed before stay readable, and no poll or close hangs.
func TestIndexServesWhileTheDiskIsFull(t *testing.T) {
	fault := onFullDisk(t, false)
	x, err := openIndex(t.TempDir(), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := x.db.Put([]byte("a"), []byte("1"), syncWrite); err != nil {
		t.Fatal(err)
	}
	read := func() {
		t.Helper()
		v, err := x.view()
		if err != nil {
			t.Fatal(err)
		}
		defer v.Release()
		if b, ok, err := v.get([]byte("a")); err != nil || !ok || string(b) != "1" {
			t.Fatalf("a = %q, %v, %v", b, ok, err)
		}
	}
	// Above LevelDB's write buffer of 4 MiB.
	var large leveldb.Batch
	large.Put([]byte("b"), make([]byte, 5<<20))
	write := func() error { return x.db.Write(&large, syncWrite) }

	fault.set(syscall.ENOSPC, -1)
	if err := returns(t, "the first write", write); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("write on a full disk = %v, want ENOSPC", err)
	}
	// The probe fails as long as its name is taken by a directory.
	block := filepath.Join(x.dir, probeFile)
	if err := os.MkdirAll(filepath.Join(block, "full"), 0o700); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := x.repair(); err != nil {
			t.Fatalf("repair = %v, want nil while the index is open", err)
		}
		if err := returns(t, "a later write", write); err == nil {
			t.Fatal("a write on a full disk succeeded")
		}
		read()
	}
	if err := os.RemoveAll(block); err != nil {
		t.Fatal(err)
	}
	// There is room for the probe and none for LevelDB: the index is shut,
	// and the next repair opens it.
	for range 2 {
		if err := x.repair(); !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("repair = %v, want ENOSPC", err)
		}
		if _, err := x.view(); !errors.Is(err, errIndexShut) {
			t.Fatalf("view = %v, want errIndexShut", err)
		}
	}
	fault.set(0, 0)
	if err := x.repair(); err != nil {
		t.Fatal(err)
	}
	read()
	if err := returns(t, "a write with room", write); err != nil {
		t.Fatalf("a write with room again: %v", err)
	}
	if err := returns(t, "Close", x.Close); err != nil {
		t.Fatal(err)
	}
}

// TestBootKeepsTheCacheOnADiskFailure boots over a disk that fails. The
// boot fails, and the next one finds the cache as it was.
func TestBootKeepsTheCacheOnADiskFailure(t *testing.T) {
	boot := func(k *keepSetup) error {
		c, err := OpenChain(context.Background(), k.storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: k.exec}, k.s, k.senders, t.Logf)
		if err == nil {
			_ = c.Close()
		}
		return err
	}
	kept := func(t *testing.T, k *keepSetup) {
		t.Helper()
		b, blog := k.reopen(t)
		if blog.count("discarding") != 0 || blog.count("booted from the snapshot of finalized batch 2") != 1 {
			t.Fatalf("boot lines:\n%s", blog.dump())
		}
		requireMarker(t, b.cfg.Index, 4)
	}
	t.Run("index", func(t *testing.T) {
		k := newKeepSetup(t)
		fault := onFullDisk(t, false)
		for _, errno := range []syscall.Errno{syscall.ENOSPC, syscall.EIO} {
			fault.set(errno, -1)
			if err := boot(k); !errors.Is(err, errno) || errors.Is(err, errIndexDamaged) {
				t.Fatalf("OpenChain = %v, want %v", err, errno)
			}
		}
		fault.set(0, 0)
		kept(t, k)
	})
	t.Run("table", func(t *testing.T) {
		k := newKeepSetup(t)
		b, _ := k.reopen(t) // the journal becomes a table
		closeChain(t, b)
		fault := onFullDisk(t, false)
		fault.read = true
		fault.set(syscall.EIO, -1)
		err := boot(k)
		if !errors.Is(err, syscall.EIO) || !strings.Contains(err.Error(), "the cache is kept") {
			t.Fatalf("OpenChain = %v, want EIO and what to do", err)
		}
		fault.read = false
		fault.set(0, 0)
		kept(t, k)
	})
	t.Run("snapshot", func(t *testing.T) {
		k := newKeepSetup(t)
		saved := openSnapshot
		t.Cleanup(func() { openSnapshot = saved })
		openSnapshot = func(dir, name string, _ types.Hash) (*state.Store, error) {
			return nil, &os.PathError{Op: "read", Path: filepath.Join(dir, name), Err: syscall.EIO}
		}
		if err := boot(k); !errors.Is(err, syscall.EIO) {
			t.Fatalf("OpenChain = %v, want EIO", err)
		}
		openSnapshot = saved
		kept(t, k)
	})
}

// TestProbeCoversTheJournal leaves the largest batch of the Phase 1 limits
// in the journal: 64 chunked payloads of 256 KiB. Opening the index writes
// all of it as tables.
func TestProbeCoversTheJournal(t *testing.T) {
	count := onFullDisk(t, false)
	storagePath := t.TempDir()
	x, err := openIndex(storagePath, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := x.db.Put([]byte("a"), []byte("1"), syncWrite); err != nil {
		t.Fatal(err)
	}
	var b leveldb.Batch
	for i := range 64 {
		v := make([]byte, 256<<10)
		_, _ = rand.Read(v)
		b.Put([]byte{'c', byte(i)}, v)
	}
	if err := x.db.Write(&b, syncWrite); err != nil {
		t.Fatal(err)
	}
	if err := x.Close(); err != nil {
		t.Fatal(err)
	}
	size, err := probeBytes(x.dir)
	if err != nil {
		t.Fatal(err)
	}
	count.wrote.Store(0)
	if x, err = openIndex(storagePath, 1, nil); err != nil {
		t.Fatal(err)
	}
	defer x.Close()
	if n := count.wrote.Load(); n < 16<<20 || n > size {
		t.Fatalf("LevelDB wrote %d bytes when it opened the index, the probe %d", n, size)
	}
}

// TestPollReportsAShutIndex fails a write, and then every open. Each poll
// has to say so, requests get -32002 unless another domain holds the item,
// and the index comes back with the disk, also when the domain has become INCONSISTENT meanwhile.
func TestPollReportsAShutIndex(t *testing.T) {
	for name, inconsistent := range map[string]bool{"OK": false, "INCONSISTENT": true} {
		t.Run(name, func(t *testing.T) {
			exec, cs := buildA(t)
			all := newFakeSettlement()
			all.height = 30
			for i, at := range []uint64{20, 21, 22} {
				all.accept(cs[i], at)
			}
			other, _ := openTestChain(t, t.TempDir(), exec, all)
			if err := other.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			v, err := other.indexView()
			if err != nil {
				t.Fatal(err)
			}
			in, ok, err := v.inputAt(cs[2].FirstInputSeq)
			v.Release()
			if err != nil || !ok {
				t.Fatalf("input %d = %v, %v", cs[2].FirstInputSeq, ok, err)
			}
			send, err := json.Marshal(in.SendHash.String())
			if err != nil {
				t.Fatal(err)
			}

			fault := onFullDisk(t, false)
			s := newFakeSettlement()
			s.height = 30
			s.accept(cs[0], 20)
			c, _ := openTestChain(t, t.TempDir(), exec, s)
			if err := c.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			s.accept(cs[1], 21)
			s.accept(cs[2], 22)
			fault.set(syscall.ENOSPC, -1)
			if err := c.Poll(context.Background()); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("Poll on a full disk = %v, want ENOSPC", err)
			}
			for range 2 {
				if err := c.Poll(context.Background()); !errors.Is(err, syscall.ENOSPC) {
					t.Fatalf("Poll over a shut index = %v, want ENOSPC", err)
				}
				var re *rpcError
				if _, err := c.indexView(); !errors.As(err, &re) || re.Code != codeNotAvailable {
					t.Fatalf("indexView = %v, want -32002", err)
				}
				// A search over every domain passes over this one.
				srv := &Server{order: []*Chain{c, other}}
				if _, err := srv.getReceipt([]json.RawMessage{send}, nil); err != nil {
					t.Fatalf("a receipt that the next domain holds: %v", err)
				}
				if _, _, _, err := srv.findDAHash(cs[2].DAHash); err != nil {
					t.Fatalf("a bundle that the next domain holds: %v", err)
				}
			}
			if inconsistent {
				c.markInconsistent(2, errors.New("a check failed"))
			}
			fault.set(0, 0)
			if err := c.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			if v, err = c.indexView(); err != nil {
				t.Fatal(err)
			}
			v.Release()
		})
	}
}

// TestBootRebuildsOverADamagedTable zeroes the first block of each table.
// LevelDB opens such an index, and a read finds the damage.
func TestBootRebuildsOverADamagedTable(t *testing.T) {
	k := newKeepSetup(t)
	b, _ := k.reopen(t) // the journal becomes a table
	closeChain(t, b)
	tables, err := filepath.Glob(filepath.Join(cachePathsFor(k.storage, 1).index, "*.ldb"))
	if err != nil || len(tables) == 0 {
		t.Fatalf("tables = %v, %v", tables, err)
	}
	for _, p := range tables {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		clear(data[:min(4096, len(data)/2)])
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c, log := k.reopen(t)
	if log.count("discarding") != 1 {
		t.Fatalf("boot lines:\n%s", log.dump())
	}
	if err := c.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	requireTags(t, c.Head(), 4, 3, 2, StatusOK)
}

// damagedSetup is an index with the send hashes of a longer history, each
// block of which is damaged, and a batch 2 that the next poll has to add. It is
// accepted, or pending above a batch 1 that becomes final at height 35.
type damagedSetup struct {
	*keepSetup
	index string
}

func newDamagedSetup(t *testing.T, pending bool) *damagedSetup {
	t.Helper()
	pristine, cs := buildA(t)
	k := &keepSetup{exec: t.TempDir(), storage: t.TempDir(), cs: cs, s: newFakeSettlement(), senders: &fakeSenders{}}
	d := &damagedSetup{k, cachePathsFor(k.storage, 1).index}
	copyDir(t, pristine, k.exec)
	k.s.height = 30
	k.s.accept(cs[0], 20)
	final := int64(1)
	if pending {
		k.s.accept(cs[1], 35)
		final = 0
	} else {
		k.s.accept(cs[1], 21)
	}
	for id := uint64(2); id <= 4; id++ {
		removeRecord(t, k.exec, id)
	}
	c, _ := k.reopen(t)
	d.poll(t, c, 1, 1, final)
	rng := mrand.New(mrand.NewSource(1))
	for range 4000 {
		var h types.Hash
		rng.Read(h[:])
		if err := c.cfg.Index.db.Put(ikey(pfxSendHash, h[:]), be64(1), nil); err != nil {
			t.Fatal(err)
		}
	}
	closeChain(t, c)
	c, _ = k.reopen(t) // the journal becomes a table
	closeChain(t, c)

	tables, err := filepath.Glob(filepath.Join(d.index, "*.ldb"))
	if err != nil {
		t.Fatal(err)
	}
	flipped := 0
	for _, p := range tables {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if at := bytes.Index(data, []byte(pfxSendHash)); at >= 0 {
			for at += 100; at < len(data)-6000; at += 2000 {
				data[at] ^= 0xFF
				flipped++
			}
		}
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if flipped < 50 {
		t.Fatalf("setup: %d bytes flipped", flipped)
	}
	if !pending {
		k.s.accept(cs[2], 22)
	}
	for id := 2; id <= 4; id++ {
		copyBatch(t, pristine, k.exec, cs[id])
	}
	return d
}

// poll polls once and compares the tags.
func (d *damagedSetup) poll(t *testing.T, c *Chain, pending, latest, final int64) {
	t.Helper()
	if err := c.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	requireTags(t, c.Head(), pending, latest, final, StatusOK)
}

// rebuilds restarts the gateway twice: the first boot rebuilds the domain and
// the second keeps it.
func (d *damagedSetup) rebuilds(t *testing.T) {
	t.Helper()
	for boot, want := range []int{1, 0} {
		c, log := d.reopen(t)
		if n := log.count("discarding the gateway cache (the index is damaged"); n != want {
			t.Fatalf("boot %d: %d caches discarded, want %d:\n%s", boot, n, want, log.dump())
		}
		d.poll(t, c, 4, 2, 2)
		closeChain(t, c)
	}
}

// TestPollMeetsADamagedBlock has a poll read a damaged block that no boot
// reads. The next boot has to rebuild the domain, or it would never get on.
func TestPollMeetsADamagedBlock(t *testing.T) {
	d := newDamagedSetup(t, false)
	c, log := d.reopen(t)
	if log.count("discarding") != 0 {
		t.Fatalf("setup: the boot found the damage:\n%s", log.dump())
	}
	for range 2 {
		err := c.Poll(context.Background())
		if !errors.Is(err, errIndexDamaged) || !strings.HasPrefix(err.Error(), "restart the gateway, which rebuilds the domain ") {
			t.Fatalf("Poll = %v", err)
		}
		requireTags(t, c.Head(), 1, 1, 1, StatusSyncing)
	}
	closeChain(t, c)

	// A disk that takes no write keeps the cache, also a damaged one.
	probe := filepath.Join(d.index, probeFile)
	if err := os.Mkdir(probe, 0o700); err != nil {
		t.Fatal(err)
	}
	_, err := OpenChain(context.Background(), d.storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: d.exec}, d.s, d.senders, t.Logf)
	if err == nil || errors.Is(err, errIndexDamaged) || !strings.Contains(err.Error(), "the cache is kept") {
		t.Fatalf("OpenChain = %v", err)
	}
	if err := os.Remove(probe); err != nil {
		t.Fatal(err)
	}
	d.rebuilds(t)
}

// TestCompactionMeetsADamagedBlock has LevelDB's own compaction read the
// blocks. It then refuses every write.
func TestCompactionMeetsADamagedBlock(t *testing.T) {
	d := newDamagedSetup(t, false)
	c, _ := d.reopen(t)
	rng := mrand.New(mrand.NewSource(1))
	compact := func() {
		t.Helper()
		var err error
		for i := 0; err == nil && i < 400; i++ {
			b := make([]byte, 200_000)
			rng.Read(b)
			err = c.cfg.Index.db.Put(ikey(pfxSendHash, []byte{byte(i)}), b, nil)
		}
		if !errors.Is(err, errIndexDamaged) {
			t.Fatalf("setup: the last write = %v", err)
		}
	}
	poll := func() {
		t.Helper()
		if err := c.Poll(context.Background()); !errors.Is(err, errIndexDamaged) || !strings.HasPrefix(err.Error(), "restart the gateway") {
			t.Fatalf("Poll = %v", err)
		}
	}
	compact()
	db := c.cfg.Index.db
	poll()
	poll()
	if c.cfg.Index.db != db {
		t.Error("a poll opened the index again, which only starts the same compaction")
	}
	_ = c.Close() // LevelDB returns the error once more
	d.rebuilds(t)
}

// TestDamageThatCannotBeMarked names what to remove when the poll cannot tell
// the next boot.
func TestDamageThatCannotBeMarked(t *testing.T) {
	d := newDamagedSetup(t, false)
	c, _ := d.reopen(t)
	if err := os.Mkdir(filepath.Join(d.index, damagedFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := c.Poll(context.Background()); !errors.Is(err, errIndexDamaged) || !strings.HasPrefix(err.Error(), "stop the gateway and remove index/ and snapshots/ in "+filepath.Dir(d.index)) {
		t.Fatalf("Poll = %v", err)
	}
}

// TestDamageOnAPruningNode restarts a gateway whose node cannot serve a
// rebuild. It must not lose what the index holds, nor fail to start.
func TestDamageOnAPruningNode(t *testing.T) {
	d := newDamagedSetup(t, false)
	c, _ := d.reopen(t)
	if err := c.Poll(context.Background()); !errors.Is(err, errIndexDamaged) {
		t.Fatalf("Poll = %v", err)
	}
	closeChain(t, c)
	d.s.pruned = fakeSubmittedAt + 1
	c, log := d.reopen(t)
	if log.count("discarding") != 0 || log.count("WARN", "the index is damaged", "StateTreeArchive") != 1 {
		t.Fatalf("boot lines:\n%s", log.dump())
	}
	if h := c.Head(); tagID(h.Finalized) != 1 {
		t.Fatalf("head = %+v, want batch 1 finalized", h)
	}
	closeChain(t, c)
	d.s.pruned = 0
	d.rebuilds(t)
}

// TestFullDiskAfterDamage has a pending batch meet the damage, which does not
// stop the accepted ones, and then fails a write. The index has to take writes
// again once the disk does.
func TestFullDiskAfterDamage(t *testing.T) {
	fault := onFullDisk(t, false)
	d := newDamagedSetup(t, true)
	c, _ := d.reopen(t)
	if err := c.Poll(context.Background()); !errors.Is(err, errIndexDamaged) {
		t.Fatalf("Poll = %v", err)
	}
	requireTags(t, c.Head(), 1, 1, 0, StatusOK)
	d.s.height = 36
	fault.set(syscall.ENOSPC, 1)
	if err := c.Poll(context.Background()); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Poll on a full disk = %v, want ENOSPC", err)
	}
	fault.set(0, 0)
	// The pending batch waits a minute before it is tried again.
	if err := c.Poll(context.Background()); err != nil && !errors.Is(err, errIndexDamaged) {
		t.Fatalf("Poll once the disk has room = %v", err)
	}
	requireTags(t, c.Head(), 1, 1, 1, StatusOK)
}

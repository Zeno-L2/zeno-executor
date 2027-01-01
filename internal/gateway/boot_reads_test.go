package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// snapshottedStorage runs a chain over history A to a finalized
// snapshot and returns the storage path it leaves, the executor
// directory and the Settlement fake.
func snapshottedStorage(t *testing.T) (storage, exec string, s *fakeSettlement, cs []codec.BatchCommitment) {
	t.Helper()
	pristine, cs := buildA(t)
	exec = t.TempDir()
	copyDir(t, pristine, exec)
	storage = t.TempDir()
	s = newFakeSettlement()
	s.height = 30
	acceptFinal(s, cs, 2)
	a, _ := openTestChain(t, storage, exec, s)
	if err := a.Poll(context.Background()); err != nil {
		t.Fatalf("Poll: %v", err)
	}
	closeChain(t, a)
	return storage, exec, s, cs
}

func setRecordErr(s *fakeSettlement, err error) {
	s.mu.Lock()
	s.recordErr = err
	s.mu.Unlock()
}

func TestOpenChainBootReadFailure(t *testing.T) {
	t.Run("a cancelled context fails the boot", func(t *testing.T) {
		storage, exec, s, _ := snapshottedStorage(t)
		setRecordErr(s, errors.New("record boom"))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := OpenChain(ctx, storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: exec}, s, &fakeSenders{}, func(string, ...any) {})
		if err == nil {
			t.Fatal("OpenChain with a cancelled context = nil error")
		}
	})

	t.Run("a snapshot is kept while the read keeps failing", func(t *testing.T) {
		storage, exec, s, _ := snapshottedStorage(t)
		before := snapNames(t, cachePathsFor(storage, 1).snapshots)
		setRecordErr(s, errors.New("record boom"))
		sink := &logSink{}
		c, err := OpenChain(context.Background(), storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: exec}, s, &fakeSenders{}, sink.logf)
		if err != nil {
			t.Fatalf("OpenChain: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		for i := 0; i < 3; i++ {
			if err := c.Poll(context.Background()); err == nil || !strings.Contains(err.Error(), "record boom") {
				t.Fatalf("Poll %d = %v, want the settlement error", i, err)
			} else if n := strings.Count(err.Error(), "settlement:"); n != 1 {
				t.Fatalf("Poll %d error %q names settlement %d times, want 1", i, err, n)
			}
		}
		if h := c.Head(); h.Status != StatusSyncing || h.Finalized != nil || h.Latest != nil || h.Pending != nil {
			t.Fatalf("head = %+v, want SYNCING with no tags", h)
		}
		if got := snapNames(t, cachePathsFor(storage, 1).snapshots); fmt.Sprint(got) != fmt.Sprint(before) || sink.count("discarding") != 0 {
			t.Fatalf("the cache was touched: %v\n%s", got, sink.dump())
		}
	})

	t.Run("the boot log holds no endpoint credentials", func(t *testing.T) {
		storage, exec, s, _ := snapshottedStorage(t)
		setRecordErr(s, errors.New(`Post "http://user:secret@host/?key=k": connection refused`))
		sink := &logSink{}
		c, err := OpenChain(context.Background(), storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: exec}, s, &fakeSenders{}, sink.logf)
		if err != nil {
			t.Fatalf("OpenChain: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		if d := sink.dump(); strings.Contains(d, "secret") || strings.Contains(d, "key=k") {
			t.Fatalf("the boot log holds endpoint credentials:\n%s", d)
		}
	})

	t.Run("follow logs the repeated failure once", func(t *testing.T) {
		storage, exec, s, _ := snapshottedStorage(t)
		setRecordErr(s, errors.New("record boom"))
		sink := &logSink{}
		c, err := OpenChain(context.Background(), storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: exec}, s, &fakeSenders{}, sink.logf)
		if err != nil {
			t.Fatalf("OpenChain: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		follow(ctx, []*Chain{c}, nodeURL, time.Millisecond, time.Second, sink.logf)
		if n := sink.count("poll failed"); n != 1 {
			t.Fatalf("poll failed lines = %d, want 1:\n%s", n, sink.dump())
		}
	})

	t.Run("a snapshot with a record that does not decode boots without a runtimeConfig and refuses on the first poll", func(t *testing.T) {
		storage, exec, s, _ := snapshottedStorage(t)
		s.mu.Lock()
		s.record.RuntimeConfig = make([]byte, 39)
		s.mu.Unlock()
		c, log := openTestChain(t, storage, exec, s)
		if _, ok := c.runtimeConfig(); ok {
			t.Fatal("the chain holds a runtimeConfig that does not decode")
		}
		if err := c.Poll(context.Background()); err != nil {
			t.Fatalf("Poll: %v", err)
		}
		if c.Head().Status != StatusInconsistent || log.count("runtimeConfig is refused") == 0 {
			t.Fatalf("status %s, want INCONSISTENT with a refusal:\n%s", c.Head().Status, log.dump())
		}
	})
}

func TestOpenChainAdoptsChangedRuntimeConfig(t *testing.T) {
	storage, exec, s, _ := snapshottedStorage(t)
	raised := codec.Phase1RuntimeConfig()
	raised.MaxCallPayload += 1024
	s.mu.Lock()
	s.record = &definition.DomainRecord{StfSpecHash: types.Hash{0xA9}, RuntimeConfig: raised.Encode()}
	s.mu.Unlock()

	c, log := openTestChain(t, storage, exec, s)
	if log.count("discarding") != 1 || log.count("booted at genesis") != 1 {
		t.Fatalf("want the cache discarded and a genesis boot:\n%s", log.dump())
	}
	if cfg, ok := c.runtimeConfig(); !ok || cfg != raised {
		t.Fatalf("runtimeConfig = %+v, %v, want the current record's config", cfg, ok)
	}
	if err := c.Poll(context.Background()); err != nil {
		t.Fatalf("Poll: %v", err)
	}
	requireTags(t, c.Head(), 4, 2, 2, StatusOK)
	if log.count("INCONSISTENT") != 0 {
		t.Fatalf("the restarted chain refused the config it adopted:\n%s", log.dump())
	}
}

func TestDeferredBootServing(t *testing.T) {
	deferred := func(t *testing.T) (*Chain, *fakeSettlement, *logSink, string) {
		t.Helper()
		storage, exec, s, _ := snapshottedStorage(t)
		setRecordErr(s, errors.New("record boom"))
		sink := &logSink{}
		c, err := OpenChain(context.Background(), storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: exec}, s, &fakeSenders{}, sink.logf)
		if err != nil {
			t.Fatalf("OpenChain: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c, s, sink, storage
	}
	hash7 := hashOfIndex(7).String()

	t.Run("reads answer not finished booting", func(t *testing.T) {
		c, _, _, _ := deferred(t)
		if c.index() != nil {
			t.Fatal("index() is non-nil before the boot finishes")
		}
		v, err := c.indexView()
		var re *rpcError
		if v != nil || !errors.As(err, &re) || re.Code != codeNotAvailable || !strings.Contains(re.Message, "has not finished booting") {
			t.Fatalf("indexView = %v, %v, want -32002 has not finished booting", v, err)
		}
		srv, _, _ := newTestServer(t, nil, c)
		e := rpcErr(t, srv, "zeno_getReceipt", fmt.Sprintf(`["%s"]`, hash7))
		if e.Code != codeNotAvailable || !strings.Contains(e.Message, "has not finished booting") {
			t.Fatalf("zeno_getReceipt = %d %q, want -32002 has not finished booting", e.Code, e.Message)
		}
	})

	t.Run("reads answer once a poll finishes the boot", func(t *testing.T) {
		c, s, _, _ := deferred(t)
		srv, _, _ := newTestServer(t, nil, c)
		setRecordErr(s, nil)
		if err := c.Poll(context.Background()); err != nil {
			t.Fatalf("Poll: %v", err)
		}
		if c.index() == nil {
			t.Fatal("index() is nil after the boot finished")
		}
		got := getReceipt(t, srv, hash7)
		if got.DomainID != 1 || got.SendHash != hash7 {
			t.Fatalf("receipt = %+v", got)
		}
	})

	t.Run("an unready domain does not fail another domain's lookup", func(t *testing.T) {
		c, _, _, _ := deferred(t)
		dir, _ := buildA(t)
		s2 := newFakeSettlement()
		s2.height = 10
		r := newIndexedChain(t, dir, s2)
		doPoll(t, r)
		r.c.cfg.DomainID = 2
		srv, _, _ := newTestServer(t, nil, c, r.c)
		got := getReceipt(t, srv, hash7)
		if got.DomainID != 2 {
			t.Fatalf("receipt domain = %d, want 2", got.DomainID)
		}
	})

	t.Run("concurrent reads race with the boot", func(t *testing.T) {
		c, s, _, _ := deferred(t)
		srv, _, _ := newTestServer(t, nil, c)
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					_ = c.index()
					if v, err := c.indexView(); err == nil {
						v.Release()
					}
					_ = c.Head()
					_, _ = c.runtimeConfig()
					_ = callRPC(t, srv, "zeno_getReceipt", fmt.Sprintf(`["%s"]`, hash7))
					_ = callRPC(t, srv, "zeno_getEvents", `[{"domainId":1}]`)
				}
			}()
		}
		for i := 0; i < 3; i++ {
			_ = c.Poll(context.Background())
			time.Sleep(5 * time.Millisecond)
		}
		setRecordErr(s, nil)
		if err := c.Poll(context.Background()); err != nil {
			t.Fatalf("Poll: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
		close(stop)
		wg.Wait()
		if c.index() == nil {
			t.Fatal("index() is nil after the boot")
		}
	})
}

// A client that subscribes to heads and reads the head while the boot
// waits for the node sees an empty one. It is told what the boot then
// loads, also when no batch has moved since.
func TestDeferredBootHeadNote(t *testing.T) {
	exec, cs := buildA(t)
	storage := t.TempDir()
	s := newFakeSettlement()
	s.height = 30
	acceptFinal(s, cs, 4)
	a, _ := openTestChain(t, storage, exec, s)
	if err := a.Poll(context.Background()); err != nil {
		t.Fatalf("Poll: %v", err)
	}
	requireTags(t, a.Head(), 4, 4, 4, StatusOK)
	closeChain(t, a)

	setRecordErr(s, errors.New("record boom"))
	c, _ := openTestChain(t, storage, exec, s)
	srv, _, _ := newTestServer(t, nil, c)
	_, addr := serveHTTP(t, srv, nil)
	ws := newWSClient(t, addr)
	id := ws.subscribeOK(`["heads",1]`)
	requireTags(t, c.Head(), -1, -1, -1, StatusSyncing)

	if err := c.Poll(context.Background()); err == nil {
		t.Fatal("Poll = nil, want the boot's error")
	}
	ws.none(100 * time.Millisecond)

	setRecordErr(s, nil)
	if err := c.Poll(context.Background()); err != nil {
		t.Fatalf("Poll: %v", err)
	}
	requireTags(t, c.Head(), 4, 4, 4, StatusOK)
	requireHeadNote(t, ws, srv, id)
	if err := c.Poll(context.Background()); err != nil {
		t.Fatalf("Poll: %v", err)
	}
	ws.none(100 * time.Millisecond)
}

func TestRefusedConfigIsolatesDomain(t *testing.T) {
	dir, _ := buildA(t)
	sBad := newFakeSettlement()
	sBad.height = 10
	sBad.record.RuntimeConfig = make([]byte, 39)
	bad := newIndexedChain(t, dir, sBad)
	bad.c.current = nil

	sGood := newFakeSettlement()
	sGood.height = 10
	good := newIndexedChain(t, dir, sGood)

	doPoll(t, bad)
	requireTags(t, doPoll(t, good), 4, -1, -1, StatusOK)
	if bad.c.Head().Status != StatusInconsistent {
		t.Fatalf("bad domain status %s, want INCONSISTENT", bad.c.Head().Status)
	}
	if good.c.Head().Status != StatusOK || good.log.count("INCONSISTENT") != 0 {
		t.Fatalf("good domain affected:\n%s", good.log.dump())
	}
}

func TestInconsistentChainStopsAdvancing(t *testing.T) {
	dir, cs := buildA(t)
	s := newFakeSettlement()
	s.height = 10
	s.accept(cs[0], 20)
	r := newIndexedChain(t, dir, s)
	clk := &clock{t: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}
	r.c.now = clk.now
	requireTags(t, doPoll(t, r), 4, 0, -1, StatusOK)

	s.mu.Lock()
	s.record = &definition.DomainRecord{StfSpecHash: fixtureSTF, RuntimeConfig: make([]byte, 39)}
	s.mu.Unlock()
	clk.t = clk.t.Add(recordInterval)
	doPoll(t, r)
	if r.c.Head().Status != StatusInconsistent {
		t.Fatalf("status %s, want INCONSISTENT", r.c.Head().Status)
	}
	s.height = 30
	s.accept(cs[1], 21)
	s.mu.Lock()
	s.record = &definition.DomainRecord{StfSpecHash: fixtureSTF, RuntimeConfig: codec.Phase1RuntimeConfig().Encode()}
	s.mu.Unlock()
	clk.t = clk.t.Add(recordInterval)
	h := doPoll(t, r)
	if h.Status != StatusInconsistent || tagID(h.Latest) != 0 || tagID(h.Pending) != 4 {
		t.Fatalf("head = %+v, want INCONSISTENT with the tags it held", h)
	}
}

// A lookup over every domain skips a domain whose boot has not
// finished, answers from a ready domain, and answers -32002 only when
// no ready domain has the item.
func TestCrossDomainLookupsSkipUnreadyDomain(t *testing.T) {
	storage, exec, s0, _ := snapshottedStorage(t)
	setRecordErr(s0, errors.New("record boom"))
	unready, err := OpenChain(context.Background(), storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: exec}, s0, &fakeSenders{}, noLog)
	if err != nil {
		t.Fatalf("OpenChain: %v", err)
	}
	t.Cleanup(func() { _ = unready.Close() })
	unready.cfg.DomainID = 2

	_, cs, s, r, _, _ := listRig(t, historyO())
	s.accept(cs[0], 20)
	doPoll(t, r)
	srv, _, _ := newTestServer(t, nil, unready, r.c)

	const retry = "has not finished booting"
	missing := hashOfIndex(250)
	lookups := []struct {
		method string
		found  string
		absent string
	}{
		{"zeno_getReceipt", fmt.Sprintf(`["%s"]`, hashOfIndex(1)), fmt.Sprintf(`["%s"]`, missing)},
		{"zeno_getBundle", fmt.Sprintf(`["%s"]`, cs[0].DAHash), fmt.Sprintf(`["%s"]`, missing)},
		{"zeno_getReceiptSidecar", fmt.Sprintf(`["%s"]`, cs[0].DAHash), fmt.Sprintf(`["%s"]`, missing)},
		{"zeno_getOutboxProof", outboxParam(batch0Outbox()[0]), outboxParam(missing)},
	}
	for _, l := range lookups {
		t.Run(l.method, func(t *testing.T) {
			if got := callRPC(t, srv, l.method, l.found); got.Error != nil {
				t.Fatalf("%s did not skip the unready domain: %v", l.method, got.Error)
			}
			e := rpcErr(t, srv, l.method, l.absent)
			if e.Code != codeNotAvailable || !strings.Contains(e.Message, "domain 2") || !strings.Contains(e.Message, retry) {
				t.Fatalf("%s absent item: %d %q, want -32002 naming the unready domain", l.method, e.Code, e.Message)
			}
		})
	}
}

// A deferred domain holds no runtimeConfig, so zeno_simulate answers
// -32002 and no simulator starts under another config.
func TestSimulateDeferredDomain(t *testing.T) {
	storage, exec, s, _ := snapshottedStorage(t)
	setRecordErr(s, errors.New("record boom"))
	sink := &logSink{}
	c, err := OpenChain(context.Background(), storage, DomainConfig{DomainID: 1, Source: "LOCAL", ExecutorStoragePath: exec}, s, &fakeSenders{}, sink.logf)
	if err != nil {
		t.Fatalf("OpenChain: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	srv, _, _ := newTestServer(t, nil, c)
	rec := startSims(t, srv, simBinaries(t), SimulationConfig{MaxConcurrent: 1}, func(s *Server) { s.simTiming.restartBase = 10 * time.Millisecond })
	time.Sleep(200 * time.Millisecond)
	requireRPCErr(t, srv, "zeno_simulate", simParams(simCallJSON("", 1), ""), -32002, "domain 1: the gateway holds no usable domain record")
	if n := rec.tried(); n != 0 {
		t.Fatalf("%d simulator start attempts on a deferred domain", n)
	}
}

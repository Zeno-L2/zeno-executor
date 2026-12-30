package runtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/ledger/ledgertest"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/recovery/recoverytest"
)

// --- fixtures ---

// scriptDomain is a domain.Domain whose every input succeeds and writes one leaf keyed by the
// input's global index.
type scriptDomain struct{}

type scriptInput struct{ idx uint64 }

func (scriptDomain) Genesis() domain.StateInit { return domain.StateInit{} }

func (scriptDomain) DecodeInput(ctx domain.InputContext, payload []byte) (domain.Input, error) {
	return scriptInput{idx: ctx.GlobalInputIndex}, nil
}

func (scriptDomain) Apply(_ domain.StateAccess, in domain.Input) (domain.Effects, error) {
	idx := in.(scriptInput).idx
	var p trie.Path
	binary.BigEndian.PutUint64(p[:8], idx)
	return domain.Effects{
		Status:    codec.StatusSuccess,
		StateDiff: []domain.StateDiffEntry{{Path: p, Value: []byte{byte(idx), 1}}},
	}, nil
}

// chainSource serves prebuilt momenta with a settable frontier. Every field is guarded by mu:
// the runtime reads the source from its own goroutine while a test swaps the chain.
type chainSource struct {
	mu       sync.Mutex
	frontier uint64
	moms     []*nom.DetailedMomentum

	requests        []uint64 // start heights of DetailedMomentumsByHeight calls since the last set
	frontierCalls   int
	highestReturned uint64
}

// set replaces the chain and the frontier, and clears the request history.
func (s *chainSource) set(moms []*nom.DetailedMomentum, frontier uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.moms, s.frontier = moms, frontier
	s.requests, s.highestReturned = nil, 0
}

func (s *chainSource) FrontierHeight() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frontierCalls++
	return s.frontier, nil
}

func (s *chainSource) DetailedMomentumsByHeight(height, count uint64) ([]*nom.DetailedMomentum, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, height)
	var out []*nom.DetailedMomentum
	for _, dm := range s.moms {
		if dm.Momentum.Height < height || uint64(len(out)) >= count {
			continue
		}
		out = append(out, dm)
		if dm.Momentum.Height > s.highestReturned {
			s.highestReturned = dm.Momentum.Height
		}
	}
	return out, nil
}

// Assignment answers Settlement's assignment over a snapshot of the chain. It leaves the
// request history alone, so tests asserting on ranged reads see only the follower's reads.
func (s *chainSource) Assignment(domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	s.mu.Lock()
	moms := append([]*nom.DetailedMomentum(nil), s.moms...)
	s.mu.Unlock()
	return ledgertest.Assign(moms, domainID, height, hash, nextOrdinal)
}

// requestedFrom reports whether a ranged read starting at height has happened since the last set.
func (s *chainSource) requestedFrom(height uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range s.requests {
		if h == height {
			return true
		}
	}
	return false
}

func (s *chainSource) frontierReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.frontierCalls
}

func momHash(h uint64, salt byte) types.Hash {
	var out types.Hash
	binary.BigEndian.PutUint64(out[:8], h)
	out[31] = salt
	return out
}

// buildChain builds momenta 1..n; every momentum holds one block for domain 1 (address byte 1)
// and one for domain 2, so domain 1's indices are the even numbers.
func buildChain(t *testing.T, n uint64, salt byte) []*nom.DetailedMomentum {
	t.Helper()
	return buildChainFrom(t, n, func(uint64) byte { return salt })
}

// buildChainFrom is buildChain with a per-height momentum hash salt, so a test can fork a chain at
// a chosen height.
func buildChainFrom(t *testing.T, n uint64, saltAt func(height uint64) byte) []*nom.DetailedMomentum {
	t.Helper()
	return buildShape(1, n, saltAt, func(uint64) int { return 1 })
}

// buildShape builds momenta from..to. Momentum h holds d1At(h) blocks for domain 1 and one block
// for domain 2, and its hash carries saltAt(h). Two chains that share a salt at a height and
// below it agree on those momenta's hashes; d1At sets how many inputs the domain sees.
func buildShape(from, to uint64, saltAt func(height uint64) byte, d1At func(height uint64) int) []*nom.DetailedMomentum {
	var out []*nom.DetailedMomentum
	prev := types.Hash{}
	if from > 1 {
		prev = momHash(from-1, saltAt(from-1))
	}
	for h := from; h <= to; h++ {
		var blocks []*nom.AccountBlock
		add := func(domainID byte, j int) {
			blocks = append(blocks, &nom.AccountBlock{Address: types.Address{domainID}, Height: h, Hash: blockHash(h, domainID, j), Data: ledgertest.SendData(uint32(domainID), nil)})
		}
		for j := 0; j < d1At(h); j++ {
			add(1, j)
		}
		add(2, 0)
		blocks = append(blocks, &nom.AccountBlock{Address: types.SettlementContract, Height: h, Hash: blockHash(h, 0xFF, 0)})
		hash := momHash(h, saltAt(h))
		out = append(out, &nom.DetailedMomentum{
			Momentum: &nom.Momentum{
				Height: h, Hash: hash, PreviousHash: prev,
				TimestampUnix: 1000 + h, Content: nom.NewMomentumContent(blocks),
			},
			AccountBlocks: blocks,
		})
		prev = hash
	}
	return out
}

func blockHash(h uint64, domainID byte, j int) types.Hash {
	var out types.Hash
	binary.BigEndian.PutUint64(out[:8], h)
	out[8], out[9] = domainID, byte(j)
	return out
}

// testSource is a momentum source that also answers Settlement's assignment.
type testSource interface {
	ledger.MomentumSource
	ledger.AssignmentSource
}

type noAnchor struct{}

func (noAnchor) FinalizedAnchor(uint32) (recovery.Anchor, bool, error) {
	return recovery.Anchor{}, false, nil
}

func validConfig(t *testing.T, src testSource) Config {
	t.Helper()
	return Config{
		DomainID:          1,
		ExecutorID:        types.Address{0x42}.String(),
		PillarName:        "dev1",
		StoragePath:       t.TempDir(),
		STFSpecHash:       types.Hash{0xAA},
		ConfirmationDepth: 2,
		Momenta:           src,
		Assignments:       src,
		Configs:           ledgertest.Configs{New: codec.Phase1RuntimeConfig()},
		Caps:              ledgertest.Caps{0x80},
		Anchors:           noAnchor{},
		MaxPendingBatches: 1 << 30,
		Cursor:            &fakeCursor{},
		Retry:             recovery.RetryPolicy{SourceAttempts: 2, SourceInterval: time.Millisecond, AwaitDAAttempts: 1, AwaitDAInterval: time.Millisecond},
	}
}

// runUntil runs the runtime until done reports true, then cancels and returns Run's error.
func runUntil(t *testing.T, cfg Config, done func() bool) error {
	t.Helper()
	return runUntilWith(t, cfg, scriptDomain{}, done)
}

// runUntilWith is runUntil with d registered.
func runUntilWith(t *testing.T, cfg Config, d domain.Domain, done func() bool) error {
	t.Helper()
	rt := New(cfg)
	rt.Register(d)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- rt.Run(ctx) }()

	deadline := time.After(15 * time.Second)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-result:
			return err
		case <-deadline:
			cancel()
			t.Fatalf("condition not reached in time")
		case <-tick.C:
			if done() {
				cancel()
				return <-result
			}
		}
	}
}

func cursorAt(t *testing.T, cfg Config) (recovery.Position, bool) {
	t.Helper()
	l, err := recovery.NewLayout(cfg.StoragePath, cfg.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	pos, ok, err := recovery.ReadCursor(l)
	if err != nil {
		t.Fatal(err)
	}
	return pos, ok
}

// --- tests ---

func TestBatchRecordCarriesInputFees(t *testing.T) {
	c := codec.BatchCommitment{
		Versions: codec.Versions{
			ProtocolVersion: codec.ProtocolVersion,
			OutboxVersion:   codec.OutboxVersion,
			DAModeVersion:   codec.DAModeVersion,
		},
		BatchID: 4, FirstInputSeq: 3, LastInputSeq: 12, DAMode: 0,
		FeeTotal: codec.U256{31: 11},
	}
	fees := map[uint64]codec.U256{9: {31: 6}, 5: {31: 5}}

	rec, err := batchRecord(built{c: c, fees: fees})
	if err != nil {
		t.Fatalf("batchRecord: %v", err)
	}
	want := []recovery.InputFee{{InputSeq: 5, Fee: big.NewInt(5)}, {InputSeq: 9, Fee: big.NewInt(6)}}
	if !reflect.DeepEqual(rec.InputFees, want) {
		t.Fatalf("InputFees = %+v, want %+v", rec.InputFees, want)
	}
	if rec.BatchID != 4 || rec.FirstInputSeq != 3 || rec.LastInputSeq != 12 {
		t.Fatalf("record = %+v, want the commitment's batch 4 over inputs 3-12", rec)
	}

	rec, err = batchRecord(built{c: c})
	if err != nil {
		t.Fatalf("batchRecord without fees: %v", err)
	}
	if rec.InputFees != nil {
		t.Fatalf("InputFees = %+v, want nil", rec.InputFees)
	}
}

func TestConfigValidation(t *testing.T) {
	src := &chainSource{}
	cases := map[string]func(*Config){
		"empty executor id":        func(c *Config) { c.ExecutorID = "" },
		"executor id not address":  func(c *Config) { c.ExecutorID = "not-an-address" },
		"empty storage path":       func(c *Config) { c.StoragePath = "" },
		"zero stf spec hash":       func(c *Config) { c.STFSpecHash = types.Hash{} },
		"nil config source":        func(c *Config) { c.Configs = nil },
		"zero confirmation depth":  func(c *Config) { c.ConfirmationDepth = 0 },
		"depth above the maximum":  func(c *Config) { c.ConfirmationDepth = recovery.MaxConfirmationDepth + 1 },
		"nil momentum source":      func(c *Config) { c.Momenta = nil },
		"nil assignment source":    func(c *Config) { c.Assignments = nil },
		"nil cap source":           func(c *Config) { c.Caps = nil },
		"nil anchor source":        func(c *Config) { c.Anchors = nil },
		"nil cursor source":        func(c *Config) { c.Cursor = nil },
		"zero max pending batches": func(c *Config) { c.MaxPendingBatches = 0 },
	}
	if err := validConfig(t, src).validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	for name, mutate := range cases {
		cfg := validConfig(t, src)
		mutate(&cfg)
		if err := cfg.validate(); err == nil || !errors.Is(err, ErrConfig) {
			t.Errorf("%s: err = %v, want one wrapping ErrConfig", name, err)
		}
	}

	if err := New(validConfig(t, src)).Run(context.Background()); !errors.Is(err, ErrConfig) {
		t.Fatalf("Run with no domain registered = %v, want one wrapping ErrConfig", err)
	}
}

// splitSource answers the assignment with the first five of the
// domain's inputs folded under Phase 1 and the rest under the raised
// config.
type splitSource struct {
	*chainSource
	before, after codec.RuntimeConfig
	from          uint64
}

func (s splitSource) Assignment(domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	s.mu.Lock()
	moms := append([]*nom.DetailedMomentum(nil), s.moms...)
	s.mu.Unlock()
	return ledgertest.AssignSplit(s.before, s.after, s.from, moms, domainID, height, hash, nextOrdinal)
}

// recordingDomain is scriptDomain that records the runtimeConfig each
// input decoded under, by global index.
type recordingDomain struct {
	scriptDomain
	mu  *sync.Mutex
	cfg map[uint64]codec.RuntimeConfig
}

func (d recordingDomain) DecodeInput(ctx domain.InputContext, payload []byte) (domain.Input, error) {
	d.mu.Lock()
	d.cfg[ctx.GlobalInputIndex] = ctx.RuntimeConfig
	d.mu.Unlock()
	return d.scriptDomain.DecodeInput(ctx, payload)
}

func TestRunAcrossARuntimeConfigChange(t *testing.T) {
	phase1, raised := codec.Phase1RuntimeConfig(), codec.Phase1RuntimeConfig()
	raised.MaxCallPayload = 8193
	chain := buildShape(1, 10, zeroSalt, func(h uint64) int {
		if h == 5 {
			return 3
		}
		return 1
	})
	src := splitSource{chainSource: &chainSource{frontier: 12, moms: chain}, before: phase1, after: raised, from: 5}
	cfg := validConfig(t, src)
	cfg.Assignments = src
	cfg.Configs = ledgertest.Configs{Old: phase1, New: raised, Change: 5}

	d := recordingDomain{mu: &sync.Mutex{}, cfg: map[uint64]codec.RuntimeConfig{}}
	err := runUntilWith(t, cfg, d, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.MomentumHeight == 10
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	var idx []uint64
	for i := range d.cfg {
		idx = append(idx, i)
	}
	sort.Slice(idx, func(a, b int) bool { return idx[a] < idx[b] })
	if len(idx) != 12 {
		t.Fatalf("domain decoded %d inputs, want 12", len(idx))
	}
	for n, i := range idx {
		want := raised
		if n < 5 {
			want = phase1
		}
		if d.cfg[i] != want {
			t.Errorf("input %d (global index %d) ran under %+v, want %+v", n, i, d.cfg[i], want)
		}
	}
}

func TestRunCommitsAndRecovers(t *testing.T) {
	src := &chainSource{frontier: 12, moms: buildChain(t, 10, 0)}
	cfg := validConfig(t, src)

	err := runUntil(t, cfg, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.LastInputSeq == 18
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	pos, _ := cursorAt(t, cfg)
	if pos.MomentumHeight != 10 || pos.NextOrdinal != 10 {
		t.Fatalf("cursor = %+v", pos)
	}
	layout, _ := recovery.NewLayout(cfg.StoragePath, cfg.DomainID)
	records, err := recoverytest.BatchRecords(layout)
	if err != nil || len(records) == 0 {
		t.Fatalf("batch records = %v, %v", records, err)
	}
	bundles, _ := recovery.NewBundleStore(layout.Bundles)
	var next uint64
	for _, r := range records {
		if r.FirstInputSeq != next {
			t.Fatalf("record %d starts at %d, want %d", r.BatchID, r.FirstInputSeq, next)
		}
		next = r.LastInputSeq + 2
		if ok, err := bundles.Has(r.DAHash); err != nil || !ok {
			t.Fatalf("bundle of record %d: %v, %v", r.BatchID, ok, err)
		}
		sidecar, err := os.ReadFile(filepath.Join(layout.Receipts, hex.EncodeToString(r.DAHash[:])+".receipts"))
		if err != nil {
			t.Fatalf("sidecar of record %d: %v", r.BatchID, err)
		}
		receipts, leaves, err := codec.DecodeReceiptSidecar(sidecar)
		if err != nil || len(receipts) == 0 {
			t.Fatalf("decode sidecar of record %d: %d receipts, %v", r.BatchID, len(receipts), err)
		}
		c, err := codec.DecodeBatchCommitment(r.Commitment)
		if err != nil {
			t.Fatalf("decode commitment of record %d: %v", r.BatchID, err)
		}
		if codec.MerkleRoot(leaves) != c.ReceiptRoot {
			t.Fatalf("sidecar of record %d does not hash to ReceiptRoot", r.BatchID)
		}
		for _, rc := range receipts {
			if rc.BatchID != r.BatchID {
				t.Fatalf("sidecar of record %d holds a receipt of batch %d", r.BatchID, rc.BatchID)
			}
		}
		if receipts[0].InputIndex != r.FirstInputSeq || receipts[len(receipts)-1].InputIndex != r.LastInputSeq {
			t.Fatalf("sidecar of record %d spans inputs %d..%d, want %d..%d", r.BatchID,
				receipts[0].InputIndex, receipts[len(receipts)-1].InputIndex, r.FirstInputSeq, r.LastInputSeq)
		}
	}

	// A fresh boot lands on the cursor's root.
	rdy, err := recovery.Boot(recovery.Config{
		Layout: layout, DomainID: cfg.DomainID, ExecutorID: cfg.ExecutorID,
		STFSpecHash: cfg.STFSpecHash, ConfirmationDepth: cfg.ConfirmationDepth, Domain: scriptDomain{},
		Momenta: src, Anchors: noAnchor{}, Accepted: &fakeCursor{}, Bundles: bundles, Retry: cfg.Retry,
	})
	if err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer rdy.Store.Close()
	if root, _ := rdy.Store.Root(); root != pos.PostStateRoot {
		t.Fatalf("boot root %s differs from the cursor's %s", root, pos.PostStateRoot)
	}

	// A second run over the same tree resumes without re-deriving anything.
	src.set(buildChain(t, 12, 0), 14)
	err = runUntil(t, cfg, func() bool {
		pos, _ := cursorAt(t, cfg)
		return pos.LastInputSeq == 22
	})
	if err != nil {
		t.Fatalf("second Run: %v", err)
	}
	all, _ := recoverytest.BatchRecords(layout)
	next = 0
	for _, r := range all {
		if r.FirstInputSeq != next {
			t.Fatalf("after resume, record %d starts at %d, want %d", r.BatchID, r.FirstInputSeq, next)
		}
		next = r.LastInputSeq + 2
	}
}

func TestRunUnavailableOnFailingSource(t *testing.T) {
	cfg := validConfig(t, failingSource{})
	cfg.StoragePath = filepath.Join(t.TempDir(), "x")
	rt := New(cfg)
	rt.Register(scriptDomain{})
	err := rt.Run(context.Background())
	if !errors.Is(err, recovery.ErrSourceUnavailable) || errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("Run = %v, want ErrSourceUnavailable, not ErrHalted", err)
	}
}

type failingSource struct{}

func (failingSource) FrontierHeight() (uint64, error) {
	return 0, errors.New("znnd down")
}

func (failingSource) DetailedMomentumsByHeight(uint64, uint64) ([]*nom.DetailedMomentum, error) {
	return nil, errors.New("znnd down")
}

func (failingSource) Assignment(uint32, uint64, types.Hash, uint64) ([]ledger.AssignmentEntry, error) {
	return nil, errors.New("znnd down")
}

// overrideAssignment serves the chain from the embedded source and answers every assignment
// with fn.
type overrideAssignment struct {
	*chainSource
	fn func(height uint64, nextOrdinal uint64) ([]ledger.AssignmentEntry, error)
}

func (o overrideAssignment) Assignment(_ uint32, height uint64, _ types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	return o.fn(height, nextOrdinal)
}

func TestAssignmentErrorMapping(t *testing.T) {
	run := func(t *testing.T, fn func(height, nextOrdinal uint64) ([]ledger.AssignmentEntry, error)) error {
		t.Helper()
		inner := &chainSource{}
		inner.set(buildChain(t, 6, 0), 8)
		cfg := validConfig(t, overrideAssignment{chainSource: inner, fn: fn})
		cfg.StoragePath = filepath.Join(t.TempDir(), "x")
		rt := New(cfg)
		rt.Register(scriptDomain{})
		return rt.Run(context.Background())
	}

	t.Run("a halt from the assignment source halts", func(t *testing.T) {
		err := run(t, func(uint64, uint64) ([]ledger.AssignmentEntry, error) {
			return nil, fmt.Errorf("cursor mismatch: %w", recovery.ErrHalted)
		})
		if !errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("Run = %v, want ErrHalted", err)
		}
	})
	t.Run("a plain assignment error is a source outage", func(t *testing.T) {
		err := run(t, func(uint64, uint64) ([]ledger.AssignmentEntry, error) {
			return nil, errors.New("znnd down")
		})
		if !errors.Is(err, recovery.ErrSourceUnavailable) || errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("Run = %v, want ErrSourceUnavailable, not ErrHalted", err)
		}
	})
	t.Run("an assignment fault halts", func(t *testing.T) {
		err := run(t, func(height, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
			return []ledger.AssignmentEntry{{Ordinal: nextOrdinal, SourceAccountBlockHash: types.Hash{0x77}, SendMomentumHeight: height}}, nil
		})
		if !errors.Is(err, recovery.ErrHalted) || !errors.Is(err, ledger.ErrAssignmentFault) {
			t.Fatalf("Run = %v, want ErrHalted matching ErrAssignmentFault", err)
		}
	})
}

// countingCaps answers every cap read with err and counts the reads.
type countingCaps struct {
	calls atomic.Int32
	err   error
}

func (c *countingCaps) MaxBatchWithdrawals(uint32, uint64, types.Hash, []codec.AssetID) ([]codec.U256, error) {
	c.calls.Add(1)
	return nil, c.err
}

func TestCapErrorMapping(t *testing.T) {
	run := func(t *testing.T, caps *countingCaps) error {
		t.Helper()
		src := &chainSource{}
		src.set(buildChain(t, 6, 0), 8)
		cfg := validConfig(t, src)
		cfg.Caps = caps
		cfg.StoragePath = filepath.Join(t.TempDir(), "x")
		rt := New(cfg)
		rt.Register(capDomain{})
		return rt.Run(context.Background())
	}

	t.Run("a plain cap error is a source outage without a retry", func(t *testing.T) {
		caps := &countingCaps{err: errors.New("znnd down")}
		err := run(t, caps)
		if !errors.Is(err, recovery.ErrSourceUnavailable) || !errors.Is(err, ledger.ErrCapRead) || errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("Run = %v, want ErrSourceUnavailable matching ErrCapRead, not ErrHalted", err)
		}
		if n := caps.calls.Load(); n != 1 {
			t.Fatalf("cap calls = %d, want 1", n)
		}
	})
	t.Run("a halt from the cap source halts", func(t *testing.T) {
		caps := &countingCaps{err: fmt.Errorf("bad proof: %w", recovery.ErrHalted)}
		if err := run(t, caps); !errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("Run = %v, want ErrHalted", err)
		}
	})
}

func TestRunHaltsOnAReorgOfTheCursorMomentum(t *testing.T) {
	src := &chainSource{frontier: 12, moms: buildChain(t, 10, 0)}
	cfg := validConfig(t, src)
	rt := New(cfg)
	rt.Register(scriptDomain{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- rt.Run(ctx) }()

	waitFor := func(cond func(recovery.Position) bool) recovery.Position {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if pos, ok := cursorAt(t, cfg); ok && cond(pos) {
				return pos
			}
		}
		t.Fatalf("condition not reached in time")
		return recovery.Position{}
	}
	waitFor(func(p recovery.Position) bool { return p.LastInputSeq == 18 })

	// Heights 10 and up now sit on another branch; 9 and below are unchanged.
	src.set(buildChainFrom(t, 12, func(h uint64) byte {
		if h >= 10 {
			return 1
		}
		return 0
	}), 14)
	var err error
	select {
	case err = <-result:
	case <-time.After(15 * time.Second):
		t.Fatalf("Run did not halt")
	}
	if !errors.Is(err, recovery.ErrHalted) || !strings.Contains(err.Error(), "deeper than confirmationDepth") {
		t.Fatalf("Run = %v, want an ErrHalted naming a reorg deeper than confirmationDepth", err)
	}
	if final, _ := cursorAt(t, cfg); final.LastInputSeq != 18 || final.MomentumHash != momHash(10, 0) {
		t.Fatalf("cursor = %+v, want it unmoved at momentum 10", final)
	}
}

// --- run helpers ---

// live is a running Run with a source the test can steer.
type live struct {
	t      *testing.T
	cfg    Config
	src    *chainSource
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// startRun starts Run over cfg with dom registered. The run is cancelled and awaited when the
// test ends.
func startRun(t *testing.T, cfg Config, src *chainSource, dom domain.Domain) *live {
	t.Helper()
	rt := New(cfg)
	rt.Register(dom)
	ctx, cancel := context.WithCancel(context.Background())
	l := &live{t: t, cfg: cfg, src: src, cancel: cancel, done: make(chan struct{})}
	go func() {
		l.err = rt.Run(ctx)
		close(l.done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-l.done:
		case <-time.After(20 * time.Second):
			t.Errorf("Run did not stop after cancel")
		}
	})
	return l
}

// stop cancels the run and returns Run's error.
func (l *live) stop() error {
	l.t.Helper()
	l.cancel()
	select {
	case <-l.done:
	case <-time.After(20 * time.Second):
		l.t.Fatalf("Run did not stop after cancel")
	}
	return l.err
}

// exit waits for Run to return on its own.
func (l *live) exit() error {
	l.t.Helper()
	select {
	case <-l.done:
		return l.err
	case <-time.After(20 * time.Second):
		l.t.Fatalf("Run did not return")
		return nil
	}
}

// poll waits for cond, and reports false when Run returned first.
func (l *live) poll(desc string, cond func() bool) bool {
	l.t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-l.done:
			return false
		default:
		}
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	l.t.Fatalf("condition not reached in time: %s", desc)
	return false
}

// waitFor is poll that fails the test when Run returns first.
func (l *live) waitFor(desc string, cond func() bool) {
	l.t.Helper()
	if !l.poll(desc, cond) {
		l.t.Fatalf("Run returned while waiting for %s: %v", desc, l.err)
	}
}

func (l *live) cursorHeight(h uint64) func() bool {
	return func() bool {
		pos, ok := cursorAt(l.t, l.cfg)
		return ok && pos.MomentumHeight == h
	}
}

// advance points the source at chain with the given frontier and waits for the cursor to reach
// the new confirmation ceiling. It returns Run's error when Run returned first.
func (l *live) advance(chain []*nom.DetailedMomentum, frontier uint64) error {
	l.t.Helper()
	l.src.set(chain, frontier)
	if !l.poll(fmt.Sprintf("cursor at height %d", frontier-l.cfg.ConfirmationDepth), l.cursorHeight(frontier-l.cfg.ConfirmationDepth)) {
		return l.err
	}
	return nil
}

func (l *live) step(chain []*nom.DetailedMomentum, frontier uint64) {
	l.t.Helper()
	if err := l.advance(chain, frontier); err != nil {
		l.t.Fatalf("Run returned at frontier %d: %v", frontier, err)
	}
}

// settle waits until the loop has started one more source poll, which means it finished
// processing whatever the previous poll read.
func (l *live) settle() {
	l.t.Helper()
	base := l.src.frontierReads()
	l.waitFor("a further source poll", func() bool { return l.src.frontierReads() > base })
}

func (s *chainSource) returnedTo() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.highestReturned
}

func saltFrom(fork uint64, salt byte) func(uint64) byte {
	return func(h uint64) byte {
		if h >= fork {
			return salt
		}
		return 0
	}
}

func dense(uint64) int { return 1 }

func layoutOf(t *testing.T, cfg Config) recovery.Layout {
	t.Helper()
	l, err := recovery.NewLayout(cfg.StoragePath, cfg.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// derivedInputs returns every input's global index across the records on disk, in record order,
// and fails when a bundle holds an index outside its record's range or out of order.
func derivedInputs(t *testing.T, cfg Config) []uint64 {
	t.Helper()
	layout := layoutOf(t, cfg)
	records, err := recoverytest.BatchRecords(layout)
	if err != nil {
		t.Fatal(err)
	}
	bundles, err := recovery.NewBundleStore(layout.Bundles)
	if err != nil {
		t.Fatal(err)
	}
	var out []uint64
	for _, r := range records {
		raw, err := bundles.Get(r.DAHash)
		if err != nil {
			t.Fatalf("bundle of record %d: %v", r.BatchID, err)
		}
		inputs, err := codec.DecodeBundle(raw, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("decode bundle of record %d: %v", r.BatchID, err)
		}
		for _, in := range inputs {
			idx := in.GlobalInputIndex
			if idx < r.FirstInputSeq || idx > r.LastInputSeq {
				t.Fatalf("record %d spans [%d, %d] but its bundle holds index %d", r.BatchID, r.FirstInputSeq, r.LastInputSeq, idx)
			}
			if len(out) > 0 && idx <= out[len(out)-1] {
				t.Fatalf("index %d follows %d: input indices are not strictly ascending", idx, out[len(out)-1])
			}
			out = append(out, idx)
		}
	}
	return out
}

// anchored reports whether cfg's anchor source names a finalized
// anchor, and returns its input.
func anchored(cfg Config) (uint64, bool) {
	a, ok := cfg.Anchors.(fixedAnchor)
	if !ok || !a.ok {
		return 0, false
	}
	return a.anchor.LastInputSeq, true
}

// assertRecordsContiguous checks the batch records on disk: ids run
// consecutively from the first record's id and ranges ascend without
// overlap. The first id is 0 unless cfg names a finalized anchor, whose
// boot deletes the records of the batches that end below it.
func assertRecordsContiguous(t *testing.T, cfg Config) {
	t.Helper()
	records, err := recoverytest.BatchRecords(layoutOf(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := anchored(cfg); len(records) > 0 && records[0].BatchID != 0 && !ok {
		t.Fatalf("first record has batch id %d, want 0", records[0].BatchID)
	}
	for i, r := range records {
		if r.BatchID != records[0].BatchID+uint64(i) {
			t.Fatalf("record %d has batch id %d", i, r.BatchID)
		}
		if r.FirstInputSeq > r.LastInputSeq {
			t.Fatalf("record %d spans [%d, %d]", r.BatchID, r.FirstInputSeq, r.LastInputSeq)
		}
		if i > 0 && r.FirstInputSeq <= records[i-1].LastInputSeq {
			t.Fatalf("record %d starts at %d, inside record %d ending at %d", r.BatchID, r.FirstInputSeq, records[i-1].BatchID, records[i-1].LastInputSeq)
		}
	}
}

// rootAtIndex returns the post-state root the bundles on disk recorded at input index seq.
func rootAtIndex(t *testing.T, cfg Config, seq uint64) types.Hash {
	t.Helper()
	layout := layoutOf(t, cfg)
	records, err := recoverytest.BatchRecords(layout)
	if err != nil {
		t.Fatal(err)
	}
	bundles, err := recovery.NewBundleStore(layout.Bundles)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		raw, err := bundles.Get(r.DAHash)
		if err != nil {
			t.Fatal(err)
		}
		inputs, err := codec.DecodeBundle(raw, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatal(err)
		}
		for _, in := range inputs {
			if in.GlobalInputIndex == seq {
				res, err := codec.DecodeExecutionResult(in.ExecutionResult, codec.Phase1RuntimeConfig())
				if err != nil {
					t.Fatal(err)
				}
				return res.PostStateRoot
			}
		}
	}
	t.Fatalf("no record holds input index %d", seq)
	return types.Hash{}
}

// reference runs a fresh executor over chain alone, in its own storage, until the cursor reaches
// the confirmation ceiling, and returns its config, cursor and derived input indices.
func reference(t *testing.T, chain []*nom.DetailedMomentum, frontier uint64) (Config, recovery.Position, []uint64) {
	t.Helper()
	src := &chainSource{}
	src.set(chain, frontier)
	cfg := validConfig(t, src)
	ceiling := frontier - cfg.ConfirmationDepth
	err := runUntil(t, cfg, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.MomentumHeight == ceiling
	})
	if err != nil {
		t.Fatalf("reference run: %v", err)
	}
	pos, _ := cursorAt(t, cfg)
	return cfg, pos, derivedInputs(t, cfg)
}

// assertMatchesReference checks that the run in cfg ended where a fresh
// run over the final chain ends: the same cursor, the same root, the
// same derived input indices, contiguous records. A boot under an
// anchor deletes the records of batches that end below the anchor's
// input, so the derived indices may then lack a prefix that ends below
// it.
func assertMatchesReference(t *testing.T, cfg Config, want recovery.Position, wantInputs []uint64) {
	t.Helper()
	got, ok := cursorAt(t, cfg)
	if !ok {
		t.Fatalf("no cursor")
	}
	// Batch boundaries depend on when the source drained, so NextBatchID is not comparable.
	got.NextBatchID, want.NextBatchID = 0, 0
	if got != want {
		t.Fatalf("cursor = %+v, a fresh run over the final chain ends at %+v", got, want)
	}
	floor, _ := anchored(cfg)
	inputs := derivedInputs(t, cfg)
	k := len(wantInputs) - len(inputs)
	if k < 0 || !slices.Equal(inputs, wantInputs[k:]) || (k > 0 && wantInputs[k-1] >= floor) {
		t.Fatalf("derived input indices = %v, want %v, or a suffix that follows indices below %d", inputs, wantInputs, floor)
	}
	assertRecordsContiguous(t, cfg)
}

type fixedAnchor struct {
	anchor recovery.Anchor
	ok     bool
}

func (f fixedAnchor) FinalizedAnchor(uint32) (recovery.Anchor, bool, error) {
	return f.anchor, f.ok, nil
}

func windowOf(t *testing.T, cfg Config) []recovery.MomentumRef {
	t.Helper()
	w, err := recovery.ReadMomentumWindow(layoutOf(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func refs(h0, h1 uint64, salt byte) []recovery.MomentumRef {
	var out []recovery.MomentumRef
	for h := h0; h <= h1; h++ {
		out = append(out, recovery.MomentumRef{Height: h, Hash: momHash(h, salt)})
	}
	return out
}

// --- crash recovery against a finalized anchor ---

// crashedAt4 runs the domain over a ten-momentum chain up to a cursor at momentum 4 and cancels,
// leaving the layout a crash would leave. It returns the config, the source and the full chain.
func crashedAt4(t *testing.T) (Config, *chainSource, []*nom.DetailedMomentum) {
	t.Helper()
	chain := buildChain(t, 10, 0)
	src := &chainSource{}
	src.set(chain, 6)
	cfg := validConfig(t, src)
	err := runUntil(t, cfg, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.MomentumHeight == 4
	})
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	if pos, _ := cursorAt(t, cfg); pos.LastInputSeq != 6 {
		t.Fatalf("crash cursor = %+v", pos)
	}
	return cfg, src, chain
}

func TestCrashRecoveryAgainstFinalizedAnchor(t *testing.T) {
	t.Parallel()
	chain := buildChain(t, 10, 0)
	_, refPos, refInputs := reference(t, chain, 12)
	if want := []uint64{0, 2, 4, 6, 8, 10, 12, 14, 16, 18}; !reflect.DeepEqual(refInputs, want) {
		t.Fatalf("reference inputs = %v, want %v", refInputs, want)
	}

	// The anchor sits strictly below the crash cursor (input 6) and carries the root the run's
	// own bundle recorded at that index.
	t.Run("anchor below the crash position", func(t *testing.T) {
		t.Parallel()
		cfg, src, chain := crashedAt4(t)
		cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: 4, PostStateRoot: rootAtIndex(t, cfg, 4)}, true}
		src.set(chain, 12)
		err := runUntil(t, cfg, func() bool {
			pos, ok := cursorAt(t, cfg)
			return ok && pos.MomentumHeight == 10
		})
		if err != nil {
			t.Fatalf("second run: %v", err)
		}
		assertMatchesReference(t, cfg, refPos, refInputs)
	})

	t.Run("anchor at the crash position", func(t *testing.T) {
		t.Parallel()
		cfg, src, chain := crashedAt4(t)
		pos, _ := cursorAt(t, cfg)
		cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: pos.LastInputSeq, PostStateRoot: pos.PostStateRoot}, true}
		src.set(chain, 12)
		err := runUntil(t, cfg, func() bool {
			p, ok := cursorAt(t, cfg)
			return ok && p.MomentumHeight == 10
		})
		if err != nil {
			t.Fatalf("second run: %v", err)
		}
		assertMatchesReference(t, cfg, refPos, refInputs)
	})

	t.Run("anchor below the crash position with another root halts", func(t *testing.T) {
		t.Parallel()
		cfg, src, chain := crashedAt4(t)
		wrong := rootAtIndex(t, cfg, 4)
		wrong[0] ^= 0xff
		cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: 4, PostStateRoot: wrong}, true}
		src.set(chain, 12)
		err := runUntil(t, cfg, func() bool { return false })
		if !errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("Run = %v, want ErrHalted", err)
		}
		if pos, _ := cursorAt(t, cfg); pos.MomentumHeight != 4 {
			t.Fatalf("cursor moved to %+v after a failed reconcile", pos)
		}
	})
}

// --- reorg shapes ---

func haltNames(t *testing.T, err error, parts ...string) {
	t.Helper()
	if !errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("Run = %v, want an error wrapping ErrHalted", err)
	}
	for _, p := range parts {
		if !strings.Contains(err.Error(), p) {
			t.Fatalf("halt %q does not name %q", err, p)
		}
	}
}

func never() bool { return false }

func TestRollbackReorgReverifiesTheAnchor(t *testing.T) {
	t.Parallel()
	// Momenta 9 and up are replaced by momenta holding two inputs for the domain instead of one,
	// so the post-reorg index stream differs from the pre-reorg one.
	a := buildShape(1, 12, saltFrom(1<<62, 0), dense)
	b := buildShape(1, 16, saltFrom(9, 1), func(h uint64) int {
		if h >= 9 {
			return 2
		}
		return 1
	})
	refCfg, refPos, refInputs := reference(t, b, 18)

	// The anchor lies beyond everything the pre-reorg chain reached and inside a batch of the
	// post-reorg chain, so the check can only fire on the re-derived stream.
	anchorAhead := func(t *testing.T, mutate func(*types.Hash)) (Config, *chainSource) {
		x := refInputs[len(refInputs)-4]
		if x <= 18 {
			t.Fatalf("anchor index %d is not beyond the pre-reorg stream", x)
		}
		root := rootAtIndex(t, refCfg, x)
		mutate(&root)
		src := &chainSource{}
		cfg := validConfig(t, src)
		cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: x, PostStateRoot: root}, true}
		return cfg, src
	}
	haltedOnReorg := func(t *testing.T, cfg Config, src *chainSource) {
		t.Helper()
		l := startRun(t, cfg, src, scriptDomain{})
		l.step(a, 4)
		l.step(a, 8)
		l.step(a, 12)
		if pre, _ := cursorAt(t, cfg); pre.MomentumHeight != 10 {
			t.Fatalf("pre-reorg cursor = %+v", pre)
		}
		src.set(b, 18)
		haltNames(t, l.exit(), "deeper than confirmationDepth")
	}

	t.Run("anchor ahead of the fork with the correct root", func(t *testing.T) {
		t.Parallel()
		cfg, src := anchorAhead(t, func(*types.Hash) {})
		haltedOnReorg(t, cfg, src)
		cfg.RollbackReorg = []types.Hash{momHash(10, 0)}
		err := runUntil(t, cfg, func() bool {
			pos, ok := cursorAt(t, cfg)
			return ok && pos.MomentumHeight == 16
		})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		assertMatchesReference(t, cfg, refPos, refInputs)
	})

	t.Run("anchor ahead of the fork with another root halts on the re-derived stream", func(t *testing.T) {
		t.Parallel()
		cfg, src := anchorAhead(t, func(h *types.Hash) { h[0] ^= 0xff })
		haltedOnReorg(t, cfg, src)
		cfg.RollbackReorg = []types.Hash{momHash(10, 0)}
		haltNames(t, runUntil(t, cfg, never), "differs from the finalized root")
	})
}

func TestReorgDepthAgainstConfirmationDepth(t *testing.T) {
	t.Parallel()
	a := buildShape(1, 14, saltFrom(1<<62, 0), dense)
	start := func(t *testing.T) (Config, *chainSource, *live) {
		t.Helper()
		src := &chainSource{}
		cfg := validConfig(t, src)
		l := startRun(t, cfg, src, scriptDomain{})
		l.step(a, 12)
		if pos, _ := cursorAt(t, cfg); pos.MomentumHeight != 10 {
			t.Fatalf("cursor = %+v, want momentum 10", pos)
		}
		return cfg, src, l
	}

	t.Run("a reorg confirmationDepth deep is followed", func(t *testing.T) {
		t.Parallel()
		cfg, _, l := start(t)
		b := buildShape(1, 14, saltFrom(11, 1), dense)
		l.step(b, 14)
		if pos, _ := cursorAt(t, cfg); pos.MomentumHash != momHash(12, 1) {
			t.Fatalf("cursor = %+v, want momentum 12 on the new branch", pos)
		}
		if err := l.stop(); err != nil {
			t.Fatalf("Run: %v", err)
		}
	})

	t.Run("a reorg one momentum deeper halts", func(t *testing.T) {
		t.Parallel()
		cfg, src, l := start(t)
		two := func(h uint64) int {
			if h >= 10 {
				return 2
			}
			return 1
		}
		b := buildShape(1, 14, saltFrom(10, 1), two)
		src.set(b, 14)
		haltNames(t, l.exit(), "deeper than confirmationDepth", "committed cursor is momentum 10 "+momHash(10, 0).String())
		if pos, _ := cursorAt(t, cfg); pos.MomentumHeight != 10 || pos.MomentumHash != momHash(10, 0) {
			t.Fatalf("cursor = %+v, want it unmoved at momentum 10", pos)
		}

		t.Run("a plain restart halts again", func(t *testing.T) {
			before, _ := cursorAt(t, cfg)
			haltNames(t, runUntil(t, cfg, never), "fork parent is height 9", "-rollback-reorg 1:"+momHash(10, 0).String())
			if after, _ := cursorAt(t, cfg); after != before {
				t.Fatalf("cursor = %+v, want %+v", after, before)
			}
		})

		t.Run("the operator rollback reaches a fresh sync's roots", func(t *testing.T) {
			_, refPos, refInputs := reference(t, b, 14)
			cfg.RollbackReorg = []types.Hash{momHash(10, 0)}
			err := runUntil(t, cfg, func() bool {
				pos, ok := cursorAt(t, cfg)
				return ok && pos.MomentumHeight == 12
			})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			assertMatchesReference(t, cfg, refPos, refInputs)
		})
	})
}

func TestResumeHaltsOnAFirstMomentumThatDoesNotLink(t *testing.T) {
	t.Parallel()
	a := buildShape(1, 14, saltFrom(1<<62, 0), dense)
	src := &chainSource{}
	cfg := validConfig(t, src)
	l := startRun(t, cfg, src, scriptDomain{})
	l.step(a, 12)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// Heights 1 to 10 are untouched, so boot's window check passes;
	// momentum 11 does not link to the cursor's momentum.
	bad := append([]*nom.DetailedMomentum(nil), a...)
	dm := *bad[10]
	m := *dm.Momentum
	m.PreviousHash = types.Hash{0xbb}
	dm.Momentum = &m
	bad[10] = &dm
	src.set(bad, 14)
	l = startRun(t, cfg, src, scriptDomain{})
	haltNames(t, l.exit(), "deeper than confirmationDepth")
	if pos, _ := cursorAt(t, cfg); pos.MomentumHeight != 10 {
		t.Fatalf("cursor = %+v, want it unmoved at momentum 10", pos)
	}
}

func TestFrontierBelowTheConsumedTipWaits(t *testing.T) {
	t.Parallel()
	a := buildShape(1, 14, saltFrom(1<<62, 0), dense)
	src := &chainSource{}
	cfg := validConfig(t, src)
	l := startRun(t, cfg, src, scriptDomain{})
	l.step(a, 12)

	src.set(a, 9)
	l.settle()
	l.settle()
	if pos, _ := cursorAt(t, cfg); pos.MomentumHeight != 10 {
		t.Fatalf("cursor = %+v, want it still at momentum 10", pos)
	}
	l.step(a, 14)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestReorgDeeperThanTheWindowHalts(t *testing.T) {
	t.Parallel()
	a := buildShape(1, 12, saltFrom(1<<62, 0), dense)
	b := buildShape(1, 14, saltFrom(5, 1), dense)
	src := &chainSource{}
	cfg := validConfig(t, src)
	l := startRun(t, cfg, src, scriptDomain{})
	l.step(a, 4)
	l.step(a, 8)
	l.step(a, 12)
	if w := windowOf(t, cfg); !reflect.DeepEqual(w, refs(8, 10, 0)) {
		t.Fatalf("window = %v", w)
	}

	src.set(b, 16)
	haltNames(t, l.exit(), "deeper than confirmationDepth")
	atTen := func() {
		t.Helper()
		if pos, _ := cursorAt(t, cfg); pos.MomentumHeight != 10 {
			t.Fatalf("cursor = %+v, a halted reorg must not move it", pos)
		}
	}
	atTen()
	haltNames(t, runUntil(t, cfg, never), "every momentum height")
	atTen()
	cfg.RollbackReorg = []types.Hash{momHash(10, 0)}
	haltNames(t, runUntil(t, cfg, never), "every momentum height")
	atTen()
}

func TestReorgBeforeTheFirstCommitHaltsAndARestartResyncs(t *testing.T) {
	t.Parallel()
	// Momenta 1-6 hold nothing for the domain, so the follower consumes them without any commit.
	a := buildShape(1, 6, saltFrom(1<<62, 0), func(uint64) int { return 0 })
	b := buildShape(1, 10, saltFrom(4, 1), func(h uint64) int {
		if h >= 4 {
			return 1
		}
		return 0
	})
	_, refPos, refInputs := reference(t, b, 12)

	src := &chainSource{}
	src.set(a, 8)
	cfg := validConfig(t, src)
	l := startRun(t, cfg, src, scriptDomain{})
	l.waitFor("momentum 6 consumed", func() bool { return src.returnedTo() >= 6 })
	l.settle()
	if _, ok := cursorAt(t, cfg); ok {
		t.Fatalf("a cursor exists before any input was derived")
	}
	if w := windowOf(t, cfg); len(w) != 0 {
		t.Fatalf("window = %v before the first commit", w)
	}

	src.set(b, 12)
	haltNames(t, l.exit(), "deeper than confirmationDepth", "no committed cursor yet")
	if _, ok := cursorAt(t, cfg); ok {
		t.Fatalf("a cursor exists after the halt")
	}

	err := runUntil(t, cfg, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.MomentumHeight == 10
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	assertMatchesReference(t, cfg, refPos, refInputs)
}

func TestReorgAboveTheCursorHaltsAndARestartResumes(t *testing.T) {
	t.Parallel()
	// Momenta 11 and 12 hold nothing for the domain: the follower consumes past the last commit
	// (momentum 10) without committing again.
	inputsThrough10 := func(h uint64) int {
		if h <= 10 {
			return 1
		}
		return 0
	}
	x := buildShape(1, 12, saltFrom(1<<62, 0), inputsThrough10)
	b := buildShape(1, 16, saltFrom(11, 1), dense)
	_, refPos, refInputs := reference(t, b, 16)

	src := &chainSource{}
	cfg := validConfig(t, src)
	l := startRun(t, cfg, src, scriptDomain{})
	l.step(x, 4)
	l.step(x, 8)
	l.step(x, 12)
	before, _ := cursorAt(t, cfg)

	src.set(x, 14)
	l.waitFor("momentum 12 consumed", func() bool { return src.returnedTo() >= 12 })
	l.settle()

	// Only momenta strictly above the committed height are rewritten.
	src.set(b, 16)
	haltNames(t, l.exit(), "deeper than confirmationDepth")
	if after, _ := cursorAt(t, cfg); after != before {
		t.Fatalf("cursor = %+v after a reorg above it, want %+v", after, before)
	}
	if w := windowOf(t, cfg); !reflect.DeepEqual(w, refs(8, 10, 0)) {
		t.Fatalf("window = %v, want the full three-entry window 8-10", w)
	}

	err := runUntil(t, cfg, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.MomentumHeight == 14
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	assertMatchesReference(t, cfg, refPos, refInputs)
}

// --- anchor verification while running ---

func TestAnchorVerificationDuringTheRun(t *testing.T) {
	t.Parallel()
	chain := buildChain(t, 10, 0)
	refCfg, _, _ := reference(t, chain, 12)
	rootOf := func(seq uint64) types.Hash { return rootAtIndex(t, refCfg, seq) }
	flip := func(h types.Hash) types.Hash { h[0] ^= 0xff; return h }

	// Frontiers 5, 11 and 12 build the batches [0, 2, 4] and [6 .. 16] and then [18].
	steps := []uint64{5, 11, 12}
	drive := func(t *testing.T, cfg Config, src *chainSource, chain []*nom.DetailedMomentum) error {
		l := startRun(t, cfg, src, scriptDomain{})
		for _, f := range steps {
			if err := l.advance(chain, f); err != nil {
				return err
			}
		}
		return l.stop()
	}
	run := func(t *testing.T, chain []*nom.DetailedMomentum, a recovery.Anchor) (Config, error) {
		src := &chainSource{}
		cfg := validConfig(t, src)
		cfg.Anchors = fixedAnchor{a, true}
		return cfg, drive(t, cfg, src, chain)
	}

	proceeds := map[string]uint64{
		"index strictly inside a later batch": 10,
		"last input of a batch":               4,
		"first input of a batch":              6,
		"index beyond the derived stream":     500,
	}
	for name, seq := range proceeds {
		name, seq := name, seq
		t.Run("correct root, "+name, func(t *testing.T) {
			t.Parallel()
			root := types.Hash{0x01}
			if seq < 20 {
				root = rootOf(seq)
			}
			cfg, err := run(t, chain, recovery.Anchor{LastInputSeq: seq, PostStateRoot: root})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if pos, _ := cursorAt(t, cfg); pos.MomentumHeight != 10 {
				t.Fatalf("cursor = %+v", pos)
			}
			if seq == 10 {
				records, _ := recoverytest.BatchRecords(layoutOf(t, cfg))
				inside := false
				for _, r := range records {
					inside = inside || (r.FirstInputSeq < seq && seq < r.LastInputSeq)
				}
				if !inside {
					t.Fatalf("no batch holds index %d strictly inside: %+v", seq, records)
				}
			}
		})
	}

	halts := map[string]struct {
		chain  []*nom.DetailedMomentum
		anchor recovery.Anchor
		text   string
	}{
		"wrong root inside a later batch":    {chain, recovery.Anchor{LastInputSeq: 10, PostStateRoot: flip(rootOf(10))}, "differs from the finalized root"},
		"wrong root at a batch's last input": {chain, recovery.Anchor{LastInputSeq: 4, PostStateRoot: flip(rootOf(4))}, "differs from the finalized root"},
		"index the domain never consumed":    {chain, recovery.Anchor{LastInputSeq: 9, PostStateRoot: rootOf(8)}, "no record at the finalized anchor"},
		"index below the first derived input": {
			buildShape(1, 10, saltFrom(1<<62, 0), func(h uint64) int {
				if h == 1 {
					return 0
				}
				return 1
			}),
			recovery.Anchor{LastInputSeq: 0, PostStateRoot: types.Hash{0x01}},
			"not in the derived stream",
		},
	}
	for name, c := range halts {
		name, c := name, c
		t.Run(name+" halts", func(t *testing.T) {
			t.Parallel()
			_, err := run(t, c.chain, c.anchor)
			if !errors.Is(err, recovery.ErrHalted) || !strings.Contains(err.Error(), c.text) {
				t.Fatalf("Run = %v, want ErrHalted containing %q", err, c.text)
			}
		})
	}
}

// --- momentum source failures ---

// flakySource fails FrontierHeight according to fail, called with the 1-based call number.
type flakySource struct {
	testSource
	mu    sync.Mutex
	calls int
	fail  func(call int) error
}

func (f *flakySource) FrontierHeight() (uint64, error) {
	f.mu.Lock()
	f.calls++
	n := f.calls
	f.mu.Unlock()
	if err := f.fail(n); err != nil {
		return 0, err
	}
	return f.testSource.FrontierHeight()
}

func (f *flakySource) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestSourceRetryBudget(t *testing.T) {
	t.Parallel()
	const interval = 60 * time.Millisecond
	down := errors.New("znnd down")
	newRun := func(attempts int, interval time.Duration, fail func(int) error) (Config, *flakySource) {
		inner := &chainSource{}
		inner.set(buildChain(t, 6, 0), 8)
		src := &flakySource{testSource: inner, fail: fail}
		cfg := validConfig(t, src)
		cfg.Retry = recovery.RetryPolicy{SourceAttempts: attempts, SourceInterval: interval}
		return cfg, src
	}
	reached := func(cfg Config) func() bool {
		return func() bool {
			pos, ok := cursorAt(t, cfg)
			return ok && pos.MomentumHeight == 6
		}
	}

	t.Run("consecutive failures equal to the budget are unavailable", func(t *testing.T) {
		t.Parallel()
		cfg, src := newRun(3, interval, func(int) error { return down })
		start := time.Now()
		err := runUntil(t, cfg, func() bool { return false })
		if !errors.Is(err, recovery.ErrSourceUnavailable) || !errors.Is(err, down) || errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("Run = %v, want ErrSourceUnavailable wrapping the source error, not ErrHalted", err)
		}
		if n := src.callCount(); n != 3 {
			t.Fatalf("source called %d times, want 3", n)
		}
		if elapsed := time.Since(start); elapsed < 2*interval {
			t.Fatalf("Run returned after %v, want at least the two waits between three attempts (%v)", elapsed, 2*interval)
		}
	})

	t.Run("failures short of the budget recover", func(t *testing.T) {
		t.Parallel()
		cfg, _ := newRun(3, interval, func(n int) error {
			if n <= 2 {
				return down
			}
			return nil
		})
		if err := runUntil(t, cfg, reached(cfg)); err != nil {
			t.Fatalf("Run: %v", err)
		}
	})

	t.Run("a success resets the budget", func(t *testing.T) {
		t.Parallel()
		cfg, _ := newRun(2, interval, func(n int) error {
			if n%2 == 1 {
				return down
			}
			return nil
		})
		if err := runUntil(t, cfg, reached(cfg)); err != nil {
			t.Fatalf("Run: %v", err)
		}
	})

	t.Run("a halting source error returns without waiting", func(t *testing.T) {
		t.Parallel()
		cfg, src := newRun(5, 3*time.Second, func(int) error { return fmt.Errorf("credentials revoked: %w", recovery.ErrHalted) })
		start := time.Now()
		err := runUntil(t, cfg, func() bool { return false })
		if !errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("Run = %v, want ErrHalted", err)
		}
		if n := src.callCount(); n != 1 {
			t.Fatalf("source called %d times, want 1", n)
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("Run returned after %v: the halting error consumed retry budget", elapsed)
		}
	})
}

// --- commit interval ---

// streamSource is a source with no end: its frontier is always far ahead of the follower, and it
// generates the momenta a read asks for, at most perRead of them when perRead is set.
type streamSource struct{ perRead uint64 }

func (streamSource) FrontierHeight() (uint64, error) { return 1 << 40, nil }

func (s streamSource) DetailedMomentumsByHeight(height, count uint64) ([]*nom.DetailedMomentum, error) {
	if s.perRead > 0 && count > s.perRead {
		count = s.perRead
	}
	return buildShape(height, height+count-1, saltFrom(1<<62, 0), dense), nil
}

func (streamSource) Assignment(domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	return ledgertest.Assign(buildShape(1, height, saltFrom(1<<62, 0), dense), domainID, height, hash, nextOrdinal)
}

// gateDomain is scriptDomain that blocks the apply of input number stops[i] until the test lets
// it continue, which freezes the loop at a known point.
type gateDomain struct {
	scriptDomain
	applied atomic.Int64
	stops   []int64
	hit     chan int64
	proceed chan struct{}
	abort   chan struct{}
}

func (g *gateDomain) Apply(a domain.StateAccess, in domain.Input) (domain.Effects, error) {
	n := g.applied.Add(1)
	for _, s := range g.stops {
		if s != n {
			continue
		}
		select {
		case g.hit <- n:
		case <-g.abort:
		}
		select {
		case <-g.proceed:
		case <-g.abort:
		}
	}
	return g.scriptDomain.Apply(a, in)
}

// TestCommitIntervalWithOneMomentumPerRead runs against a source that never drains and returns
// one momentum per read, so the follower's buffer empties at every momentum boundary.
func TestCommitIntervalWithOneMomentumPerRead(t *testing.T) {
	commitIntervalBoundsUncommitted(t, streamSource{perRead: 1})
}

// TestCommitIntervalWithFullRangedReads runs against a source that never drains and answers each
// ranged read in full, as znnd does up to its 1024-momentum cap. The follower buffers a whole
// read, so a commit boundary exists only where a read ends.
func TestCommitIntervalWithFullRangedReads(t *testing.T) {
	commitIntervalBoundsUncommitted(t, streamSource{})
}

// commitIntervalBoundsUncommitted asserts that, with commitInputInterval lowered, a commit lands
// within the interval plus one momentum of every point the run reaches, and that the cursor
// advances repeatedly while the source never drains.
func commitIntervalBoundsUncommitted(t *testing.T, source streamSource) {
	const interval = 5
	old := commitInputInterval
	commitInputInterval = interval
	t.Cleanup(func() { commitInputInterval = old })

	g := &gateDomain{
		stops:   []int64{30, 60, 90},
		hit:     make(chan int64),
		proceed: make(chan struct{}),
		abort:   make(chan struct{}),
	}

	cfg := validConfig(t, source)
	l := startRun(t, cfg, nil, g)
	// Registered after startRun so it runs first: a blocked apply must release before the
	// run's own cleanup waits for Run to return.
	t.Cleanup(func() {
		l.cancel()
		close(g.abort)
	})

	var last uint64
	for i, stop := range g.stops {
		select {
		case <-g.hit:
		case <-l.done:
			t.Fatalf("Run returned before input %d: %v", stop, l.err)
		case <-time.After(20 * time.Second):
			t.Fatalf("input %d was never applied", stop)
		}
		// Inputs 1..stop-1 are applied. Each momentum holds one input for the domain, so the
		// input numbered k has global index 2(k-1).
		pos, ok := cursorAt(t, cfg)
		if !ok {
			t.Fatalf("stop %d: no commit after %d inputs with a commit interval of %d", stop, stop-1, interval)
		}
		committed := int64(pos.LastInputSeq/2) + 1
		if uncommitted := stop - 1 - committed; uncommitted > interval+1 {
			t.Fatalf("stop %d: %d applied inputs are uncommitted, more than the interval %d plus one momentum", stop, uncommitted, interval)
		}
		if i > 0 && pos.LastInputSeq <= last {
			t.Fatalf("stop %d: cursor at input %d did not advance past %d", stop, pos.LastInputSeq, last)
		}
		last = pos.LastInputSeq
		g.proceed <- struct{}{}
	}
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// --- carried inputs ---

// capDomain is scriptDomain whose every input also withdraws more than half of the per-batch
// withdrawal cap, so no batch holds two inputs: the driver admits one, then closes the batch and
// carries the next input it has already read into the batch after.
type capDomain struct{ scriptDomain }

func (capDomain) Apply(a domain.StateAccess, in domain.Input) (domain.Effects, error) {
	eff, err := scriptDomain{}.Apply(a, in)
	if err != nil {
		return eff, err
	}
	eff.ContractID = types.Hash{0x07}
	eff.OutboxMessages = []codec.OutboxMessage{{
		SourceContract: types.Hash{0x07},
		InputIndex:     in.(scriptInput).idx,
		Target: codec.L1Withdrawal{
			RecipientL1: types.Address{0x09},
			Asset:       codec.AssetIDFromZTS(types.ZenonTokenStandard{0x01}),
			Amount:      codec.U256{0x60},
		},
	}}
	return eff, nil
}

// pausingSource blocks its pauseAt-th FrontierHeight call until the test releases it.
type pausingSource struct {
	*chainSource
	pauseAt int
	mu      sync.Mutex
	calls   int
	hit     chan struct{}
	release chan struct{}
}

func (p *pausingSource) FrontierHeight() (uint64, error) {
	p.mu.Lock()
	p.calls++
	n := p.calls
	p.mu.Unlock()
	if n == p.pauseAt {
		close(p.hit)
		<-p.release
	}
	return p.chainSource.FrontierHeight()
}

// TestCommitWaitsForCarriedInput freezes the loop right after the batch that carries the
// follower's last input: the follower is at a momentum boundary with nothing buffered, but the
// carried input has been emitted and belongs to no built batch. Committing there would resume
// past it.
func TestCommitWaitsForCarriedInput(t *testing.T) {
	chain := buildChain(t, 6, 0)
	_, refPos, refInputs := reference(t, chain, 8)

	inner := &chainSource{}
	inner.set(chain, 8)
	src := &pausingSource{chainSource: inner, pauseAt: 2, hit: make(chan struct{}), release: make(chan struct{})}
	cfg := validConfig(t, src)
	l := startRun(t, cfg, inner, capDomain{})
	// Registered after startRun so it runs first and frees the loop if the test fails early.
	var once sync.Once
	releaseOnce := func() { once.Do(func() { close(src.release) }) }
	t.Cleanup(releaseOnce)

	select {
	case <-src.hit:
	case <-l.done:
		t.Fatalf("Run returned before the follower drained: %v", l.err)
	case <-time.After(20 * time.Second):
		t.Fatalf("the follower never asked the source a second time")
	}
	if pos, ok := cursorAt(t, cfg); ok {
		t.Fatalf("cursor %+v committed while the last input was carried and unbuilt", pos)
	}
	releaseOnce()

	l.waitFor("cursor at the ceiling", l.cursorHeight(6))
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := []uint64{0, 2, 4, 6, 8, 10}; !reflect.DeepEqual(refInputs, want) {
		t.Fatalf("reference inputs = %v", refInputs)
	}
	got, _ := cursorAt(t, cfg)
	got.NextBatchID, refPos.NextBatchID = 0, 0
	if got != refPos {
		t.Fatalf("cursor = %+v, want %+v", got, refPos)
	}
	if inputs := derivedInputs(t, cfg); !reflect.DeepEqual(inputs, refInputs) {
		t.Fatalf("derived inputs = %v, want %v", inputs, refInputs)
	}
	records, _ := recoverytest.BatchRecords(layoutOf(t, cfg))
	if len(records) != 6 {
		t.Fatalf("%d batch records, want one per input (6)", len(records))
	}
}

// TestCommitBoundaryClosesAtAMomentumBoundary checks the wrapper alone, over a follower that
// buffers one momentum per read: it delivers commitInputInterval inputs, then reports the source
// drained once, then delivers again.
func TestCommitBoundaryClosesAtAMomentumBoundary(t *testing.T) {
	old := commitInputInterval
	commitInputInterval = 3
	t.Cleanup(func() { commitInputInterval = old })

	f, err := ledger.New(ledger.Config{
		Configs:  ledgertest.Configs{New: codec.Phase1RuntimeConfig()},
		DomainID: 1, ConfirmationDepth: 2, StartHeight: 1,
		Source: streamSource{perRead: 1}, Assignments: streamSource{perRead: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	b := &commitBoundary{follower: f}

	var got []string
	for i := 0; i < 9; i++ {
		in, ok, err := b.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if ok {
			got = append(got, fmt.Sprint(in.Ctx.GlobalInputIndex))
		} else {
			got = append(got, "drained")
		}
	}
	want := []string{"0", "2", "4", "drained", "6", "8", "10", "drained", "12"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sequence = %v, want %v", got, want)
	}
}

// --- domain lock ---

// TestDomainLock checks that Run's worker.lock is per domain: a second Run on the same domain
// is rejected before it ever reads a source, while a concurrent Run on another domain under the
// same StoragePath and ExecutorID proceeds.
func TestDomainLock(t *testing.T) {
	chain := buildChain(t, 10, 0)

	src := &chainSource{}
	cfg := validConfig(t, src)
	l := startRun(t, cfg, src, scriptDomain{})
	l.step(chain, 12)

	cfg2 := cfg
	inner := &chainSource{}
	inner.set(chain, 12)
	flaky := &flakySource{testSource: inner, fail: func(int) error { return nil }}
	cfg2.Momenta = flaky
	rt2 := New(cfg2)
	rt2.Register(scriptDomain{})
	if err := rt2.Run(context.Background()); !errors.Is(err, ErrLocked) {
		t.Fatalf("second Run on the locked domain = %v, want one wrapping ErrLocked", err)
	}
	if n := flaky.callCount(); n != 0 {
		t.Fatalf("second Run read the source %d times, want 0: a reached Boot would call FrontierHeight in ForkParent", n)
	}

	cfg3 := cfg
	cfg3.DomainID = 2
	src3 := &chainSource{}
	src3.set(chain, 12)
	cfg3.Momenta = src3
	if err := runUntil(t, cfg3, func() bool {
		_, ok := cursorAt(t, cfg3)
		return ok
	}); err != nil {
		t.Fatalf("domain 2 Run: %v", err)
	}

	if err := l.stop(); err != nil {
		t.Fatalf("domain 1 Run: %v", err)
	}
}

// --- OnCommit ---

// TestOnCommitReportsDurableCommitments checks that every OnCommit call carries exactly the
// commitments of the batches its commit made durable, and fires only once the cursor covers
// them.
func TestOnCommitReportsDurableCommitments(t *testing.T) {
	src := &chainSource{}
	cfg := validConfig(t, src)
	layout := layoutOf(t, cfg)

	var mu sync.Mutex
	var calls [][]codec.BatchCommitment
	type read struct {
		pos recovery.Position
		ok  bool
		err error
	}
	var reads []read
	cfg.OnCommit = func(c []codec.BatchCommitment, _ Withdrawals) error {
		pos, ok, err := recovery.ReadCursor(layout)
		mu.Lock()
		calls = append(calls, c)
		reads = append(reads, read{pos, ok, err})
		mu.Unlock()
		return nil
	}

	l := startRun(t, cfg, src, scriptDomain{})
	chain := buildChain(t, 10, 0)
	l.step(chain, 4)
	l.step(chain, 8)
	l.step(chain, 12)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(calls) < 3 {
		t.Fatalf("%d OnCommit calls, want at least 3", len(calls))
	}
	var all []codec.BatchCommitment
	for i, c := range calls {
		r := reads[i]
		if !r.ok || r.err != nil {
			t.Fatalf("call %d: cursor read ok=%v err=%v", i, r.ok, r.err)
		}
		last := c[len(c)-1]
		if r.pos.LastInputSeq != last.LastInputSeq {
			t.Fatalf("call %d: cursor LastInputSeq %d, want %d", i, r.pos.LastInputSeq, last.LastInputSeq)
		}
		if r.pos.NextBatchID != last.BatchID+1 {
			t.Fatalf("call %d: cursor NextBatchID %d, want %d", i, r.pos.NextBatchID, last.BatchID+1)
		}
		all = append(all, c...)
	}
	records, err := recoverytest.BatchRecords(layout)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != len(records) {
		t.Fatalf("%d reported commitments, want %d records", len(all), len(records))
	}
	for i, c := range all {
		r := records[i]
		if c.BatchID != r.BatchID || c.FirstInputSeq != r.FirstInputSeq || c.LastInputSeq != r.LastInputSeq ||
			c.PreStateRoot != r.PreStateRoot || c.PostStateRoot != r.PostStateRoot || c.DAHash != r.DAHash {
			t.Fatalf("commitment %d = %+v, want to match record %+v", i, c, r)
		}
		if c.DomainID != 1 {
			t.Fatalf("commitment %d DomainID = %d, want 1", i, c.DomainID)
		}
		enc, err := c.Encode()
		if err != nil {
			t.Fatalf("commitment %d Encode: %v", i, err)
		}
		if !bytes.Equal(r.Commitment, enc) {
			t.Fatalf("record %d Commitment = %x, want the encoded reported commitment %x", i, r.Commitment, enc)
		}
		if c.ExecutorID != (types.Address{0x42}) {
			t.Fatalf("commitment %d ExecutorID = %v, want {0x42}", i, c.ExecutorID)
		}
	}
}

// withdrawalsLog calls the withdrawals function of every OnCommit and
// OnRecover and keeps what each batch returned. committed accumulates
// over every OnCommit call. recovered holds the batches of the latest
// OnRecover call.
type withdrawalsLog struct {
	mu        sync.Mutex
	commits   []codec.BatchCommitment
	committed map[uint64][]batch.Withdrawal
	recovered map[uint64][]batch.Withdrawal
}

func (w *withdrawalsLog) attach(cfg *Config) {
	collect := func(dst map[uint64][]batch.Withdrawal, cs []codec.BatchCommitment, fn Withdrawals) error {
		for _, c := range cs {
			ws, err := fn(c)
			if err != nil {
				return err
			}
			dst[c.BatchID] = ws
		}
		return nil
	}
	w.committed = map[uint64][]batch.Withdrawal{}
	cfg.OnCommit = func(cs []codec.BatchCommitment, fn Withdrawals) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.commits = append(w.commits, cs...)
		return collect(w.committed, cs, fn)
	}
	cfg.OnRecover = func(_ uint64, cs []codec.BatchCommitment, fn Withdrawals) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.recovered = map[uint64][]batch.Withdrawal{}
		return collect(w.recovered, cs, fn)
	}
}

// requireHandOff checks that the batch returned exactly one withdrawal,
// for the batch's first input, whose proof verifies under the
// commitment's outbox root.
func requireHandOff(t *testing.T, c codec.BatchCommitment, ws []batch.Withdrawal) {
	t.Helper()
	if len(ws) != 1 {
		t.Fatalf("batch %d: %d withdrawals, want 1", c.BatchID, len(ws))
	}
	m, err := codec.DecodeOutboxMessage(ws[0].Message)
	if err != nil {
		t.Fatalf("batch %d: decode: %v", c.BatchID, err)
	}
	if m.InputIndex != c.FirstInputSeq {
		t.Fatalf("batch %d: InputIndex = %d, want %d", c.BatchID, m.InputIndex, c.FirstInputSeq)
	}
	if err := codec.VerifyMerkleProof(c.OutboxRoot, ws[0].Message, ws[0].Proof); err != nil {
		t.Fatalf("batch %d: proof: %v", c.BatchID, err)
	}
}

// TestWithdrawalsRebuiltOnCommitAndRecover checks the withdrawals
// function for committed and recovered batches, and that a damaged
// bundle halts Run naming its batch.
func TestWithdrawalsRebuiltOnCommitAndRecover(t *testing.T) {
	src := &chainSource{}
	cfg := validConfig(t, src)
	layout := layoutOf(t, cfg)
	var first withdrawalsLog
	first.attach(&cfg)

	chain := buildChain(t, 10, 0)
	l := startRun(t, cfg, src, capDomain{})
	l.step(chain, 4)
	l.step(chain, 8)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(first.commits) < 2 {
		t.Fatalf("%d committed batches, want at least 2", len(first.commits))
	}
	for _, c := range first.commits {
		requireHandOff(t, c, first.committed[c.BatchID])
	}

	var second withdrawalsLog
	second.attach(&cfg)
	l = startRun(t, cfg, src, capDomain{})
	l.settle()
	if err := l.stop(); err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if len(second.recovered) != len(first.commits) {
		t.Fatalf("%d recovered hand-offs, want %d", len(second.recovered), len(first.commits))
	}
	for _, c := range first.commits {
		requireHandOff(t, c, second.recovered[c.BatchID])
	}

	bad := first.commits[len(first.commits)-1]
	files, err := filepath.Glob(filepath.Join(layout.Bundles, fmt.Sprintf("%x*", bad.DAHash[:])))
	if err != nil || len(files) != 1 {
		t.Fatalf("bundle files for batch %d: %v, %v", bad.BatchID, files, err)
	}
	if err := os.WriteFile(files[0], []byte("not the bundle"), 0o644); err != nil {
		t.Fatal(err)
	}
	var third withdrawalsLog
	third.attach(&cfg)
	l = startRun(t, cfg, src, capDomain{})
	err = l.exit()
	if !errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("Run = %v, want an error wrapping recovery.ErrHalted", err)
	}
	if want := fmt.Sprintf("batch %d withdrawals", bad.BatchID); !strings.Contains(err.Error(), want) {
		t.Fatalf("Run = %v, want it to name %q", err, want)
	}
}

// TestWithdrawalsMissingBundleHalts checks that a committed bundle
// that disappears after boot halts the run on the withdrawals path
// of a commit hand-off, where an unreadable one ends it unhalted. The
// OnCommit hook deletes the bundle just before it calls the
// withdrawals function, so boot's bundle check has already passed.
func TestWithdrawalsMissingBundleHalts(t *testing.T) {
	src := &chainSource{}
	cfg := validConfig(t, src)
	layout := layoutOf(t, cfg)
	var deleted uint64
	cfg.OnCommit = func(cs []codec.BatchCommitment, fn Withdrawals) error {
		if len(cs) == 0 {
			return nil
		}
		files, err := filepath.Glob(filepath.Join(layout.Bundles, fmt.Sprintf("%x*", cs[0].DAHash[:])))
		if err != nil || len(files) != 1 {
			return fmt.Errorf("bundle files for batch %d: %v, %v", cs[0].BatchID, files, err)
		}
		if err := os.Remove(files[0]); err != nil {
			return err
		}
		deleted = cs[0].BatchID
		_, err = fn(cs[0])
		return err
	}

	chain := buildChain(t, 10, 0)
	l := startRun(t, cfg, src, capDomain{})
	err := l.advance(chain, 4)
	if err == nil {
		err = l.exit()
	}
	if !errors.Is(err, recovery.ErrHalted) || errors.Is(err, recovery.ErrBundleRead) {
		t.Fatalf("Run = %v, want ErrHalted and not ErrBundleRead", err)
	}
	if want := fmt.Sprintf("batch %d withdrawals", deleted); !strings.Contains(err.Error(), want) {
		t.Fatalf("Run = %v, want it to name %q", err, want)
	}
}

// TestWithdrawalsBundleReadFailureIsTransient checks that a committed
// bundle the file system fails to read ends Run unhalted, and that a
// later run reads it again once it is readable.
func TestWithdrawalsBundleReadFailureIsTransient(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("file modes do not restrict the root user")
	}
	src := &chainSource{}
	cfg := validConfig(t, src)
	layout := layoutOf(t, cfg)
	var first withdrawalsLog
	first.attach(&cfg)

	chain := buildChain(t, 10, 0)
	l := startRun(t, cfg, src, capDomain{})
	l.step(chain, 4)
	l.step(chain, 8)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(first.commits) < 2 {
		t.Fatalf("%d committed batches, want at least 2", len(first.commits))
	}

	bad := first.commits[len(first.commits)-1]
	files, err := filepath.Glob(filepath.Join(layout.Bundles, fmt.Sprintf("%x*", bad.DAHash[:])))
	if err != nil || len(files) != 1 {
		t.Fatalf("bundle files for batch %d: %v, %v", bad.BatchID, files, err)
	}
	if err := os.Chmod(files[0], 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(files[0], 0o644) })

	var second withdrawalsLog
	second.attach(&cfg)
	l = startRun(t, cfg, src, capDomain{})
	err = l.exit()
	if !errors.Is(err, recovery.ErrBundleRead) || errors.Is(err, recovery.ErrHalted) || errors.Is(err, recovery.ErrSourceUnavailable) {
		t.Fatalf("Run = %v, want ErrBundleRead and neither sentinel", err)
	}
	if want := fmt.Sprintf("batch %d withdrawals", bad.BatchID); !strings.Contains(err.Error(), want) {
		t.Fatalf("Run = %v, want it to name %q", err, want)
	}

	if err := os.Chmod(files[0], 0o644); err != nil {
		t.Fatal(err)
	}
	var third withdrawalsLog
	third.attach(&cfg)
	l = startRun(t, cfg, src, capDomain{})
	l.settle()
	if err := l.stop(); err != nil {
		t.Fatalf("third Run: %v", err)
	}
	for _, c := range first.commits {
		requireHandOff(t, c, third.recovered[c.BatchID])
	}
}

// --- OnRecover ---

// recoverEvent is one OnCommit or OnRecover call, in call order.
type recoverEvent struct {
	recovered bool
	next      uint64 // OnRecover: the reported nextBatchID
	cs        []codec.BatchCommitment
}

type eventLog struct {
	mu     sync.Mutex
	events []recoverEvent
}

func (e *eventLog) attach(cfg *Config) {
	cfg.OnCommit = func(c []codec.BatchCommitment, _ Withdrawals) error {
		e.mu.Lock()
		e.events = append(e.events, recoverEvent{cs: c})
		e.mu.Unlock()
		return nil
	}
	cfg.OnRecover = func(next uint64, cs []codec.BatchCommitment, _ Withdrawals) error {
		e.mu.Lock()
		e.events = append(e.events, recoverEvent{recovered: true, next: next, cs: cs})
		e.mu.Unlock()
		return nil
	}
}

func (e *eventLog) snapshot() []recoverEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]recoverEvent(nil), e.events...)
}

func encodedAll(t *testing.T, cs []codec.BatchCommitment) [][]byte {
	t.Helper()
	out := make([][]byte, len(cs))
	for i, c := range cs {
		enc, err := c.Encode()
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		out[i] = enc
	}
	return out
}

func TestOnRecoverReportsUnfinalizedBatches(t *testing.T) {
	t.Parallel()

	t.Run("fresh then restart", func(t *testing.T) {
		t.Parallel()
		src := &chainSource{}
		cfg := validConfig(t, src)
		var log eventLog
		log.attach(&cfg)

		chain := buildChain(t, 10, 0)
		l := startRun(t, cfg, src, scriptDomain{})
		l.step(chain, 4)
		l.step(chain, 8)
		l.step(chain, 12)
		if err := l.stop(); err != nil {
			t.Fatalf("Run: %v", err)
		}
		first := log.snapshot()
		if !first[0].recovered || first[0].next != 0 || len(first[0].cs) != 0 {
			t.Fatalf("first event = %+v, want OnRecover(0, empty)", first[0])
		}
		var committed []codec.BatchCommitment
		for _, ev := range first {
			if !ev.recovered {
				committed = append(committed, ev.cs...)
			}
		}
		if len(committed) < 2 {
			t.Fatalf("%d committed batches, want at least 2", len(committed))
		}
		pos, _ := cursorAt(t, cfg)

		var second eventLog
		second.attach(&cfg)
		l = startRun(t, cfg, src, scriptDomain{})
		l.settle()
		if err := l.stop(); err != nil {
			t.Fatalf("second Run: %v", err)
		}
		evs := second.snapshot()
		if len(evs) == 0 || !evs[0].recovered {
			t.Fatalf("second run events = %+v, want a boot OnRecover first", evs)
		}
		if evs[0].next != pos.NextBatchID {
			t.Fatalf("OnRecover nextBatchID = %d, want %d", evs[0].next, pos.NextBatchID)
		}
		if !reflect.DeepEqual(encodedAll(t, evs[0].cs), encodedAll(t, committed)) {
			t.Fatalf("recovered commitments differ from the committed ones")
		}

		// An anchor at the first batch's LastInputSeq limits the report to the later batches.
		anchorSeq := committed[0].LastInputSeq
		cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: anchorSeq, PostStateRoot: rootAtIndex(t, cfg, anchorSeq)}, true}
		var third eventLog
		third.attach(&cfg)
		l = startRun(t, cfg, src, scriptDomain{})
		l.settle()
		if err := l.stop(); err != nil {
			t.Fatalf("third Run: %v", err)
		}
		evs = third.snapshot()
		if len(evs) == 0 || !evs[0].recovered {
			t.Fatalf("third run events = %+v, want a boot OnRecover first", evs)
		}
		if !reflect.DeepEqual(encodedAll(t, evs[0].cs), encodedAll(t, committed[1:])) {
			t.Fatalf("anchored report = %d commitments, want the %d later ones", len(evs[0].cs), len(committed)-1)
		}
	})

	a := buildShape(1, 12, saltFrom(1<<62, 0), dense)
	b := buildShape(1, 16, saltFrom(9, 1), func(h uint64) int {
		if h >= 9 {
			return 2
		}
		return 1
	})

	t.Run("boot rollback sends one OnRecover before any commit", func(t *testing.T) {
		t.Parallel()
		src := &chainSource{}
		cfg := validConfig(t, src)
		l := startRun(t, cfg, src, scriptDomain{})
		l.step(a, 4)
		l.step(a, 8)
		l.step(a, 12)
		if err := l.stop(); err != nil {
			t.Fatalf("Run: %v", err)
		}
		pre, _ := cursorAt(t, cfg)

		var log eventLog
		log.attach(&cfg)
		cfg.RollbackReorg = []types.Hash{pre.MomentumHash}
		src.set(b, 18)
		l = startRun(t, cfg, src, scriptDomain{})
		l.waitFor("cursor past the pre-reorg height", func() bool {
			pos, ok := cursorAt(t, cfg)
			return ok && pos.MomentumHeight > pre.MomentumHeight
		})
		if err := l.stop(); err != nil {
			t.Fatalf("second Run: %v", err)
		}
		evs := log.snapshot()
		if len(evs) < 2 || !evs[0].recovered || evs[0].next >= pre.NextBatchID {
			t.Fatalf("events = %+v, want a boot OnRecover below %d first", evs, pre.NextBatchID)
		}
		for i, ev := range evs[1:] {
			if ev.recovered {
				t.Fatalf("event %d is a second OnRecover, want one boot call before every OnCommit", i+1)
			}
		}
	})
}

// --- transient vs. halted local failures ---

// TestCommitAndLocalWriteFailures checks that a failed
// recovery.Commit, a failed OnCommit and a failed bundle or receipt
// sidecar write are all transient.
func TestCommitAndLocalWriteFailures(t *testing.T) {
	chain := buildChain(t, 10, 0)

	t.Run("OnCommit error", func(t *testing.T) {
		src := &chainSource{}
		src.set(chain, 12)
		cfg := validConfig(t, src)
		reportErr := errors.New("report failed")
		cfg.OnCommit = func([]codec.BatchCommitment, Withdrawals) error { return reportErr }
		err := runUntil(t, cfg, func() bool { return false })
		if !errors.Is(err, reportErr) || errors.Is(err, recovery.ErrHalted) || errors.Is(err, recovery.ErrSourceUnavailable) {
			t.Fatalf("Run = %v, want one wrapping the OnCommit error and neither sentinel", err)
		}
		if _, ok := cursorAt(t, cfg); !ok {
			t.Fatalf("no cursor after a batch committed durably")
		}
	})

	t.Run("commit write failure", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permissions")
		}
		src := &chainSource{}
		src.set(chain, 12)
		cfg := validConfig(t, src)
		layout, err := recovery.NewLayout(cfg.StoragePath, cfg.DomainID)
		if err != nil {
			t.Fatal(err)
		}
		denyWritesOnRecover(t, &cfg, layout.Batches)
		var count atomic.Int32
		cfg.OnCommit = func([]codec.BatchCommitment, Withdrawals) error { count.Add(1); return nil }
		runErr := runUntil(t, cfg, func() bool { return false })
		if errors.Is(runErr, recovery.ErrHalted) || errors.Is(runErr, recovery.ErrSourceUnavailable) {
			t.Fatalf("Run = %v, want neither sentinel", runErr)
		}
		if _, ok := cursorAt(t, cfg); ok {
			t.Fatalf("cursor exists after a commit write failure")
		}
		if n := count.Load(); n != 0 {
			t.Fatalf("OnCommit called %d times, want 0", n)
		}
	})

	t.Run("bundle write failure is transient", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permissions")
		}
		src := &chainSource{}
		src.set(chain, 12)
		cfg := validConfig(t, src)
		layout, err := recovery.NewLayout(cfg.StoragePath, cfg.DomainID)
		if err != nil {
			t.Fatal(err)
		}
		denyWritesOnRecover(t, &cfg, layout.Bundles)
		runErr := runUntil(t, cfg, func() bool { return false })
		if !errors.Is(runErr, batch.ErrStore) || errors.Is(runErr, recovery.ErrHalted) || errors.Is(runErr, recovery.ErrSourceUnavailable) {
			t.Fatalf("Run = %v, want batch.ErrStore and neither sentinel", runErr)
		}
		if _, ok := cursorAt(t, cfg); ok {
			t.Fatalf("cursor exists after a bundle write failure")
		}
		requireRestartCommits(t, cfg)
	})

	t.Run("receipt write failure is transient", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permissions")
		}
		src := &chainSource{}
		src.set(chain, 12)
		cfg := validConfig(t, src)
		layout, err := recovery.NewLayout(cfg.StoragePath, cfg.DomainID)
		if err != nil {
			t.Fatal(err)
		}
		denyWritesOnRecover(t, &cfg, layout.Receipts)
		runErr := runUntil(t, cfg, func() bool { return false })
		if !errors.Is(runErr, batch.ErrStore) || errors.Is(runErr, recovery.ErrHalted) || errors.Is(runErr, recovery.ErrSourceUnavailable) {
			t.Fatalf("Run = %v, want batch.ErrStore and neither sentinel", runErr)
		}
		if _, ok := cursorAt(t, cfg); ok {
			t.Fatalf("cursor exists after a receipt write failure")
		}
		records, err := recoverytest.BatchRecords(layout)
		if err != nil || len(records) != 0 {
			t.Fatalf("batch records = %v, %v, want none", records, err)
		}
		requireRestartCommits(t, cfg)
	})
}

// brokenDiskDomain is a domain whose module store cannot be written at its
// third input.
type brokenDiskDomain struct {
	scriptDomain
	err error
}

func (d brokenDiskDomain) Apply(a domain.StateAccess, in domain.Input) (domain.Effects, error) {
	if in.(scriptInput).idx == 2 {
		return domain.Effects{}, fmt.Errorf("wasm: store module: %w", &os.PathError{Op: "write", Path: "wasm-code", Err: d.err})
	}
	return d.scriptDomain.Apply(a, in)
}

// TestDiskFailureInTheDomainIsTransient fails a write of the domain
// plugin. A full or failing disk ends the run unhalted, and the next run
// goes on; any other error of the domain halts it.
func TestDiskFailureInTheDomainIsTransient(t *testing.T) {
	for _, tc := range []struct {
		err   error
		halts bool
	}{{syscall.ENOSPC, false}, {syscall.EDQUOT, false}, {syscall.EIO, false}, {syscall.EROFS, false}, {syscall.EACCES, true}} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			src := &chainSource{}
			src.set(buildChain(t, 10, 0), 12)
			cfg := validConfig(t, src)
			err := runUntilWith(t, cfg, brokenDiskDomain{err: tc.err}, func() bool { return false })
			if !errors.Is(err, tc.err) || errors.Is(err, recovery.ErrHalted) != tc.halts || errors.Is(err, recovery.ErrSourceUnavailable) {
				t.Fatalf("Run = %v, want the disk's error, halted %v", err, tc.halts)
			}
			if !tc.halts {
				requireRestartCommits(t, cfg)
			}
		})
	}
}

// requireRestartCommits runs cfg again without its OnRecover hook
// and requires a nil result and a cursor.
func requireRestartCommits(t *testing.T, cfg Config) {
	t.Helper()
	cfg.OnRecover = nil
	if err := runUntil(t, cfg, func() bool { _, ok := cursorAt(t, cfg); return ok }); err != nil {
		t.Fatalf("restarted Run = %v, want nil", err)
	}
	if _, ok := cursorAt(t, cfg); !ok {
		t.Fatalf("no cursor after the restarted Run")
	}
}

// denyWritesOnRecover makes dir read-only from cfg's OnRecover hook, which the loop calls after
// boot and before the first batch. Run sets the directory modes at its start, so a chmod before
// Run would be undone.
func denyWritesOnRecover(t *testing.T, cfg *Config, dir string) {
	t.Helper()
	t.Cleanup(func() { os.Chmod(dir, 0o755) })
	cfg.OnRecover = func(uint64, []codec.BatchCommitment, Withdrawals) error {
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Errorf("chmod %s: %v", dir, err)
		}
		return nil
	}
}

// --- lagging source during a reorg ---

// lagSource makes a ranged read below a chosen height return nothing once armed, without
// touching FrontierHeight, so a boot's window read finds the source
// unavailable rather than forked.
type lagSource struct {
	*chainSource
	below uint64
	lag   atomic.Bool
}

func (s *lagSource) DetailedMomentumsByHeight(height, count uint64) ([]*nom.DetailedMomentum, error) {
	if s.lag.Load() && height <= s.below {
		return nil, nil
	}
	return s.chainSource.DetailedMomentumsByHeight(height, count)
}

// TestRollbackReorgWaitsOutALaggingSource checks that a boot whose
// window read cannot reach far enough back ends unavailable rather than
// halted, and that the same entry rolls back once the source catches
// up.
func TestRollbackReorgWaitsOutALaggingSource(t *testing.T) {
	a := buildShape(1, 12, saltFrom(1<<62, 0), dense)
	b := buildShape(1, 16, saltFrom(9, 1), dense)
	_, refPos, refInputs := reference(t, b, 18)

	inner := &chainSource{}
	src := &lagSource{chainSource: inner, below: 10}
	cfg := validConfig(t, src)
	l := startRun(t, cfg, inner, scriptDomain{})
	l.step(a, 4)
	l.step(a, 8)
	l.step(a, 12)
	if err := l.stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	src.lag.Store(true)
	inner.set(b, 18)
	cfg.RollbackReorg = []types.Hash{momHash(10, 0)}
	err := runUntil(t, cfg, never)
	if !errors.Is(err, recovery.ErrSourceUnavailable) || errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("Run = %v, want ErrSourceUnavailable, not ErrHalted", err)
	}
	if pos, ok := cursorAt(t, cfg); !ok || pos.MomentumHeight != 10 {
		t.Fatalf("cursor = %+v, ok %v, want momentum height 10", pos, ok)
	}

	src.lag.Store(false)
	err = runUntil(t, cfg, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.MomentumHeight == 16
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	assertMatchesReference(t, cfg, refPos, refInputs)
}

func TestRunPersistsInputTrailInCursor(t *testing.T) {
	src := &chainSource{frontier: 12, moms: buildChain(t, 10, 0)}
	cfg := validConfig(t, src)

	err := runUntil(t, cfg, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.LastInputSeq == 18
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	first, _ := cursorAt(t, cfg)
	if first.Trail.ChainValue == (types.Hash{}) || first.Trail.MomentumHeight == 0 {
		t.Fatalf("cursor trail = %+v, want a non-zero chain value and momentum height", first.Trail)
	}

	src.set(buildChain(t, 12, 0), 14)
	err = runUntil(t, cfg, func() bool {
		pos, _ := cursorAt(t, cfg)
		return pos.LastInputSeq == 22
	})
	if err != nil {
		t.Fatalf("second Run: %v", err)
	}
	second, _ := cursorAt(t, cfg)
	if second.Trail.ChainValue == first.Trail.ChainValue || second.Trail.MomentumHeight <= first.Trail.MomentumHeight {
		t.Fatalf("trail after resume = %+v, want it advanced from %+v", second.Trail, first.Trail)
	}
}

// valuedSource is a chainSource whose assignments carry the input chain value Settlement would
// store, folded from genesis over the whole chain, whatever height the follower resumes from.
type valuedSource struct {
	*chainSource
	cfg codec.RuntimeConfig
}

func (s valuedSource) Assignment(domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	s.chainSource.mu.Lock()
	moms := append([]*nom.DetailedMomentum(nil), s.chainSource.moms...)
	s.chainSource.mu.Unlock()

	var (
		prev    types.Hash
		ordinal uint64
		out     []ledger.AssignmentEntry
		trail   ledger.InputTrail
	)
	for _, dm := range moms {
		if dm.Momentum.Height > height {
			break
		}
		entries, err := ledgertest.Assign(moms, domainID, dm.Momentum.Height, dm.Momentum.Hash, ordinal)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			in, err := ledger.DecodeAssignedInput(domainID, dm, e.GlobalInputIndex, e.SourceAccountBlockHash, s.cfg, nil)
			if err != nil {
				return nil, err
			}
			if in.Ctx.MomentumHeight == trail.MomentumHeight {
				in.Ctx.MomentumInputOrdinal = trail.MomentumOrdinal + 1
			}
			trail = ledger.InputTrail{MomentumHeight: in.Ctx.MomentumHeight, MomentumOrdinal: in.Ctx.MomentumInputOrdinal}
			prev = codec.NextInputChainValue(prev, codec.InputRecord{
				InputEncoding: in.Payload, GlobalInputIndex: in.Ctx.GlobalInputIndex, MomentumInputOrdinal: in.Ctx.MomentumInputOrdinal,
				MomentumHeight: in.Ctx.MomentumHeight, MomentumTime: in.Ctx.MomentumTime,
				MomentumHash: in.Ctx.MomentumHash, L1Sender: in.Ctx.L1Sender, UsedPlasma: in.Ctx.UsedPlasma, Fee: in.Fee,
				RuntimeConfigHash: types.NewHash(s.cfg.Encode()),
			})
			e.InputChainValueAfter = prev
			if dm.Momentum.Height == height {
				out = append(out, e)
			}
			ordinal++
		}
	}
	// Entries of the requested momentum before nextOrdinal are already consumed.
	var kept []ledger.AssignmentEntry
	for _, e := range out {
		if e.Ordinal >= nextOrdinal {
			kept = append(kept, e)
		}
	}
	return kept, nil
}

func TestRunResumesInputChainFromPersistedTrail(t *testing.T) {
	chain := &chainSource{frontier: 12, moms: buildChain(t, 10, 0)}
	src := valuedSource{chainSource: chain, cfg: codec.Phase1RuntimeConfig()}
	cfg := validConfig(t, chain)
	cfg.Assignments = src

	err := runUntil(t, cfg, func() bool {
		pos, ok := cursorAt(t, cfg)
		return ok && pos.LastInputSeq == 18
	})
	if err != nil {
		t.Fatalf("first Run: %v", err)
	}
	first, _ := cursorAt(t, cfg)

	chain.set(buildChain(t, 12, 0), 14)
	err = runUntil(t, cfg, func() bool {
		pos, _ := cursorAt(t, cfg)
		return pos.LastInputSeq == 22
	})
	if err != nil {
		t.Fatalf("second Run: %v", err)
	}
	second, _ := cursorAt(t, cfg)
	if second.Trail.ChainValue == first.Trail.ChainValue || second.Trail.MomentumHeight <= first.Trail.MomentumHeight {
		t.Fatalf("trail after resume = %+v, want it advanced from %+v", second.Trail, first.Trail)
	}
}

// bigKind8Bundle encodes a one-record bundle whose record sits under a
// config wider than Phase 1: a chunked input with 300 KiB of chunk data
// and a result with 4097 bytes of return data.
func bigKind8Bundle(t *testing.T, index uint64, root types.Hash) []byte {
	t.Helper()
	raised := codec.Phase1RuntimeConfig()
	raised.MaxCallPayload = 8193
	raised.MaxReturnData = 4097
	raised.MaxEventDataSize = 1025
	raised.MaxChunkedPayload = 512 << 10

	chunk := make([]byte, 300<<10)
	inputData, err := codec.Input{Args: codec.ChunkedInputFinalizeArgs{TotalSize: uint64(len(chunk))}}.Encode(raised)
	if err != nil {
		t.Fatalf("encode input: %v", err)
	}
	result, err := codec.ExecutionResult{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: index,
		PostStateRoot:    root,
		ReturnData:       make([]byte, 4097),
	}.Encode(raised)
	if err != nil {
		t.Fatalf("encode result: %v", err)
	}
	bundle, err := codec.EncodeBundle([]codec.BundleInputRecord{{
		GlobalInputIndex: index,
		InputData:        inputData,
		ExecutionResult:  result,
		ChunkData:        chunk,
	}}, raised)
	if err != nil {
		t.Fatalf("encode bundle: %v", err)
	}
	return bundle
}

// TestCheckAnchorDecodesAnyConfig checks the anchor against a built
// batch whose bundle and result a Phase 1 config refuses.
func TestCheckAnchorDecodesAnyConfig(t *testing.T) {
	root := types.Hash{0xAB}
	l := &loop{
		anchor: recovery.Anchor{LastInputSeq: 9, PostStateRoot: root},
		verify: true,
	}
	b := batch.Batch{
		Commitment: codec.BatchCommitment{BatchID: 1, FirstInputSeq: 9, LastInputSeq: 9},
		Bundle:     bigKind8Bundle(t, 9, root),
	}
	if err := l.checkAnchor(b); err != nil {
		t.Fatalf("checkAnchor = %v, want nil", err)
	}
	if l.verify {
		t.Fatal("checkAnchor left verify set, want it cleared")
	}
}

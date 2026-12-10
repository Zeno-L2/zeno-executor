package gateway

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// oneConfig returns a recordConfigs that gives every record cfg.
func oneConfig(cfg codec.RuntimeConfig) recordConfigs {
	return recordConfigs{tl: &configTimeline{base: cfg, top: cfg}}
}

// cfgFrom is a domain record that holds from height h: the encoded
// runtimeConfig enc, or none when enc is nil.
type cfgFrom struct {
	h   uint64
	enc []byte
}

// recordsFrom returns a fakeSettlement.recordAt answering with the
// last step at or below the height, and recording each height asked.
func recordsFrom(asked *[]uint64, steps ...cfgFrom) func(h uint64) *definition.DomainRecord {
	return func(h uint64) *definition.DomainRecord {
		*asked = append(*asked, h)
		var enc []byte
		for _, st := range steps {
			if h >= st.h {
				enc = st.enc
			}
		}
		if enc == nil {
			return nil
		}
		return &definition.DomainRecord{StfSpecHash: fixtureSTF, RuntimeConfig: enc}
	}
}

func TestConfigTimeline(t *testing.T) {
	dir, _ := buildA(t)
	p1 := codec.Phase1RuntimeConfig()
	raised := codec.Phase1RuntimeConfig()
	raised.MaxCallPayload = 8193
	lowered := codec.Phase1RuntimeConfig()
	lowered.MaxReturnData = 1

	// build returns a chain with a window of 10 over inputs 1.. that
	// Settlement admitted at the given heights.
	build := func(t *testing.T, admitAt []uint64, steps ...cfgFrom) (*rig, *fakeSettlement, *[]uint64) {
		t.Helper()
		s := newFakeSettlement()
		s.height = 100
		s.admittedAt = map[uint64]uint64{}
		s.admitted = nil
		for i, h := range admitAt {
			g := uint64(i + 1)
			s.admitted = append(s.admitted, admittedInput{g, hashOfIndex(g)})
			s.admittedAt[g] = h
		}
		asked := new([]uint64)
		s.recordAt = recordsFrom(asked, steps...)
		r := newTestChain(t, dir, s)
		r.c.cfgWindow = 10
		return r, s, asked
	}
	poll := func(h uint64) *poll { return &poll{ctx: context.Background(), h: h} }
	require := func(t *testing.T, rc recordConfigs, i int, before, after codec.RuntimeConfig, run int) {
		t.Helper()
		b, a, r := rc.of(i)
		if b != before || a != after || r != run {
			t.Fatalf("ordinal %d: configs %+v, %+v run %d; want %+v, %+v run %d", i, b, a, r, before, after, run)
		}
	}
	enc := func(c codec.RuntimeConfig) []byte { return c.Encode() }

	t.Run("one config", func(t *testing.T) {
		r, _, _ := build(t, []uint64{5, 6, 7, 8}, cfgFrom{1, enc(p1)})
		rc, err := r.c.configsFor(poll(20), 0, 20)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 4; i++ {
			require(t, rc, i, p1, p1, -1)
		}
		if rc.wide() != p1 {
			t.Fatalf("wide = %+v, want Phase 1", rc.wide())
		}
	})

	// changeAt30 is the history of the next three subtests: Phase 1
	// below height 30 and raised from 30, with inputs admitted at 25,
	// 30, 30 and 35.
	changeAt30 := func(t *testing.T) (*rig, *fakeSettlement, *[]uint64, recordConfigs) {
		r, s, asked := build(t, []uint64{25, 30, 30, 35}, cfgFrom{1, enc(p1)}, cfgFrom{30, enc(raised)})
		rc, err := r.c.configsFor(poll(40), 0, 40)
		if err != nil {
			t.Fatal(err)
		}
		return r, s, asked, rc
	}

	t.Run("a change splits its momentum", func(t *testing.T) {
		_, _, asked, rc := changeAt30(t)
		require(t, rc, 0, p1, p1, -1)
		require(t, rc, 1, p1, raised, 0)
		require(t, rc, 2, p1, raised, 0)
		require(t, rc, 3, raised, raised, -1)
		if !slices.Contains(*asked, 20) || slices.Contains(*asked, 10) {
			t.Fatalf("the walk asked for heights %v, want 20 and not 10", *asked)
		}
	})

	t.Run("registration inside a step", func(t *testing.T) {
		r, _, _ := build(t, []uint64{25}, cfgFrom{22, enc(raised)})
		rc, err := r.c.configsFor(poll(28), 0, 28)
		if err != nil {
			t.Fatal(err)
		}
		require(t, rc, 0, raised, raised, -1)
	})

	t.Run("registration then a change in one step", func(t *testing.T) {
		r, _, _ := build(t, []uint64{23, 26, 27}, cfgFrom{22, enc(p1)}, cfgFrom{26, enc(raised)})
		rc, err := r.c.configsFor(poll(28), 0, 28)
		if err != nil {
			t.Fatal(err)
		}
		require(t, rc, 0, p1, p1, -1)
		require(t, rc, 1, p1, raised, 0)
		require(t, rc, 2, raised, raised, -1)
	})

	t.Run("before the StateRootSpork", func(t *testing.T) {
		r, s, _ := build(t, []uint64{5, 6}, cfgFrom{1, enc(p1)})
		s.stateRootFrom = 15
		rc, err := r.c.configsFor(poll(20), 0, 20)
		if err != nil {
			t.Fatal(err)
		}
		require(t, rc, 0, p1, p1, -1)
	})

	t.Run("an extension reads only above", func(t *testing.T) {
		r, s, _, _ := changeAt30(t)
		var asked []uint64
		s.mu.Lock()
		s.recordAt = recordsFrom(&asked, cfgFrom{1, enc(p1)}, cfgFrom{30, enc(raised)}, cfgFrom{43, enc(lowered)})
		s.mu.Unlock()
		rc, err := r.c.configsFor(poll(45), 3, 45)
		if err != nil {
			t.Fatal(err)
		}
		if len(asked) == 0 {
			t.Fatal("the extension read no domain record")
		}
		for _, h := range asked {
			if h <= 40 {
				t.Fatalf("the extension asked for height %d, want only heights above 40: %v", h, asked)
			}
		}
		require(t, rc, 0, raised, raised, -1)
		last := r.c.configs.changes[len(r.c.configs.changes)-1]
		if last.from != 4 || last.to != 4 || last.before != raised || last.after != lowered {
			t.Fatalf("the new change = %+v, want raised to lowered at ordinals 4, 4", last)
		}
	})

	t.Run("registration at the step top", func(t *testing.T) {
		r, _, _ := build(t, []uint64{28}, cfgFrom{28, enc(raised)})
		rc, err := r.c.configsFor(poll(28), 0, 28)
		if err != nil {
			t.Fatal(err)
		}
		require(t, rc, 0, raised, raised, -1)
	})

	t.Run("a cut-off extension resumes", func(t *testing.T) {
		r, s, _, _ := changeAt30(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var asked []uint64
		s.mu.Lock()
		inner := recordsFrom(&asked, cfgFrom{1, enc(p1)}, cfgFrom{30, enc(raised)}, cfgFrom{53, enc(lowered)})
		s.recordAt = func(h uint64) *definition.DomainRecord {
			rec := inner(h)
			if h == 70 {
				cancel()
			}
			return rec
		}
		s.mu.Unlock()
		cut := poll(100)
		cut.ctx = ctx
		if _, err := r.c.configsFor(cut, 3, 100); err == nil {
			t.Fatal("configsFor succeeded on a cancelled poll")
		}
		if r.c.configs.hi < 60 {
			t.Fatalf("hi = %d after a cut-off extension, want at least 60", r.c.configs.hi)
		}
		kept := r.c.configs.hi
		asked = nil
		rc, err := r.c.configsFor(poll(100), 3, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range asked {
			if h <= kept {
				t.Fatalf("the resumed extension asked for height %d, want only heights above %d: %v", h, kept, asked)
			}
		}
		if r.c.configs.hi != 100 {
			t.Fatalf("hi = %d, want 100", r.c.configs.hi)
		}
		require(t, rc, 0, raised, raised, -1)
		last := r.c.configs.changes[len(r.c.configs.changes)-1]
		if last.before != raised || last.after != lowered {
			t.Fatalf("the last change = %+v, want raised to lowered", last)
		}
	})

	t.Run("a lower start rebuilds", func(t *testing.T) {
		r, _, _ := build(t, []uint64{5, 5, 5, 35}, cfgFrom{1, enc(p1)})
		if _, err := r.c.configsFor(poll(40), 3, 40); err != nil {
			t.Fatal(err)
		}
		if r.c.configs.first != 3 {
			t.Fatalf("first = %d, want 3", r.c.configs.first)
		}
		if _, err := r.c.configsFor(poll(40), 0, 40); err != nil {
			t.Fatal(err)
		}
		if r.c.configs.first != 0 {
			t.Fatalf("first = %d after a lower start, want 0", r.c.configs.first)
		}
	})

	t.Run("two changes within one step", func(t *testing.T) {
		r, _, _ := build(t, []uint64{24, 25, 28, 29}, cfgFrom{1, enc(p1)}, cfgFrom{25, enc(raised)}, cfgFrom{28, enc(lowered)})
		rc, err := r.c.configsFor(poll(30), 0, 30)
		if err != nil {
			t.Fatal(err)
		}
		want := []configChange{{from: 1, to: 2, before: p1, after: raised}, {from: 2, to: 3, before: raised, after: lowered}}
		if !reflect.DeepEqual(r.c.configs.changes, want) {
			t.Fatalf("changes = %+v, want %+v", r.c.configs.changes, want)
		}
		require(t, rc, 0, p1, p1, -1)
		require(t, rc, 1, p1, raised, 0)
		require(t, rc, 2, raised, lowered, 1)
		require(t, rc, 3, lowered, lowered, -1)
	})

	t.Run("an undecodable record", func(t *testing.T) {
		r, _, _ := build(t, []uint64{5}, cfgFrom{1, enc(p1)}, cfgFrom{20, make([]byte, 39)})
		if _, err := r.c.configsFor(poll(20), 0, 20); !errors.Is(err, errConfigRefused) {
			t.Fatalf("configsFor = %v, want errConfigRefused", err)
		}
	})

	t.Run("a record gone after one existed", func(t *testing.T) {
		r, s, _ := build(t, []uint64{5}, cfgFrom{1, enc(p1)})
		if _, err := r.c.configsFor(poll(20), 0, 20); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		s.recordAt = func(h uint64) *definition.DomainRecord {
			if h >= 25 {
				return nil
			}
			return &definition.DomainRecord{StfSpecHash: fixtureSTF, RuntimeConfig: enc(p1)}
		}
		s.mu.Unlock()
		if _, err := r.c.configsFor(poll(30), 0, 30); !errors.Is(err, errConfigRefused) {
			t.Fatalf("configsFor = %v, want errConfigRefused", err)
		}
	})
}

func TestPickConfigs(t *testing.T) {
	p1 := codec.Phase1RuntimeConfig()
	raised := codec.Phase1RuntimeConfig()
	raised.MaxCallPayload = 8193
	wider := codec.Phase1RuntimeConfig()
	wider.MaxExecutionResult = 32769
	bigChunk := codec.Phase1RuntimeConfig()
	bigChunk.MaxChunkedPayload = 512 << 10
	lowered := codec.Phase1RuntimeConfig()
	lowered.MaxReturnData = 1

	encode := func(cfg codec.RuntimeConfig, args codec.InputArgs) []byte {
		t.Helper()
		data, err := codec.Input{SourceAccountBlockHash: hashOfIndex(1), Args: args}.Encode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	result := func(er codec.ExecutionResult) []byte {
		t.Helper()
		b, err := er.Encode(p1)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	empty := result(codec.ExecutionResult{Version: 1, GlobalInputIndex: 1})
	call := func(cfg codec.RuntimeConfig, n int, er []byte) codec.BundleInputRecord {
		return codec.BundleInputRecord{GlobalInputIndex: 1, InputData: encode(cfg, codec.CallL2Args{DepositAsset: fixtureAsset, Payload: make([]byte, n)}), ExecutionResult: er}
	}
	short := call(p1, 10, empty)
	long := call(raised, 8193, empty)
	big := call(p1, 10, result(resultOfSize(t, 32769)))
	returning := call(p1, 10, result(codec.ExecutionResult{Version: 1, GlobalInputIndex: 1, ReturnData: []byte("no")}))

	const chunkSize = 300 << 10
	zeros := make([]byte, chunkSize)
	chunked := codec.BundleInputRecord{
		GlobalInputIndex: 1,
		InputData:        encode(bigChunk, codec.ChunkedInputFinalizeArgs{TotalSize: chunkSize, PayloadHash: types.NewHash(zeros), ChunksHash: codec.PayloadChunksHash(zeros)}),
		ChunkData:        zeros,
		ExecutionResult:  empty,
	}

	// run is a timeline whose ordinals 0 and 1 are one change's run.
	run := func(before, after codec.RuntimeConfig) recordConfigs {
		return recordConfigs{tl: &configTimeline{base: before, top: after, changes: []configChange{{from: 0, to: 2, before: before, after: after}}}}
	}
	// unambiguous is a timeline whose ordinal 0 runs under before and
	// whose later ordinals run under after.
	unambiguous := func(before, after codec.RuntimeConfig) recordConfigs {
		return recordConfigs{tl: &configTimeline{base: before, top: after, changes: []configChange{{from: 1, to: 1, before: before, after: after}}}}
	}

	for _, tc := range []struct {
		name    string
		rc      recordConfigs
		records []codec.BundleInputRecord
		want    []codec.RuntimeConfig
	}{
		{"Phase 1 then raised, short then long", run(p1, raised), []codec.BundleInputRecord{short, long}, []codec.RuntimeConfig{raised, raised}},
		{"Phase 1 then raised, long then short", run(p1, raised), []codec.BundleInputRecord{long, short}, []codec.RuntimeConfig{raised, raised}},
		{"raised then Phase 1, long then short", run(raised, p1), []codec.BundleInputRecord{long, short}, []codec.RuntimeConfig{raised, p1}},
		{"raised then Phase 1, short then long", run(raised, p1), []codec.BundleInputRecord{short, long}, []codec.RuntimeConfig{raised, raised}},
		{"a chunked payload that fits only the old config", run(bigChunk, p1), []codec.BundleInputRecord{short, chunked}, []codec.RuntimeConfig{bigChunk, bigChunk}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.rc.pick(tc.records)
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("pick = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name    string
		rc      recordConfigs
		records []codec.BundleInputRecord
		want    string
	}{
		{"fits neither config", run(raised, wider), []codec.BundleInputRecord{big, long}, "record 0 fits neither runtimeConfig"},
		{"an unambiguous narrower config", unambiguous(p1, raised), []codec.BundleInputRecord{long}, "record 0: input data is 8334 bytes"},
		{"an unambiguous return data bound", unambiguous(lowered, p1), []codec.BundleInputRecord{returning}, "record 0: execution result does not decode"},
		{"an unambiguous chunked payload", unambiguous(p1, bigChunk), []codec.BundleInputRecord{chunked}, "record 0: does not decode under its input's runtimeConfig"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.rc.pick(tc.records); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("pick = %v, want an error containing %q", err, tc.want)
			}
		})
	}
}

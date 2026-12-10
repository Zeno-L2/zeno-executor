package gateway

import (
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

func aboveCeilingConfig() []byte {
	c := codec.Phase1RuntimeConfig()
	c.MaxOutboxPerExecution = constants.MaxOutboxPerExecutionCeiling + 1
	return c.Encode()
}

func TestOutboxAboveCeilingIsRefused(t *testing.T) {
	t.Run("open", func(t *testing.T) {
		pristine, _ := buildA(t)
		exec := t.TempDir()
		copyDir(t, pristine, exec)
		s := newFakeSettlement()
		s.height = 10
		s.record = &definition.DomainRecord{StfSpecHash: fixtureSTF, RuntimeConfig: aboveCeilingConfig()}
		c, log := openTestChain(t, t.TempDir(), exec, s)
		if _, ok := c.runtimeConfig(); ok {
			t.Fatal("the chain holds a runtimeConfig above the ceiling")
		}
		if log.count("runtimeConfig is refused") != 1 {
			t.Fatalf("want one refusal line:\n%s", log.dump())
		}
	})

	t.Run("record refresh", func(t *testing.T) {
		dir, cs := buildA(t)
		s := newFakeSettlement()
		s.height = 10
		s.accept(cs[0], 20)
		r := newIndexedChain(t, dir, s)
		clk := &clock{t: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}
		r.c.now = clk.now
		requireTags(t, doPoll(t, r), 4, 0, -1, StatusOK)
		s.mu.Lock()
		s.record = &definition.DomainRecord{StfSpecHash: fixtureSTF, RuntimeConfig: aboveCeilingConfig()}
		s.mu.Unlock()
		clk.t = clk.t.Add(recordInterval)
		doPoll(t, r)
		if r.c.Head().Status != StatusInconsistent {
			t.Fatalf("status %s, want INCONSISTENT", r.c.Head().Status)
		}
	})

	t.Run("historic record", func(t *testing.T) {
		dir, cs := buildA(t)
		s := newFakeSettlement()
		s.height = 10
		s.recordAt = func(h uint64) *definition.DomainRecord {
			rc := codec.Phase1RuntimeConfig().Encode()
			if h == 1 {
				rc = aboveCeilingConfig()
			}
			return &definition.DomainRecord{StfSpecHash: fixtureSTF, RuntimeConfig: rc}
		}
		s.accept(cs[0], 20)
		r := newIndexedChain(t, dir, s)
		h := doPoll(t, r)
		if h.Status != StatusInconsistent || h.InconsistentAt == nil || *h.InconsistentAt != 0 {
			t.Fatalf("head = %s at %v, want INCONSISTENT at 0\n%s", h.Status, h.InconsistentAt, r.log.dump())
		}
		if r.log.count("ALARM", "runtimeConfig at height 1 is refused") != 1 {
			t.Fatalf("want one alarm naming height 1:\n%s", r.log.dump())
		}
	})
}

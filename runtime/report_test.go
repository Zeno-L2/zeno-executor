package runtime

import (
	"errors"
	"testing"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// TestBootReportsTheLastCommitAgain ends a run between a commit and its
// report, as a crash or a full disk in the supervisor does, and has the
// commit's batches be final at the next start, as they are when the executor
// catches up. Each start has to report them, and those of the commit before
// only while they are not final.
func TestBootReportsTheLastCommitAgain(t *testing.T) {
	t.Parallel()
	src := &chainSource{}
	cfg := validConfig(t, src)
	chain := buildChain(t, 10, 0)

	cut := errors.New("cut short")
	var reported, lost []codec.BatchCommitment
	cfg.OnCommit = func(cs []codec.BatchCommitment, _ Withdrawals) error {
		if len(reported) > 0 {
			lost = cs
			return cut
		}
		reported = cs
		return nil
	}
	l := startRun(t, cfg, src, capDomain{})
	l.step(chain, 4)
	src.set(chain, 12)
	if err := l.exit(); !errors.Is(err, cut) {
		t.Fatalf("Run = %v, want the report's error", err)
	}
	if len(reported) == 0 || len(lost) == 0 {
		t.Fatalf("%d batches reported and %d not, want some of each", len(reported), len(lost))
	}

	last := lost[len(lost)-1]
	for _, final := range []bool{false, true, true} {
		want := len(reported) + len(lost)
		if final {
			want = len(lost)
			cfg.Anchors = fixedAnchor{recovery.Anchor{LastInputSeq: last.LastInputSeq, PostStateRoot: last.PostStateRoot}, true}
		}
		var again withdrawalsLog
		again.attach(&cfg)
		l = startRun(t, cfg, src, capDomain{})
		l.settle()
		if err := l.stop(); err != nil {
			t.Fatalf("final %v: %v", final, err)
		}
		if len(again.recovered) != want {
			t.Errorf("final %v: %d batches reported, want %d", final, len(again.recovered), want)
		}
		for _, c := range lost {
			if ws, ok := again.recovered[c.BatchID]; !ok {
				t.Errorf("final %v: batch %d is not reported", final, c.BatchID)
			} else {
				requireHandOff(t, c, ws)
			}
		}
	}
}

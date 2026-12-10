package supervisor

import (
	"math"
	"time"

	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/workerproc"
)

// Policy is the restart schedule. A field <= 0 takes its default, so the zero Policy is the
// production one and a test can shrink it.
type Policy struct {
	BackoffMin     time.Duration // default 1s
	BackoffMax     time.Duration // default 60s
	CrashLoopLimit int           // default 5
	StableAfter    time.Duration // default 20m
	Liveness       time.Duration // default 10m; read by the supervision loop, not by Next
	StopGrace      time.Duration // default 30s; read by the supervision loop, not by Next
	// MaxInputGas is the domain's max_input_gas. WithDefaults raises
	// Liveness to cover one input at it; 0 raises nothing.
	MaxInputGas uint64
	// CPULimit is the worker's cpuLimit, in CPUs. A value below 1
	// raises the MaxInputGas floor in proportion; 0, or 1 and above,
	// leaves it.
	CPULimit float64
}

// livenessNsPerGas is the wall-clock time, in nanoseconds, that
// Liveness allows per unit of max_input_gas on a full CPU: about seven
// times what one input's execution and witness proofs take per unit on
// the reference executor hardware, for a slower host.
const livenessNsPerGas = 100

// maxLiveness caps Liveness so that twice it is still a Duration.
const maxLiveness = time.Duration(math.MaxInt64 / 2)

// minLiveness returns the shortest Liveness that covers one input at
// maxInputGas on a worker held to cpuLimit CPUs: maxInputGas x
// livenessNsPerGas, divided by cpuLimit when cpuLimit is in (0, 1),
// capped at maxLiveness.
func minLiveness(maxInputGas uint64, cpuLimit float64) time.Duration {
	base := maxLiveness
	if maxInputGas <= uint64(maxLiveness)/livenessNsPerGas {
		base = time.Duration(maxInputGas) * livenessNsPerGas
	}
	if cpuLimit > 0 && cpuLimit < 1 {
		f := math.Round(float64(base) / cpuLimit)
		if f >= float64(maxLiveness) {
			return maxLiveness
		}
		return time.Duration(f)
	}
	return base
}

// WithDefaults returns p with every field <= 0 replaced by its default, following
// recovery.RetryPolicy.WithDefaults (internal/recovery/boot.go:78-93).
// Liveness is then at least minLiveness(MaxInputGas, CPULimit) and at
// most maxLiveness, and StableAfter is above Liveness: one that does
// not exceed Liveness becomes twice Liveness.
func (p Policy) WithDefaults() Policy {
	if p.BackoffMin <= 0 {
		p.BackoffMin = time.Second
	}
	if p.BackoffMax <= 0 {
		p.BackoffMax = 60 * time.Second
	}
	if p.CrashLoopLimit <= 0 {
		p.CrashLoopLimit = 5
	}
	if p.StableAfter <= 0 {
		p.StableAfter = 20 * time.Minute
	}
	if p.Liveness <= 0 {
		p.Liveness = 10 * time.Minute
	}
	if p.StopGrace <= 0 {
		p.StopGrace = 30 * time.Second
	}
	p.Liveness = min(max(p.Liveness, minLiveness(p.MaxInputGas, p.CPULimit)), maxLiveness)
	if p.StableAfter <= p.Liveness {
		p.StableAfter = 2 * p.Liveness
	}
	return p
}

// Action is what the supervision goroutine does after one worker run ends.
type Action int

const (
	ActionRestart     Action = iota + 1 // BACKOFF: wait, then start again
	ActionHalt                          // exit 3: HALTED, never restarted
	ActionConfigError                   // exit 78: CONFIG_ERROR, never restarted
	ActionCrashLoop                     // CrashLoopLimit counted failures without progress: HALTED, "crash loop"
)

// RunEnd is how one worker run ended. The caller never builds one for a run ended by shutdown.
type RunEnd struct {
	StartFailed  bool // Host.Start failed; Exit, Ran and Progressed are ignored
	Exit         workerproc.Exit
	Ran          time.Duration // start to exit
	Progressed   bool          // workerState.progressed when the run ended
	Inconsistent bool          // the run ended on a consistency fault; HALTED
	// Refused: the supervisor refused the domain before starting a
	// worker, because its runtimeConfig failed to decode or failed a
	// Settlement bound, because its max_outbox_per_execution is
	// above the bound this build hands off, or because no worker
	// binary is registered for its runtimeKind. CONFIG_ERROR. Exit,
	// Ran and Progressed are ignored.
	Refused bool
	// Unavailable: the supervisor could not read the domain record
	// before starting a worker, or the domain is not registered at the
	// confirmed height. Restarted like exit 75. Exit, Ran and
	// Progressed are ignored.
	Unavailable bool
	// LivenessKilled: the supervisor's liveness kill ended the run. Such
	// a run never resets the failure count by its running time.
	LivenessKilled bool
}

// Backoff is the restart state carried from one run to the next. The zero value is a fresh
// worker.
type Backoff struct {
	Failures int           // consecutive counted failures without progress
	Delay    time.Duration // wait before the next restart; clamped to [BackoffMin, BackoffMax]
}

// Next is pure: no clock, no I/O. wait is non-zero only for ActionRestart.
func (p Policy) Next(b Backoff, end RunEnd) (action Action, wait time.Duration, next Backoff) {
	p = p.WithDefaults()

	d := b.Delay
	if d < p.BackoffMin {
		d = p.BackoffMin
	}
	if d > p.BackoffMax {
		d = p.BackoffMax
	}

	if end.Refused {
		return ActionConfigError, 0, Backoff{Failures: b.Failures, Delay: d}
	}
	if end.Unavailable {
		return ActionRestart, d, Backoff{Failures: b.Failures, Delay: double(d, p)}
	}

	// Progress resets the failure count and the delay: a run that
	// committed past its high-water mark, or one that stayed up for
	// StableAfter and was not ended by a liveness kill, earns the worker
	// a fresh backoff schedule.
	if !end.StartFailed && (end.Progressed || (end.Ran >= p.StableAfter && !end.LivenessKilled)) {
		b.Failures = 0
		d = min(p.BackoffMin, p.BackoffMax)
	}

	if !end.StartFailed {
		if end.Inconsistent {
			return ActionHalt, 0, Backoff{Failures: b.Failures, Delay: d}
		}
		switch end.Exit.Code {
		case ipc.ExitHalted:
			return ActionHalt, 0, Backoff{Failures: b.Failures, Delay: d}
		case ipc.ExitConfig:
			return ActionConfigError, 0, Backoff{Failures: b.Failures, Delay: d}
		case ipc.ExitTempFail:
			return ActionRestart, d, Backoff{Failures: b.Failures, Delay: double(d, p)}
		}
	}

	// Every other end (a start failure, exit 0, 1, 2, any other code, any signal, including a
	// signal death reported as Code -1) is a counted failure.
	f := b.Failures + 1
	if f >= p.CrashLoopLimit {
		return ActionCrashLoop, 0, Backoff{Failures: f, Delay: d}
	}
	return ActionRestart, d, Backoff{Failures: f, Delay: double(d, p)}
}

// double returns the next restart delay after d: capped at p.BackoffMax rather than doubled past
// it, so the schedule cannot overflow.
func double(d time.Duration, p Policy) time.Duration {
	if d > p.BackoffMax/2 {
		return p.BackoffMax
	}
	return 2 * d
}

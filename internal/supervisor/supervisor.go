package supervisor

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"math"
	"net/url"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/wallet"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/lease"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/workerproc"
)

// serveDrainTimeout bounds how long runOnce waits for serve to return after a worker's exit is
// already known. A descendant the worker leaves behind can hold the channel's worker end open
// past the process-group and cgroup kill (it may already have left both), which would otherwise
// leave serve blocked in Read and runOnce, and so Run, waiting forever.
const serveDrainTimeout = time.Second

// State is a worker slot's supervision state.
type State string

const (
	StateRunning     State = "RUNNING"
	StateBackoff     State = "BACKOFF"
	StateHalted      State = "HALTED"
	StateConfigError State = "CONFIG_ERROR"
	StateStopped     State = "STOPPED" // before Run starts the worker, and after shutdown
)

// WorkerStatus is a snapshot of one configured worker's supervision state.
type WorkerStatus struct {
	DomainID      uint32
	State         State
	PID           int    // 0 when no process is running
	Restarts      int    // start attempts after the first, successful or not
	LastExit      string // see exitString and the runOnce kill paths
	ServedHeight  uint64
	LastCommitted *codec.BatchCommitment // a copy; nil until the first valid Committed
	SubmitError   string                 // why the domain's submission stalled; empty when it has not
	RejectError   string                 // set once Settlement has rejected the domain's next batch rejectAlert times in a row; empty otherwise
	RelayError    string                 // names the latest withdrawal this executor skipped after Settlement rejected its relay rejectAlert times in a row; empty when none since the executor started
}

// Supervisor starts and supervises one worker process per configured domain.
type Supervisor struct {
	cfg    Config
	key    *wallet.KeyPair // signs send blocks; never logged, formatted or serialised
	src    Sources
	policy Policy // WithDefaults applied in New

	mu    sync.Mutex // guards every slot's state, pid, restarts, lastExit
	slots []*slot    // config order
	sub   *submitter // set by New
}

// slot is one configured worker's supervision state.
type slot struct {
	w        WorkerConfig
	st       *workerState // one per slot for the Supervisor's lifetime; highWater, servedHeight, lastCommitted, commitments carry across runs
	state    State
	pid      int
	restarts int
	lastExit string
	// rollback holds the -rollback-reorg hashes for this domain;
	// RollbackReorg sets it before Run, and it is read-only afterwards.
	rollback []types.Hash
	// policy is s.policy with the higher of the max_input_gas of the
	// domain's latest admitted runtimeConfig and of every runtimeConfig
	// served since the executor started, and with the worker's
	// cpuLimit. runOnce writes it under s.mu; supervise, on the same
	// goroutine, reads it without the lock.
	policy Policy
}

// RedactEndpoint is redactEndpoint for callers outside the package.
func RedactEndpoint(endpoint string) string { return redactEndpoint(endpoint) }

// RedactEndpointErr is redactEndpointErr for use outside the package.
func RedactEndpointErr(raw string, err error) string { return redactEndpointErr(raw, err) }

// redactEndpointErr returns err's text with the request URL of a failed call to the raw znnd
// endpoint replaced by the endpoint's scheme and host, so userinfo, path and query never reach the log.
func redactEndpointErr(raw string, err error) string {
	msg := err.Error()
	red := redactEndpoint(raw)
	var uerr *url.Error
	if errors.As(err, &uerr) && uerr.URL != "" {
		msg = strings.ReplaceAll(msg, uerr.URL, red)
	}
	if raw != "" {
		msg = strings.ReplaceAll(msg, raw, red)
	}
	return msg
}

// redactEndpoint returns the scheme and host of a znnd endpoint, dropping any userinfo, path and
// query that can carry credentials. It returns a placeholder when the endpoint does not parse.
func redactEndpoint(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return "<invalid endpoint>"
	}
	return u.Scheme + "://" + u.Host
}

// New constructs a Supervisor for cfg. cfg must come from LoadConfig; New does not re-validate
// it.
func New(cfg Config, key *wallet.KeyPair, src Sources, policy Policy) *Supervisor {
	slots := make([]*slot, len(cfg.Workers))
	for i, w := range cfg.Workers {
		slots[i] = &slot{w: w, st: &workerState{maxHeld: heldCap(cfg.MaxPendingBatches), pillarName: cfg.PillarName, endpoint: redactEndpoint(cfg.ZnndEndpoint), rawURL: cfg.ZnndEndpoint, halt: make(chan struct{}),
			verify: verifyRetry{base: unverifiedRetryInterval, max: unverifiedRetryMax, timeout: unverifiedReadTimeout, delay: unverifiedRetryInterval}}, state: StateStopped}
	}
	policy = policy.WithDefaults()
	for _, sl := range slots {
		sl.policy = policy
	}
	s := &Supervisor{cfg: cfg, key: key, src: src, policy: policy, slots: slots}
	s.sub = newSubmitter(s)
	return s
}

// RollbackReorg sets each configured domain's -rollback-reorg hashes
// to entries[domainID]; every start of its worker sends them in the
// Config frame. It logs one line for each entries key that is not a
// configured domain and ignores it. Call it before Run.
func (s *Supervisor) RollbackReorg(entries map[uint32][]types.Hash) {
	for _, sl := range s.slots {
		sl.rollback = entries[sl.w.DomainID]
	}
	for id := range entries {
		if !slices.ContainsFunc(s.slots, func(sl *slot) bool { return sl.w.DomainID == id }) {
			log.Printf("supervisor: -rollback-reorg names domain %d, which is not configured; ignored", id)
		}
	}
}

// startConfig is the Config frame for sl's worker start under genesis.
func (s *Supervisor) startConfig(sl *slot, genesis types.Hash) ipc.WorkerConfig {
	wc := s.cfg.workerConfig(sl.w)
	wc.GenesisStateRoot = genesis
	wc.RollbackReorg = sl.rollback
	return wc
}

// Run acquires the executor's single-instance lease, prepares every
// worker's storage directory and, once Sources.Ready reports true,
// starts one supervision goroutine per configured worker. It returns
// nil without starting a worker if Ready returns false. It returns once
// ctx is done and every worker has stopped. It returns an error
// wrapping ErrConfig, before any worker starts, when the host does not
// isolate workers and AllowUnisolatedWorkers is false, or when
// Sources.Node's frontier momentum, read once Ready reports true, is
// on a chain other than the one NetworkName names (see checkChain).
// Call it at most once.
func (s *Supervisor) Run(ctx context.Context) error {
	if err := workerproc.SealInheritedFDs(); err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}
	if err := workerproc.SetNonDumpable(); err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}

	if err := os.MkdirAll(s.cfg.StoragePath, 0o755); err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}
	supDir := filepath.Join(s.cfg.StoragePath, "supervisor")
	if err := os.MkdirAll(supDir, 0o700); err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}

	lockPath := filepath.Join(supDir, s.cfg.ExecutorAddress.String()+".lock")
	held, err := lease.Acquire(lockPath)
	if err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}
	defer held.Release()

	if s.src.Node != nil {
		lg, err := openSendLog(filepath.Join(supDir, s.cfg.ExecutorAddress.String()+".submissions.jsonl"))
		if err != nil {
			return fmt.Errorf("supervisor: %w", err)
		}
		defer lg.Close()
		s.sub.resume(lg, lg.accepted, lg.unreadable)
	}

	for _, sl := range s.slots {
		dir := filepath.Join(supDir, s.cfg.ExecutorAddress.String()+".withdrawals", strconv.FormatUint(uint64(sl.w.DomainID), 10))
		store, err := openWithdrawalStore(dir, sl.w.DomainID)
		if err != nil {
			return fmt.Errorf("supervisor: %w", err)
		}
		sl.st.withdrawals = store
	}

	host := workerproc.NewHost()
	limits, uids, netns, reason := host.Enforcement()
	line := fmt.Sprintf("supervisor: enforcement: limits %s, uids %s, netns %s", onOff(limits), onOff(uids), onOff(netns))
	if reason != "" {
		line += ": " + reason
	}
	log.Print(line)

	if err := checkIsolation(limits, uids, netns, reason, host.CheckPids(len(s.cfg.Workers)), s.cfg.AllowUnisolatedWorkers); err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}

	if uids {
		if err := checkWorkerAccess(s.cfg); err != nil {
			return fmt.Errorf("supervisor: %w", err)
		}
	}

	for _, sl := range s.slots {
		dir := filepath.Join(s.cfg.StoragePath, strconv.FormatUint(uint64(sl.w.DomainID), 10))
		if err := host.PrepareDir(dir, workerUID(sl.w.DomainID)); err != nil {
			return fmt.Errorf("supervisor: %w", err)
		}
	}

	if s.src.Ready != nil && !s.src.Ready(ctx) {
		return nil
	}

	if s.src.Node != nil {
		m, err := s.src.Node.FrontierMomentum()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("supervisor: read the node's frontier momentum: %s", redactEndpointErr(s.cfg.ZnndEndpoint, err))
		}
		if err := checkChain(s.cfg.NetworkName, m); err != nil {
			return fmt.Errorf("%w: %w; point znndEndpoint at a node on that network, or set networkName to the node's network", ErrConfig, err)
		}
	}

	var wg sync.WaitGroup
	for _, sl := range s.slots {
		wg.Add(1)
		go func(sl *slot) {
			defer wg.Done()
			s.supervise(ctx, host, sl)
		}(sl)
	}

	if s.src.Node != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.sub.run(ctx)
		}()
	}

	<-ctx.Done()
	wg.Wait()
	return nil
}

// Status reports every configured worker's current state, in configuration order. It is safe to
// call at any time, including while Run is starting up or shutting down.
func (s *Supervisor) Status() []WorkerStatus {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]WorkerStatus, len(s.slots))
	for i, sl := range s.slots {
		sl.st.mu.Lock()
		var lastCommitted *codec.BatchCommitment
		if sl.st.lastCommitted != nil {
			cc := *sl.st.lastCommitted
			lastCommitted = &cc
		}
		served := sl.st.servedHeight
		submitError := sl.st.submitError
		rejectError := sl.st.rejectError
		relayError := sl.st.relayError
		sl.st.mu.Unlock()

		out[i] = WorkerStatus{
			DomainID:      sl.w.DomainID,
			State:         sl.state,
			PID:           sl.pid,
			Restarts:      sl.restarts,
			LastExit:      sl.lastExit,
			ServedHeight:  served,
			LastCommitted: lastCommitted,
			SubmitError:   submitError,
			RejectError:   rejectError,
			RelayError:    relayError,
		}
	}
	return out
}

// SubmitterStatus reports the latest send and why submission needs the operator, if it does. It
// is safe to call at any time.
func (s *Supervisor) SubmitterStatus() SubmitterStatus {
	var out SubmitterStatus
	s.sub.mu.Lock()
	lg := s.sub.log
	out.Error = s.sub.logText
	if out.Error == "" {
		out.Error = s.sub.alertText[laneBatch]
	}
	if out.Error == "" {
		out.Error = s.sub.alertText[laneWithdrawal]
	}
	if out.Error == "" {
		out.Error = s.sub.plasmaText
	}
	s.sub.mu.Unlock()
	if r, ok := lg.Last(); ok {
		out.Last = &r
	}
	return out
}

// supervise runs sl's worker to completion, restarting it under the domain's policy until ctx ends or the
// worker reaches a terminal state (HALTED or CONFIG_ERROR).
func (s *Supervisor) supervise(ctx context.Context, host *workerproc.Host, sl *slot) {
	var backoff Backoff
	first := true

	for {
		if ctx.Err() != nil {
			s.mu.Lock()
			sl.state = StateStopped
			sl.pid = 0
			s.mu.Unlock()
			return
		}

		if !first {
			s.mu.Lock()
			sl.restarts++
			s.mu.Unlock()
		}
		first = false

		end, shutdown := s.runOnce(ctx, host, sl)

		// A dead worker never reports a live-looking PID, whatever state it lands in.
		s.mu.Lock()
		sl.pid = 0
		lastExit := sl.lastExit
		s.mu.Unlock()

		if shutdown {
			s.mu.Lock()
			sl.state = StateStopped
			s.mu.Unlock()
			return
		}

		action, wait, next := sl.policy.Next(backoff, end)
		backoff = next

		if s.haltOnFault(sl) {
			return
		}

		switch action {
		case ActionRestart:
			s.mu.Lock()
			sl.state = StateBackoff
			s.mu.Unlock()
			log.Printf("supervisor: domain %d attempt ended (%s); restarting in %s", sl.w.DomainID, lastExit, wait)

			t := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
				s.mu.Lock()
				sl.state = StateStopped
				s.mu.Unlock()
				return
			case <-sl.st.halt:
				t.Stop()
				s.haltOnFault(sl)
				return
			case <-t.C:
			}

		case ActionHalt:
			s.mu.Lock()
			sl.state = StateHalted
			s.mu.Unlock()
			if s.haltOnFault(sl) {
				return
			}
			log.Printf("supervisor: domain %d HALTED: worker halted (%s)", sl.w.DomainID, lastExit)
			return

		case ActionConfigError:
			s.mu.Lock()
			sl.state = StateConfigError
			s.mu.Unlock()
			if s.haltOnFault(sl) {
				return
			}
			log.Printf("supervisor: domain %d CONFIG_ERROR: configuration rejected (%s)", sl.w.DomainID, lastExit)
			return

		case ActionCrashLoop:
			s.mu.Lock()
			sl.state = StateHalted
			s.mu.Unlock()
			if s.haltOnFault(sl) {
				return
			}
			log.Printf("supervisor: domain %d HALTED: crash loop after %d failures without progress (last: %s)", sl.w.DomainID, backoff.Failures, lastExit)
			return
		}
	}
}

// haltOnFault sets sl HALTED with its consistency fault as LastExit, and logs it, when
// sl.st.fault is set. It reports whether it did. The caller holds no lock.
func (s *Supervisor) haltOnFault(sl *slot) bool {
	sl.st.mu.Lock()
	fault := sl.st.fault
	sl.st.mu.Unlock()
	if fault == "" {
		return false
	}
	s.mu.Lock()
	sl.state = StateHalted
	sl.lastExit = fault
	s.mu.Unlock()
	log.Printf("supervisor: domain %d HALTED: %s", sl.w.DomainID, fault)
	return true
}

// admitRuntimeConfig decodes b, domainID's runtimeConfig at height,
// and refuses one codec.DecodeRuntimeConfig rejects or whose
// max_outbox_per_execution is above ipc.MaxServedOutboxPerExecution.
func admitRuntimeConfig(domainID uint32, height uint64, b []byte) (codec.RuntimeConfig, error) {
	rc, err := codec.DecodeRuntimeConfig(b)
	if err != nil {
		return codec.RuntimeConfig{}, fmt.Errorf("domain %d runtimeConfig at height %d is refused: %w", domainID, height, err)
	}
	if rc.MaxOutboxPerExecution > ipc.MaxServedOutboxPerExecution {
		return codec.RuntimeConfig{}, fmt.Errorf("domain %d runtimeConfig at height %d is refused: max_outbox_per_execution %d is above %d, the highest this build serves", domainID, height, rc.MaxOutboxPerExecution, ipc.MaxServedOutboxPerExecution)
	}
	return rc, nil
}

// admitDomain checks the start-time read of a domain's record and
// returns its runtimeConfig, which sizes the worker's Liveness. On a
// non-nil error no worker starts and the attempt ends with the returned
// RunEnd: Inconsistent for a read error wrapping recovery.ErrHalted,
// Unavailable for any other read error and for a domain not registered
// at d.Height, and Refused for a runtimeConfig
// codec.DecodeRuntimeConfig rejects or whose max_outbox_per_execution
// this build does not serve.
func admitDomain(domainID uint32, d settlement.DomainAt, readErr error) (codec.RuntimeConfig, RunEnd, error) {
	if readErr != nil {
		err := fmt.Errorf("domain %d record at the confirmed height: %w", domainID, readErr)
		if errors.Is(readErr, recovery.ErrHalted) {
			return codec.RuntimeConfig{}, RunEnd{Inconsistent: true}, err
		}
		return codec.RuntimeConfig{}, RunEnd{Unavailable: true}, err
	}
	if d.Record == nil {
		return codec.RuntimeConfig{}, RunEnd{Unavailable: true}, fmt.Errorf("domain %d is not registered at height %d", domainID, d.Height)
	}
	rc, err := admitRuntimeConfig(domainID, d.Height, d.Record.RuntimeConfig)
	if err != nil {
		return codec.RuntimeConfig{}, RunEnd{Refused: true}, err
	}
	return rc, RunEnd{}, nil
}

// runOnce starts and supervises one attempt at running sl's worker, to completion. shutdown is
// true when the attempt ended because ctx was done, not because the worker exited on its own.
func (s *Supervisor) runOnce(ctx context.Context, host *workerproc.Host, sl *slot) (end RunEnd, shutdown bool) {
	w := sl.w
	st := sl.st
	limitsOn, uidsOn, _, _ := host.Enforcement()

	// d is the domain record proven at the confirmed height for this
	// start.
	d, err := s.src.Anchors.Domain(w.DomainID)
	rc, end, err := admitDomain(w.DomainID, d, err)
	if err != nil {
		msg := redactEndpointErr(st.rawURL, err)
		if end.Inconsistent {
			fault(st, fmt.Errorf("%w: %s", ErrInconsistent, msg))
		}
		s.mu.Lock()
		sl.lastExit = msg
		s.mu.Unlock()
		return end, false
	}
	st.mu.Lock()
	served := st.maxServedGas
	st.mu.Unlock()

	base := s.policy
	dp := base
	dp.MaxInputGas = max(rc.MaxInputGas, served)
	dp.CPULimit = w.CPULimit
	dp = dp.WithDefaults()
	s.mu.Lock()
	changed := dp.Liveness != sl.policy.Liveness
	sl.policy = dp
	s.mu.Unlock()
	if changed && dp.Liveness > base.Liveness {
		log.Printf("supervisor: domain %d liveness deadline is %s: above the default %s because max_input_gas is %d and cpuLimit is %g", w.DomainID, dp.Liveness, base.Liveness, dp.MaxInputGas, dp.CPULimit)
	}

	bin, ok := s.cfg.WorkerBinaries[d.Record.RuntimeKind]
	if !ok {
		s.mu.Lock()
		sl.lastExit = fmt.Sprintf("no worker binary is registered for runtimeKind %d", d.Record.RuntimeKind)
		s.mu.Unlock()
		return RunEnd{Refused: true}, false
	}

	supEnd, workerEnd, err := workerproc.Socketpair()
	var p *workerproc.Process
	if err == nil {
		m := w.MemoryLimit
		p, err = host.Start(workerproc.Spec{
			Path:   bin,
			Name:   "worker-" + strconv.FormatUint(uint64(w.DomainID), 10),
			UID:    workerUID(w.DomainID),
			Env:    []string{"GOMEMLIMIT=" + strconv.FormatInt(m-m/10, 10)},
			Conn:   workerEnd,
			Limits: workerproc.Limits{MemoryBytes: w.MemoryLimit, CPUs: w.CPULimit},
		})
	}
	if workerEnd != nil {
		workerEnd.Close()
	}
	if err != nil {
		if supEnd != nil {
			supEnd.Close()
		}
		s.mu.Lock()
		sl.lastExit = "start: " + err.Error()
		s.mu.Unlock()
		return RunEnd{StartFailed: true}, false
	}

	started := time.Now()
	st.mu.Lock()
	st.lastFrame = st.clock()
	st.handling = false
	st.progressed = false
	st.mu.Unlock()

	s.mu.Lock()
	sl.state = StateRunning
	sl.pid = p.PID()
	s.mu.Unlock()

	logUID := workerUID(w.DomainID)
	if !uidsOn {
		logUID = os.Getuid()
	}
	log.Printf("supervisor: domain %d worker started: pid %d, uid %d, limits %s", w.DomainID, p.PID(), logUID, onOff(limitsOn))

	// The write error is ignored: a worker that never gets a usable Config exits during its own
	// validation, and its exit status classifies the run.
	wc := s.startConfig(sl, d.Record.GenesisStateRoot)
	_ = ipc.WriteMessage(supEnd, wc)

	serveErr := make(chan error, 1)
	go func() { serveErr <- serve(supEnd, w, s.cfg.ExecutorAddress, s.src, st) }()

	exitCh := make(chan workerproc.Exit, 1)
	go func() { exitCh <- p.Wait() }()

	killReason := ""
	livenessKill := false

	serveErrCh := serveErr // set to nil once its one value has been received
	serveArrived := false

	haltCh := st.halt // set to nil once it fires

	liveness := time.NewTimer(dp.Liveness)
	defer liveness.Stop()

	var exit workerproc.Exit

loop:
	for {
		select {
		case err := <-serveErrCh:
			serveArrived = true
			serveErrCh = nil
			if err != nil && errors.Is(err, ErrMalformed) && killReason == "" {
				log.Printf("supervisor: domain %d %v", w.DomainID, err)
				killReason = "malformed message: " + err.Error()
				_ = p.Signal(syscall.SIGKILL)
			}
			if err != nil && errors.Is(err, ErrInconsistent) && killReason == "" {
				log.Printf("supervisor: domain %d %v", w.DomainID, err)
				killReason = err.Error()
				_ = p.Signal(syscall.SIGKILL)
			}
			if err != nil && errors.Is(err, ErrWithdrawalStore) && killReason == "" {
				log.Printf("supervisor: domain %d %v", w.DomainID, err)
				killReason = err.Error()
				_ = p.Signal(syscall.SIGKILL)
			}
			// A nil error, or one arriving after a kill reason is already set, changes nothing:
			// keep waiting for the exit. Liveness still applies.

		case <-haltCh:
			haltCh = nil
			if killReason == "" {
				st.mu.Lock()
				killReason = st.fault
				st.mu.Unlock()
				_ = p.Signal(syscall.SIGKILL)
			}

		case <-liveness.C:
			left := livenessLeft(st, dp.Liveness)
			if left == 0 {
				if killReason == "" {
					killReason = "liveness timeout"
					livenessKill = true
					_ = p.Signal(syscall.SIGKILL)
				}
				// A kill reason from elsewhere already covers this run; do not reset a timer
				// that has nothing left to wait for.
			} else if killReason == "" {
				liveness.Reset(left)
			}

		case exit = <-exitCh:
			break loop

		case <-ctx.Done():
			_ = p.Signal(syscall.SIGTERM)
			grace := time.NewTimer(dp.StopGrace)
			select {
			case exit = <-exitCh:
				grace.Stop()
			case <-grace.C:
				_ = p.Signal(syscall.SIGKILL)
				exit = <-exitCh
			}
			shutdown = true
			break loop
		}
	}

	// serve always sees EOF here, because no other process the supervisor itself started holds
	// the worker end. A descendant the worker left behind (outside its process group, or on a
	// host with limits off) can still hold it open; bound the wait and force the read closed
	// rather than block Run forever.
	if !serveArrived {
		select {
		case <-serveErr:
		case <-time.After(serveDrainTimeout):
			_ = syscall.Shutdown(int(supEnd.Fd()), syscall.SHUT_RDWR)
			<-serveErr
		}
	}
	supEnd.Close()

	// killReason explains LastExit only when the kill it describes is what actually ended the
	// run: a worker that reaches its own exit (3, 75, ...) in the race against a liveness or
	// malformed-frame SIGKILL is still classified, and reported, by that real exit.
	lastExit := ""
	if killReason != "" && exit.Signal == syscall.SIGKILL {
		lastExit = killReason
	}
	if lastExit == "" {
		lastExit = exitString(exit)
	}

	st.mu.Lock()
	progressed, fault := st.progressed, st.fault
	st.mu.Unlock()

	// A consistency fault halts the domain whatever exit the worker reached.
	if fault != "" {
		lastExit = fault
	}
	s.mu.Lock()
	sl.lastExit = lastExit
	s.mu.Unlock()

	return RunEnd{Exit: exit, Ran: time.Since(started), Progressed: progressed, Inconsistent: fault != "", LivenessKilled: livenessKill && exit.Signal == syscall.SIGKILL}, shutdown
}

// exitString describes how a worker run ended, for LastExit. A killReason that actually landed
// (the process died by SIGKILL), and the "start: ..." text runOnce sets on a start failure,
// override it.
func exitString(e workerproc.Exit) string {
	switch {
	case e.OOMKilled:
		return "memory limit"
	case e.Signal != 0:
		return "signal " + e.Signal.String()
	default:
		return fmt.Sprintf("exit status %d", e.Code)
	}
}

// workerUID is the uid a worker for domainID runs under when the host separates worker uids.
func workerUID(domainID uint32) int {
	return 10000 + int(domainID)
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

// checkIsolation refuses to start workers on a host that does not
// enforce all of limits, uids and netns, or whose delegated cgroup
// cannot hold the workers' pids (pids, from Host.CheckPids), unless
// allow is set. The error wraps ErrConfig and names what is short.
func checkIsolation(limits, uids, netns bool, reason string, pids error, allow bool) error {
	if allow {
		return nil
	}
	if !limits || !uids || !netns {
		return fmt.Errorf("%w: workers would run without full isolation on this host (limits %s, uids %s, netns %s: %s); run the executor as root on Linux with the cgroup v2 memory, cpu and pids controllers delegated and the ability to create network namespaces (CAP_SYS_ADMIN), or set allowUnisolatedWorkers to true", ErrConfig, onOff(limits), onOff(uids), onOff(netns), reason)
	}
	if pids != nil {
		return fmt.Errorf("%w: workers would run without full isolation on this host: %w; raise the cgroup's pids limit (Compose pids_limit, systemd TasksMax) or set allowUnisolatedWorkers to true", ErrConfig, pids)
	}
	return nil
}

// lookupUser and lookupGroup look an id up in the host's account
// database. They are variables so tests can stand in for it.
var (
	lookupUser  = user.LookupId
	lookupGroup = user.LookupGroupId
)

// checkWorkerIDsUnused refuses a worker uid that names an account,
// or a worker gid that names a group, in the host's account
// database: that account would share the worker's identity and own
// its storage tree. A lookup that fails for any other reason than an
// unknown id is refused too, since the id cannot be shown unused.
func checkWorkerIDsUnused(cfg Config) error {
	for i, w := range cfg.Workers {
		id := workerUID(w.DomainID)
		u, err := lookupUser(strconv.Itoa(id))
		if err == nil {
			return fmt.Errorf("%w: workers[%d].domainId %d: worker uid %d is account %q on this host", ErrConfig, i, w.DomainID, id, u.Username)
		}
		if !errors.As(err, new(user.UnknownUserIdError)) {
			return fmt.Errorf("%w: workers[%d].domainId %d: look up worker uid %d: %w", ErrConfig, i, w.DomainID, id, err)
		}
		g, err := lookupGroup(strconv.Itoa(id))
		if err == nil {
			return fmt.Errorf("%w: workers[%d].domainId %d: worker gid %d is group %q on this host", ErrConfig, i, w.DomainID, id, g.Name)
		}
		if !errors.As(err, new(user.UnknownGroupIdError)) {
			return fmt.Errorf("%w: workers[%d].domainId %d: look up worker gid %d: %w", ErrConfig, i, w.DomainID, id, err)
		}
	}
	return nil
}

// checkWorkerAccess runs the uid-separation checks that must hold
// before any worker starts: it runs only when the host separates worker
// uids. The last check refuses a worker uid or gid that the host's
// accounts already use (checkWorkerIDsUnused). Every error wraps
// ErrConfig and names the offending item.
func checkWorkerAccess(cfg Config) error {
	for i, w := range cfg.Workers {
		if w.DomainID > math.MaxInt32-10000 {
			return fmt.Errorf("%w: workers[%d].domainId %d is too large for a worker uid", ErrConfig, i, w.DomainID)
		}
	}

	if err := checkReachable(cfg.StoragePath); err != nil {
		return err
	}
	for _, kind := range slices.Sorted(maps.Keys(cfg.WorkerBinaries)) {
		if err := checkReachable(cfg.WorkerBinaries[kind]); err != nil {
			return err
		}
	}

	if cfg.SubmissionKeySource.Kind == "FILE" {
		if err := checkKeyNotWorkerReadable(cfg); err != nil {
			return err
		}
	}

	return checkWorkerIDsUnused(cfg)
}

// checkReachable rejects path unless every directory a worker uid must traverse to reach it
// grants other-execute. It checks both path as configured, the form a worker's own exec or
// MkdirAll call actually walks, and its filepath.EvalSymlinks resolution, the form its final
// component's real permissions and ownership belong to: a symlink sitting in an unreachable
// directory would otherwise pass by resolving to a reachable target, and then fail for the
// worker at exec or open with no check having caught it first.
func checkReachable(path string) error {
	if err := checkPrefixChain(path); err != nil {
		return err
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrConfig, path, err)
	}
	if resolved != path {
		if err := checkPrefixChain(resolved); err != nil {
			return err
		}
	}
	return nil
}

// checkPrefixChain os.Stats path and every parent directory up to "/", failing at the first
// component that does not grant other-execute.
func checkPrefixChain(path string) error {
	for {
		fi, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("%w: %s: %w", ErrConfig, path, err)
		}
		if fi.Mode().Perm()&0o001 == 0 {
			return fmt.Errorf("%w: %s is not reachable by worker users (no other-execute bit)", ErrConfig, path)
		}
		parent := filepath.Dir(path)
		if parent == path {
			return nil
		}
		path = parent
	}
}

// checkKeyNotWorkerReadable rejects a FILE submission key source that a worker could read
// despite passing LoadKey's mode-only check: one owned by a configured worker uid, and one
// whose path a domain's own PrepareDir call would later hand to that worker by lying inside its
// storage directory. It does not require the key's owner to equal the supervisor's own euid,
// since a legitimate bind mount can present a different owner.
func checkKeyNotWorkerReadable(cfg Config) error {
	path := cfg.SubmissionKeySource.Path
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return fmt.Errorf("%w: submissionKeySource path %q: %w", ErrConfig, path, err)
	}
	// LoadConfig rejects a relative FILE path, but New does not re-validate its cfg; make the
	// containment comparison below robust on its own, since a relative resolved path would
	// never match the always-absolute domainDir it is compared against.
	if !filepath.IsAbs(resolved) {
		abs, err := filepath.Abs(resolved)
		if err != nil {
			return fmt.Errorf("%w: submissionKeySource path %q: %w", ErrConfig, path, err)
		}
		resolved = abs
	}

	fi, err := os.Stat(resolved)
	if err != nil {
		return fmt.Errorf("%w: submissionKeySource path %q: %w", ErrConfig, path, err)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		for _, w := range cfg.Workers {
			if int(st.Uid) == workerUID(w.DomainID) {
				return fmt.Errorf("%w: submissionKeySource path %q is owned by domain %d's worker uid", ErrConfig, path, w.DomainID)
			}
		}
	}

	for _, w := range cfg.Workers {
		domainDir := filepath.Join(cfg.StoragePath, strconv.FormatUint(uint64(w.DomainID), 10))
		resolvedDomainDir, err := filepath.EvalSymlinks(domainDir)
		if err != nil {
			resolvedDomainDir = domainDir // not created yet; compare against the configured path
		}
		if resolved == resolvedDomainDir || strings.HasPrefix(resolved, resolvedDomainDir+string(filepath.Separator)) {
			return fmt.Errorf("%w: submissionKeySource path %q is inside domain %d's storage directory", ErrConfig, path, w.DomainID)
		}
	}

	return nil
}

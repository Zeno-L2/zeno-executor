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
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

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
	RelayError    string                 // set once Settlement has rejected the relay of one withdrawal rejectAlert times in a row; empty otherwise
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
}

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
		slots[i] = &slot{w: w, st: &workerState{maxHeld: heldCap(cfg.MaxPendingBatches), endpoint: redactEndpoint(cfg.ZnndEndpoint), rawURL: cfg.ZnndEndpoint, halt: make(chan struct{}),
			verify: verifyRetry{base: unverifiedRetryInterval, max: unverifiedRetryMax, timeout: unverifiedReadTimeout, delay: unverifiedRetryInterval}}, state: StateStopped}
	}
	s := &Supervisor{cfg: cfg, key: key, src: src, policy: policy.WithDefaults(), slots: slots}
	s.sub = newSubmitter(s)
	return s
}

// Run acquires the executor's single-instance lease, prepares every worker's storage directory
// and, once Sources.Ready reports true, starts one supervision goroutine per configured worker.
// It returns nil without starting a worker if Ready returns false. It returns once ctx is done
// and every worker has stopped. Call it at most once.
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
	limits, uids, reason := host.Enforcement()
	line := fmt.Sprintf("supervisor: enforcement: limits %s, uids %s", onOff(limits), onOff(uids))
	if reason != "" {
		line += ": " + reason
	}
	log.Print(line)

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
		out.Error = s.sub.alertText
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

// supervise runs sl's worker to completion, restarting it under s.policy until ctx ends or the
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

		action, wait, next := s.policy.Next(backoff, end)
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

// admitDomain turns the start-time read of a domain's record into the
// runtimeConfig its worker runs under. On a non-nil error no worker
// starts and the attempt ends with the returned RunEnd: Inconsistent
// for a read error wrapping recovery.ErrHalted, Unavailable for any
// other read error and for a domain not registered at d.Height, and
// Refused for a runtimeConfig codec.DecodeRuntimeConfig rejects or
// whose max_outbox_per_execution this build cannot hand off.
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
	rc, err := codec.DecodeRuntimeConfig(d.Record.RuntimeConfig)
	if err != nil {
		return codec.RuntimeConfig{}, RunEnd{Refused: true}, fmt.Errorf("domain %d runtimeConfig at height %d is refused: %w", domainID, d.Height, err)
	}
	if rc.MaxOutboxPerExecution > codec.MaxOutboxPerExecution {
		return codec.RuntimeConfig{}, RunEnd{Refused: true}, fmt.Errorf("domain %d runtimeConfig at height %d is refused: max_outbox_per_execution %d is above %d; this build bounds a batch's withdrawal hand-off at ipc.MaxHandOffWithdrawals (%d) and does not yet serve a larger max_outbox_per_execution per domain", domainID, d.Height, rc.MaxOutboxPerExecution, codec.MaxOutboxPerExecution, ipc.MaxHandOffWithdrawals)
	}
	return rc, RunEnd{}, nil
}

// runOnce starts and supervises one attempt at running sl's worker, to completion. shutdown is
// true when the attempt ended because ctx was done, not because the worker exited on its own.
func (s *Supervisor) runOnce(ctx context.Context, host *workerproc.Host, sl *slot) (end RunEnd, shutdown bool) {
	w := sl.w
	st := sl.st
	limitsOn, uidsOn, _ := host.Enforcement()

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
	st.runtimeConfig = rc
	st.mu.Unlock()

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

	st.mu.Lock()
	st.lastFrame = time.Now()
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
	wc := s.cfg.workerConfig(w)
	wc.RuntimeConfig = rc
	wc.GenesisStateRoot = d.Record.GenesisStateRoot
	_ = ipc.WriteMessage(supEnd, wc)

	serveErr := make(chan error, 1)
	go func() { serveErr <- serve(supEnd, w, s.cfg.ExecutorAddress, s.src, st) }()

	exitCh := make(chan workerproc.Exit, 1)
	go func() { exitCh <- p.Wait() }()

	started := time.Now()
	killReason := ""

	serveErrCh := serveErr // set to nil once its one value has been received
	serveArrived := false

	haltCh := st.halt // set to nil once it fires

	liveness := time.NewTimer(s.policy.Liveness)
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
			st.mu.Lock()
			since := time.Since(st.lastFrame)
			st.mu.Unlock()
			if since >= s.policy.Liveness {
				if killReason == "" {
					killReason = "liveness timeout"
					_ = p.Signal(syscall.SIGKILL)
				}
				// A kill reason from elsewhere already covers this run; do not reset a timer
				// that has nothing left to wait for.
			} else if killReason == "" {
				liveness.Reset(s.policy.Liveness - since)
			}

		case exit = <-exitCh:
			break loop

		case <-ctx.Done():
			_ = p.Signal(syscall.SIGTERM)
			grace := time.NewTimer(s.policy.StopGrace)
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

	return RunEnd{Exit: exit, Ran: time.Since(started), Progressed: progressed, Inconsistent: fault != ""}, shutdown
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

// checkWorkerAccess runs the uid-separation checks that must hold before any worker starts: it
// runs only when the host separates worker uids. Every error wraps ErrConfig and names the
// offending item.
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

	return nil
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

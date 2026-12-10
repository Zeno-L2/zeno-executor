// Package workerproc starts and supervises one isolated worker process.
// It gives each worker an explicit environment, descriptors 0 to 3
// only, its own session, and, where the host allows it, a dedicated
// uid, cgroup v2 memory, CPU and pids limits, and a network namespace
// of its own with no interface but a loopback that is down.
package workerproc

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// waitDelay bounds how long Wait waits for the stdout/stderr relay goroutines to see EOF
// after the worker itself has exited. Without it, a descendant that inherited the worker's
// stdout or stderr (any child it forked before exiting) can hold those pipes open and block
// Wait forever, which would also stop the post-Wait leftover kill below from ever running.
const waitDelay = time.Second

// Limits caps a worker's resource use. Both fields must be positive when a Host enforces
// limits.
type Limits struct {
	MemoryBytes int64
	CPUs        float64
}

// Spec describes the worker process to start.
type Spec struct {
	Path   string   // worker executable
	Name   string   // cgroup leaf name, "worker-<domainId>"
	UID    int      // used only when the host separates uids
	Env    []string // the complete environment; never inherited
	Conn   *os.File // the worker's channel end; becomes descriptor 3
	Limits Limits
}

// Exit describes how a worker process ended.
type Exit struct {
	Code      int            // -1 when killed by a signal
	Signal    syscall.Signal // 0 unless killed by a signal
	OOMKilled bool           // the worker's cgroup recorded a new oom_kill
}

// Host records what this machine lets workerproc enforce. The zero Host enforces nothing.
type Host struct {
	limits, uids, netns bool
	// reason is "" when all three are on; otherwise why each one that
	// is off is off, joined by "; ".
	reason string
	cgroup string // absolute delegated cgroup dir whose children are worker leaves; "" unless limits
}

// Enforcement reports what h enforces: cgroup v2 memory, CPU and
// pids limits, a uid of its own for each worker, and a new network
// namespace for each worker. reason says why any of them is off.
func (h *Host) Enforcement() (limits, uids, netns bool, reason string) {
	return h.limits, h.uids, h.netns, h.reason
}

// pidsMax is every worker leaf's pids.max. It counts threads too: a
// Go worker runs one thread per P, GOMAXPROCS is the lesser of the
// CPUs it may run on and the greater of 2 and its leaf's cpu.max CPU
// count rounded up, and system calls hold more, so the bound leaves
// room on a large host while capping a worker's whole subtree.
const pidsMax = 1024

// supervisorPids is the room the supervisor's own threads and
// processes need beside its workers' leaves under the delegated
// cgroup root.
const supervisorPids = 256

// CheckPids reports an error when h enforces limits and the
// delegated cgroup root's pids.max is below what workers leaves at
// pidsMax each and the supervisor need. A pids.max of "max", or none
// at all, is no limit. It reads nothing when limits are off.
func (h *Host) CheckPids(workers int) error {
	if !h.limits {
		return nil
	}
	file := filepath.Join(h.cgroup, "pids.max")
	data, err := os.ReadFile(file)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("workerproc: pids: read %s: %w", file, err)
	}
	text := strings.TrimSpace(string(data))
	if text == "max" {
		return nil
	}
	limit, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return fmt.Errorf("workerproc: pids: %s holds %q, not an integer or \"max\"", file, text)
	}
	need := int64(workers)*pidsMax + supervisorPids
	if limit < need {
		return fmt.Errorf("workerproc: pids: %s is %d, below the %d needed: %d per worker for %d workers, plus %d for the supervisor", file, limit, need, pidsMax, workers, supervisorPids)
	}
	return nil
}

// Process is a started worker process.
type Process struct {
	cmd     *exec.Cmd
	leaf    string // cgroup leaf dir; "" when limits are off
	oomBase uint64 // memory.events oom_kill before start
}

// stdioRelay wraps a supervisor output stream so os/exec sees a plain io.Writer, not an
// *os.File. exec.Cmd hands an *os.File child straight through as the child's fd; wrapping it
// forces exec to open an internal pipe and copy through it in a goroutine instead, so the
// worker never holds a descriptor onto the supervisor's own stdout or stderr, such as the
// operator's controlling terminal.
type stdioRelay struct {
	io.Writer
}

// Start launches the worker described by s. The caller closes its own copy of s.Conn after
// Start returns; Start never closes it.
func (h *Host) Start(s Spec) (*Process, error) {
	if s.Conn == nil {
		return nil, fmt.Errorf("workerproc: start: no channel end given")
	}

	env := s.Env
	if env == nil {
		env = []string{}
	}

	cmd := &exec.Cmd{
		Path:        s.Path,
		Args:        []string{s.Path},
		Env:         env,
		Dir:         "/",
		Stdout:      stdioRelay{os.Stdout},
		Stderr:      stdioRelay{os.Stderr},
		ExtraFiles:  []*os.File{s.Conn},
		SysProcAttr: &syscall.SysProcAttr{Setsid: true},
		WaitDelay:   waitDelay,
	}

	p := &Process{}
	release, err := h.configure(cmd, s, p)
	if err != nil {
		return nil, err
	}

	startErr := cmd.Start()
	release()
	if startErr != nil {
		return nil, fmt.Errorf("workerproc: start: %w", startErr)
	}

	p.cmd = cmd
	return p, nil
}

// PID returns the worker's process ID.
func (p *Process) PID() int {
	return p.cmd.Process.Pid
}

// Signal sends sig to the worker.
func (p *Process) Signal(sig os.Signal) error {
	return p.cmd.Process.Signal(sig)
}

// Wait blocks until the worker exits and reports how it ended. Call it exactly once.
//
// The worker's exit alone does not make Wait return: cmd.Wait also waits for the
// stdout/stderr relay goroutines to see EOF, which needs every holder of those pipes'
// write ends to close them, including a child the worker forked and left running.
// WaitDelay bounds that wait to waitDelay, so Wait returns promptly regardless.
//
// Afterward, Wait kills any descendant the worker leaves behind: Setsid makes the worker its
// own session and process group leader, so a plain SIGKILL to its pid never reaches a child
// it moved out of that group. On Linux with limits on, it instead kills the whole cgroup
// leaf, which catches a descendant even if it also left the process group.
func (p *Process) Wait() Exit {
	_ = p.cmd.Wait()

	exit := Exit{Code: p.cmd.ProcessState.ExitCode()}
	if ws, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		exit.Code = -1
		exit.Signal = ws.Signal()
	}
	exit.OOMKilled = p.oomKilled()

	if !p.killLeafCgroup() {
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
	}

	return exit
}

// Socketpair creates a private AF_UNIX, SOCK_STREAM pair for a supervisor-worker channel.
// Both descriptors are marked close-on-exec and left blocking.
func Socketpair() (supervisorEnd, workerEnd *os.File, err error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()

	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("workerproc: socketpair: %w", err)
	}
	syscall.CloseOnExec(fds[0])
	syscall.CloseOnExec(fds[1])

	return os.NewFile(uintptr(fds[0]), "workerproc-supervisor"), os.NewFile(uintptr(fds[1]), "workerproc-worker"), nil
}

// SealInheritedFDs marks every open descriptor at or above 3 close-on-exec, so only
// descriptors an exec.Cmd explicitly passes reach a child.
func SealInheritedFDs() error {
	dir, err := os.Open(fdDir)
	if err != nil {
		return fmt.Errorf("workerproc: seal inherited descriptors: %w", err)
	}
	defer dir.Close()

	// Names only: a stat of each entry would hit the listing's own descriptor, which
	// is already closed on some hosts.
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return fmt.Errorf("workerproc: seal inherited descriptors: %w", err)
	}

	for _, name := range names {
		fd, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		if fd >= 3 {
			syscall.CloseOnExec(fd)
		}
	}

	return nil
}

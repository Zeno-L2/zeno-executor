//go:build linux

// The dumpable flag exists on Linux only; SetNonDumpable is a no-op
// elsewhere, so this test has nothing to observe off Linux.

package supervisor

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
)

func TestLoadSignerTurnsNonDumpableBeforeReadingTheKey(t *testing.T) {
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, syscall.PR_SET_DUMPABLE, 1, 0); errno != 0 {
		t.Fatalf("PR_SET_DUMPABLE: %v", errno)
	}

	_, err := LoadSigner(KeySource{Kind: "FILE", Path: filepath.Join(t.TempDir(), "missing")}, types.Address{0x01})
	if !errors.Is(err, ErrConfig) {
		t.Fatalf("LoadSigner: err = %v, want ErrConfig", err)
	}

	dumpable, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, syscall.PR_GET_DUMPABLE, 0, 0)
	if errno != 0 {
		t.Fatalf("PR_GET_DUMPABLE: %v", errno)
	}
	if dumpable != 0 {
		t.Fatalf("PR_GET_DUMPABLE: got %d, want 0", dumpable)
	}
}

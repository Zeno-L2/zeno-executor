//go:build linux

// The delegated cgroup's pids.max exists on Linux only, and writing it
// needs root with cgroup v2 delegated, so the test skips elsewhere.

package supervisor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Zeno-L2/zeno-executor/internal/workerproc"
)

// delegatedPidsFile returns the pids.max of the cgroup the supervisor
// delegates from, skipping the test unless this host isolates workers
// and exposes that file.
func delegatedPidsFile(t *testing.T) string {
	t.Helper()
	limits, uids, netns, reason := workerproc.NewHost().Enforcement()
	if !limits || !uids || !netns {
		t.Skipf("host does not isolate workers: %s", reason)
	}
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatalf("ReadFile /proc/self/cgroup: %v", err)
	}
	p := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(string(data)), "0::"), "/supervisor")
	file := filepath.Join("/sys/fs/cgroup", p, "pids.max")
	if _, err := os.Stat(file); err != nil {
		t.Skipf("delegated cgroup has no pids.max: %v", err)
	}
	return file
}

func TestRunChecksTheDelegatedPidsLimit(t *testing.T) {
	file := delegatedPidsFile(t)
	orig, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("ReadFile %s: %v", file, err)
	}
	if err := os.WriteFile(file, orig, 0o644); err != nil {
		t.Skipf("write %s: %v", file, err)
	}
	t.Cleanup(func() {
		if err := os.WriteFile(file, orig, 0o644); err != nil {
			t.Errorf("restore %s: %v", file, err)
		}
	})

	tests := []struct {
		name    string
		limit   string
		workers int
		allow   bool
		refused bool
	}{
		{"max", "max", 1, false, false},
		{"exactly the need", "1280", 1, false, false},
		{"one below the need", "1279", 1, false, true},
		{"low and finite", "100", 1, false, true},
		{"low and finite with the opt-in", "100", 1, true, false},
		{"two workers, exactly the need", "2304", 2, false, false},
		{"two workers, below the need", "1280", 2, false, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(file, []byte(tc.limit), 0o644); err != nil {
				t.Skipf("write %s: %v", file, err)
			}
			storage := openTempDir(t)
			var workers []WorkerConfig
			for id := uint32(1); id <= uint32(tc.workers); id++ {
				workers = append(workers, workerConfig(id, 1<<30, 1))
			}
			cfg := supervisorConfig(storage, workers...)
			cfg.AllowUnisolatedWorkers = tc.allow
			sup := New(cfg, nil, Sources{Ready: func(context.Context) bool { return false }}, shrunkPolicy)

			err := sup.Run(context.Background())
			if !tc.refused {
				if err != nil {
					t.Fatalf("Run: %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "pids.max is "+tc.limit) {
				t.Fatalf("Run: err = %v, want ErrConfig naming pids.max %s", err, tc.limit)
			}
			if _, err := os.Stat(filepath.Join(storage, "1")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("stat domain directory: err = %v, want it not to exist", err)
			}
		})
	}
}

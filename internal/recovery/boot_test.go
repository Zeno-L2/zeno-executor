package recovery

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// buildTree commits every height 1..n one at a time on the salt-0 chain and closes the store,
// leaving a tree a Boot can load.
func buildTree(t *testing.T, depth, n uint64) Config {
	t.Helper()
	cfg := testConfig(t, depth)
	c := newCommitter(t, cfg, 0)
	c.commitEach(1, 1, n)
	c.store.Close()
	return cfg
}

func mustBoot(t *testing.T, cfg Config) Ready {
	t.Helper()
	rdy, err := Boot(cfg)
	if err != nil {
		t.Fatalf("Boot: %v", err)
	}
	t.Cleanup(func() { rdy.Store.Close() })
	return rdy
}

func mustHalt(t *testing.T, cfg Config) error {
	t.Helper()
	rdy, err := Boot(cfg)
	if err == nil {
		rdy.Store.Close()
		t.Fatalf("Boot succeeded, want ErrHalted")
	}
	if !errors.Is(err, ErrHalted) {
		t.Fatalf("Boot error = %v, want one wrapping ErrHalted", err)
	}
	return err
}

// haltNaming boots cfg, expects a halt, and fails unless its text holds
// every part.
func haltNaming(t *testing.T, cfg Config, parts ...string) error {
	t.Helper()
	err := mustHalt(t, cfg)
	for _, p := range parts {
		if !strings.Contains(err.Error(), p) {
			t.Fatalf("halt %q does not name %q", err, p)
		}
	}
	return err
}

func mustBeUnavailable(t *testing.T, cfg Config) error {
	t.Helper()
	rdy, err := Boot(cfg)
	if err == nil {
		rdy.Store.Close()
		t.Fatalf("Boot succeeded, want ErrSourceUnavailable")
	}
	if !errors.Is(err, ErrSourceUnavailable) {
		t.Fatalf("Boot error = %v, want one wrapping ErrSourceUnavailable", err)
	}
	if errors.Is(err, ErrHalted) {
		t.Fatalf("Boot error = %v, wraps ErrHalted", err)
	}
	return err
}

func storeRoot(t *testing.T, s *state.Store) types.Hash {
	t.Helper()
	r, err := s.Root()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// writeSnapshotAt hand-writes a snapshot whose embedded position is pos and whose leaf set is
// the single leaf named by leaf, the way a crash orphan or a substituted file looks on disk.
func writeSnapshotAt(t *testing.T, cfg Config, pos Position, leaf uint64, stf types.Hash) string {
	t.Helper()
	s := state.OpenEmpty()
	defer s.Close()
	if _, err := s.Apply([]domain.StateDiffEntry{{Path: leafPath(leaf), Value: []byte("other")}}); err != nil {
		t.Fatal(err)
	}
	meta, err := json.Marshal(pos)
	if err != nil {
		t.Fatal(err)
	}
	name, err := s.SaveSnapshot(cfg.Layout.Snapshots, state.SnapshotHeader{InputSeq: pos.LastInputSeq, STFSpecHash: stf, Meta: meta})
	if err != nil {
		t.Fatal(err)
	}
	return name
}

func TestBootFresh(t *testing.T) {
	cfg := testConfig(t, 4)
	cfg.Domain = fakeDomain{genesis: domain.StateInit{
		Paths:  []domain.Path{leafPath(1), leafPath(2)},
		Values: [][]byte{[]byte("a"), []byte("b")},
	}}
	rdy := mustBoot(t, cfg)

	if !rdy.Fresh || rdy.Position != (Position{}) || rdy.HaveAnchor || rdy.VerifyAnchor {
		t.Fatalf("Ready = %+v, want fresh, zero position, no anchor", rdy)
	}
	want := state.OpenEmpty()
	defer want.Close()
	if _, err := want.Apply([]domain.StateDiffEntry{{Path: leafPath(1), Value: []byte("a")}, {Path: leafPath(2), Value: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	if storeRoot(t, rdy.Store) != storeRoot(t, want) {
		t.Fatalf("genesis leaves did not land in the store")
	}

	t.Run("mismatched StateInit", func(t *testing.T) {
		bad := testConfig(t, 4)
		bad.Domain = fakeDomain{genesis: domain.StateInit{Paths: []domain.Path{leafPath(1)}}}
		if rdy, err := Boot(bad); err == nil {
			rdy.Store.Close()
			t.Fatalf("Boot accepted a StateInit with unequal Paths and Values")
		}
	})
}

func TestGenesisRoot(t *testing.T) {
	t.Run("empty genesis", func(t *testing.T) {
		got, err := GenesisRoot(fakeDomain{})
		if err != nil || got != (types.Hash{}) {
			t.Fatalf("GenesisRoot = %v, %v, want the zero hash", got, err)
		}
	})

	t.Run("seeded genesis", func(t *testing.T) {
		got, err := GenesisRoot(fakeDomain{genesis: domain.StateInit{
			Paths:  []domain.Path{leafPath(1), leafPath(2)},
			Values: [][]byte{[]byte("a"), []byte("b")},
		}})
		if err != nil {
			t.Fatal(err)
		}
		want := state.OpenEmpty()
		defer want.Close()
		if _, err := want.Apply([]domain.StateDiffEntry{{Path: leafPath(1), Value: []byte("a")}, {Path: leafPath(2), Value: []byte("b")}}); err != nil {
			t.Fatal(err)
		}
		if got != storeRoot(t, want) {
			t.Fatalf("GenesisRoot = %v, want the root of the store with the leaves applied", got)
		}
	})

	t.Run("mismatched StateInit", func(t *testing.T) {
		if _, err := GenesisRoot(fakeDomain{genesis: domain.StateInit{Paths: []domain.Path{leafPath(1)}}}); err == nil {
			t.Fatalf("GenesisRoot accepted a StateInit with unequal Paths and Values")
		}
	})
}

func TestBootAfterCommit(t *testing.T) {
	cfg := buildTree(t, 4, 3)
	cfg.Momenta = newChainSource(6, 0)
	want, _, _ := ReadCursor(cfg.Layout)

	rdy := mustBoot(t, cfg)
	if rdy.Fresh || rdy.Position != want {
		t.Fatalf("Position = %+v (fresh %v), want %+v", rdy.Position, rdy.Fresh, want)
	}
	if storeRoot(t, rdy.Store) != want.PostStateRoot {
		t.Fatalf("loaded store root differs from the cursor's postStateRoot")
	}
}

// TestBootDropsWritesAfterTheLastCommit pins that a boot restores the
// store from the cursor's snapshot alone: a write applied after the
// last commit is gone, and the runtime re-derives it from the ledger
// above the cursor.
func TestBootDropsWritesAfterTheLastCommit(t *testing.T) {
	cfg := testConfig(t, 4)
	c := newCommitter(t, cfg, 0)
	c.commitEach(1, 1, 3)
	want, _, _ := ReadCursor(cfg.Layout)
	ahead, err := c.store.Apply([]domain.StateDiffEntry{{Path: leafPath(99), Value: []byte("uncommitted")}})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if ahead == want.PostStateRoot {
		t.Fatal("the write after the last commit left the root unchanged")
	}
	cfg.Momenta = newChainSource(6, 0)

	rdy := mustBoot(t, cfg)
	if rdy.Fresh || rdy.Position != want {
		t.Fatalf("Position = %+v (fresh %v), want %+v", rdy.Position, rdy.Fresh, want)
	}
	if storeRoot(t, rdy.Store) != want.PostStateRoot {
		t.Fatal("the booted store holds a write applied after the last commit")
	}
}

// TestBootAcceptsZeroRootAtNonzeroSeq pins that a domain whose state is still empty, so its root
// is the zero hash, boots from its own cursor at a non-zero input sequence.
func TestBootAcceptsZeroRootAtNonzeroSeq(t *testing.T) {
	cfg := testConfig(t, 4)
	c := newCommitter(t, cfg, 0)
	pos := Position{MomentumHeight: 1, MomentumHash: canonHash(1, 0), LastInputSeq: 3, NextBatchID: 2, NextOrdinal: 4}
	if err := Commit(cfg, c.store, pos, nil, c.ring(1, 1)); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	c.store.Close()
	cfg.Momenta = newChainSource(6, 0)

	rdy := mustBoot(t, cfg)
	if rdy.Fresh || rdy.Position != pos {
		t.Fatalf("Position = %+v (fresh %v), want %+v", rdy.Position, rdy.Fresh, pos)
	}
}

func TestBootRejectsAnotherIdentity(t *testing.T) {
	for name, mutate := range map[string]func(*Config){
		"executorId": func(c *Config) { c.ExecutorID = "someone-else" },
		"domainId":   func(c *Config) { c.DomainID++ },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := buildTree(t, 4, 2)
			cfg.Momenta = newChainSource(6, 0)
			mustBoot(t, cfg)
			created, err := os.ReadFile(cfg.Layout.Meta)
			if err != nil {
				t.Fatal(err)
			}
			seeded := []byte(fmt.Sprintf(`{"executorId":%q,"domainId":%d,"stateFormat":"smt-v2"}`, cfg.ExecutorID, cfg.DomainID))
			if bytes.Equal(created, seeded) {
				t.Fatalf("seeded meta.json %q matches what boot writes; the write-once check would prove nothing", seeded)
			}
			if err := os.WriteFile(cfg.Layout.Meta, seeded, 0o600); err != nil {
				t.Fatal(err)
			}
			mustBoot(t, cfg)
			if again, err := os.ReadFile(cfg.Layout.Meta); err != nil || !bytes.Equal(again, seeded) {
				t.Fatalf("meta.json rewritten on a matching boot: %q, then %q (%v)", seeded, again, err)
			}
			mutate(&cfg)
			if err := mustHalt(t, cfg); !strings.Contains(err.Error(), "storage tree belongs to") {
				t.Fatalf("Boot error = %v, want the identity refusal", err)
			}
		})
	}
}

// An earlier build's runtimeConfig key in meta.json is ignored: a boot
// under any runtimeConfig succeeds and leaves the file as it was.
func TestBootIgnoresAMetaRuntimeConfig(t *testing.T) {
	cfg := buildTree(t, 4, 2)
	cfg.Momenta = newChainSource(6, 0)
	mustBoot(t, cfg)
	raised := codec.Phase1RuntimeConfig()
	raised.MaxCallPayload = 8193
	seeded := []byte(fmt.Sprintf(`{"executorId":%q,"domainId":%d,"runtimeConfig":%q,"stateFormat":"smt-v2"}`, cfg.ExecutorID, cfg.DomainID, hex.EncodeToString(raised.Encode())))
	if err := os.WriteFile(cfg.Layout.Meta, seeded, 0o600); err != nil {
		t.Fatal(err)
	}
	mustBoot(t, cfg)
	if got, err := os.ReadFile(cfg.Layout.Meta); err != nil || !bytes.Equal(got, seeded) {
		t.Fatalf("meta.json = %q (%v), want it unchanged: %q", got, err, seeded)
	}
}

func TestBootRefusesATreeBeforeSMTv2(t *testing.T) {
	for name, tc := range map[string]struct {
		format string
		want   []string
	}{
		"no state format": {"", []string{"records no state format", "smt-v2"}},
		"smt-v1":          {`,"stateFormat":"smt-v1"`, []string{`state format "smt-v1"`, `"smt-v2"`}},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := buildTree(t, 4, 2)
			cfg.Momenta = newChainSource(6, 0)
			mustBoot(t, cfg)
			seeded := []byte(fmt.Sprintf(`{"executorId":%q,"domainId":%d%s}`, cfg.ExecutorID, cfg.DomainID, tc.format))
			if err := os.WriteFile(cfg.Layout.Meta, seeded, 0o600); err != nil {
				t.Fatal(err)
			}
			err := mustHalt(t, cfg)
			for _, w := range append(tc.want, cfg.Layout.Root) {
				if !strings.Contains(err.Error(), w) {
					t.Fatalf("Boot error = %v, want it to contain %q", err, w)
				}
			}
		})
	}
}

func TestBootWritesOnlyTheStorageIdentity(t *testing.T) {
	cfg := buildTree(t, 4, 2)
	cfg.Momenta = newChainSource(6, 0)
	mustBoot(t, cfg)
	raw, err := os.ReadFile(cfg.Layout.Meta)
	if err != nil {
		t.Fatal(err)
	}
	var keys map[string]any
	if err := json.Unmarshal(raw, &keys); err != nil {
		t.Fatalf("meta.json %q: %v", raw, err)
	}
	want := map[string]any{"domainId": float64(cfg.DomainID), "executorId": cfg.ExecutorID, "stateFormat": "smt-v2"}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("meta.json holds %v, want exactly %v", keys, want)
	}
}

func TestBootRejectsMalformedCursor(t *testing.T) {
	allZero, err := json.Marshal(Position{})
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"null":            "null",
		"empty object":    "{}",
		"all zero fields": string(allZero),
	} {
		t.Run(name, func(t *testing.T) {
			cfg := buildTree(t, 4, 3)
			cfg.Momenta = newChainSource(6, 0)

			batchesBefore, err := listRecords(cfg.Layout)
			if err != nil {
				t.Fatal(err)
			}
			snapsBefore := snapshotHeights(t, cfg.Layout)
			windowBefore := windowHeights(t, cfg.Layout)

			if err := os.WriteFile(cfg.Layout.Cursor, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}

			err = mustHalt(t, cfg)
			if !strings.Contains(err.Error(), "cursor") {
				t.Fatalf("error %q does not name the cursor", err)
			}

			batchesAfter, err := listRecords(cfg.Layout)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(batchesBefore, batchesAfter) {
				t.Fatalf("batch records changed: %v -> %v", batchesBefore, batchesAfter)
			}
			if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, snapsBefore) {
				t.Fatalf("ListSnapshots changed: %v -> %v", snapsBefore, got)
			}
			if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, windowBefore) {
				t.Fatalf("ReadMomentumWindow changed: %v -> %v", windowBefore, got)
			}
		})
	}
}

func TestBootSnapshotSubstitution(t *testing.T) {
	t.Run("corrupted file", func(t *testing.T) {
		cfg := buildTree(t, 4, 3)
		cfg.Momenta = newChainSource(6, 0)
		snaps, _ := listPositioned(cfg.Layout)
		file := filepath.Join(cfg.Layout.Snapshots, snaps[len(snaps)-1].info.Name+snapExt)
		body, _ := os.ReadFile(file)
		body[len(body)-1] ^= 0xFF
		if err := os.WriteFile(file, body, 0o644); err != nil {
			t.Fatal(err)
		}
		haltNaming(t, cfg, "could not be loaded")
	})

	t.Run("valid file with another leaf set", func(t *testing.T) {
		cfg := buildTree(t, 4, 3)
		cfg.Momenta = newChainSource(6, 0)
		pos, _, _ := ReadCursor(cfg.Layout)
		snaps, _ := listPositioned(cfg.Layout)
		if err := os.Remove(filepath.Join(cfg.Layout.Snapshots, snaps[len(snaps)-1].info.Name+snapExt)); err != nil {
			t.Fatal(err)
		}
		writeSnapshotAt(t, cfg, pos, 0x99, testSTF)
		err := mustHalt(t, cfg)
		if !strings.Contains(err.Error(), "rooted differently") {
			t.Fatalf("error %q does not name the root mismatch", err)
		}
	})

	t.Run("snapshot tagged for another stfSpecHash", func(t *testing.T) {
		cfg := buildTree(t, 4, 3)
		cfg.Momenta = newChainSource(6, 0)
		cfg.STFSpecHash = types.Hash{0xBB}
		err := mustHalt(t, cfg)
		if !strings.Contains(err.Error(), "stfSpecHash") {
			t.Fatalf("error %q does not name the stfSpecHash tag", err)
		}
	})
}

func TestReconcileBranches(t *testing.T) {
	rootA, rootB := types.Hash{0xA1}, types.Hash{0xB2}

	t.Run("no anchor", func(t *testing.T) {
		cfg := testConfig(t, 4)
		verify, err := Reconcile(cfg, Anchor{}, false, Position{LastInputSeq: 3}, false)
		if err != nil || verify {
			t.Fatalf("= %v, %v", verify, err)
		}
	})

	t.Run("fresh position with an anchor at index 0 is local-absent", func(t *testing.T) {
		cfg := testConfig(t, 4)
		verify, err := Reconcile(cfg, Anchor{LastInputSeq: 0, PostStateRoot: rootA}, true, Position{}, true)
		if err != nil || !verify {
			t.Fatalf("= %v, %v; want verify without comparing roots", verify, err)
		}
	})

	t.Run("anchor at the local position", func(t *testing.T) {
		cfg := testConfig(t, 4)
		pos := Position{LastInputSeq: 3, PostStateRoot: rootA}
		if verify, err := Reconcile(cfg, Anchor{LastInputSeq: 3, PostStateRoot: rootA}, true, pos, false); err != nil || verify {
			t.Fatalf("matching = %v, %v", verify, err)
		}
		if _, err := Reconcile(cfg, Anchor{LastInputSeq: 3, PostStateRoot: rootB}, true, pos, false); !errors.Is(err, ErrHalted) {
			t.Fatalf("differing root = %v, want ErrHalted", err)
		}
	})

	t.Run("anchor above the local position", func(t *testing.T) {
		cfg := testConfig(t, 4)
		verify, err := Reconcile(cfg, Anchor{LastInputSeq: 9, PostStateRoot: rootB}, true, Position{LastInputSeq: 3, PostStateRoot: rootA}, false)
		if err != nil || !verify {
			t.Fatalf("= %v, %v", verify, err)
		}
	})

	t.Run("anchor below the local position", func(t *testing.T) {
		pos := Position{LastInputSeq: 20, PostStateRoot: rootB}
		setup := func(t *testing.T) (Config, BatchRecord) {
			cfg := testConfig(t, 4)
			rec := BatchRecord{BatchID: 1, Status: StatusBuilt, FirstInputSeq: 4, LastInputSeq: 9, DAHash: bundleFor(t, cfg, 6, rootA)}
			for _, r := range []BatchRecord{
				{BatchID: 0, Status: StatusBuilt, FirstInputSeq: 0, LastInputSeq: 3},
				rec,
				{BatchID: 2, Status: StatusBuilt, FirstInputSeq: 12, LastInputSeq: 20},
			} {
				if err := writeJSON(batchPath(cfg.Layout, r.BatchID), r, readFileMode); err != nil {
					t.Fatal(err)
				}
			}
			return cfg, rec
		}

		t.Run("strictly inside a record, matching root", func(t *testing.T) {
			cfg, _ := setup(t)
			if verify, err := Reconcile(cfg, Anchor{LastInputSeq: 6, PostStateRoot: rootA}, true, pos, false); err != nil || verify {
				t.Fatalf("= %v, %v", verify, err)
			}
		})
		t.Run("strictly inside a record, differing root", func(t *testing.T) {
			cfg, _ := setup(t)
			if _, err := Reconcile(cfg, Anchor{LastInputSeq: 6, PostStateRoot: rootB}, true, pos, false); !errors.Is(err, ErrHalted) {
				t.Fatalf("= %v, want ErrHalted", err)
			}
		})
		t.Run("between two records' ranges", func(t *testing.T) {
			cfg, _ := setup(t)
			if _, err := Reconcile(cfg, Anchor{LastInputSeq: 10, PostStateRoot: rootA}, true, pos, false); !errors.Is(err, ErrHalted) {
				t.Fatalf("= %v, want ErrHalted", err)
			}
		})
		writeMark := func(t *testing.T, cfg Config, below uint64) {
			t.Helper()
			if err := writeJSON(cfg.Layout.Pruned, pruneMark{BelowInputSeq: below}, privateFileMode); err != nil {
				t.Fatal(err)
			}
		}
		t.Run("no record below the prune mark is accepted", func(t *testing.T) {
			cfg, _ := setup(t)
			if err := os.Remove(batchPath(cfg.Layout, 0)); err != nil {
				t.Fatal(err)
			}
			writeMark(t, cfg, 4)
			if verify, err := Reconcile(cfg, Anchor{LastInputSeq: 3, PostStateRoot: rootB}, true, pos, false); err != nil || verify {
				t.Fatalf("= %v, %v", verify, err)
			}
		})
		t.Run("between two records' ranges below the prune mark is accepted", func(t *testing.T) {
			cfg, _ := setup(t)
			writeMark(t, cfg, 11)
			if verify, err := Reconcile(cfg, Anchor{LastInputSeq: 10, PostStateRoot: rootA}, true, pos, false); err != nil || verify {
				t.Fatalf("= %v, %v", verify, err)
			}
		})
		t.Run("no record at the prune mark halts", func(t *testing.T) {
			cfg, _ := setup(t)
			writeMark(t, cfg, 10)
			if _, err := Reconcile(cfg, Anchor{LastInputSeq: 10, PostStateRoot: rootA}, true, pos, false); !errors.Is(err, ErrHalted) {
				t.Fatalf("= %v, want ErrHalted", err)
			}
		})
		t.Run("a record below the prune mark is still checked", func(t *testing.T) {
			cfg, _ := setup(t)
			writeMark(t, cfg, 12)
			if _, err := Reconcile(cfg, Anchor{LastInputSeq: 6, PostStateRoot: rootB}, true, pos, false); !errors.Is(err, ErrHalted) {
				t.Fatalf("= %v, want ErrHalted", err)
			}
		})
		t.Run("containing record's bundle unreadable", func(t *testing.T) {
			if os.Geteuid() == 0 {
				t.Skip("file modes do not restrict the root user")
			}
			cfg, rec := setup(t)
			file := cfg.Bundles.path(rec.DAHash)
			if err := os.Chmod(file, 0o000); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Chmod(file, 0o644) })
			_, err := Reconcile(cfg, Anchor{LastInputSeq: 6, PostStateRoot: rootA}, true, pos, false)
			if !errors.Is(err, ErrBundleRead) || errors.Is(err, ErrHalted) {
				t.Fatalf("= %v, want ErrBundleRead and not ErrHalted", err)
			}
			if err := os.Chmod(file, 0o644); err != nil {
				t.Fatal(err)
			}
			if verify, err := Reconcile(cfg, Anchor{LastInputSeq: 6, PostStateRoot: rootA}, true, pos, false); err != nil || verify {
				t.Fatalf("after the bundle is readable = %v, %v", verify, err)
			}
		})
		t.Run("containing record's bundle corrupted", func(t *testing.T) {
			cfg, rec := setup(t)
			if err := os.WriteFile(cfg.Bundles.path(rec.DAHash), []byte("not the bundle"), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := Reconcile(cfg, Anchor{LastInputSeq: 6, PostStateRoot: rootA}, true, pos, false)
			if !errors.Is(err, ErrHalted) || errors.Is(err, ErrBundleRead) {
				t.Fatalf("= %v, want ErrHalted and not ErrBundleRead", err)
			}
		})
		t.Run("containing record's bundle does not decode", func(t *testing.T) {
			cfg, rec := setup(t)
			junk := []byte("hash-correct bytes that are not a bundle")
			var h types.Hash
			copy(h[:], crypto.Hash(junk))
			if err := cfg.Bundles.Put(h, junk); err != nil {
				t.Fatal(err)
			}
			rec.DAHash = h
			if err := writeJSON(batchPath(cfg.Layout, rec.BatchID), rec, readFileMode); err != nil {
				t.Fatal(err)
			}
			_, err := Reconcile(cfg, Anchor{LastInputSeq: 6, PostStateRoot: rootA}, true, pos, false)
			if !errors.Is(err, ErrHalted) || errors.Is(err, ErrBundleRead) {
				t.Fatalf("= %v, want ErrHalted and not ErrBundleRead", err)
			}
		})
		t.Run("containing record's bundle deleted", func(t *testing.T) {
			cfg, rec := setup(t)
			if err := os.Remove(cfg.Bundles.path(rec.DAHash)); err != nil {
				t.Fatal(err)
			}
			if _, err := Reconcile(cfg, Anchor{LastInputSeq: 6, PostStateRoot: rootA}, true, pos, false); !errors.Is(err, ErrHalted) {
				t.Fatalf("= %v, want ErrHalted", err)
			}
		})
	})
}

func TestBootBundleStatFailureIsNotAHalt(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("directory modes do not restrict the root user")
	}
	cfg := buildTree(t, 4, 2)
	cfg.Momenta = newChainSource(6, 0)
	if err := os.Chmod(cfg.Layout.Bundles, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(cfg.Layout.Bundles, 0o755) })

	rdy, err := Boot(cfg)
	if err == nil {
		rdy.Store.Close()
		t.Fatal("Boot succeeded over an unreadable bundles directory")
	}
	if !errors.Is(err, ErrBundleRead) || errors.Is(err, ErrHalted) || errors.Is(err, ErrSourceUnavailable) {
		t.Fatalf("Boot error = %v, want ErrBundleRead alone", err)
	}

	if err := os.Chmod(cfg.Layout.Bundles, 0o755); err != nil {
		t.Fatal(err)
	}
	mustBoot(t, cfg)
}

// TestBootSyncsWhatAFailedSyncLeft fails the sync of the domain directory
// that follows the cursor of a rollback, or pruned.json. The next boot
// must not remove what that file replaced before the directory is synced.
func TestBootSyncsWhatAFailedSyncLeft(t *testing.T) {
	saved := syncDir
	t.Cleanup(func() { syncDir = saved })
	// next boots once more, and fails when gone is true at a sync that
	// comes before the first one of the domain directory.
	next := func(t *testing.T, cfg Config, gone func() bool) {
		t.Helper()
		synced := false
		syncDir = func(dir string) error {
			synced = synced || dir == cfg.Layout.Root
			if !synced && gone() {
				t.Errorf("%s is synced and the old state is gone, but the domain directory is not synced", filepath.Base(dir))
			}
			return saved(dir)
		}
		mustBoot(t, cfg).Store.Close()
		syncDir = saved
		if !synced || !gone() {
			t.Fatalf("setup: domain directory synced %v, old state gone %v", synced, gone())
		}
	}

	t.Run("cursor", func(t *testing.T) {
		cfg := buildTree(t, 4, 8)
		cfg.Momenta = newChainSource(12, 0)
		mustBoot(t, cfg).Store.Close()
		src := newChainSource(12, 0)
		src.rewrite(6, 1)
		cfg.Momenta = src
		cfg.RollbackReorg = []types.Hash{canonHash(8, 0)}
		syncDir = func(dir string) error {
			if cur, _, err := ReadCursor(cfg.Layout); err == nil && cur.MomentumHeight < 8 && dir == cfg.Layout.Root {
				return &os.PathError{Op: "sync", Path: dir, Err: syscall.EIO}
			}
			return saved(dir)
		}
		if _, err := Boot(cfg); !errors.Is(err, syscall.EIO) || errors.Is(err, ErrHalted) {
			t.Fatalf("Boot = %v, want the disk's error and no halt", err)
		}
		next(t, cfg, func() bool { return !slices.Contains(snapshotHeights(t, cfg.Layout), 8) })
	})
	t.Run("pruned.json", func(t *testing.T) {
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(12, 0)
		mustBoot(t, cfg).Store.Close()
		cur, _, err := ReadCursor(cfg.Layout)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Anchors = &fakeAnchors{have: true, anchor: Anchor{PostStateRoot: cur.PostStateRoot, LastInputSeq: cur.LastInputSeq}}
		before := len(recordIDs(t, cfg.Layout))
		syncDir = func(dir string) error {
			if _, err := os.Lstat(cfg.Layout.Pruned); err == nil && dir == cfg.Layout.Root {
				return &os.PathError{Op: "sync", Path: dir, Err: syscall.ENOSPC}
			}
			return saved(dir)
		}
		mustBoot(t, cfg).Store.Close()
		if n := len(recordIDs(t, cfg.Layout)); n != before {
			t.Fatalf("setup: %d of %d records left", n, before)
		}
		next(t, cfg, func() bool { return len(recordIDs(t, cfg.Layout)) < before })
	})
}

// TestBootDiskFailureIsNotAHalt boots what a commit that stopped before
// its cursor left, and fails one directory sync after the other. A full or
// failing disk ends the boot, and the next one goes on from there.
func TestBootDiskFailureIsNotAHalt(t *testing.T) {
	saved := syncDir
	t.Cleanup(func() { syncDir = saved })
	interrupted := func(t *testing.T) (Config, Position) {
		cfg := buildTree(t, 4, 3)
		cfg.Momenta = newChainSource(9, 0)
		want, _, err := ReadCursor(cfg.Layout)
		if err != nil {
			t.Fatal(err)
		}
		writeSnapshotAt(t, cfg, Position{LastInputSeq: 5, MomentumHeight: 5, NextBatchID: 4}, 0x55, testSTF)
		var w []MomentumRef
		for h := uint64(1); h <= 5; h++ {
			w = append(w, MomentumRef{Height: h, Hash: canonHash(h, 0)})
		}
		if err := writeMomentumWindow(cfg.Layout, w); err != nil {
			t.Fatal(err)
		}
		return cfg, want
	}
	// failAt makes the n-th sync from now fail with err, and reports whether
	// one did.
	failAt := func(n int, err error) (failed *bool) {
		failed = new(bool)
		syncDir = func(dir string) error {
			if n--; n == 0 {
				*failed = true
				return &os.PathError{Op: "sync", Path: dir, Err: err}
			}
			return saved(dir)
		}
		return failed
	}

	for _, errno := range []syscall.Errno{syscall.ENOSPC, syscall.EDQUOT, syscall.EIO, syscall.EROFS} {
		t.Run(errno.Error(), func(t *testing.T) {
			for n := 1; ; n++ {
				cfg, want := interrupted(t)
				failed := failAt(n, errno)
				_, err := Boot(cfg)
				syncDir = saved
				if !*failed {
					if err != nil {
						t.Fatalf("Boot: %v", err)
					}
					if n == 1 {
						t.Fatal("the boot syncs nothing")
					}
					return
				}
				if !errors.Is(err, errno) || errors.Is(err, ErrHalted) {
					t.Fatalf("sync %d: Boot = %v, want the disk's error and no halt", n, err)
				}
				if rdy := mustBoot(t, cfg); rdy.Position != want {
					t.Fatalf("sync %d: the next boot is at %+v, want %+v", n, rdy.Position, want)
				}
			}
		})
	}

	t.Run("another error halts", func(t *testing.T) {
		cfg, _ := interrupted(t)
		failAt(1, syscall.EACCES)
		mustHalt(t, cfg)
	})
}

func TestBootRemovesStaleTemporaryFiles(t *testing.T) {
	cfg := buildTree(t, 4, 3)
	cfg.Momenta = newChainSource(6, 0)
	l := cfg.Layout
	dirs := []string{l.Root, l.Snapshots, l.Bundles, l.Receipts, l.Batches, filepath.Dir(l.Momenta)}
	for _, d := range dirs {
		if err := os.WriteFile(filepath.Join(d, ".tmp-stale"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	keepDir := filepath.Join(l.Snapshots, ".tmp-dir")
	keepFile := filepath.Join(l.Snapshots, "keep.tmp")
	if err := os.Mkdir(keepDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keepFile, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	mustBoot(t, cfg)

	for _, d := range dirs {
		if _, err := os.Lstat(filepath.Join(d, ".tmp-stale")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s/.tmp-stale remains: %v", d, err)
		}
	}
	for _, keep := range []string{keepDir, keepFile} {
		if _, err := os.Lstat(keep); err != nil {
			t.Errorf("%s was removed: %v", keep, err)
		}
	}
}

func TestBootLeavesATemporarySymlinkAlone(t *testing.T) {
	cfg := buildTree(t, 4, 3)
	cfg.Momenta = newChainSource(6, 0)
	target := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(target, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(cfg.Layout.Snapshots, ".tmp-link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	mustBoot(t, cfg)

	if _, err := os.Lstat(link); err != nil {
		t.Errorf("symlink %s was removed: %v", link, err)
	}
	if _, err := os.Stat(target); err != nil {
		t.Errorf("symlink target was removed: %v", err)
	}
}

func TestRollbackLoadsTheFileItWritesTheCursorFrom(t *testing.T) {
	setup := func(t *testing.T) (Config, positioned, Position) {
		cfg := buildTree(t, 4, 8)
		snaps, err := listPositioned(cfg.Layout)
		if err != nil {
			t.Fatal(err)
		}
		var s7 positioned
		for _, s := range snaps {
			if s.pos.MomentumHeight == 7 {
				s7 = s
			}
		}
		if s7.info.Name == "" {
			t.Fatal("no snapshot at momentum height 7")
		}
		forged := s7.pos
		forged.MomentumHash = canonHash(7, 9)
		forged.NextBatchID = s7.pos.NextBatchID + 1
		return cfg, s7, forged
	}

	t.Run("valid file with another root", func(t *testing.T) {
		cfg, _, forged := setup(t)
		before, _, _ := ReadCursor(cfg.Layout)
		writeSnapshotAt(t, cfg, forged, 0x77, testSTF)
		_, err := Rollback(cfg, 7)
		if !errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "rooted differently") {
			t.Fatalf("Rollback = %v, want a halt naming \"rooted differently\"", err)
		}
		if after, _, _ := ReadCursor(cfg.Layout); after != before {
			t.Fatalf("cursor = %+v, want %+v", after, before)
		}
	})

	t.Run("header that no longer hashes to its name", func(t *testing.T) {
		cfg, s7, forged := setup(t)
		before, _, _ := ReadCursor(cfg.Layout)
		store, err := state.OpenSnapshot(cfg.Layout.Snapshots, s7.info.Name, testSTF)
		if err != nil {
			t.Fatal(err)
		}
		meta, err := json.Marshal(forged)
		if err != nil {
			t.Fatal(err)
		}
		saved, err := store.SaveSnapshot(cfg.Layout.Snapshots, state.SnapshotHeader{InputSeq: 7, STFSpecHash: testSTF, Meta: meta})
		store.Close()
		if err != nil {
			t.Fatal(err)
		}
		renamed := strings.Repeat("f", 64)
		if err := os.Rename(filepath.Join(cfg.Layout.Snapshots, saved+snapExt), filepath.Join(cfg.Layout.Snapshots, renamed+snapExt)); err != nil {
			t.Fatal(err)
		}
		_, err = Rollback(cfg, 7)
		if !errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "could not be loaded") {
			t.Fatalf("Rollback = %v, want a halt naming \"could not be loaded\"", err)
		}
		if after, _, _ := ReadCursor(cfg.Layout); after != before {
			t.Fatalf("cursor = %+v, want %+v", after, before)
		}
	})
}

// TestRollbackHaltsWhenTheOpenedHeaderIsNotTheListedOne checks that
// Rollback halts and leaves the cursor alone when the header of the
// bytes it verified against the file name differs from the header it
// listed, whether the listed height equals or sits below the genuine
// one.
func TestRollbackHaltsWhenTheOpenedHeaderIsNotTheListedOne(t *testing.T) {
	for _, tc := range []struct {
		name         string
		genuine      uint64
		listedHeight uint64
	}{
		{"same height", 7, 7},
		{"listed below the genuine height", 8, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rollbackListedHeader(t, tc.genuine, tc.listedHeight)
		})
	}
}

func rollbackListedHeader(t *testing.T, genuineHeight, listedHeight uint64) {
	cfg := buildTree(t, 4, 8)
	snaps, err := listPositioned(cfg.Layout)
	if err != nil {
		t.Fatal(err)
	}
	var s7 positioned
	for _, s := range snaps {
		if s.pos.MomentumHeight == genuineHeight {
			s7 = s
		}
	}
	if s7.info.Name == "" {
		t.Fatalf("no snapshot at momentum height %d", genuineHeight)
	}
	path := filepath.Join(cfg.Layout.Snapshots, s7.info.Name+snapExt)
	genuine, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// The doctored file keeps the genuine leaves under the genuine
	// name, so only the listed header differs from the verified one.
	forged := s7.pos
	forged.MomentumHeight = listedHeight
	forged.MomentumHash = canonHash(listedHeight, 9)
	forged.NextBatchID = s7.pos.NextBatchID + 1
	store, err := state.OpenSnapshot(cfg.Layout.Snapshots, s7.info.Name, testSTF)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := json.Marshal(forged)
	if err != nil {
		t.Fatal(err)
	}
	doctoredName, err := store.SaveSnapshot(cfg.Layout.Snapshots, state.SnapshotHeader{InputSeq: s7.pos.LastInputSeq, STFSpecHash: testSTF, Meta: meta})
	store.Close()
	if err != nil {
		t.Fatal(err)
	}
	doctoredPath := filepath.Join(cfg.Layout.Snapshots, doctoredName+snapExt)
	doctored, err := os.ReadFile(doctoredPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(doctoredPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, doctored, 0o600); err != nil {
		t.Fatal(err)
	}

	saved := afterRollbackListing
	t.Cleanup(func() { afterRollbackListing = saved })
	afterRollbackListing = func() {
		if err := os.WriteFile(path, genuine, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	before, _, _ := ReadCursor(cfg.Layout)
	_, err = Rollback(cfg, 7)
	if !errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "changed between listing and opening") {
		t.Fatalf("Rollback = %v, want a halt naming \"changed between listing and opening\"", err)
	}
	if after, _, _ := ReadCursor(cfg.Layout); after != before {
		t.Fatalf("cursor = %+v, want %+v", after, before)
	}
}

func TestRollbackToGenesisSyncsTheCursorRemovalFirst(t *testing.T) {
	cfg := buildTree(t, 4, 8)
	cursorDir := filepath.Dir(cfg.Layout.Cursor)
	saved := syncDir
	t.Cleanup(func() { syncDir = saved })
	synced := false
	syncDir = func(dir string) error {
		if dir == cursorDir {
			synced = true
			if _, err := os.Lstat(cfg.Layout.Cursor); err == nil {
				t.Errorf("cursor still exists at the directory sync")
			}
			if len(snapshotHeights(t, cfg.Layout)) == 0 {
				t.Errorf("snapshots were pruned before the directory sync")
			}
		}
		return saved(dir)
	}

	rdy, err := Rollback(cfg, 0)
	if err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	defer rdy.Store.Close()
	if !rdy.Fresh {
		t.Fatalf("Ready = %+v, want fresh", rdy)
	}
	if !synced {
		t.Fatalf("the cursor's directory was never synced")
	}
}

func TestBootAnchorReadFailure(t *testing.T) {
	cfg := buildTree(t, 4, 2)
	cfg.Momenta = newChainSource(6, 0)
	anchors := &fakeAnchors{err: errors.New("down")}
	cfg.Anchors = anchors
	mustBeUnavailable(t, cfg)
	if anchors.calls != cfg.Retry.SourceAttempts {
		t.Fatalf("anchor read attempted %d times, want %d", anchors.calls, cfg.Retry.SourceAttempts)
	}

	anchors = &fakeAnchors{err: ErrHalted}
	cfg.Anchors = anchors
	mustHalt(t, cfg)
	if anchors.calls != 1 {
		t.Fatalf("a halting anchor error was retried: %d calls", anchors.calls)
	}
}

func TestBootAwaitDA(t *testing.T) {
	cfg := buildTree(t, 4, 2)
	cfg.Momenta = newChainSource(6, 0)
	recs, _ := listRecords(cfg.Layout)
	bundlePath := cfg.Bundles.path(recs[1].DAHash)
	saved, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(bundlePath); err != nil {
		t.Fatal(err)
	}

	err = mustHalt(t, cfg)
	if !strings.Contains(err.Error(), "AWAIT_DA") {
		t.Fatalf("error %q does not name AWAIT_DA", err)
	}

	if err := os.WriteFile(bundlePath, saved, 0o644); err != nil {
		t.Fatal(err)
	}
	mustBoot(t, cfg)
}

func TestBootContinuity(t *testing.T) {
	const depth = 4

	t.Run("unchanged chain", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		cfg.Momenta = newChainSource(12, 0)
		want, _, _ := ReadCursor(cfg.Layout)
		if rdy := mustBoot(t, cfg); rdy.Position != want {
			t.Fatalf("Position = %+v, want %+v", rdy.Position, want)
		}
	})

	t.Run("rewritten inside the window halts", func(t *testing.T) {
		cfg := buildTree(t, depth, 8) // window 4..8, snapshots at 3, 7, 8
		src := newChainSource(12, 0)
		src.rewrite(6, 1)
		cfg.Momenta = src
		before, _, _ := ReadCursor(cfg.Layout)
		haltNaming(t, cfg, "deeper than confirmationDepth 4", "domain 1",
			canonHash(8, 1).String(), canonHash(8, 0).String(), "fork parent is height 5",
			"-rollback-reorg 1:"+canonHash(8, 0).String())
		if after, _, _ := ReadCursor(cfg.Layout); after != before {
			t.Fatalf("cursor moved on a halt: %+v, want %+v", after, before)
		}
		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3, 7, 8}) {
			t.Fatalf("snapshots = %v, want [3 7 8]", got)
		}
	})

	t.Run("rewritten below the whole window halts", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		src := newChainSource(12, 0)
		src.rewrite(1, 1)
		cfg.Momenta = src
		haltNaming(t, cfg, "every momentum height")
	})

	t.Run("frontier below the window top", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		src := newChainSource(6, 0)
		cfg.Momenta = src
		before, _, _ := ReadCursor(cfg.Layout)
		err := mustBeUnavailable(t, cfg)
		if !strings.Contains(err.Error(), "frontier 6") || !strings.Contains(err.Error(), "top height 8") {
			t.Fatalf("error %q does not name the frontier and the window's top", err)
		}
		if after, _, _ := ReadCursor(cfg.Layout); after != before {
			t.Fatalf("cursor moved on an unavailable source")
		}
	})

	t.Run("ranged read returns nothing", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		src := newChainSource(12, 0)
		src.dropReads = true
		cfg.Momenta = src
		before, _, _ := ReadCursor(cfg.Layout)
		err := mustBeUnavailable(t, cfg)
		if !strings.Contains(err.Error(), "frontier 12") {
			t.Fatalf("error %q does not name the lag", err)
		}
		if after, _, _ := ReadCursor(cfg.Layout); after != before {
			t.Fatalf("cursor moved on an unavailable source")
		}
	})
}

func TestBootRollbackReorg(t *testing.T) {
	const depth = 4
	cur := canonHash(8, 0)
	// forked builds the tree and a source that rewrites the chain from
	// height 6, so the fork parent is 5 and the newest snapshot at or
	// below it is 3.
	forked := func(t *testing.T) Config {
		t.Helper()
		cfg := buildTree(t, depth, 8) // window 4..8, snapshots {3, 7, 8}
		src := newChainSource(12, 0)
		src.rewrite(6, 1)
		cfg.Momenta = src
		return cfg
	}
	captureLog := func(t *testing.T) *bytes.Buffer {
		t.Helper()
		var buf bytes.Buffer
		log.SetOutput(&buf)
		t.Cleanup(func() { log.SetOutput(os.Stderr) })
		return &buf
	}

	t.Run("a matching hash rolls back once", func(t *testing.T) {
		cfg := forked(t)
		cfg.RollbackReorg = []types.Hash{cur}
		rdy := mustBoot(t, cfg)
		if rdy.Position.MomentumHeight != 3 {
			t.Fatalf("rolled back to height %d, want 3", rdy.Position.MomentumHeight)
		}
		if got, _, _ := ReadCursor(cfg.Layout); got != rdy.Position {
			t.Fatalf("cursor %+v does not match the rolled-back position %+v", got, rdy.Position)
		}
		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3}) {
			t.Fatalf("snapshots = %v, want [3]", got)
		}
		rdy.Store.Close()
		again := mustBoot(t, cfg)
		if again.Position != rdy.Position {
			t.Fatalf("second boot Position = %+v, want %+v", again.Position, rdy.Position)
		}
		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3}) {
			t.Fatalf("snapshots after the second boot = %v, want [3]", got)
		}
	})

	t.Run("a stale hash does nothing", func(t *testing.T) {
		cfg := forked(t)
		stale := canonHash(8, 9)
		cfg.RollbackReorg = []types.Hash{stale}
		before, _, _ := ReadCursor(cfg.Layout)
		buf := captureLog(t)
		haltNaming(t, cfg, "-rollback-reorg 1:"+cur.String())
		if after, _, _ := ReadCursor(cfg.Layout); after != before {
			t.Fatalf("cursor moved: %+v, want %+v", after, before)
		}
		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3, 7, 8}) {
			t.Fatalf("snapshots = %v, want [3 7 8]", got)
		}
		n := 0
		for _, line := range strings.Split(buf.String(), "\n") {
			if strings.Contains(line, "-rollback-reorg 1:"+stale.String()) {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("the log names the stale hash on %d lines, want 1:\n%s", n, buf.String())
		}
	})

	t.Run("one of two hashes matches", func(t *testing.T) {
		cfg := forked(t)
		cfg.RollbackReorg = []types.Hash{canonHash(8, 9), cur}
		if rdy := mustBoot(t, cfg); rdy.Position.MomentumHeight != 3 {
			t.Fatalf("rolled back to height %d, want 3", rdy.Position.MomentumHeight)
		}
	})

	t.Run("a matching hash below every recorded height halts", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		src := newChainSource(12, 0)
		src.rewrite(1, 1)
		cfg.Momenta = src
		cfg.RollbackReorg = []types.Hash{cur}
		before, _, _ := ReadCursor(cfg.Layout)
		haltNaming(t, cfg, "every momentum height")
		if after, _, _ := ReadCursor(cfg.Layout); after != before {
			t.Fatalf("cursor moved: %+v, want %+v", after, before)
		}
	})

	t.Run("a matching hash on an unchanged chain boots at the cursor", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		cfg.Momenta = newChainSource(12, 0)
		cfg.RollbackReorg = []types.Hash{cur}
		want, _, _ := ReadCursor(cfg.Layout)
		buf := captureLog(t)
		if rdy := mustBoot(t, cfg); rdy.Position != want {
			t.Fatalf("Position = %+v, want %+v", rdy.Position, want)
		}
		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3, 7, 8}) {
			t.Fatalf("snapshots = %v, want [3 7 8]", got)
		}
		if n := strings.Count(buf.String(), "-rollback-reorg"); n != 1 || !strings.Contains(buf.String(), "names the cursor's momentum") {
			t.Fatalf("want exactly one line saying the entry names the cursor's momentum, got %d: %s", n, buf.String())
		}
	})

	t.Run("a crash before the cursor write repeats the rollback", func(t *testing.T) {
		cfg := forked(t)
		cfg.RollbackReorg = []types.Hash{cur}
		before, _, _ := ReadCursor(cfg.Layout)
		recsBefore, _ := listRecords(cfg.Layout)

		saved := beforeRollbackCursor
		beforeRollbackCursor = func() { panic("crash before the cursor write") }
		t.Cleanup(func() { beforeRollbackCursor = saved })
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("Boot returned without reaching the cursor write")
				}
			}()
			Boot(cfg)
		}()
		beforeRollbackCursor = saved

		if after, _, _ := ReadCursor(cfg.Layout); after != before {
			t.Fatalf("cursor = %+v, want %+v", after, before)
		}
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(4, 8)) {
			t.Fatalf("window = %v, want [4..8]", got)
		}
		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3, 7, 8}) {
			t.Fatalf("snapshots = %v, want [3 7 8]", got)
		}
		if recs, _ := listRecords(cfg.Layout); len(recs) != len(recsBefore) {
			t.Fatalf("batch records = %d, want %d", len(recs), len(recsBefore))
		}
		if rdy := mustBoot(t, cfg); rdy.Position.MomentumHeight != 3 {
			t.Fatalf("repeated rollback reached height %d, want 3", rdy.Position.MomentumHeight)
		}
	})

	t.Run("the disk a crash after the cursor write leaves boots at the target", func(t *testing.T) {
		cfg := forked(t)
		snaps, err := listPositioned(cfg.Layout)
		if err != nil {
			t.Fatal(err)
		}
		pos3 := snaps[0].pos
		if pos3.MomentumHeight != 3 {
			t.Fatalf("first snapshot at %d, want 3", pos3.MomentumHeight)
		}
		if err := writeJSON(cfg.Layout.Cursor, pos3, privateFileMode); err != nil {
			t.Fatal(err)
		}
		cfg.RollbackReorg = []types.Hash{cur}
		buf := captureLog(t)
		rdy := mustBoot(t, cfg)
		if rdy.Position != pos3 {
			t.Fatalf("Position = %+v, want %+v", rdy.Position, pos3)
		}
		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3}) {
			t.Fatalf("snapshots = %v, want [3]", got)
		}
		recs, _ := listRecords(cfg.Layout)
		for _, r := range recs {
			if r.BatchID >= pos3.NextBatchID {
				t.Fatalf("batch record %d above the target survives", r.BatchID)
			}
		}
		n := 0
		for _, line := range strings.Split(buf.String(), "\n") {
			if strings.Contains(line, "-rollback-reorg 1:"+cur.String()) {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("the log names the entry on %d lines, want 1:\n%s", n, buf.String())
		}
	})
}

func TestBootPrunesAboveLoadedPosition(t *testing.T) {
	strays := func(t *testing.T, cfg Config) {
		t.Helper()
		writeSnapshotAt(t, cfg, Position{LastInputSeq: 9, MomentumHeight: 9, NextBatchID: 10}, 0x55, testSTF)
		if err := writeJSON(batchPath(cfg.Layout, 9), BatchRecord{BatchID: 9, Status: StatusBuilt}, readFileMode); err != nil {
			t.Fatal(err)
		}
		var w []MomentumRef
		for h := uint64(1); h <= 9; h++ {
			w = append(w, MomentumRef{Height: h, Hash: canonHash(h, 0)})
		}
		if err := writeMomentumWindow(cfg.Layout, w); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("existing cursor", func(t *testing.T) {
		cfg := buildTree(t, 4, 3)
		strays(t, cfg)
		cfg.Momenta = newChainSource(9, 0)
		mustBoot(t, cfg)

		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3}) {
			t.Fatalf("snapshots = %v, want only the cursor's", got)
		}
		recs, _ := listRecords(cfg.Layout)
		if len(recs) != 3 {
			t.Fatalf("%d batch records survive, want 3", len(recs))
		}
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(1, 3)) {
			t.Fatalf("window = %v", got)
		}
	})

	t.Run("fresh position", func(t *testing.T) {
		cfg := testConfig(t, 4)
		strays(t, cfg)
		mustBoot(t, cfg)

		recs, _ := listRecords(cfg.Layout)
		if len(recs) != 0 || len(snapshotHeights(t, cfg.Layout)) != 0 || len(windowHeights(t, cfg.Layout)) != 0 {
			t.Fatalf("artifacts survive a fresh boot")
		}
	})
}

func TestTwoRollbacksInSequence(t *testing.T) {
	cfg := buildTree(t, 4, 8) // salt 0: snapshots at 3, 7, 8

	first, err := Rollback(cfg, 5)
	if err != nil {
		t.Fatalf("first Rollback: %v", err)
	}
	if first.Position.MomentumHeight != 3 {
		t.Fatalf("first rollback landed at %d, want 3", first.Position.MomentumHeight)
	}
	if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3}) {
		t.Fatalf("snapshots after the first rollback = %v, want the retracted branch's deleted", got)
	}

	// A second chain whose momenta carry twice the inputs.
	c := committerOn(t, cfg, first.Store, 1, 2)
	for h := uint64(4); h <= 8; h++ {
		c.commit(h, c.ring(4, h))
	}

	second, err := Rollback(cfg, 7)
	if err != nil {
		t.Fatalf("second Rollback: %v", err)
	}
	defer second.Store.Close()
	if second.Position.MomentumHeight != 7 || second.Position.LastInputSeq != 14 ||
		second.Position.MomentumHash != canonHash(7, 1) {
		t.Fatalf("second rollback landed at %+v, want the second chain's position at height 7", second.Position)
	}
	if cur, _, _ := ReadCursor(cfg.Layout); cur != second.Position {
		t.Fatalf("cursor %+v does not match the rolled-back position", cur)
	}

	none, err := Rollback(cfg, 0)
	if err != nil {
		t.Fatalf("Rollback to genesis: %v", err)
	}
	none.Store.Close()
	if !none.Fresh {
		t.Fatalf("Rollback with no qualifying snapshot is not Fresh")
	}
	if _, ok, _ := ReadCursor(cfg.Layout); ok {
		t.Fatalf("cursor survives a rollback to genesis")
	}
	cfg.Momenta = newChainSource(9, 1)
	if rdy := mustBoot(t, cfg); !rdy.Fresh {
		t.Fatalf("Boot after a rollback to genesis is not Fresh")
	}
}

func TestRollbackLeavesAnchoredWindow(t *testing.T) {
	const depth = 4
	newTree := func(t *testing.T) Config {
		cfg := buildTree(t, depth, 12) // window 8..12, snapshots {7, 11, 12}
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(8, 12)) {
			t.Fatalf("window = %v", got)
		}
		if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{7, 11, 12}) {
			t.Fatalf("snapshots = %v", got)
		}
		return cfg
	}

	t.Run("a: target inside the window keeps the survivors", func(t *testing.T) {
		cfg := newTree(t)
		rdy, err := Rollback(cfg, 11)
		if err != nil {
			t.Fatal(err)
		}
		defer rdy.Store.Close()
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(8, 11)) {
			t.Fatalf("window = %v, want [8..11]", got)
		}
		w, _ := ReadMomentumWindow(cfg.Layout)
		if last := w[len(w)-1]; last != (MomentumRef{Height: rdy.Position.MomentumHeight, Hash: rdy.Position.MomentumHash}) {
			t.Fatalf("window's last entry %+v is not the new cursor's pair", last)
		}
	})

	t.Run("b: target below the window writes the single entry", func(t *testing.T) {
		cfg := newTree(t)
		rdy, err := Rollback(cfg, 9)
		if err != nil {
			t.Fatal(err)
		}
		rdy.Store.Close()
		w, _ := ReadMomentumWindow(cfg.Layout)
		if want := []MomentumRef{{Height: 7, Hash: canonHash(7, 0)}}; !reflect.DeepEqual(w, want) {
			t.Fatalf("window = %v, want %v", w, want)
		}
		if w[0].Hash != rdy.Position.MomentumHash {
			t.Fatalf("window hash is not the rolled-back momentum's")
		}

		// The crash-and-reboot case, from (b)'s on-disk state.
		forked := newChainSource(12, 0)
		forked.rewrite(7, 1)
		cfg.Momenta = forked
		haltNaming(t, cfg, "every momentum height") // c
		cfg.RollbackReorg = []types.Hash{canonHash(7, 0)}
		haltNaming(t, cfg, "every momentum height")
		if cur, _, _ := ReadCursor(cfg.Layout); cur.MomentumHeight != 7 {
			t.Fatalf("cursor = %+v, want it still at 7", cur)
		}
		cfg.RollbackReorg = nil

		if err := writeMomentumWindow(cfg.Layout, nil); err != nil {
			t.Fatal(err)
		}
		haltNaming(t, cfg, "every momentum height") // e: the cursor supplies the entry
		cfg.RollbackReorg = []types.Hash{canonHash(7, 0)}
		haltNaming(t, cfg, "every momentum height")
		if cur, _, _ := ReadCursor(cfg.Layout); cur.MomentumHeight != 7 {
			t.Fatalf("cursor = %+v, want it still at 7", cur)
		}
		cfg.RollbackReorg = nil

		cfg.Momenta = newChainSource(12, 0)
		if got := mustBoot(t, cfg); got.Position.MomentumHeight != 7 { // d
			t.Fatalf("Boot resumed at %d, want 7", got.Position.MomentumHeight)
		}
	})
}

func TestCrashOrphanIsNotARollbackTarget(t *testing.T) {
	cfg := buildTree(t, 4, 8) // window 4..8, snapshots {3, 7, 8}
	writeSnapshotAt(t, cfg, Position{LastInputSeq: 12, MomentumHeight: 12, NextBatchID: 13}, 0x66, testSTF)
	if err := writeJSON(batchPath(cfg.Layout, 12), BatchRecord{BatchID: 12, Status: StatusBuilt}, readFileMode); err != nil {
		t.Fatal(err)
	}
	src := newChainSource(12, 0)
	src.rewrite(6, 1)
	cfg.Momenta = src
	cfg.RollbackReorg = []types.Hash{canonHash(8, 0)}

	rdy := mustBoot(t, cfg)
	if rdy.Position.MomentumHeight != 3 {
		t.Fatalf("rolled back to %d, want 3", rdy.Position.MomentumHeight)
	}
	if got := snapshotHeights(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{3}) {
		t.Fatalf("snapshots = %v, want the orphan gone", got)
	}
	recs, _ := listRecords(cfg.Layout)
	for _, r := range recs {
		if r.BatchID >= rdy.Position.NextBatchID {
			t.Fatalf("batch record %d above the rolled-back position survives", r.BatchID)
		}
	}
	w, _ := ReadMomentumWindow(cfg.Layout)
	if want := []MomentumRef{{Height: 3, Hash: canonHash(3, 0)}}; !reflect.DeepEqual(w, want) {
		t.Fatalf("window = %v, want %v", w, want)
	}
}

func TestInterruptedCommitWindowIsStillChecked(t *testing.T) {
	cfg := buildTree(t, 4, 12) // window 8..12, cursor at 12

	// A later commit's artifacts, written without renaming the cursor.
	writeSnapshotAt(t, cfg, Position{LastInputSeq: 17, MomentumHeight: 17, NextBatchID: 18}, 0x77, testSTF)
	if err := writeJSON(batchPath(cfg.Layout, 17), BatchRecord{BatchID: 17, Status: StatusBuilt}, readFileMode); err != nil {
		t.Fatal(err)
	}
	var ring []MomentumRef
	for h := uint64(13); h <= 17; h++ {
		ring = append(ring, MomentumRef{Height: h, Hash: canonHash(h, 0)})
	}
	if err := writeMomentumWindow(cfg.Layout, ring); err != nil {
		t.Fatal(err)
	}

	forked := newChainSource(17, 0)
	forked.rewrite(12, 1)
	cfg.Momenta = forked
	haltNaming(t, cfg, "every momentum height")
	if got := windowHeights(t, cfg.Layout); len(got) != 0 {
		t.Fatalf("window = %v, want empty after the boot prune", got)
	}
	if cur, _, _ := ReadCursor(cfg.Layout); cur.MomentumHeight != 12 {
		t.Fatalf("cursor = %+v, want it still at 12", cur)
	}
	cfg.RollbackReorg = []types.Hash{canonHash(12, 0)}
	haltNaming(t, cfg, "every momentum height")
	if cur, _, _ := ReadCursor(cfg.Layout); cur.MomentumHeight != 12 {
		t.Fatalf("cursor = %+v, want it still at 12", cur)
	}
	cfg.RollbackReorg = nil

	cfg.Momenta = newChainSource(17, 0)
	if rdy := mustBoot(t, cfg); rdy.Position.MomentumHeight != 12 {
		t.Fatalf("Boot resumed at %d, want the cursor's 12", rdy.Position.MomentumHeight)
	}
}

// flakyMomenta fails its first failures FrontierHeight calls, then serves inner.
type flakyMomenta struct {
	inner    *chainSource
	failures int
	calls    int
}

func (f *flakyMomenta) FrontierHeight() (uint64, error) {
	f.calls++
	if f.calls <= f.failures {
		return 0, errors.New("znnd down")
	}
	return f.inner.FrontierHeight()
}

func (f *flakyMomenta) DetailedMomentumsByHeight(h, n uint64) ([]*nom.DetailedMomentum, error) {
	return f.inner.DetailedMomentumsByHeight(h, n)
}

func TestForkParentUnavailableSource(t *testing.T) {
	const depth = 4
	pos := func(cfg Config) Position {
		p, _, _ := ReadCursor(cfg.Layout)
		return p
	}

	t.Run("a transient failure inside the budget is retried", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		cfg.Momenta = &flakyMomenta{inner: newChainSource(12, 0), failures: cfg.Retry.SourceAttempts - 1}
		if h, ok, node, err := ForkParent(cfg, pos(cfg)); err != nil || !ok || h != 8 || node != canonHash(8, 0) {
			t.Fatalf("ForkParent = %d, %v, %s, %v; want 8, true, %s, nil", h, ok, node, err, canonHash(8, 0))
		}
	})

	t.Run("failures past the budget are unavailable", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		src := &flakyMomenta{inner: newChainSource(12, 0), failures: cfg.Retry.SourceAttempts}
		cfg.Momenta = src
		_, ok, _, err := ForkParent(cfg, pos(cfg))
		if ok || !errors.Is(err, ErrSourceUnavailable) || errors.Is(err, ErrHalted) {
			t.Fatalf("ForkParent = ok %v, err %v; want ErrSourceUnavailable, not ErrHalted", ok, err)
		}
		if src.calls != cfg.Retry.SourceAttempts {
			t.Fatalf("source read %d times, want %d", src.calls, cfg.Retry.SourceAttempts)
		}
	})

	t.Run("a halting source error is not retried", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		src := newChainSource(12, 0)
		src.readErr = ErrHalted
		cfg.Momenta = src
		if _, _, _, err := ForkParent(cfg, pos(cfg)); !errors.Is(err, ErrHalted) {
			t.Fatalf("ForkParent = %v, want ErrHalted", err)
		}
		if src.calls != 1 {
			t.Fatalf("a halting error was retried: %d calls", src.calls)
		}
	})

	t.Run("a ranged read missing a middle height is unavailable, not forked", func(t *testing.T) {
		cfg := buildTree(t, depth, 8) // window 4..8
		src := newChainSource(12, 0)
		delete(src.hashes, 6)
		cfg.Momenta = src
		_, ok, _, err := ForkParent(cfg, pos(cfg))
		if ok || !errors.Is(err, ErrSourceUnavailable) || errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "height 6") {
			t.Fatalf("ForkParent = ok %v, err %v; want ErrSourceUnavailable naming height 6, not ErrHalted", ok, err)
		}
	})

	t.Run("a position at momentum height 0 is a caller error", func(t *testing.T) {
		cfg := testConfig(t, depth)
		cfg.Momenta = newChainSource(4, 0)
		_, ok, _, err := ForkParent(cfg, Position{})
		if ok || err == nil || errors.Is(err, ErrHalted) {
			t.Fatalf("ForkParent = ok %v, err %v; want a plain error", ok, err)
		}
	})
}

func TestRollbackWindowAnchoring(t *testing.T) {
	const depth = 4

	t.Run("survivors ending at the cursor's height with another hash are replaced by the cursor's entry", func(t *testing.T) {
		cfg := buildTree(t, depth, 8) // window 4..8, snapshots {3, 7, 8}
		bad := []MomentumRef{{Height: 6, Hash: canonHash(6, 0)}, {Height: 7, Hash: canonHash(7, 9)}}
		if err := writeMomentumWindow(cfg.Layout, bad); err != nil {
			t.Fatal(err)
		}
		rdy, err := Rollback(cfg, 7)
		if err != nil {
			t.Fatal(err)
		}
		rdy.Store.Close()
		w, _ := ReadMomentumWindow(cfg.Layout)
		if want := []MomentumRef{{Height: 7, Hash: canonHash(7, 0)}}; !reflect.DeepEqual(w, want) {
			t.Fatalf("window = %v, want %v", w, want)
		}
	})

	t.Run("a rollback to the cursor's own height keeps the full window", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		rdy, err := Rollback(cfg, 8)
		if err != nil {
			t.Fatal(err)
		}
		defer rdy.Store.Close()
		if got := windowHeights(t, cfg.Layout); !reflect.DeepEqual(got, seq(4, 8)) {
			t.Fatalf("window = %v, want 4..8 unchanged", got)
		}
		if rdy.Position.MomentumHeight != 8 {
			t.Fatalf("Position = %+v", rdy.Position)
		}
	})

	t.Run("snapshots tagged with another stfSpecHash are not targets", func(t *testing.T) {
		cfg := buildTree(t, depth, 8)
		cfg.STFSpecHash = types.Hash{0xBB}
		rdy, err := Rollback(cfg, 8)
		if err != nil {
			t.Fatal(err)
		}
		rdy.Store.Close()
		if !rdy.Fresh {
			t.Fatalf("Rollback chose a snapshot it cannot load: %+v", rdy.Position)
		}
		if _, ok, _ := ReadCursor(cfg.Layout); ok {
			t.Fatalf("cursor survives a rollback to genesis")
		}
	})
}

// --- Unfinalized ---

func unfinalizedCommitment(id, first, last uint64) codec.BatchCommitment {
	return codec.BatchCommitment{
		Versions: codec.Versions{
			ProtocolVersion: codec.ProtocolVersion,
			OutboxVersion:   codec.OutboxVersion,
			DAModeVersion:   codec.DAModeVersion,
		},
		DomainID:      1,
		BatchID:       id,
		FirstInputSeq: first,
		LastInputSeq:  last,
		PreStateRoot:  types.Hash{0x10, byte(id)},
		PostStateRoot: types.Hash{0x20, byte(id)},
		DAHash:        types.Hash{0x30, byte(id)},
		ExecutorID:    types.Address{0x08},
	}
}

// recordOf copies each field the loop copies from a commitment into a record.
func recordOf(t *testing.T, c codec.BatchCommitment, withCommitment bool) BatchRecord {
	t.Helper()
	rec := BatchRecord{
		BatchID: c.BatchID, Status: StatusBuilt, FirstInputSeq: c.FirstInputSeq, LastInputSeq: c.LastInputSeq,
		PreStateRoot: c.PreStateRoot, PostStateRoot: c.PostStateRoot, DAHash: c.DAHash,
	}
	if withCommitment {
		enc, err := c.Encode()
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		rec.Commitment = enc
	}
	return rec
}

func TestUnfinalized(t *testing.T) {
	newLayout := func(t *testing.T) Layout {
		l, err := NewLayout(t.TempDir(), 1)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	c0 := unfinalizedCommitment(0, 1, 3)
	c1 := unfinalizedCommitment(1, 4, 6)
	c2 := unfinalizedCommitment(2, 7, 9)

	t.Run("records in order", func(t *testing.T) {
		l := newLayout(t)
		got, err := Unfinalized(l, []BatchRecord{recordOf(t, c0, true), recordOf(t, c1, true), recordOf(t, c2, true)})
		if err != nil {
			t.Fatalf("Unfinalized: %v", err)
		}
		want := []codec.BatchCommitment{c0, c1, c2}
		if len(got) != len(want) {
			t.Fatalf("got %d commitments, want %d", len(got), len(want))
		}
		for i := range want {
			g, _ := got[i].Encode()
			w, _ := want[i].Encode()
			if !reflect.DeepEqual(g, w) {
				t.Fatalf("commitment %d = %+v, want %+v", i, got[i], want[i])
			}
		}
	})

	t.Run("missing commitment", func(t *testing.T) {
		l := newLayout(t)
		_, err := Unfinalized(l, []BatchRecord{recordOf(t, c0, false)})
		if !errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "batch record 0") || !strings.Contains(err.Error(), "re-sync") {
			t.Fatalf("Unfinalized = %v, want an ErrHalted naming batch 0 and the re-sync remedy", err)
		}
	})

	t.Run("corrupt commitment", func(t *testing.T) {
		l := newLayout(t)
		rec := recordOf(t, c1, true)
		rec.Commitment = rec.Commitment[:len(rec.Commitment)-3]
		_, err := Unfinalized(l, []BatchRecord{rec})
		if !errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "batch record 1") || !strings.Contains(err.Error(), "re-sync") {
			t.Fatalf("Unfinalized = %v, want an ErrHalted naming batch 1 and the re-sync remedy", err)
		}
	})

	// The record keeps its own fields; the stored commitment differs in exactly one.
	mismatches := []struct {
		name   string
		mutate func(*codec.BatchCommitment)
	}{
		{"BatchID", func(c *codec.BatchCommitment) { c.BatchID++ }},
		{"FirstInputSeq", func(c *codec.BatchCommitment) { c.FirstInputSeq++ }},
		{"LastInputSeq", func(c *codec.BatchCommitment) { c.LastInputSeq++ }},
		{"DAHash", func(c *codec.BatchCommitment) { c.DAHash[0] ^= 0xff }},
		{"PreStateRoot", func(c *codec.BatchCommitment) { c.PreStateRoot[0] ^= 0xff }},
		{"PostStateRoot", func(c *codec.BatchCommitment) { c.PostStateRoot[0] ^= 0xff }},
	}
	for _, m := range mismatches {
		t.Run("disagreeing "+m.name, func(t *testing.T) {
			l := newLayout(t)
			rec := recordOf(t, c1, false)
			other := c1
			m.mutate(&other)
			enc, err := other.Encode()
			if err != nil {
				t.Fatal(err)
			}
			rec.Commitment = enc
			_, err = Unfinalized(l, []BatchRecord{rec})
			if !errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "disagrees") || !strings.Contains(err.Error(), "re-sync") {
				t.Fatalf("Unfinalized = %v, want an ErrHalted naming the disagreement and the re-sync remedy", err)
			}
		})
	}
}

func TestSnapshotStretchesReportProgress(t *testing.T) {
	record := func(cfg *Config) *[]uint64 {
		var calls []uint64
		cfg.OnProgress = func(inputSeq uint64) { calls = append(calls, inputSeq) }
		return &calls
	}

	t.Run("commit", func(t *testing.T) {
		cfg := testConfig(t, 4)
		calls := record(&cfg)
		c := newCommitter(t, cfg, 0)
		c.commitEach(1, 1, 2)
		if want := []uint64{1, 2}; !reflect.DeepEqual(*calls, want) {
			t.Fatalf("progress calls = %v, want %v", *calls, want)
		}
	})

	t.Run("boot", func(t *testing.T) {
		cfg := buildTree(t, 4, 3)
		cfg.Momenta = newChainSource(6, 0)
		calls := record(&cfg)
		mustBoot(t, cfg)
		if want := []uint64{3, 3, 3, 3, 3, 3, 3, 3}; !reflect.DeepEqual(*calls, want) {
			t.Fatalf("progress calls = %v, want %v", *calls, want)
		}
	})

	t.Run("rollback", func(t *testing.T) {
		cfg := buildTree(t, 4, 8) // window 4..8, snapshots {3, 7, 8}
		src := newChainSource(12, 0)
		src.rewrite(6, 1)
		cfg.Momenta = src
		cfg.RollbackReorg = []types.Hash{canonHash(8, 0)}
		calls := record(&cfg)
		rdy := mustBoot(t, cfg)
		if rdy.Position.MomentumHeight != 3 {
			t.Fatalf("rolled back to height %d, want 3", rdy.Position.MomentumHeight)
		}
		if want := []uint64{8, 8, 8, 8, 8, 8, 3, 3, 3}; !reflect.DeepEqual(*calls, want) {
			t.Fatalf("progress calls = %v, want %v", *calls, want)
		}
	})
}

// bootRecord returns the batch record the committer wrote at batch id.
func bootRecord(t *testing.T, cfg Config, id uint64) BatchRecord {
	t.Helper()
	records, err := listRecords(cfg.Layout)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		if r.BatchID == id {
			return r
		}
	}
	t.Fatalf("no batch record %d", id)
	return BatchRecord{}
}

func unfinalizedIDs(rdy Ready) []uint64 {
	ids := []uint64{}
	for _, r := range rdy.Unfinalized {
		ids = append(ids, r.BatchID)
	}
	return ids
}

func TestBootReadsBatchRecordsOnce(t *testing.T) {
	for _, tc := range []struct {
		name   string
		anchor func(pos Position, rec4 BatchRecord) Anchor
		have   bool
		want   []uint64
		verify bool
	}{
		{"no anchor", nil, false, []uint64{1, 2, 3, 4, 5, 6}, false},
		{"anchor below the position", func(_ Position, rec4 BatchRecord) Anchor {
			return Anchor{LastInputSeq: rec4.LastInputSeq, PostStateRoot: rec4.PostStateRoot}
		}, true, []uint64{5, 6}, false},
		{"anchor above the position", func(pos Position, _ BatchRecord) Anchor {
			return Anchor{LastInputSeq: pos.LastInputSeq + 10, PostStateRoot: types.Hash{0xEE}}
		}, true, []uint64{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := buildTree(t, 4, 6)
			cfg.Momenta = newChainSource(8, 0)
			rec4, rec6 := bootRecord(t, cfg, 4), bootRecord(t, cfg, 6)
			pos, _, err := ReadCursor(cfg.Layout)
			if err != nil {
				t.Fatal(err)
			}
			if tc.anchor != nil {
				cfg.Anchors = &fakeAnchors{anchor: tc.anchor(pos, rec4), have: tc.have}
			}
			saved := afterBatchScan
			t.Cleanup(func() { afterBatchScan = saved })
			afterBatchScan = func() {
				if err := os.WriteFile(batchPath(cfg.Layout, 6), []byte("{"), readFileMode); err != nil {
					t.Fatal(err)
				}
			}
			rdy := mustBoot(t, cfg)
			if got := unfinalizedIDs(rdy); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Unfinalized ids = %v, want %v", got, tc.want)
			}
			if len(tc.want) > 0 && !reflect.DeepEqual(rdy.Unfinalized[len(rdy.Unfinalized)-1], rec6) {
				t.Fatalf("last record = %+v, want %+v", rdy.Unfinalized[len(rdy.Unfinalized)-1], rec6)
			}
			if rdy.VerifyAnchor != tc.verify {
				t.Fatalf("VerifyAnchor = %v, want %v", rdy.VerifyAnchor, tc.verify)
			}
		})
	}
}

func TestBootListsBatchRecordsWithProgress(t *testing.T) {
	saved := pruneStep
	t.Cleanup(func() { pruneStep = saved })
	pruneStep = 1
	for _, tc := range []struct {
		name   string
		anchor func(pos Position) *fakeAnchors
		calls  int
	}{
		{"no anchor", func(Position) *fakeAnchors { return nil }, 19},
		{"anchor above the position", func(pos Position) *fakeAnchors {
			return &fakeAnchors{anchor: Anchor{LastInputSeq: pos.LastInputSeq + 10, PostStateRoot: types.Hash{0xEE}}, have: true}
		}, 13},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := buildTree(t, 4, 6)
			cfg.Momenta = newChainSource(8, 0)
			pos, _, err := ReadCursor(cfg.Layout)
			if err != nil {
				t.Fatal(err)
			}
			if a := tc.anchor(pos); a != nil {
				cfg.Anchors = a
			}
			var calls []uint64
			cfg.OnProgress = func(inputSeq uint64) { calls = append(calls, inputSeq) }
			mustBoot(t, cfg)
			if len(calls) != tc.calls {
				t.Fatalf("progress calls = %d, want %d", len(calls), tc.calls)
			}
			for _, c := range calls {
				if c != pos.LastInputSeq {
					t.Fatalf("progress input = %d, want %d", c, pos.LastInputSeq)
				}
			}
			if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{1, 2, 3, 4, 5, 6}) {
				t.Fatalf("ids = %v, want [1 2 3 4 5 6]", got)
			}
		})
	}
}

func TestBootPrunesFinalizedRecords(t *testing.T) {
	cfg := buildTree(t, 4, 6)
	cfg.Momenta = newChainSource(8, 0)
	mustBoot(t, cfg)
	if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("ids = %v, want [1 2 3 4 5 6]", got)
	}
	rec1, rec2, rec3 := bootRecord(t, cfg, 1), bootRecord(t, cfg, 2), bootRecord(t, cfg, 3)
	rec4, rec5 := bootRecord(t, cfg, 4), bootRecord(t, cfg, 5)

	cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec4.LastInputSeq, PostStateRoot: rec4.PostStateRoot}, have: true}
	if rdy := mustBoot(t, cfg); rdy.VerifyAnchor {
		t.Fatal("VerifyAnchor = true, want false")
	}
	if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{4, 5, 6}) {
		t.Fatalf("ids = %v, want [4 5 6]", got)
	}
	if mark, ok, err := readPruneMark(cfg.Layout); err != nil || !ok || mark != rec4.LastInputSeq {
		t.Fatalf("mark = %d, %v, %v, want %d", mark, ok, err, rec4.LastInputSeq)
	}
	for _, r := range []BatchRecord{rec1, rec2, rec3} {
		if ok, err := cfg.Bundles.Has(r.DAHash); err != nil || !ok {
			t.Fatalf("bundle of batch %d: %v, %v", r.BatchID, ok, err)
		}
	}

	// A lower anchor whose record is gone is accepted under the mark.
	cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec2.LastInputSeq, PostStateRoot: types.Hash{0xEE}}, have: true}
	if rdy := mustBoot(t, cfg); rdy.VerifyAnchor {
		t.Fatal("VerifyAnchor = true, want false")
	}
	if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{4, 5, 6}) {
		t.Fatalf("ids = %v, want [4 5 6]", got)
	}
	if mark, _, _ := readPruneMark(cfg.Layout); mark != rec4.LastInputSeq {
		t.Fatalf("mark = %d, want %d", mark, rec4.LastInputSeq)
	}

	// A record missing at or above the mark halts.
	if err := os.Remove(batchPath(cfg.Layout, 5)); err != nil {
		t.Fatal(err)
	}
	cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec5.LastInputSeq, PostStateRoot: rec5.PostStateRoot}, have: true}
	haltNaming(t, cfg, "no local batch record contains")
}

// TestBootChecksRecordsAgainstAcceptedEntriesBeforePruning boots under
// an anchor that puts records 1, 2 and 3 below it, and checks that boot
// deletes them only when Settlement accepted each one with the same
// DAHash, and deletes nothing when the read fails.
func TestBootChecksRecordsAgainstAcceptedEntriesBeforePruning(t *testing.T) {
	setup := func(t *testing.T, accepted *fakeAccepted) (Config, BatchRecord, []uint64) {
		t.Helper()
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(8, 0)
		mustBoot(t, cfg)
		all := recordIDs(t, cfg.Layout)
		if !reflect.DeepEqual(all, []uint64{1, 2, 3, 4, 5, 6}) {
			t.Fatalf("ids = %v, want [1 2 3 4 5 6]", all)
		}
		rec4 := bootRecord(t, cfg, 4)
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec4.LastInputSeq, PostStateRoot: rec4.PostStateRoot}, have: true}
		if accepted != nil {
			accepted.l = cfg.Layout
			cfg.Accepted = accepted
		}
		return cfg, rec4, all
	}
	requireIDs := func(t *testing.T, cfg Config, want []uint64) {
		t.Helper()
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, want) {
			t.Fatalf("ids = %v, want %v", got, want)
		}
	}
	requireNoMark := func(t *testing.T, cfg Config) {
		t.Helper()
		if _, err := os.Stat(cfg.Layout.Pruned); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stat pruned.json = %v, want it absent", err)
		}
	}
	bootErr := func(t *testing.T, cfg Config) error {
		t.Helper()
		rdy, err := Boot(cfg)
		if err == nil {
			rdy.Store.Close()
			t.Fatal("Boot succeeded, want an error")
		}
		return err
	}

	t.Run("matching entries prune", func(t *testing.T) {
		accepted := &fakeAccepted{perCall: 1}
		cfg, rec4, _ := setup(t, accepted)
		during := 0
		cfg.OnProgress = func(uint64) {
			if _, err := os.Stat(batchPath(cfg.Layout, 1)); accepted.calls > 0 && err == nil {
				during++
			}
		}
		mustBoot(t, cfg)
		requireIDs(t, cfg, []uint64{4, 5, 6})
		if mark, ok, err := readPruneMark(cfg.Layout); err != nil || !ok || mark != rec4.LastInputSeq {
			t.Fatalf("mark = %d, %v, %v, want %d", mark, ok, err, rec4.LastInputSeq)
		}
		if accepted.calls != 3 {
			t.Fatalf("accepted reads = %d, want 3", accepted.calls)
		}
		if during < 3 {
			t.Fatalf("progress calls during the read = %d, want at least 3", during)
		}
	})

	t.Run("a record differs from its entry", func(t *testing.T) {
		cfg, _, all := setup(t, &fakeAccepted{diff: map[uint64]bool{1: true}})
		rdy := mustBoot(t, cfg)
		requireIDs(t, cfg, all)
		requireNoMark(t, cfg)
		if rdy.FirstRecord != 1 || !rdy.HaveRecords {
			t.Fatalf("FirstRecord = %d, HaveRecords = %v, want 1 and true", rdy.FirstRecord, rdy.HaveRecords)
		}
	})

	t.Run("a record differs in a later window", func(t *testing.T) {
		accepted := &fakeAccepted{perCall: 1, diff: map[uint64]bool{3: true}}
		cfg, _, all := setup(t, accepted)
		mustBoot(t, cfg)
		requireIDs(t, cfg, all)
		if accepted.calls != 3 {
			t.Fatalf("accepted reads = %d, want 3", accepted.calls)
		}
	})

	t.Run("a record has no entry", func(t *testing.T) {
		cfg, _, all := setup(t, &fakeAccepted{next: 3})
		mustBoot(t, cfg)
		requireIDs(t, cfg, all)
	})

	t.Run("a failed read", func(t *testing.T) {
		accepted := &fakeAccepted{err: errors.New("down")}
		cfg, _, all := setup(t, accepted)
		if err := bootErr(t, cfg); !errors.Is(err, ErrSourceUnavailable) {
			t.Fatalf("Boot = %v, want ErrSourceUnavailable", err)
		}
		if accepted.calls != 2 {
			t.Fatalf("accepted reads = %d, want 2", accepted.calls)
		}
		requireIDs(t, cfg, all)
		requireNoMark(t, cfg)
	})

	t.Run("a halted read", func(t *testing.T) {
		accepted := &fakeAccepted{err: fmt.Errorf("%w: settlement read refused", ErrHalted)}
		cfg, _, all := setup(t, accepted)
		if err := bootErr(t, cfg); !errors.Is(err, ErrHalted) {
			t.Fatalf("Boot = %v, want ErrHalted", err)
		}
		if accepted.calls != 1 {
			t.Fatalf("accepted reads = %d, want 1", accepted.calls)
		}
		requireIDs(t, cfg, all)
	})

	t.Run("no source", func(t *testing.T) {
		cfg, _, all := setup(t, nil)
		cfg.Accepted = nil
		if err := bootErr(t, cfg); !strings.Contains(err.Error(), "Config.Accepted is nil") {
			t.Fatalf("Boot = %v, want it to name Config.Accepted is nil", err)
		}
		requireIDs(t, cfg, all)
	})
}

func TestBootPrunesOnlyUnderAVerifiedAnchor(t *testing.T) {
	setup := func(t *testing.T) (Config, BatchRecord, Position) {
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(8, 0)
		pos, _, err := ReadCursor(cfg.Layout)
		if err != nil {
			t.Fatal(err)
		}
		return cfg, bootRecord(t, cfg, 4), pos
	}
	all := []uint64{1, 2, 3, 4, 5, 6}
	noMark := func(t *testing.T, cfg Config) {
		t.Helper()
		if _, err := os.Lstat(cfg.Layout.Pruned); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("prune mark: %v, want not exist", err)
		}
	}

	t.Run("anchor below the position with another root", func(t *testing.T) {
		cfg, rec4, _ := setup(t)
		root := rec4.PostStateRoot
		root[0] ^= 0xFF
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec4.LastInputSeq, PostStateRoot: root}, have: true}
		mustHalt(t, cfg)
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, all) {
			t.Fatalf("ids = %v, want %v", got, all)
		}
		noMark(t, cfg)
	})

	t.Run("anchor above the position", func(t *testing.T) {
		cfg, _, pos := setup(t)
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: pos.LastInputSeq + 10, PostStateRoot: types.Hash{0xEE}}, have: true}
		if rdy := mustBoot(t, cfg); !rdy.VerifyAnchor {
			t.Fatal("VerifyAnchor = false, want true")
		}
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, all) {
			t.Fatalf("ids = %v, want %v", got, all)
		}
		noMark(t, cfg)
	})
}

func TestBootReportsProgressWhilePruning(t *testing.T) {
	old := pruneStep
	pruneStep = 1
	t.Cleanup(func() { pruneStep = old })

	cfg := buildTree(t, 4, 6)
	cfg.Momenta = newChainSource(8, 0)
	pos, _, err := ReadCursor(cfg.Layout)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: pos.LastInputSeq, PostStateRoot: pos.PostStateRoot}, have: true}
	var calls []uint64
	cfg.OnProgress = func(inputSeq uint64) { calls = append(calls, inputSeq) }
	mustBoot(t, cfg)
	if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{6}) {
		t.Fatalf("ids = %v, want [6]", got)
	}
	// One call for the snapshot load, six for the listing, five for the
	// removals.
	if len(calls) < 12 {
		t.Fatalf("progress calls = %d, want at least 12", len(calls))
	}
	for _, c := range calls {
		if c != pos.LastInputSeq {
			t.Fatalf("progress call with %d, want %d", c, pos.LastInputSeq)
		}
	}
}

func TestBootPruneInterruptions(t *testing.T) {
	anchorAt := func(cfg *Config, r BatchRecord) {
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: r.LastInputSeq, PostStateRoot: r.PostStateRoot}, have: true}
	}
	setup := func(t *testing.T) Config {
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(8, 0)
		return cfg
	}

	t.Run("a crash after the mark and part of the removals is finished by the next boot", func(t *testing.T) {
		cfg := setup(t)
		rec1, rec2, rec4 := bootRecord(t, cfg, 1), bootRecord(t, cfg, 2), bootRecord(t, cfg, 4)
		if err := writeJSON(cfg.Layout.Pruned, pruneMark{BelowInputSeq: rec4.LastInputSeq}, privateFileMode); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(batchPath(cfg.Layout, 1)); err != nil {
			t.Fatal(err)
		}

		// A lower anchor whose record survived the cut is still checked.
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec2.LastInputSeq, PostStateRoot: types.Hash{0xEE}}, have: true}
		mustHalt(t, cfg)
		// A lower anchor whose record was removed is accepted.
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec1.LastInputSeq, PostStateRoot: types.Hash{0xEE}}, have: true}
		if rdy := mustBoot(t, cfg); rdy.VerifyAnchor {
			t.Fatal("VerifyAnchor = true, want false")
		}
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{2, 3, 4, 5, 6}) {
			t.Fatalf("ids = %v, want [2 3 4 5 6]", got)
		}

		anchorAt(&cfg, rec4)
		mustBoot(t, cfg)
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{4, 5, 6}) {
			t.Fatalf("ids = %v, want [4 5 6]", got)
		}
	})

	t.Run("a crash after the mark and before any removal is finished by the next boot", func(t *testing.T) {
		cfg := setup(t)
		rec4 := bootRecord(t, cfg, 4)
		if err := writeJSON(cfg.Layout.Pruned, pruneMark{BelowInputSeq: rec4.LastInputSeq}, privateFileMode); err != nil {
			t.Fatal(err)
		}
		anchorAt(&cfg, rec4)
		mustBoot(t, cfg)
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{4, 5, 6}) {
			t.Fatalf("ids = %v, want [4 5 6]", got)
		}
	})

	t.Run("a record the prune cannot remove is logged and boot continues", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("file modes do not restrict the root user")
		}
		cfg := setup(t)
		rec4 := bootRecord(t, cfg, 4)
		anchorAt(&cfg, rec4)
		var buf bytes.Buffer
		log.SetOutput(&buf)
		t.Cleanup(func() { log.SetOutput(os.Stderr) })
		if err := os.Chmod(cfg.Layout.Batches, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(cfg.Layout.Batches, 0o755) })

		rdy := mustBoot(t, cfg)
		rdy.Store.Close()
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{1, 2, 3, 4, 5, 6}) {
			t.Fatalf("ids = %v, want [1 2 3 4 5 6]", got)
		}
		if !strings.Contains(buf.String(), "prune finalized batch record") {
			t.Fatalf("log does not name the failed removal:\n%s", buf.String())
		}
		if mark, ok, err := readPruneMark(cfg.Layout); err != nil || !ok || mark != rec4.LastInputSeq {
			t.Fatalf("mark = %d, %v, %v, want %d", mark, ok, err, rec4.LastInputSeq)
		}

		if err := os.Chmod(cfg.Layout.Batches, 0o755); err != nil {
			t.Fatal(err)
		}
		mustBoot(t, cfg)
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{4, 5, 6}) {
			t.Fatalf("ids after the retry = %v, want [4 5 6]", got)
		}
	})

}

func TestBootRollbackReorgBelowAPrunedRange(t *testing.T) {
	// buildTree commits heights 1..8 with snapshots {3, 7, 8}. The node
	// rewrites the chain from height 6, so the rollback lands on 3.
	setup := func(t *testing.T) (Config, BatchRecord) {
		cfg := buildTree(t, 4, 8)
		cfg.Momenta = newChainSource(8, 0)
		rec := func(id uint64) BatchRecord { return bootRecord(t, cfg, id) }
		late := rec(7)
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: late.LastInputSeq, PostStateRoot: late.PostStateRoot}, have: true}
		mustBoot(t, cfg).Store.Close()
		if got := recordIDs(t, cfg.Layout); !reflect.DeepEqual(got, []uint64{7, 8}) {
			t.Fatalf("ids = %v, want [7 8]", got)
		}
		src := newChainSource(12, 0)
		src.rewrite(6, 1)
		cfg.Momenta = src
		cfg.RollbackReorg = []types.Hash{canonHash(8, 0)}
		return cfg, late
	}

	t.Run("the anchor above the rolled-back position is verified later", func(t *testing.T) {
		cfg, late := setup(t)
		rdy := mustBoot(t, cfg)
		if rdy.Position.MomentumHeight != 3 {
			t.Fatalf("rolled back to height %d, want 3", rdy.Position.MomentumHeight)
		}
		if !rdy.VerifyAnchor {
			t.Fatal("VerifyAnchor = false, want true")
		}
		want := rdy.Position.LastInputSeq + 1
		if mark, ok, err := readPruneMark(cfg.Layout); err != nil || !ok || mark != want {
			t.Fatalf("mark = %d, %v, %v, want %d", mark, ok, err, want)
		}
		if late.LastInputSeq <= want {
			t.Fatalf("late input %d is not above the lowered mark %d", late.LastInputSeq, want)
		}
	})

	t.Run("a rebuilt record that goes missing is not covered by the mark", func(t *testing.T) {
		cfg, late := setup(t)
		rdy := mustBoot(t, cfg)
		rdy.Store.Close()
		x := rdy.Position.LastInputSeq + 1
		if x >= late.LastInputSeq {
			t.Fatalf("input %d is not below the old mark %d", x, late.LastInputSeq)
		}
		// The worker would have rebuilt a record holding x; none
		// exists here, and the mark no longer covers x.
		pos := Position{LastInputSeq: late.LastInputSeq + 5}
		_, err := Reconcile(cfg, Anchor{LastInputSeq: x, PostStateRoot: types.Hash{0xEE}}, true, pos, false)
		if !errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "no local batch record contains") {
			t.Fatalf("= %v, want a halt naming the missing record", err)
		}
	})

	t.Run("a boot from genesis removes the mark", func(t *testing.T) {
		cfg, _ := setup(t)
		if err := os.Remove(cfg.Layout.Cursor); err != nil {
			t.Fatal(err)
		}
		cfg.RollbackReorg = nil
		mustBoot(t, cfg).Store.Close()
		if _, err := os.Lstat(cfg.Layout.Pruned); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Lstat(pruned.json) = %v, want ErrNotExist", err)
		}
	})

	t.Run("a lower anchor below the rolled-back position is accepted under the mark", func(t *testing.T) {
		cfg, late := setup(t)
		if late.LastInputSeq <= 3 {
			t.Fatalf("mark input %d is not above the rolled-back position", late.LastInputSeq)
		}
		rolled := Anchor{LastInputSeq: 2, PostStateRoot: types.Hash{0xEE}}
		cfg.Anchors = &fakeAnchors{anchor: rolled, have: true}
		rdy := mustBoot(t, cfg)
		if rdy.Position.MomentumHeight != 3 {
			t.Fatalf("rolled back to height %d, want 3", rdy.Position.MomentumHeight)
		}
		if rdy.VerifyAnchor {
			t.Fatal("VerifyAnchor = true, want false")
		}
		// The rollback's PruneAbove removes the records above the
		// rolled-back position, and the earlier prune removed the rest.
		if got := recordIDs(t, cfg.Layout); len(got) != 0 {
			t.Fatalf("ids = %v, want none", got)
		}
		if mark, _, _ := readPruneMark(cfg.Layout); mark != rdy.Position.LastInputSeq+1 {
			t.Fatalf("mark = %d, want %d", mark, rdy.Position.LastInputSeq+1)
		}
	})
}

// bootOnce boots cfg with one record per directory read, corrupts the
// highest record on disk once the batch pass is done, and returns the
// boot result with the progress inputs it reported. A later read of
// batches/ would see the corrupt record and fail or drop it.
func bootOnce(t *testing.T, cfg Config) (Ready, []uint64) {
	t.Helper()
	saved, savedStep := afterBatchScan, pruneStep
	t.Cleanup(func() { afterBatchScan, pruneStep = saved, savedStep })
	pruneStep = 1
	afterBatchScan = func() {
		ids := recordIDs(t, cfg.Layout)
		if len(ids) == 0 {
			return
		}
		if err := os.WriteFile(batchPath(cfg.Layout, ids[len(ids)-1]), []byte("{"), readFileMode); err != nil {
			t.Fatal(err)
		}
	}
	var calls []uint64
	cfg.OnProgress = func(inputSeq uint64) { calls = append(calls, inputSeq) }
	return mustBoot(t, cfg), calls
}

// recordsAbove returns the records on disk whose last input is above
// seq.
func recordsAbove(t *testing.T, cfg Config, seq uint64) []BatchRecord {
	t.Helper()
	all, err := listRecords(cfg.Layout)
	if err != nil {
		t.Fatal(err)
	}
	out := []BatchRecord{}
	for _, r := range all {
		if r.LastInputSeq > seq {
			out = append(out, r)
		}
	}
	return out
}

func TestBootReadsBatchRecordsOnceOnEachPath(t *testing.T) {
	rolledBack := func(t *testing.T) Config {
		// buildTree commits heights 1..8 with snapshots {3, 7, 8}. The
		// node rewrites the chain from height 6, so boot rolls back to 3.
		cfg := buildTree(t, 4, 8)
		src := newChainSource(12, 0)
		src.rewrite(6, 1)
		cfg.Momenta = src
		cfg.RollbackReorg = []types.Hash{canonHash(8, 0)}
		return cfg
	}

	t.Run("rollback without an anchor", func(t *testing.T) {
		cfg := rolledBack(t)
		want := recordsAbove(t, cfg, 0)[:3]
		rdy, calls := bootOnce(t, cfg)
		if rdy.Position.MomentumHeight != 3 {
			t.Fatalf("rolled back to height %d, want 3", rdy.Position.MomentumHeight)
		}
		if !reflect.DeepEqual(rdy.Unfinalized, want) {
			t.Fatalf("Unfinalized = %+v, want %+v", rdy.Unfinalized, want)
		}
		if len(calls) != 14 {
			t.Fatalf("progress calls = %d, want 14", len(calls))
		}
	})

	t.Run("rollback below the anchor", func(t *testing.T) {
		cfg := rolledBack(t)
		late := bootRecord(t, cfg, 7)
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: late.LastInputSeq, PostStateRoot: late.PostStateRoot}, have: true}
		rdy, calls := bootOnce(t, cfg)
		if rdy.Position.MomentumHeight != 3 || !rdy.VerifyAnchor {
			t.Fatalf("height %d verify %v, want 3 and true", rdy.Position.MomentumHeight, rdy.VerifyAnchor)
		}
		if len(rdy.Unfinalized) != 0 {
			t.Fatalf("Unfinalized = %+v, want none", rdy.Unfinalized)
		}
		if len(calls) != 11 {
			t.Fatalf("progress calls = %d, want 11", len(calls))
		}
	})

	t.Run("re-sync from genesis below the anchor", func(t *testing.T) {
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(8, 0)
		rec4 := bootRecord(t, cfg, 4)
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec4.LastInputSeq, PostStateRoot: rec4.PostStateRoot}, have: true}
		if err := os.Remove(cfg.Layout.Cursor); err != nil {
			t.Fatal(err)
		}
		rdy, calls := bootOnce(t, cfg)
		if !rdy.Fresh || !rdy.VerifyAnchor {
			t.Fatalf("fresh %v verify %v, want true and true", rdy.Fresh, rdy.VerifyAnchor)
		}
		if len(rdy.Unfinalized) != 0 {
			t.Fatalf("Unfinalized = %+v, want none", rdy.Unfinalized)
		}
		if len(calls) != 6 {
			t.Fatalf("progress calls = %d, want 6", len(calls))
		}
	})

	t.Run("crash after the prune mark and part of the removals", func(t *testing.T) {
		cfg := buildTree(t, 4, 6)
		cfg.Momenta = newChainSource(8, 0)
		rec4 := bootRecord(t, cfg, 4)
		if err := writeJSON(cfg.Layout.Pruned, pruneMark{BelowInputSeq: rec4.LastInputSeq}, privateFileMode); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(batchPath(cfg.Layout, 1)); err != nil {
			t.Fatal(err)
		}
		cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec4.LastInputSeq, PostStateRoot: rec4.PostStateRoot}, have: true}
		want := recordsAbove(t, cfg, rec4.LastInputSeq)
		rdy, calls := bootOnce(t, cfg)
		if !reflect.DeepEqual(rdy.Unfinalized, want) || len(want) != 2 {
			t.Fatalf("Unfinalized = %+v, want %+v", rdy.Unfinalized, want)
		}
		if len(calls) != 17 {
			t.Fatalf("progress calls = %d, want 17", len(calls))
		}
	})
}

func TestBootRecoversOnlyBatchesBelowNextBatchID(t *testing.T) {
	cfg := buildTree(t, 4, 6)
	cfg.Momenta = newChainSource(8, 0)
	rec6 := bootRecord(t, cfg, 6)
	saved := beforeBatchScan
	t.Cleanup(func() { beforeBatchScan = saved })
	beforeBatchScan = func() {
		r := rec6
		r.BatchID = 7
		r.FirstInputSeq = rec6.LastInputSeq + 1
		r.LastInputSeq = rec6.LastInputSeq + 1
		if err := writeJSON(batchPath(cfg.Layout, 7), r, readFileMode); err != nil {
			t.Fatal(err)
		}
	}
	rdy := mustBoot(t, cfg)
	if got := unfinalizedIDs(rdy); !reflect.DeepEqual(got, []uint64{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("Unfinalized ids = %v, want [1 2 3 4 5 6]", got)
	}
}

func TestBootHaltsOnASymlinkedCursor(t *testing.T) {
	cfg := buildTree(t, 4, 3)
	cfg.Momenta = newChainSource(6, 0)
	real := cfg.Layout.Cursor + ".real"
	if err := os.Rename(cfg.Layout.Cursor, real); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Base(real), cfg.Layout.Cursor); err != nil {
		t.Fatal(err)
	}
	rdy, err := Boot(cfg)
	if err == nil {
		rdy.Store.Close()
		t.Fatal("Boot read a symlinked cursor")
	}
	if !errors.Is(err, ErrHalted) {
		t.Fatalf("Boot = %v, want ErrHalted", err)
	}
	if err := os.Remove(cfg.Layout.Cursor); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(real, cfg.Layout.Cursor); err != nil {
		t.Fatal(err)
	}
	mustBoot(t, cfg)
}

// bigKind8Bundle encodes a one-record bundle whose record sits under a
// config wider than Phase 1: a chunked input with 300 KiB of chunk data
// and a result with 4097 bytes of return data. It returns the bundle
// and its DAHash.
func bigKind8Bundle(t *testing.T, index uint64, root types.Hash) ([]byte, types.Hash) {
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
	var daHash types.Hash
	copy(daHash[:], crypto.Hash(bundle))
	return bundle, daHash
}

// TestVerifyAgainstRecordDecodesAnyConfig checks the anchor against a
// stored record whose bundle and result a Phase 1 config refuses.
func TestVerifyAgainstRecordDecodesAnyConfig(t *testing.T) {
	root := types.Hash{0xAB}
	bundle, daHash := bigKind8Bundle(t, 9, root)
	cfg := testConfig(t, 0)
	if err := cfg.Bundles.Put(daHash, bundle); err != nil {
		t.Fatalf("Put: %v", err)
	}
	rec := &BatchRecord{BatchID: 1, DAHash: daHash}

	if err := verifyAgainstRecord(cfg, Anchor{LastInputSeq: 9, PostStateRoot: root}, rec); err != nil {
		t.Fatalf("verifyAgainstRecord = %v, want nil", err)
	}
	err := verifyAgainstRecord(cfg, Anchor{LastInputSeq: 9, PostStateRoot: types.Hash{0xCD}}, rec)
	if !errors.Is(err, ErrHalted) {
		t.Fatalf("verifyAgainstRecord with another root = %v, want ErrHalted", err)
	}
}

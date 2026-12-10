package state

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
)

func snapPath(b byte) trie.Path {
	var p trie.Path
	p[0] = b
	return p
}

func newSnapStore(t *testing.T, entries ...domain.StateDiffEntry) *Store {
	t.Helper()
	s := OpenEmpty()
	t.Cleanup(func() { s.Close() })
	if len(entries) > 0 {
		if _, err := s.Apply(entries); err != nil {
			t.Fatalf("Apply: %v", err)
		}
	}
	return s
}

func mustRoot(t *testing.T, s *Store) types.Hash {
	t.Helper()
	r, err := s.Root()
	if err != nil {
		t.Fatalf("Root: %v", err)
	}
	return r
}

func TestSnapshotSaveListOpen(t *testing.T) {
	s := newSnapStore(t,
		domain.StateDiffEntry{Path: snapPath(1), Value: []byte("one")},
		domain.StateDiffEntry{Path: snapPath(2), Value: []byte("two")})
	dir := t.TempDir()
	stf := types.Hash{9}
	hdr := SnapshotHeader{InputSeq: 7, STFSpecHash: stf, Meta: []byte("meta-bytes")}

	name, err := s.SaveSnapshot(dir, hdr)
	if err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	infos, err := ListSnapshots(dir)
	if err != nil || len(infos) != 1 {
		t.Fatalf("ListSnapshots = %v, %v", infos, err)
	}
	if infos[0].Name != name || infos[0].Header.InputSeq != 7 || infos[0].Header.STFSpecHash != stf ||
		!bytes.Equal(infos[0].Header.Meta, hdr.Meta) {
		t.Fatalf("listed header = %+v", infos[0])
	}

	reopened, err := OpenSnapshot(dir, name, stf)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	defer reopened.Close()
	if mustRoot(t, reopened) != mustRoot(t, s) {
		t.Fatalf("reopened root differs from the original")
	}
}

func TestSnapshotPresentEmptyLeaf(t *testing.T) {
	present := newSnapStore(t, domain.StateDiffEntry{Path: snapPath(1), Value: []byte{}})
	absent := newSnapStore(t)
	dir := t.TempDir()
	stf := types.Hash{1}

	name, err := present.SaveSnapshot(dir, SnapshotHeader{STFSpecHash: stf})
	if err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	reopened, err := OpenSnapshot(dir, name, stf)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	defer reopened.Close()

	if mustRoot(t, reopened) != mustRoot(t, present) {
		t.Fatalf("present-empty leaf did not survive the round trip")
	}
	if mustRoot(t, reopened) == mustRoot(t, absent) {
		t.Fatalf("present-empty leaf is indistinguishable from an absent path")
	}
}

func TestSnapshotDeterministicName(t *testing.T) {
	a := newSnapStore(t,
		domain.StateDiffEntry{Path: snapPath(1), Value: []byte("a")},
		domain.StateDiffEntry{Path: snapPath(2), Value: []byte("b")})
	b := newSnapStore(t,
		domain.StateDiffEntry{Path: snapPath(2), Value: []byte("b")},
		domain.StateDiffEntry{Path: snapPath(1), Value: []byte("a")})
	hdr := SnapshotHeader{InputSeq: 3, STFSpecHash: types.Hash{4}}

	n1, err := a.SaveSnapshot(t.TempDir(), hdr)
	if err != nil {
		t.Fatal(err)
	}
	n2, err := b.SaveSnapshot(t.TempDir(), hdr)
	if err != nil {
		t.Fatal(err)
	}
	if n1 != n2 {
		t.Fatalf("names differ: %s vs %s", n1, n2)
	}
}

func TestOpenSnapshotWrongSTFSpecHash(t *testing.T) {
	s := newSnapStore(t, domain.StateDiffEntry{Path: snapPath(1), Value: []byte("a")})
	dir := t.TempDir()
	name, err := s.SaveSnapshot(dir, SnapshotHeader{STFSpecHash: types.Hash{1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSnapshot(dir, name, types.Hash{2}); err == nil {
		t.Fatalf("OpenSnapshot with another stfSpecHash succeeded")
	}
	if infos, err := ListSnapshots(dir); err != nil || len(infos) != 1 {
		t.Fatalf("ListSnapshots = %v, %v; want the file still listed", infos, err)
	}
}

func TestSnapshotFlippedByte(t *testing.T) {
	s := newSnapStore(t, domain.StateDiffEntry{Path: snapPath(1), Value: []byte("abc")})
	dir := t.TempDir()
	stf := types.Hash{1}
	name, err := s.SaveSnapshot(dir, SnapshotHeader{STFSpecHash: stf})
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, name+snapshotExt)
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	body[len(body)-1] ^= 0xFF
	if err := os.WriteFile(file, body, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := OpenSnapshot(dir, name, stf); err == nil {
		t.Fatalf("OpenSnapshot of a corrupted file succeeded")
	}
	if infos, err := ListSnapshots(dir); err != nil || len(infos) != 1 || infos[0].Name != name {
		t.Fatalf("ListSnapshots = %v, %v; want the damaged file listed by its header under %s", infos, err, name)
	}
}

// captureLog redirects the standard logger to a buffer for the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &buf
}

func TestListSnapshotsSkipsAFileItCannotOpen(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("file modes do not restrict the root user")
	}
	s := newSnapStore(t, domain.StateDiffEntry{Path: snapPath(1), Value: []byte("abc")})
	dir := t.TempDir()
	stf := types.Hash{1}
	denied, err := s.SaveSnapshot(dir, SnapshotHeader{InputSeq: 1, STFSpecHash: stf})
	if err != nil {
		t.Fatal(err)
	}
	kept, err := s.SaveSnapshot(dir, SnapshotHeader{InputSeq: 2, STFSpecHash: stf})
	if err != nil {
		t.Fatal(err)
	}
	deniedFile := filepath.Join(dir, denied+snapshotExt)
	if err := os.Chmod(deniedFile, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(deniedFile, 0o644) })
	buf := captureLog(t)

	infos, err := ListSnapshots(dir)
	if err != nil || len(infos) != 1 || infos[0].Name != kept {
		t.Fatalf("ListSnapshots = %v, %v; want only %s and no error", infos, err, kept)
	}
	if want := "state: skip snapshot " + denied + snapshotExt; !strings.Contains(buf.String(), want) {
		t.Fatalf("log %q lacks %q", buf.String(), want)
	}
}

func TestListSnapshotsSkipsNonRegularFiles(t *testing.T) {
	s := newSnapStore(t, domain.StateDiffEntry{Path: snapPath(1), Value: []byte("abc")})
	dir := t.TempDir()
	name, err := s.SaveSnapshot(dir, SnapshotHeader{InputSeq: 1, STFSpecHash: types.Hash{1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "d"+snapshotExt), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(name+snapshotExt, filepath.Join(dir, "l"+snapshotExt)); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(dir, "f"+snapshotExt)
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Logf("no FIFO in the directory: %v", err)
	}
	captureLog(t)

	t.Run("listing", func(t *testing.T) {
		type result struct {
			infos []SnapshotInfo
			err   error
		}
		done := make(chan result, 1)
		go func() {
			infos, err := ListSnapshots(dir)
			done <- result{infos, err}
		}()
		select {
		case r := <-done:
			if r.err != nil || len(r.infos) != 1 || r.infos[0].Name != name {
				t.Fatalf("ListSnapshots = %v, %v; want only %s", r.infos, r.err, name)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("ListSnapshots did not return within 10s")
		}
	})

	t.Run("readHeader", func(t *testing.T) {
		paths := []string{filepath.Join(dir, "d"+snapshotExt)}
		if _, err := os.Lstat(fifo); err == nil {
			paths = append(paths, fifo)
		}
		for _, path := range paths {
			errc := make(chan error, 1)
			go func() {
				_, err := readHeader(path)
				errc <- err
			}()
			select {
			case err := <-errc:
				if err == nil || !strings.Contains(err.Error(), "not a regular file") {
					t.Fatalf("readHeader(%s) = %v, want not a regular file", filepath.Base(path), err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("readHeader(%s) did not return within 10s", filepath.Base(path))
			}
		}
		if _, err := readHeader(filepath.Join(dir, "l"+snapshotExt)); err == nil {
			t.Fatal("readHeader followed a symlink")
		}
	})

	t.Run("readSnapshot", func(t *testing.T) {
		paths := []string{filepath.Join(dir, "d"+snapshotExt)}
		if _, err := os.Lstat(fifo); err == nil {
			paths = append(paths, fifo)
		}
		for _, path := range paths {
			errc := make(chan error, 1)
			go func() {
				_, _, err := readSnapshot(path, nil)
				errc <- err
			}()
			select {
			case err := <-errc:
				if err == nil || !strings.Contains(err.Error(), "not a regular file") {
					t.Fatalf("readSnapshot(%s) = %v, want not a regular file", filepath.Base(path), err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("readSnapshot(%s) did not return within 10s", filepath.Base(path))
			}
		}
		if _, _, err := readSnapshot(filepath.Join(dir, "l"+snapshotExt), nil); err == nil {
			t.Fatal("readSnapshot followed a symlink")
		}
	})
}

func TestSnapshotMetaCap(t *testing.T) {
	s := newSnapStore(t, domain.StateDiffEntry{Path: snapPath(1), Value: []byte("abc")})
	dir := t.TempDir()
	stf := types.Hash{1}
	ok, err := s.SaveSnapshot(dir, SnapshotHeader{InputSeq: 1, STFSpecHash: stf, Meta: make([]byte, maxSnapshotMeta)})
	if err != nil {
		t.Fatal(err)
	}
	over, err := s.SaveSnapshot(dir, SnapshotHeader{InputSeq: 2, STFSpecHash: stf, Meta: make([]byte, maxSnapshotMeta+1)})
	if err != nil {
		t.Fatal(err)
	}
	captureLog(t)
	infos, err := ListSnapshots(dir)
	if err != nil || len(infos) != 1 || infos[0].Name != ok {
		t.Fatalf("ListSnapshots = %v, %v; want only %s", infos, err, ok)
	}
	if _, err := OpenSnapshot(dir, over, stf); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("OpenSnapshot of an oversized Meta = %v, want an error containing \"exceeds\"", err)
	}
}

func TestListSnapshotsMissingDir(t *testing.T) {
	infos, err := ListSnapshots(filepath.Join(t.TempDir(), "absent"))
	if err != nil || len(infos) != 0 {
		t.Fatalf("ListSnapshots = %v, %v", infos, err)
	}
}

// rewriteSnapshotMagic replaces the first eight bytes of the snapshot
// name in dir and, when rename is set, renames the file to the hash of
// its new bytes. It returns the new name.
func rewriteSnapshotMagic(t *testing.T, dir, name, magic string, rename bool) string {
	t.Helper()
	file := filepath.Join(dir, name+snapshotExt)
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	copy(body, magic)
	newName := name
	if rename {
		newName = hex.EncodeToString(crypto.Hash(body))
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, newName+snapshotExt), body, 0o644); err != nil {
		t.Fatal(err)
	}
	return newName
}

func TestSnapshotFormatBeforeSMTv2(t *testing.T) {
	stf := types.Hash{1}
	setup := func(t *testing.T) (string, string) {
		s := newSnapStore(t, domain.StateDiffEntry{Path: snapPath(1), Value: []byte("abc")})
		dir := t.TempDir()
		name, err := s.SaveSnapshot(dir, SnapshotHeader{STFSpecHash: stf})
		if err != nil {
			t.Fatal(err)
		}
		return dir, name
	}

	t.Run("PreviousFormatNamed", func(t *testing.T) {
		dir, name := setup(t)
		name = rewriteSnapshotMagic(t, dir, name, "ZNSNAP01", true)
		_, openErr := OpenSnapshot(dir, name, stf)
		_, listErr := ListSnapshots(dir)
		for what, err := range map[string]error{"OpenSnapshot": openErr, "ListSnapshots": listErr} {
			if !errors.Is(err, ErrSnapshotFormat) {
				t.Fatalf("%s: got %v, want ErrSnapshotFormat", what, err)
			}
			if !strings.Contains(err.Error(), "ZNSNAP01") || !strings.Contains(err.Error(), "smt-v2") {
				t.Fatalf("%s: error %q does not name both formats", what, err)
			}
		}
	})

	t.Run("OtherMagicSkipped", func(t *testing.T) {
		dir, name := setup(t)
		name = rewriteSnapshotMagic(t, dir, name, "ZNSNAPXX", true)
		infos, err := ListSnapshots(dir)
		if err != nil || len(infos) != 0 {
			t.Fatalf("ListSnapshots = %v, %v; want no error and no snapshot", infos, err)
		}
		if _, err := OpenSnapshot(dir, name, stf); err == nil || errors.Is(err, ErrSnapshotFormat) {
			t.Fatalf("OpenSnapshot = %v; want an error that is not ErrSnapshotFormat", err)
		}
	})

	t.Run("PreviousFormatUnderAnyNameNamed", func(t *testing.T) {
		dir, name := setup(t)
		rewriteSnapshotMagic(t, dir, name, "ZNSNAP01", false)
		_, err := ListSnapshots(dir)
		if !errors.Is(err, ErrSnapshotFormat) {
			t.Fatalf("ListSnapshots: got %v, want ErrSnapshotFormat", err)
		}
		if !strings.Contains(err.Error(), "ZNSNAP01") || !strings.Contains(err.Error(), "smt-v2") {
			t.Fatalf("error %q does not name both formats", err)
		}
	})
}

func TestSnapshotWritesCurrentMagic(t *testing.T) {
	s := newSnapStore(t, domain.StateDiffEntry{Path: snapPath(1), Value: []byte("abc")})
	dir := t.TempDir()
	stf := types.Hash{1}
	name, err := s.SaveSnapshot(dir, SnapshotHeader{STFSpecHash: stf})
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(dir, name+snapshotExt))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(body, []byte("ZNSNAP02")) {
		t.Fatalf("snapshot starts with %q, want ZNSNAP02", body[:8])
	}
	if _, err := OpenSnapshot(dir, name, stf); err != nil {
		t.Fatalf("OpenSnapshot of a current snapshot: %v", err)
	}
}

// stepStore returns a store of 100 leaves that each encode to 64 bytes
// (36 bytes plus a 28-byte value), and lowers progressBytes to 64 so
// each leaf is one step.
func stepStore(t *testing.T) *Store {
	t.Helper()
	old := progressBytes
	progressBytes = 64
	t.Cleanup(func() { progressBytes = old })
	entries := make([]domain.StateDiffEntry, 100)
	for i := range entries {
		var p trie.Path
		p[0], p[1] = byte(i>>4), byte(i)
		entries[i] = domain.StateDiffEntry{Path: domain.Path(p), Value: bytes.Repeat([]byte{byte(i)}, 28)}
	}
	return newSnapStore(t, entries...)
}

// referenceEncoding is the snapshot file layout, spelled out: the
// magic, the u64 InputSeq, the 32-byte STFSpecHash, the u32 length of
// Meta and Meta, the u32 leaf count, then each leaf ascending by path
// as its 32-byte path, a u32 value length and the value.
func referenceEncoding(hdr SnapshotHeader, leaves map[trie.Path][]byte) []byte {
	paths := make([]trie.Path, 0, len(leaves))
	size := len(snapshotMagic) + 8 + 32 + 4 + len(hdr.Meta) + 4
	for p, v := range leaves {
		paths = append(paths, p)
		size += 32 + 4 + len(v)
	}
	sort.Slice(paths, func(i, j int) bool { return bytes.Compare(paths[i][:], paths[j][:]) < 0 })

	buf := make([]byte, 0, size)
	buf = append(buf, snapshotMagic...)
	buf = binary.BigEndian.AppendUint64(buf, hdr.InputSeq)
	buf = append(buf, hdr.STFSpecHash[:]...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(hdr.Meta)))
	buf = append(buf, hdr.Meta...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(paths)))
	for _, p := range paths {
		v := leaves[p]
		buf = append(buf, p[:]...)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(v)))
		buf = append(buf, v...)
	}
	return buf
}

func TestSaveSnapshotWritesInSyncedSteps(t *testing.T) {
	s := stepStore(t)
	hdr := SnapshotHeader{InputSeq: 5, STFSpecHash: types.Hash{9}, Meta: []byte("m")}
	dir := t.TempDir()

	type event struct {
		kind string
		size int64
	}
	var log []event
	realSync := syncFile
	t.Cleanup(func() { syncFile = realSync })
	syncFile = func(f *os.File) error {
		info, err := f.Stat()
		if err != nil {
			t.Fatalf("stat during sync: %v", err)
		}
		log = append(log, event{"sync", info.Size()})
		return realSync(f)
	}
	progress := func() {
		tmps, err := filepath.Glob(filepath.Join(dir, ".tmp-*"))
		if err != nil || len(tmps) != 1 {
			t.Fatalf("temporary files at progress = %v, %v; want exactly one", tmps, err)
		}
		info, err := os.Stat(tmps[0])
		if err != nil {
			t.Fatalf("stat at progress: %v", err)
		}
		log = append(log, event{"progress", info.Size()})
	}

	name, err := s.SaveSnapshotWithProgress(dir, hdr, progress)
	if err != nil {
		t.Fatalf("SaveSnapshotWithProgress: %v", err)
	}

	var reported []int64
	for i := 0; i+1 < len(log); i += 2 {
		if log[i].kind != "sync" || log[i+1].kind != "progress" || log[i].size != log[i+1].size {
			t.Fatalf("events %v: want sync then progress at one size, in pairs", log)
		}
		reported = append(reported, log[i+1].size)
	}
	if len(log)%2 != 0 {
		t.Fatalf("events %v: odd count", log)
	}
	if len(reported) < 100 {
		t.Fatalf("%d progress calls, want at least 100", len(reported))
	}
	if reported[0] > int64(progressBytes)+64+57 {
		t.Fatalf("first step ends at %d bytes, want at most %d", reported[0], progressBytes+64+57)
	}
	for i := 1; i < len(reported); i++ {
		if d := reported[i] - reported[i-1]; d <= 0 || d > int64(progressBytes)+63 {
			t.Fatalf("step %d covers %d bytes, want 1 to %d", i, d, progressBytes+63)
		}
	}

	file, err := os.ReadFile(filepath.Join(dir, name+snapshotExt))
	if err != nil {
		t.Fatal(err)
	}
	if reported[len(reported)-1] != int64(len(file)) {
		t.Fatalf("last step ends at %d, file is %d bytes", reported[len(reported)-1], len(file))
	}
	if want := referenceEncoding(hdr, s.leaves); !bytes.Equal(file, want) {
		t.Fatalf("file bytes differ from the reference encoding")
	}
	if name != hex.EncodeToString(crypto.Hash(file)) {
		t.Fatalf("name %s is not the hash of the file", name)
	}
	if tmps, _ := filepath.Glob(filepath.Join(dir, ".tmp-*")); len(tmps) != 0 {
		t.Fatalf("temporary files left: %v", tmps)
	}
	reopened, err := OpenSnapshot(dir, name, hdr.STFSpecHash)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	if mustRoot(t, reopened) != mustRoot(t, s) {
		t.Fatalf("reopened root differs")
	}
}

func TestOpenSnapshotReportsProgress(t *testing.T) {
	s := stepStore(t)
	hdr := SnapshotHeader{InputSeq: 5, STFSpecHash: types.Hash{9}, Meta: []byte("m")}
	dir := t.TempDir()
	name, err := s.SaveSnapshot(dir, hdr)
	if err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	calls := 0
	opened, got, err := OpenSnapshotHeader(dir, name, hdr.STFSpecHash, func() { calls++ })
	if err != nil {
		t.Fatalf("OpenSnapshotHeader: %v", err)
	}
	t.Cleanup(func() { opened.Close() })
	if got.InputSeq != hdr.InputSeq || mustRoot(t, opened) != mustRoot(t, s) {
		t.Fatalf("opened store or header differs")
	}
	if calls < 300 {
		t.Fatalf("%d progress calls, want at least 300: 100 each from reading, decoding and tree building", calls)
	}
}

func TestSnapshotProgressSmallState(t *testing.T) {
	s := newSnapStore(t,
		domain.StateDiffEntry{Path: domain.Path(snapPath(1)), Value: []byte("a")},
		domain.StateDiffEntry{Path: domain.Path(snapPath(2)), Value: []byte("b")})
	hdr := SnapshotHeader{STFSpecHash: types.Hash{9}}
	dir := t.TempDir()

	saves := 0
	name, err := s.SaveSnapshotWithProgress(dir, hdr, func() { saves++ })
	if err != nil || saves != 1 {
		t.Fatalf("save: %d progress calls, err %v; want 1 and nil", saves, err)
	}
	loads := 0
	opened, _, err := OpenSnapshotHeader(dir, name, hdr.STFSpecHash, func() { loads++ })
	if err != nil || loads != 1 {
		t.Fatalf("open: %d progress calls, err %v; want 1 and nil", loads, err)
	}
	opened.Close()

	plain, err := s.SaveSnapshot(dir, hdr)
	if err != nil || plain != name {
		t.Fatalf("SaveSnapshot = %q, %v; want %q", plain, err, name)
	}
	again, err := OpenSnapshot(dir, name, hdr.STFSpecHash)
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	again.Close()
}

func TestOpenSnapshotRefusesAFileThatIsNotRegular(t *testing.T) {
	dir := t.TempDir()
	name := strings.Repeat("ab", 32)
	if err := os.Symlink("/dev/zero", filepath.Join(dir, name+snapshotExt)); err != nil {
		t.Fatal(err)
	}
	_, err := OpenSnapshot(dir, name, types.Hash{})
	if !errors.Is(err, syscall.ELOOP) {
		t.Fatalf("OpenSnapshot of a symlink to a character device = %v, want ELOOP", err)
	}
}

func TestSaveSnapshotWithoutProgressStillSyncsEachStep(t *testing.T) {
	s := stepStore(t)
	hdr := SnapshotHeader{InputSeq: 5, STFSpecHash: types.Hash{9}, Meta: []byte("m")}
	dir := t.TempDir()

	syncs := 0
	realSync := syncFile
	t.Cleanup(func() { syncFile = realSync })
	syncFile = func(f *os.File) error { syncs++; return realSync(f) }

	name, err := s.SaveSnapshot(dir, hdr)
	if err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if syncs < 100 {
		t.Fatalf("%d syncs, want at least 100", syncs)
	}
	file, err := os.ReadFile(filepath.Join(dir, name+snapshotExt))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(file, referenceEncoding(hdr, s.leaves)) {
		t.Fatalf("file bytes differ from the reference encoding")
	}
}

func TestSaveSnapshotNamesTheFileOnlyAfterTheLastStep(t *testing.T) {
	s := stepStore(t)
	hdr := SnapshotHeader{STFSpecHash: types.Hash{9}}
	dir := t.TempDir()

	calls := 0
	progress := func() {
		calls++
		if snaps, _ := filepath.Glob(filepath.Join(dir, "*"+snapshotExt)); len(snaps) != 0 {
			t.Fatalf("snapshot %v is named before the write ends", snaps)
		}
	}
	name, err := s.SaveSnapshotWithProgress(dir, hdr, progress)
	if err != nil || calls < 100 {
		t.Fatalf("save: %d progress calls, err %v", calls, err)
	}
	if _, err := os.Stat(filepath.Join(dir, name+snapshotExt)); err != nil {
		t.Fatalf("snapshot missing after the write: %v", err)
	}
}

func TestSaveSnapshotCrashMidWriteLeavesOnlyATempFile(t *testing.T) {
	s := stepStore(t)
	dir := t.TempDir()

	calls := 0
	crash := func() {
		if calls++; calls == 10 {
			panic("crash")
		}
	}
	func() {
		defer func() { _ = recover() }()
		_, _ = s.SaveSnapshotWithProgress(dir, SnapshotHeader{STFSpecHash: types.Hash{9}}, crash)
	}()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || !strings.HasPrefix(entries[0].Name(), ".tmp-") {
		t.Fatalf("directory holds %v, want one temporary file", entries)
	}
	infos, err := ListSnapshots(dir)
	if err != nil || len(infos) != 0 {
		t.Fatalf("ListSnapshots = %v, %v; want none", infos, err)
	}
}

func TestSaveSnapshotFailedSyncRemovesTheTempFile(t *testing.T) {
	s := stepStore(t)
	dir := t.TempDir()

	syncs := 0
	realSync := syncFile
	t.Cleanup(func() { syncFile = realSync })
	syncFile = func(f *os.File) error {
		if syncs++; syncs == 5 {
			return errors.New("disk full")
		}
		return realSync(f)
	}
	calls := 0
	_, err := s.SaveSnapshotWithProgress(dir, SnapshotHeader{STFSpecHash: types.Hash{9}}, func() { calls++ })
	if err == nil || !strings.Contains(err.Error(), "save snapshot") {
		t.Fatalf("err = %v, want a save snapshot error", err)
	}
	if calls != 4 {
		t.Fatalf("%d progress calls, want 4 (the steps synced before the failure)", calls)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("directory holds %v, want it empty", entries)
	}
}

func TestSaveSnapshotHangInAStepSendsNoProgress(t *testing.T) {
	s := stepStore(t)
	dir := t.TempDir()

	entered := make(chan struct{})
	release := make(chan struct{})
	syncs := 0
	realSync := syncFile
	t.Cleanup(func() { syncFile = realSync })
	syncFile = func(f *os.File) error {
		if syncs++; syncs == 3 {
			close(entered)
			<-release
		}
		return realSync(f)
	}
	var calls atomic.Int64
	done := make(chan error, 1)
	go func() {
		_, err := s.SaveSnapshotWithProgress(dir, SnapshotHeader{STFSpecHash: types.Hash{9}}, func() { calls.Add(1) })
		done <- err
	}()

	<-entered
	if got := calls.Load(); got != 2 {
		t.Fatalf("%d progress calls on entering the third sync, want 2", got)
	}
	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 2 {
		t.Fatalf("%d progress calls while the step hangs, want 2", got)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if calls.Load() < 100 {
		t.Fatalf("%d progress calls after the hang, want at least 100", calls.Load())
	}
}

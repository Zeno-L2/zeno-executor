package state

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"syscall"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"golang.org/x/crypto/sha3"
)

const (
	snapshotMagic      = "ZNSNAP02"
	smtV1SnapshotMagic = "ZNSNAP01"
	snapshotExt        = ".snap"
)

// TreeFormat is the state tree format of every root and proof this
// package computes.
const TreeFormat = "smt-v2"

// ErrSnapshotFormat marks a snapshot written in a format this build
// does not read.
var ErrSnapshotFormat = errors.New("snapshot format is not " + TreeFormat)

// SnapshotHeader is the tag block a snapshot file carries. This package
// interprets only STFSpecHash, which guards loading; InputSeq and Meta
// are recorded verbatim and handed back unchanged, for the recovery
// layer's own bookkeeping.
type SnapshotHeader struct {
	// InputSeq is the last globalInputIndex whose effects the snapshotted leaf set includes.
	InputSeq    uint64
	STFSpecHash types.Hash
	// Meta is caller-defined bytes stored with the snapshot and returned by ListSnapshots.
	Meta []byte
}

// SnapshotInfo is one snapshot file's name and header.
type SnapshotInfo struct {
	Name   string
	Header SnapshotHeader
}

// progressBytes is how many bytes of snapshot encoding one step of a
// snapshot write or load covers. A leaf counts at its encoded size,
// 36 bytes plus its value. It is a variable so this package's tests
// can lower it.
var progressBytes = 8 << 20

// meter calls progress each time the work added since its last call
// reaches progressBytes. A nil meter, or one whose progress is nil,
// does nothing.
type meter struct {
	progress func()
	n        int
}

// add counts n bytes of work and calls progress once the count since
// the last call reaches progressBytes.
func (m *meter) add(n int) {
	if m == nil || m.progress == nil {
		return
	}
	m.n += n
	if m.n >= progressBytes {
		m.n = 0
		m.progress()
	}
}

// tick calls progress and restarts the count.
func (m *meter) tick() {
	if m == nil || m.progress == nil {
		return
	}
	m.n = 0
	m.progress()
}

// syncFile fsyncs f. It is a variable so this package's tests can
// observe each sync.
var syncFile = func(f *os.File) error { return f.Sync() }

// SaveSnapshot is SaveSnapshotWithProgress with no progress function.
func (s *Store) SaveSnapshot(dir string, hdr SnapshotHeader) (string, error) {
	return s.SaveSnapshotWithProgress(dir, hdr, nil)
}

// SaveSnapshotWithProgress writes the store's complete leaf set to
// dir, tagged with hdr, under a name that is the hex SHA3-256 of the
// file's own bytes, and returns that name. Leaves are written
// ascending by path, so the same leaf set always produces the same
// file. It writes a temporary file in steps of progressBytes, and
// after each step it syncs the file and then calls progress, when
// non-nil. It then renames the file to its name and syncs dir. A
// crash never leaves a snapshot a later boot could load in part, and
// the final sync flushes at most one step.
func (s *Store) SaveSnapshotWithProgress(dir string, hdr SnapshotHeader, progress func()) (string, error) {
	type leaf struct {
		path  trie.Path
		value []byte
	}
	size := len(snapshotMagic) + 8 + 32 + 4 + len(hdr.Meta) + 4
	// Values are shared, not copied: Apply replaces a leaf's value and
	// never writes into one.
	s.mu.RLock()
	entries := make([]leaf, 0, len(s.leaves))
	for p, v := range s.leaves {
		entries = append(entries, leaf{p, v})
		size += 32 + 4 + len(v)
	}
	s.mu.RUnlock()
	slices.SortFunc(entries, func(a, b leaf) int { return bytes.Compare(a.path[:], b.path[:]) })

	name, err := func() (string, error) {
		f, err := os.CreateTemp(dir, ".tmp-*")
		if err != nil {
			return "", err
		}
		tmp := f.Name()
		fail := func(err error) (string, error) {
			f.Close()
			os.Remove(tmp)
			return "", err
		}
		h := sha3.New256()
		m := &meter{progress: progress}
		buf := make([]byte, 0, min(progressBytes, size))
		flush := func() error {
			h.Write(buf)
			if _, err := f.Write(buf); err != nil {
				return err
			}
			if err := syncFile(f); err != nil {
				return err
			}
			m.tick()
			buf = buf[:0]
			return nil
		}

		buf = append(buf, snapshotMagic...)
		buf = binary.BigEndian.AppendUint64(buf, hdr.InputSeq)
		buf = append(buf, hdr.STFSpecHash[:]...)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(hdr.Meta)))
		buf = append(buf, hdr.Meta...)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(entries)))
		for _, e := range entries {
			buf = append(buf, e.path[:]...)
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(e.value)))
			buf = append(buf, e.value...)
			if len(buf) >= progressBytes {
				if err := flush(); err != nil {
					return fail(err)
				}
			}
		}
		if len(buf) > 0 {
			if err := flush(); err != nil {
				return fail(err)
			}
		}
		if err := f.Close(); err != nil {
			os.Remove(tmp)
			return "", err
		}
		name := hex.EncodeToString(h.Sum(nil))
		if err := os.Rename(tmp, filepath.Join(dir, name+snapshotExt)); err != nil {
			os.Remove(tmp)
			return "", err
		}
		return name, syncDir(dir)
	}()
	if err != nil {
		return "", fmt.Errorf("state: save snapshot: %w", err)
	}
	return name, nil
}

// ListSnapshots returns the header of every snapshot in dir whose
// header reads, ascending by InputSeq. It reads each file's header
// only: it does not check that a file's bytes hash to its name,
// which OpenSnapshot does before it loads one. A file that is not
// regular, cannot be opened, or has a malformed header is logged
// and skipped rather than reported: a snapshot is a cache of
// derivable state, so an unreadable one is not itself a fault. A
// header in the format before the smt-v2 state tree is the
// exception: the listing fails with an error wrapping
// ErrSnapshotFormat, so the format is named. dir not existing
// yields no snapshots and no error.
func ListSnapshots(dir string) ([]SnapshotInfo, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("state: list snapshots in %s: %w", dir, err)
	}

	var out []SnapshotInfo
	for _, e := range entries {
		fileName := e.Name()
		if !strings.HasSuffix(fileName, snapshotExt) {
			continue
		}
		name := strings.TrimSuffix(fileName, snapshotExt)
		hdr, err := readHeader(filepath.Join(dir, fileName))
		if errors.Is(err, ErrSnapshotFormat) {
			return nil, fmt.Errorf("state: snapshot %s: %w", name, err)
		}
		if err != nil {
			log.Printf("state: skip snapshot %s: %v", fileName, err)
			continue
		}
		out = append(out, SnapshotInfo{Name: name, Header: hdr})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Header.InputSeq != out[j].Header.InputSeq {
			return out[i].Header.InputSeq < out[j].Header.InputSeq
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// OpenSnapshot opens a store seeded from the snapshot dir/name. It
// fails when the file's bytes do not hash to name, and when the
// snapshot's STFSpecHash differs from stfSpecHash: a snapshot produced
// by a different STF is never loaded. A snapshot in the format before
// the smt-v2 state tree fails with an error wrapping ErrSnapshotFormat.
func OpenSnapshot(dir, name string, stfSpecHash types.Hash) (*Store, error) {
	store, _, err := OpenSnapshotHeader(dir, name, stfSpecHash, nil)
	return store, err
}

// OpenSnapshotHeader is OpenSnapshot that also returns the header of
// the bytes it verified, so a caller reads the header from the same
// bytes that hashed to name. It calls progress, when non-nil, after
// every progressBytes of the file it reads, of the leaves it decodes
// and of the leaves it inserts into the tree, and once more when the
// store is built.
func OpenSnapshotHeader(dir, name string, stfSpecHash types.Hash, progress func()) (*Store, SnapshotHeader, error) {
	m := &meter{progress: progress}
	body, sum, err := readSnapshot(filepath.Join(dir, name+snapshotExt), m)
	if err != nil {
		return nil, SnapshotHeader{}, fmt.Errorf("state: read snapshot %s: %w", name, err)
	}
	if hex.EncodeToString(sum) != name {
		return nil, SnapshotHeader{}, fmt.Errorf("state: snapshot %s: bytes do not hash to the file name", name)
	}
	hdr, leaves, err := decodeSnapshot(body, m)
	if err != nil {
		return nil, SnapshotHeader{}, fmt.Errorf("state: snapshot %s: %w", name, err)
	}
	if hdr.STFSpecHash != stfSpecHash {
		return nil, SnapshotHeader{}, fmt.Errorf("state: snapshot %s is tagged stfSpecHash %s, want %s", name, hdr.STFSpecHash, stfSpecHash)
	}
	store := newStore(leaves, m)
	m.tick()
	return store, hdr, nil
}

// readSnapshot reads the regular file at path to its end in reads of
// at most progressBytes, adding each read's length to m, and returns
// the bytes and their SHA3-256. Like readHeader, it never follows a
// symlink at path and never blocks on a FIFO, so a file swapped in
// after readHeader checked it is refused too.
func readSnapshot(path string, m *meter) ([]byte, []byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%s is not a regular file", filepath.Base(path))
	}
	h := sha3.New256()
	body := make([]byte, 0, info.Size()+1)
	for {
		if len(body) == cap(body) {
			body = append(body, 0)[:len(body)]
		}
		end := min(len(body)+progressBytes, cap(body))
		n, err := f.Read(body[len(body):end])
		h.Write(body[len(body) : len(body)+n])
		body = body[:len(body)+n]
		m.add(n)
		if err == io.EOF {
			return body, h.Sum(nil), nil
		}
		if err != nil {
			return nil, nil, err
		}
	}
}

// OpenEmpty returns a store with an empty leaf set. It is the genesis
// path: a first boot seeds the domain's StateInit into it.
func OpenEmpty() *Store {
	return newStore(make(map[trie.Path][]byte), nil)
}

// maxSnapshotMeta bounds a snapshot header's Meta. The recovery
// layer's Meta is a Position of under 1 KiB and the gateway's is 8
// bytes, so a larger length is a damaged header.
const maxSnapshotMeta = 64 << 10

// decodeHeader reads a snapshot's header from r, which holds size
// bytes from the start of the file: the magic, InputSeq,
// STFSpecHash and Meta. A header in the format before the smt-v2
// state tree is an error wrapping ErrSnapshotFormat.
func decodeHeader(r io.Reader, size int64) (SnapshotHeader, error) {
	var hdr SnapshotHeader

	magic := make([]byte, len(snapshotMagic))
	if _, err := io.ReadFull(r, magic); err != nil {
		return hdr, errors.New("bad magic")
	}
	switch string(magic) {
	case snapshotMagic:
	case smtV1SnapshotMagic:
		return hdr, fmt.Errorf("%w: it is %s, written for the smt-v1 state tree; this build reads %s", ErrSnapshotFormat, smtV1SnapshotMagic, snapshotMagic)
	default:
		return hdr, errors.New("bad magic")
	}
	var fixed [8 + 32 + 4]byte
	if _, err := io.ReadFull(r, fixed[:]); err != nil {
		return hdr, errors.New("truncated header")
	}
	hdr.InputSeq = binary.BigEndian.Uint64(fixed[:8])
	copy(hdr.STFSpecHash[:], fixed[8:40])
	metaLen := binary.BigEndian.Uint32(fixed[40:44])
	if metaLen > maxSnapshotMeta {
		return hdr, fmt.Errorf("meta of %d bytes exceeds %d", metaLen, maxSnapshotMeta)
	}
	if int64(metaLen) > size-int64(len(snapshotMagic))-int64(len(fixed)) {
		return hdr, errors.New("truncated meta")
	}
	hdr.Meta = make([]byte, metaLen)
	if _, err := io.ReadFull(r, hdr.Meta); err != nil {
		return hdr, errors.New("truncated meta")
	}
	return hdr, nil
}

// readHeader reads the header of the snapshot file at path. It never
// follows a symlink at path, never blocks on a FIFO, and rejects any
// file that is not regular.
func readHeader(path string) (SnapshotHeader, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return SnapshotHeader{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return SnapshotHeader{}, err
	}
	if !info.Mode().IsRegular() {
		return SnapshotHeader{}, fmt.Errorf("%s is not a regular file", filepath.Base(path))
	}
	return decodeHeader(f, info.Size())
}

func decodeSnapshot(b []byte, m *meter) (SnapshotHeader, map[trie.Path][]byte, error) {
	r := bytes.NewReader(b)
	hdr, err := decodeHeader(r, int64(len(b)))
	if err != nil {
		return hdr, nil, err
	}

	var count [4]byte
	if _, err := io.ReadFull(r, count[:]); err != nil {
		return hdr, nil, errors.New("truncated leaf count")
	}
	n := binary.BigEndian.Uint32(count[:])
	// Every leaf takes at least 36 bytes, so a count the remaining bytes cannot hold is
	// rejected before it sizes an allocation.
	if int64(n)*36 > int64(r.Len()) {
		return hdr, nil, errors.New("leaf count exceeds file size")
	}

	leaves := make(map[trie.Path][]byte, n)
	var prev trie.Path
	for i := uint32(0); i < n; i++ {
		var entry [32 + 4]byte
		if _, err := io.ReadFull(r, entry[:]); err != nil {
			return hdr, nil, fmt.Errorf("truncated leaf %d", i)
		}
		var p trie.Path
		copy(p[:], entry[:32])
		if i > 0 && bytes.Compare(prev[:], p[:]) >= 0 {
			return hdr, nil, fmt.Errorf("leaf %d is not in ascending path order", i)
		}
		prev = p
		valueLen := binary.BigEndian.Uint32(entry[32:])
		if int64(valueLen) > int64(r.Len()) {
			return hdr, nil, fmt.Errorf("truncated leaf %d value", i)
		}
		v := make([]byte, valueLen)
		if _, err := io.ReadFull(r, v); err != nil {
			return hdr, nil, fmt.Errorf("truncated leaf %d value", i)
		}
		leaves[p] = v
		m.add(36 + int(valueLen))
	}
	if r.Len() != 0 {
		return hdr, nil, fmt.Errorf("%d trailing bytes", r.Len())
	}
	return hdr, leaves, nil
}

// syncDir fsyncs dir itself, which is what makes a rename inside it durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

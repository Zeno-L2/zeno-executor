package recovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// summedRecord is a record with every field set, and the bytes Commit
// writes for it.
func summedRecord(t *testing.T) (BatchRecord, []byte) {
	t.Helper()
	c := unfinalizedCommitment(3, 10, 12)
	c.ReceiptRoot, c.OutboxRoot, c.FeeTotal = types.Hash{0x40}, types.Hash{0x50}, codec.U256{31: 5}
	rec := recordOf(t, c, true)
	rec.InputFees = []InputFee{{InputSeq: 11, Fee: big.NewInt(5)}}
	summed, err := withChecksum(rec)
	if err != nil {
		t.Fatal(err)
	}
	data, err := encodeJSON(summed)
	if err != nil {
		t.Fatal(err)
	}
	return rec, data
}

// TestReadBatchRecordFindsEveryChangedByte changes each byte of a record
// in turn to others the JSON, hex and base64 decoders take. A read may
// return the record as it was written, and nothing else.
func TestReadBatchRecordFindsEveryChangedByte(t *testing.T) {
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	want, data := summedRecord(t)
	read := func(b []byte) (BatchRecord, bool, error) {
		if err := os.WriteFile(batchPath(l, want.BatchID), b, readFileMode); err != nil {
			t.Fatal(err)
		}
		return ReadBatchRecord(l, want.BatchID)
	}
	if got, ok, err := read(data); err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Fatalf("the unchanged record = %+v, %v, %v, want %+v", got, ok, err, want)
	}
	damaged := 0
	for i := range data {
		for _, b := range []byte("0d1Aa9 \n\x00") {
			if data[i] == b {
				continue
			}
			changed := bytes.Clone(data)
			changed[i] = b
			got, ok, err := read(changed)
			switch {
			case err != nil:
				if !errors.Is(err, errDamaged) {
					t.Fatalf("byte %d as %q: %v, want an error wrapping errDamaged", i, b, err)
				}
				damaged++
			case !ok || !reflect.DeepEqual(got, want):
				t.Fatalf("byte %d as %q: read %+v, %v without an error, want %+v", i, b, got, ok, want)
			}
		}
	}
	if damaged == 0 {
		t.Fatal("no change was found")
	}
}

// TestBatchRecordChecksumFormat pins the checksum: a record written by
// one build is read by the next.
func TestBatchRecordChecksumFormat(t *testing.T) {
	l, err := NewLayout(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	const zeros = "0000000000000000000000000000000000000000000000000000000000000000"
	file := `{
  "batchId": 3,
  "lastInputSeq": 12,
  "aLaterField": [1, 2],
  "checksum": "` + zeros + `"
}`
	want := BatchRecord{BatchID: 3, LastInputSeq: 12}
	sum := types.NewHash([]byte(file)).String()
	for name, tc := range map[string]struct {
		file string
		ok   bool
	}{
		"no checksum, as an earlier build wrote it": {strings.Replace(file, ",\n  \"checksum\": \""+zeros+"\"", "", 1), true},
		"zeros":             {file, true},
		"its checksum":      {strings.Replace(file, zeros, sum, 1), true},
		"another checksum":  {strings.Replace(file, zeros, types.Hash{1}.String(), 1), false},
		"a changed unknown": {strings.Replace(strings.Replace(file, zeros, sum, 1), "[1, 2]", "[1, 3]", 1), false},
	} {
		if err := os.WriteFile(batchPath(l, 3), []byte(tc.file), readFileMode); err != nil {
			t.Fatal(err)
		}
		got, ok, err := ReadBatchRecord(l, 3)
		if tc.ok && (err != nil || !ok || !reflect.DeepEqual(got, want)) {
			t.Errorf("%s: %+v, %v, %v, want %+v", name, got, ok, err, want)
		}
		if !tc.ok && !errors.Is(err, errDamaged) {
			t.Errorf("%s: %v, want an error wrapping errDamaged", name, err)
		}
	}
}

// changeValue replaces the value of key in the JSON file at path by one of
// the same length that decodes.
func changeValue(t *testing.T, path, key, old, new string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	from := []byte("\"" + key + "\": " + old)
	if !bytes.Contains(data, from) {
		t.Fatalf("%s holds no %s", data, from)
	}
	if err := os.WriteFile(path, bytes.Replace(data, from, []byte("\""+key+"\": "+new), 1), readFileMode); err != nil {
		t.Fatal(err)
	}
}

// TestBootHaltsOnADamagedRecord changes one field of a record that boot
// uses without another copy to compare it with.
func TestBootHaltsOnADamagedRecord(t *testing.T) {
	for _, step := range []string{"batch record", "recut.json"} {
		t.Run(step, func(t *testing.T) {
			f := newReplaceFixture(t)
			path := batchPath(f.cfg.Layout, 1)
			if step == "recut.json" {
				// The commit is cut short after recut.json, and boot
				// writes the record from there.
				defer func(old func(uint64) error) { afterReplacedRecord = old }(afterReplacedRecord)
				cut := errors.New("cut short")
				afterReplacedRecord = func(uint64) error { return cut }
				if err := f.commitB(t); !errors.Is(err, cut) {
					t.Fatalf("Commit B: %v", err)
				}
				path = f.cfg.Layout.Recut
				changeValue(t, path, "lastInputSeq", "7,\n      \"preStateRoot\"", "8,\n      \"preStateRoot\"")
			} else {
				changeValue(t, path, "lastInputSeq", "3", "2")
			}
			_, err := Boot(f.cfg)
			if !errors.Is(err, ErrHalted) || !strings.Contains(err.Error(), "00000000000000000001.json: the file is damaged") ||
				!strings.Contains(err.Error(), "remove "+f.cfg.Layout.Root+" and re-sync") {
				t.Fatalf("Boot = %v, want a halt that names record 1 and the re-sync remedy", err)
			}
		})
	}
}

// TestRecordsOfACommitCarryAChecksum reads the files themselves: a read
// takes a record without a checksum too.
func TestRecordsOfACommitCarryAChecksum(t *testing.T) {
	f := newReplaceFixture(t)
	if err := f.commitB(t); err != nil {
		t.Fatal(err)
	}
	for id := range uint64(2) {
		data, err := os.ReadFile(batchPath(f.cfg.Layout, id))
		if err != nil {
			t.Fatal(err)
		}
		var rec BatchRecord
		if err := json.Unmarshal(data, &rec); err != nil || rec.Checksum == (types.Hash{}) {
			t.Fatalf("%s holds checksum %s, %v", filepath.Base(batchPath(f.cfg.Layout, id)), rec.Checksum, err)
		}
	}
	for _, r := range f.recordsB {
		if r.Checksum != (types.Hash{}) {
			t.Fatal("Commit changed its caller's records")
		}
	}
}

// TestBootNamesTheRemedyForADamagedFile damages each other file boot
// reads, in a directory that boots without it.
func TestBootNamesTheRemedyForADamagedFile(t *testing.T) {
	cut := func(b []byte) []byte { return b[:len(b)/2] }
	flip := func(b []byte) []byte { b[len(b)-1] ^= 1; return b }
	set := func(old, new string) func([]byte) []byte {
		return func(b []byte) []byte {
			if !bytes.Contains(b, []byte(old)) {
				t.Fatalf("%s holds no %s", b, old)
			}
			return bytes.Replace(b, []byte(old), []byte(new), 1)
		}
	}
	one := func(dir string) func(Layout) string {
		return func(l Layout) string {
			files, err := filepath.Glob(filepath.Join(l.Root, dir, "*"))
			if err != nil || len(files) == 0 {
				t.Fatalf("%s: %v, %v", dir, files, err)
			}
			return files[len(files)-1]
		}
	}
	for name, tc := range map[string]struct {
		path   func(Layout) string
		damage func([]byte) []byte
	}{
		"a cut cursor":                {func(l Layout) string { return l.Cursor }, cut},
		"a cursor without its root":   {func(l Layout) string { return l.Cursor }, set("postStateRoot", "postStateRoof")},
		"a cursor without its height": {func(l Layout) string { return l.Cursor }, set("momentumHeight", "momentumHeighs")},
		"a cursor with another root":  {func(l Layout) string { return l.Cursor }, set(`"postStateRoot": "`, `"postStateRoot": "`+strings.Repeat("ab", 32)+`", "x": "`)},
		"a cut window.json":           {func(l Layout) string { return l.Momenta }, cut},
		"a gap in window.json":        {func(l Layout) string { return l.Momenta }, set(`"height": 1`, `"height": 9`)},
		"a cut meta.json":             {func(l Layout) string { return l.Meta }, cut},
		"a cut batch record":          {func(l Layout) string { return batchPath(l, 3) }, cut},
		"a changed snapshot":          {one("snapshots"), flip},
		"the anchor's bundle": {func(l Layout) string {
			rec, ok, err := ReadBatchRecord(l, 2)
			if err != nil || !ok {
				t.Fatalf("record 2: %v, %v", ok, err)
			}
			return BundlePath(l.Bundles, rec.DAHash)
		}, flip},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := buildTree(t, 4, 3)
			cfg.Momenta = newChainSource(6, 0)
			rec := bootRecord(t, cfg, 2)
			cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec.LastInputSeq, PostStateRoot: rec.PostStateRoot}, have: true}
			rdy, err := Boot(cfg)
			if err != nil {
				t.Fatalf("Boot of the sound directory: %v", err)
			}
			rdy.Store.Close()
			snaps, err := listPositioned(cfg.Layout)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range snaps[:len(snaps)-1] {
				if err := removeSnapshot(cfg.Layout, s.info.Name); err != nil {
					t.Fatal(err)
				}
			}
			path := tc.path(cfg.Layout)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, tc.damage(data), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err = Boot(cfg); !errors.Is(err, ErrHalted) || strings.Count(err.Error(), "stop the executor, remove "+cfg.Layout.Root+" and re-sync") != 1 {
				t.Fatalf("Boot = %v, want a halt with the re-sync remedy once", err)
			}
		})
	}
}

func TestUnloadableSnapshotNamesTheRemedy(t *testing.T) {
	l := Layout{Root: "/x/1"}
	pos := Position{LastInputSeq: 7}
	damaged := haltUnloadable(l, pos, errors.New("bytes do not hash to the file name"))
	if !errors.Is(damaged, ErrHalted) || !strings.Contains(damaged.Error(), "bytes do not hash to the file name: stop the executor, remove /x/1 and re-sync") {
		t.Errorf("a damaged snapshot: %v", damaged)
	}
	unread := haltUnloadable(l, pos, &os.PathError{Op: "read", Path: "/x/1/snapshots/a.snap", Err: syscall.EIO})
	if !errors.Is(unread, ErrHalted) || !strings.Contains(unread.Error(), syscall.EIO.Error()) || strings.Contains(unread.Error(), "re-sync") {
		t.Errorf("a snapshot the file system fails to read: %v", unread)
	}
}

// TestBootFinishesARecutOfALaterBuild has recut.json hold records with a
// field this build does not know, covered by their checksums.
func TestBootFinishesARecutOfALaterBuild(t *testing.T) {
	f := newReplaceFixture(t)
	defer func(old func(uint64) error) { afterReplacedRecord = old }(afterReplacedRecord)
	cut := errors.New("cut short")
	afterReplacedRecord = func(uint64) error { return cut }
	if err := f.commitB(t); !errors.Is(err, cut) {
		t.Fatalf("Commit B: %v", err)
	}
	type laterRecord struct {
		BatchRecord
		Later    int        `json:"later"`
		Checksum types.Hash `json:"checksum"`
	}
	var want [][]byte
	var records []laterRecord
	for _, rec := range f.recordsB {
		later := laterRecord{BatchRecord: rec, Later: 1}
		data, err := encodeJSON(later)
		if err != nil {
			t.Fatal(err)
		}
		later.Checksum = types.NewHash(data)
		if data, err = encodeJSON(later); err != nil {
			t.Fatal(err)
		}
		want, records = append(want, data), append(records, later)
	}
	var journal map[string]json.RawMessage
	if found, err := readJSON(f.cfg.Layout.Recut, maxRecutSize, &journal); err != nil || !found {
		t.Fatalf("recut.json: %v, %v", found, err)
	}
	raw, err := json.Marshal(records)
	if err != nil {
		t.Fatal(err)
	}
	journal["records"] = raw
	if err := writeJSON(f.cfg.Layout.Recut, journal, privateFileMode); err != nil {
		t.Fatal(err)
	}

	mustBoot(t, f.cfg)
	for i, rec := range f.recordsB {
		got, err := os.ReadFile(batchPath(f.cfg.Layout, rec.BatchID))
		if err != nil || !bytes.Equal(got, want[i]) {
			t.Errorf("record %d = %s, %v, want the later build's %s", rec.BatchID, got, err, want[i])
		}
	}
}

// TestMissingAnchorBundleNamesNoRemedy: a bundle that is not there may be
// on a volume that is not mounted.
func TestMissingAnchorBundleNamesNoRemedy(t *testing.T) {
	cfg := buildTree(t, 4, 3)
	cfg.Momenta = newChainSource(6, 0)
	rec := bootRecord(t, cfg, 2)
	cfg.Anchors = &fakeAnchors{anchor: Anchor{LastInputSeq: rec.LastInputSeq, PostStateRoot: rec.PostStateRoot}, have: true}
	if err := os.Remove(BundlePath(cfg.Layout.Bundles, rec.DAHash)); err != nil {
		t.Fatal(err)
	}
	if err := mustHalt(t, cfg); !strings.Contains(err.Error(), "bundle of batch 2") || strings.Contains(err.Error(), "re-sync") {
		t.Fatalf("Boot = %v, want a halt over batch 2's bundle without the re-sync remedy", err)
	}
}

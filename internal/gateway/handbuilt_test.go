package gateway

import (
	"bytes"
	"encoding/binary"
	"math"
	"sort"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
	"golang.org/x/crypto/sha3"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// fieldBuf builds bytes field by field: fixed-width big-endian
// integers and u32-length-prefixed byte strings. mark records the
// offset of the last byte written, under a name.
type fieldBuf struct {
	buf []byte
	at  map[string]int
}

func newFieldBuf() *fieldBuf { return &fieldBuf{at: map[string]int{}} }

func (b *fieldBuf) u8(v uint8)   { b.buf = append(b.buf, v) }
func (b *fieldBuf) u16(v uint16) { b.buf = binary.BigEndian.AppendUint16(b.buf, v) }
func (b *fieldBuf) u32(v uint32) { b.buf = binary.BigEndian.AppendUint32(b.buf, v) }
func (b *fieldBuf) u64(v uint64) { b.buf = binary.BigEndian.AppendUint64(b.buf, v) }
func (b *fieldBuf) raw(p []byte) { b.buf = append(b.buf, p...) }

func (b *fieldBuf) bytes(p []byte) {
	b.u32(uint32(len(p)))
	b.raw(p)
}

func (b *fieldBuf) mark(name string) { b.at[name] = len(b.buf) - 1 }

// inline appends inner's bytes and carries its marks over, moved to
// their place in b.
func (b *fieldBuf) inline(inner *fieldBuf) {
	base := len(b.buf)
	b.raw(inner.buf)
	for name, off := range inner.at {
		b.at[name] = base + off
	}
}

// nest appends inner as a length-prefixed byte string.
func (b *fieldBuf) nest(inner *fieldBuf) {
	b.u32(uint32(len(inner.buf)))
	b.inline(inner)
}

func u32b(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }

// sum is the SHA3-256 of the concatenated parts.
func sum(parts ...[]byte) [32]byte {
	h := sha3.New256()
	for _, p := range parts {
		h.Write(p)
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// leaf is a state tree leaf: a 0x00 prefix, the path, the value length
// and the hash of the value.
func leaf(path [32]byte, v []byte) [32]byte {
	vh := sum(v)
	return sum([]byte{0x00}, path[:], u32b(uint32(len(v))), vh[:])
}

// node is a state tree node at a bit level.
func node(level byte, l, r [32]byte) [32]byte {
	return sum([]byte{0x01}, []byte{level}, l[:], r[:])
}

// mleaf and mnode are the receipt, event and outbox tree hashes.
func mleaf(e []byte) [32]byte { return sum([]byte{0x00}, e) }

func mnode(a, b [32]byte) [32]byte { return sum([]byte{0x01}, a[:], b[:]) }

func x32(b byte) [32]byte { return [32]byte(bytes.Repeat([]byte{b}, 32)) }

// handBuilt returns a batch of three inputs (global indexes 7, 8 and
// 9), its receipt sidecar and its Settlement entry, and the offset of
// the last byte of each field the checks bind, under names that start
// with "b:" for the bundle and "s:" for the sidecar. The bytes follow
// the protocol's canonical bundle, execution result, receipt and
// smt-v2 proof layouts, written field by field without the codec, so a
// fault the codec's encoders and decoders share shows here.
//
// An execution result's claimed_deposit and a receipt's contract_id,
// code_hash, status, gas_used and abort_code have no mark: checkBatch
// compares none of them with anything, so only the daHash or
// receiptRoot binds them.
func handBuilt() (bundle, sidecar []byte, entry definition.BatchEntry, at map[string]int) {
	z32 := [32]byte{}
	c, topic, target, codeHash := x32(0xC0), x32(0x70), x32(0x71), x32(0xCD)
	s7, s8, s9 := x32(0x07), x32(0x08), x32(0x09)
	k1 := x32(0xAA)
	k2 := k1
	k2[1] = 0xAE
	p8 := append(bytes.Repeat([]byte{0x7A}, 15360), "abc"...)
	l1 := leaf(k1, []byte("v1"))
	l2 := leaf(k2, nil)
	n := node(13, l1, l2)
	var lv13 [32]byte
	lv13[1] = 0x04
	v1h, e0 := sum([]byte("v1")), sum(nil)

	event7 := newFieldBuf()
	event7.raw(c[:])
	event7.mark("b:7 er event contract")
	event7.u64(7)
	event7.u32(0)
	event7.u32(1)
	event7.raw(topic[:])
	event7.mark("b:7 er event topic")
	event7.bytes([]byte("e"))
	event7.mark("b:7 er event data")
	outbox7 := newFieldBuf()
	outbox7.raw(c[:])
	outbox7.mark("b:7 er outbox source")
	outbox7.u64(7)
	outbox7.u32(0)
	outbox7.u8(0)
	outbox7.raw(target[:])
	outbox7.mark("b:7 er outbox target")
	outbox7.bytes([]byte("m"))
	outbox7.mark("b:7 er outbox payload")

	// Record 7: a CallL2 on the empty state, with a form 0 witness.
	in7 := newFieldBuf()
	in7.u8(0)
	in7.raw(s7[:])
	in7.raw(c[:])
	in7.u64(100000)
	in7.raw(z32[:])
	in7.raw(z32[:])
	in7.bytes([]byte("hi"))
	in7.mark("b:7 payload")
	er7 := newFieldBuf()
	er7.u16(1)
	er7.u64(7)
	er7.mark("b:7 er gidx")
	er7.raw(z32[:])
	er7.mark("b:7 er pre")
	er7.raw(l1[:])
	er7.mark("b:7 er post")
	er7.u32(1)
	er7.raw(k1[:])
	er7.mark("b:7 er key")
	er7.bytes([]byte("v1"))
	er7.mark("b:7 er value")
	er7.u32(1)
	er7.inline(event7)
	er7.u32(1)
	er7.inline(outbox7)
	er7.bytes([]byte("r"))
	er7.mark("b:7 er return")
	er7.raw(z32[:])
	proof7 := newFieldBuf()
	proof7.u8(0)
	proof7.raw(z32[:])
	proof7.mark("b:7 proof")
	rec7 := newFieldBuf()
	rec7.u64(7)
	rec7.mark("b:7 gidx")
	rec7.nest(in7)
	rec7.u32(1)
	rec7.raw(k1[:])
	rec7.mark("b:7 key")
	rec7.u8(0)
	rec7.mark("b:7 form")
	rec7.nest(proof7)
	rec7.nest(er7)

	// Record 8: a ChunkedInputFinalize of two chunks, with a form 1
	// witness for the present key and a form 0 witness for an absent
	// key whose proof ends at it.
	ph := sum(p8)
	ca, cb := sum(p8[:15360]), sum(p8[15360:])
	chunks := sum(ca[:], cb[:])
	in8 := newFieldBuf()
	in8.u8(8)
	in8.raw(s8[:])
	in8.raw(c[:])
	in8.u64(200000)
	in8.raw(ph[:])
	in8.mark("b:8 payload_hash")
	in8.u64(15363)
	in8.mark("b:8 total_size")
	in8.raw(chunks[:])
	in8.mark("b:8 chunks_hash")
	er8 := newFieldBuf()
	er8.u16(1)
	er8.u64(8)
	er8.raw(l1[:])
	er8.mark("b:8 er pre")
	er8.raw(n[:])
	er8.mark("b:8 er post")
	er8.u32(1)
	er8.raw(k2[:])
	er8.mark("b:8 er key")
	er8.u32(0)
	er8.u32(0)
	er8.u32(0)
	er8.bytes(nil)
	er8.raw(z32[:])
	proofA := newFieldBuf()
	proofA.u8(1)
	proofA.raw(z32[:])
	proofB := newFieldBuf()
	proofB.u8(2)
	proofB.raw(z32[:])
	proofB.raw(k1[:])
	proofB.u32(2)
	proofB.raw(v1h[:])
	proofB.mark("b:8 proof")
	rec8 := newFieldBuf()
	rec8.u64(8)
	rec8.nest(in8)
	rec8.u32(2)
	rec8.raw(k1[:])
	rec8.u8(1)
	rec8.bytes([]byte("v1"))
	rec8.mark("b:8 value")
	rec8.nest(proofA)
	rec8.raw(k2[:])
	rec8.u8(0)
	rec8.nest(proofB)
	rec8.nest(er8)
	rec8.bytes(p8)
	rec8.mark("b:8 chunk data")

	// Record 9: a CallL2 that deletes a key whose present-empty value
	// a form 2 witness covers.
	in9 := newFieldBuf()
	in9.u8(0)
	in9.raw(s9[:])
	in9.raw(c[:])
	in9.u64(100000)
	in9.raw(z32[:])
	in9.raw(z32[:])
	in9.bytes(nil)
	er9 := newFieldBuf()
	er9.u16(1)
	er9.u64(9)
	er9.raw(n[:])
	er9.mark("b:9 er pre")
	er9.raw(l1[:])
	er9.mark("b:9 er post")
	er9.u32(1)
	er9.raw(k2[:])
	er9.mark("b:9 er key")
	er9.u32(0xFFFFFFFF)
	er9.mark("b:9 er sentinel")
	er9.u32(0)
	er9.u32(0)
	er9.bytes(nil)
	er9.raw(z32[:])
	proof9 := newFieldBuf()
	proof9.u8(1)
	proof9.raw(lv13[:])
	proof9.raw(l1[:])
	proof9.mark("b:9 proof")
	rec9 := newFieldBuf()
	rec9.u64(9)
	rec9.nest(in9)
	rec9.u32(1)
	rec9.raw(k2[:])
	rec9.u8(2)
	rec9.u32(0)
	rec9.mark("b:9 value len")
	rec9.raw(e0[:])
	rec9.mark("b:9 value hash")
	rec9.nest(proof9)
	rec9.nest(er9)

	b := newFieldBuf()
	b.inline(rec7)
	b.inline(rec8)
	b.inline(rec9)

	// The receipts: input hash, batch id 1, the diff, return, event and
	// outbox commitments.
	sc := newFieldBuf()
	sc.u32(3)
	var leaves [3][]byte
	receipt := func(g uint64, in *fieldBuf, gas uint64, diff, ret, evr [32]byte, evc uint32, obr [32]byte, obc uint32, all bool) {
		r := newFieldBuf()
		r.u16(1)
		r.u64(g)
		r.mark("index")
		ih := sum(in.buf)
		r.raw(ih[:])
		r.mark("input hash")
		r.u64(1)
		r.mark("batch id")
		r.raw(c[:])
		r.raw(codeHash[:])
		r.u8(0)
		r.u64(gas)
		r.u32(0)
		r.raw(diff[:])
		r.mark("diff hash")
		r.raw(ret[:])
		r.mark("return hash")
		r.raw(evr[:])
		r.mark("event root")
		r.u32(evc)
		r.mark("event count")
		r.raw(obr[:])
		r.mark("outbox root")
		r.u32(obc)
		r.mark("outbox count")
		sc.u32(uint32(len(r.buf)))
		base := len(sc.buf)
		sc.raw(r.buf)
		leaves[g-7] = r.buf
		for name, off := range r.at {
			if all || name == "diff hash" {
				sc.at["s:"+string(rune('0'+g))+" "+name] = base + off
			}
		}
	}
	rh7 := sum([]byte("r"))
	d7 := sum(u32b(1), k1[:], u32b(2), []byte("v1"))
	d8 := sum(u32b(1), k2[:], u32b(0))
	d9 := sum(u32b(1), k2[:], u32b(0xFFFFFFFF))
	receipt(7, in7, 1000, d7, rh7, mleaf(event7.buf), 1, mleaf(outbox7.buf), 1, true)
	receipt(8, in8, 2000, d8, z32, z32, 0, z32, 0, false)
	receipt(9, in9, 3000, d9, z32, z32, 0, z32, 0, false)

	at = map[string]int{}
	for name, off := range b.at {
		at[name] = off
	}
	for name, off := range sc.at {
		at[name] = off
	}
	entry = definition.BatchEntry{
		FirstInputSeq: 7,
		LastInputSeq:  9,
		DaHash:        types.Hash(sum(b.buf)),
		ReceiptRoot:   types.Hash(receiptRoot3(leaves)),
		OutboxRoot:    types.Hash(mleaf(outbox7.buf)),
		PostStateRoot: types.Hash(l1),
	}
	return b.buf, sc.buf, entry, at
}

// receiptRoot3 is the root of a three-leaf receipt tree: the third
// leaf is promoted to the level above its pair's.
func receiptRoot3(r [3][]byte) [32]byte {
	return mnode(mnode(mleaf(r[0]), mleaf(r[1])), mleaf(r[2]))
}

func TestCheckBatchAcceptsAHandBuiltBatch(t *testing.T) {
	cfg := codec.Phase1RuntimeConfig()
	check := func(b, sc []byte, e definition.BatchEntry, id uint64) (checked, error) {
		return checkBatch(state.Version{}, entryExpect(id, &e), b, sc, math.MaxInt64, oneConfig(cfg))
	}
	bundle, sidecar, entry, at := handBuilt()

	t.Run("accepted", func(t *testing.T) {
		ck, err := check(bundle, sidecar, entry, 1)
		if err != nil {
			t.Fatal(err)
		}
		if got := ck.version.Root(); got != entry.PostStateRoot {
			t.Fatalf("root = %s, want %s", got, entry.PostStateRoot)
		}
		if len(ck.inputs) != 3 {
			t.Fatalf("%d inputs, want 3", len(ck.inputs))
		}
		want := append(bytes.Repeat([]byte{0x7A}, 15360), "abc"...)
		if !bytes.Equal(ck.inputs[1].chunk, want) {
			t.Fatal("the chunked input's payload differs")
		}
	})

	marks := func(prefix string) []string {
		var names []string
		for name := range at {
			if len(name) > 1 && name[:2] == prefix {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		return names
	}

	t.Run("bundle", func(t *testing.T) {
		for _, name := range marks("b:") {
			t.Run(name, func(t *testing.T) {
				mut := append([]byte(nil), bundle...)
				mut[at[name]] ^= 0x01
				if _, err := check(mut, sidecar, entry, 1); err == nil || !contains(err, "check 1") {
					t.Fatalf("with the entry unchanged: error = %v, want check 1", err)
				}
				e := entry
				e.DaHash = types.Hash(sum(mut))
				if _, err := check(mut, sidecar, e, 1); err == nil || contains(err, "check 1") {
					t.Fatalf("with daHash recomputed: error = %v, want a later check", err)
				}
			})
		}
	})

	t.Run("sidecar", func(t *testing.T) {
		for _, name := range marks("s:") {
			t.Run(name, func(t *testing.T) {
				mut := append([]byte(nil), sidecar...)
				mut[at[name]] ^= 0x01
				if _, err := check(bundle, mut, entry, 1); err == nil || !contains(err, "check 2") {
					t.Fatalf("with the entry unchanged: error = %v, want check 2", err)
				}
				e := entry
				e.ReceiptRoot = types.Hash(receiptRoot3([3][]byte{mut[8 : 8+263], mut[275 : 275+263], mut[542 : 542+263]}))
				if _, err := check(bundle, mut, e, 1); err == nil || contains(err, "check 2") {
					t.Fatalf("with receiptRoot recomputed: error = %v, want a later check", err)
				}
			})
		}
	})

	t.Run("entry", func(t *testing.T) {
		flip := func(h types.Hash) types.Hash {
			h[31] ^= 0x01
			return h
		}
		cases := map[string]func(e *definition.BatchEntry){
			"FirstInputSeq": func(e *definition.BatchEntry) { e.FirstInputSeq = 8 },
			"LastInputSeq":  func(e *definition.BatchEntry) { e.LastInputSeq = 8 },
			"DaHash":        func(e *definition.BatchEntry) { e.DaHash = flip(e.DaHash) },
			"ReceiptRoot":   func(e *definition.BatchEntry) { e.ReceiptRoot = flip(e.ReceiptRoot) },
			"OutboxRoot":    func(e *definition.BatchEntry) { e.OutboxRoot = flip(e.OutboxRoot) },
			"PostStateRoot": func(e *definition.BatchEntry) { e.PostStateRoot = flip(e.PostStateRoot) },
		}
		for name, mutate := range cases {
			t.Run(name, func(t *testing.T) {
				e := entry
				mutate(&e)
				if _, err := check(bundle, sidecar, e, 1); err == nil {
					t.Fatal("the check accepted the changed entry")
				}
			})
		}
		t.Run("batch id", func(t *testing.T) {
			if _, err := check(bundle, sidecar, entry, 2); err == nil {
				t.Fatal("the check accepted receipts of another batch")
			}
		})
	})
}

func contains(err error, s string) bool { return strings.Contains(err.Error(), s) }

package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
)

func sampleBundleRecords(t testing.TB) []BundleInputRecord {
	t.Helper()

	// A small leaf set, used only to produce a real non-inclusion proof via the path-native
	// trie API (TestOnlyPathNativeTrieAPI in internal/state requires path-native calls only).
	present := fillPath(0x01)
	absent := fillPath(0x02)
	paths := []trie.Path{present}
	values := [][]byte{[]byte("v")}

	_, _, presentProof, err := trie.ProveByPath(paths, values, present)
	if err != nil {
		t.Fatalf("ProveByPath(present): %v", err)
	}
	_, _, absentProof, err := trie.ProveByPath(paths, values, absent)
	if err != nil {
		t.Fatalf("ProveByPath(absent): %v", err)
	}

	rec0 := BundleInputRecord{
		GlobalInputIndex: 0,
		InputData:        []byte("input-0"),
		Witnesses: []WitnessEntry{
			{DerivedKey: present, Form: WitnessValue, Value: []byte("v"), Proof: presentProof},
			{DerivedKey: absent, Form: WitnessAbsent, Proof: absentProof},
		},
		ExecutionResult: []byte("result-0"),
	}
	rec1 := BundleInputRecord{
		GlobalInputIndex: 1,
		InputData:        []byte("input-1"),
		Witnesses:        nil,
		ExecutionResult:  []byte("result-1"),
	}
	return []BundleInputRecord{rec0, rec1}
}

func TestBundleRoundTrip(t *testing.T) {
	records := sampleBundleRecords(t)
	b, err := EncodeBundle(records, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	got, err := DecodeBundle(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(got) != len(records) {
		t.Fatalf("got %d records, want %d", len(got), len(records))
	}
	for i, rec := range records {
		if got[i].GlobalInputIndex != rec.GlobalInputIndex ||
			!bytes.Equal(got[i].InputData, rec.InputData) ||
			!bytes.Equal(got[i].ExecutionResult, rec.ExecutionResult) ||
			len(got[i].Witnesses) != len(rec.Witnesses) {
			t.Errorf("record %d: got %+v, want %+v", i, got[i], rec)
		}
		for j := range rec.Witnesses {
			if got[i].Witnesses[j].DerivedKey != rec.Witnesses[j].DerivedKey ||
				got[i].Witnesses[j].Form != rec.Witnesses[j].Form ||
				!bytes.Equal(got[i].Witnesses[j].Value, rec.Witnesses[j].Value) ||
				(got[i].Witnesses[j].Value == nil) != (rec.Witnesses[j].Value == nil) ||
				!bytes.Equal(got[i].Witnesses[j].Proof, rec.Witnesses[j].Proof) {
				t.Errorf("record %d witness %d: got %+v, want %+v", i, j, got[i].Witnesses[j], rec.Witnesses[j])
			}
		}
	}

	rebuilt, err := EncodeBundle(got, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("re-EncodeBundle: %v", err)
	}
	if !bytes.Equal(rebuilt, b) {
		t.Errorf("round trip mismatch: got %x, want %x", rebuilt, b)
	}
}

func TestBundleOutOfOrderRecords(t *testing.T) {
	records := sampleBundleRecords(t)
	reversed := []BundleInputRecord{records[1], records[0]}
	if _, err := EncodeBundle(reversed, Phase1RuntimeConfig()); !errors.Is(err, ErrNotSorted) {
		t.Fatalf("got %v, want ErrNotSorted", err)
	}
}

func TestBundleDuplicateAndOutOfOrderWitnesses(t *testing.T) {
	records := sampleBundleRecords(t)

	t.Run("duplicate witness", func(t *testing.T) {
		rec := records[0]
		rec.Witnesses = []WitnessEntry{rec.Witnesses[0], rec.Witnesses[0]}
		if _, err := EncodeBundle([]BundleInputRecord{rec}, Phase1RuntimeConfig()); !errors.Is(err, ErrDuplicateKey) {
			t.Fatalf("got %v, want ErrDuplicateKey", err)
		}
	})

	t.Run("out of order witnesses", func(t *testing.T) {
		rec := records[0]
		rec.Witnesses = []WitnessEntry{rec.Witnesses[1], rec.Witnesses[0]}
		if bytes.Compare(rec.Witnesses[0].DerivedKey[:], rec.Witnesses[1].DerivedKey[:]) < 0 {
			t.Skip("witnesses already ascending after swap; construction assumption violated")
		}
		if _, err := EncodeBundle([]BundleInputRecord{rec}, Phase1RuntimeConfig()); !errors.Is(err, ErrNotSorted) {
			t.Fatalf("got %v, want ErrNotSorted", err)
		}
	})
}

func TestBundleTruncatedTrailingRecord(t *testing.T) {
	records := sampleBundleRecords(t)
	b, err := EncodeBundle(records, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	// Append a partial trailing record: three bytes is not enough for even the fixed-width
	// globalInputIndex (u64) field the next record must start with.
	torn := append(append([]byte{}, b...), 0x00, 0x00, 0x00)
	if _, err := DecodeBundle(torn, Phase1RuntimeConfig()); !errors.Is(err, ErrTruncated) {
		t.Fatalf("got %v, want ErrTruncated", err)
	}
}

func TestBundleEmptyRecordSetRoundTrips(t *testing.T) {
	b, err := EncodeBundle(nil, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle(nil): %v", err)
	}
	if len(b) != 0 {
		t.Fatalf("EncodeBundle(nil) = %x, want empty", b)
	}
	got, err := DecodeBundle(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle(empty): %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("DecodeBundle(empty) = %+v, want no records", got)
	}
}

func TestBundleWitnessValuePresentEmptyAndAbsent(t *testing.T) {
	records := sampleBundleRecords(t)
	present := records[0].Witnesses[0]
	absent := records[0].Witnesses[1]

	present.Value = []byte{}
	rec := BundleInputRecord{
		GlobalInputIndex: 0,
		InputData:        []byte("input-0"),
		Witnesses:        []WitnessEntry{present},
		ExecutionResult:  []byte("result-0"),
	}
	b, err := EncodeBundle([]BundleInputRecord{rec}, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	got, err := DecodeBundle(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if got[0].Witnesses[0].Value == nil || len(got[0].Witnesses[0].Value) != 0 {
		t.Fatalf("present-empty: got %+v, want non-nil zero-length", got[0].Witnesses[0].Value)
	}

	absent.Value = nil
	rec = BundleInputRecord{
		GlobalInputIndex: 0,
		InputData:        []byte("input-0"),
		Witnesses:        []WitnessEntry{absent},
		ExecutionResult:  []byte("result-0"),
	}
	b, err = EncodeBundle([]BundleInputRecord{rec}, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	got, err = DecodeBundle(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if got[0].Witnesses[0].Value != nil {
		t.Fatalf("absent: got %+v, want nil", got[0].Witnesses[0].Value)
	}
}

func TestDecodeBundleBoundedFields(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	rec := BundleInputRecord{GlobalInputIndex: 1, InputData: make([]byte, 40), ExecutionResult: make([]byte, 50)}
	b, err := EncodeBundle([]BundleInputRecord{rec}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeBundleBounded(b, cfg, 40, 50); err != nil {
		t.Fatalf("fields at their bounds: %v", err)
	}
	if _, err := DecodeBundleBounded(b, cfg, 39, 50); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("inputData one over its bound = %v, want ErrLimitExceeded", err)
	}
	if _, err := DecodeBundleBounded(b, cfg, 40, 49); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("executionResult one over its bound = %v, want ErrLimitExceeded", err)
	}

	// A length prefix far above the bound is rejected as over the bound,
	// not as running past the buffer, so nothing that size is allocated.
	hostile := make([]byte, 8, 12)
	hostile[7] = 1
	hostile = append(hostile, 0x40, 0, 0, 0)
	if _, err := DecodeBundleBounded(hostile, cfg, 100, 100); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("inputData length 2^30 = %v, want ErrLimitExceeded", err)
	}
	if _, err := DecodeBundle(hostile, cfg); !errors.Is(err, ErrOverflow) {
		t.Fatalf("unbounded DecodeBundle = %v, want ErrOverflow", err)
	}
}

func TestBundleKind8ChunkData(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	chunked := func(total uint64) []byte {
		b, err := Input{SourceAccountBlockHash: fillHash(0x24), Args: ChunkedInputFinalizeArgs{
			TargetContract: fillHash(0x25), PlasmaLimit: 100, PayloadHash: fillHash(0x26), TotalSize: total,
		}}.Encode(cfg)
		if err != nil {
			t.Fatalf("Encode input: %v", err)
		}
		return b
	}
	record := func(input, chunk []byte) BundleInputRecord {
		return BundleInputRecord{InputData: input, ExecutionResult: []byte("result"), ChunkData: chunk}
	}
	input := chunked(4096)

	t.Run("ChunkDataOnRetiredKindRejected", func(t *testing.T) {
		rec := BundleInputRecord{
			InputData:       []byte{3, 0xAA, 0xBB},
			ExecutionResult: []byte("result"),
			ChunkData:       []byte("chunk-bytes"),
		}
		if _, err := EncodeBundle([]BundleInputRecord{rec}, cfg); !errors.Is(err, ErrInvalidKind) {
			t.Fatalf("got %v, want ErrInvalidKind", err)
		}
	})

	t.Run("EmptyInputDataDoesNotPanic", func(t *testing.T) {
		rec := BundleInputRecord{InputData: []byte{}, ExecutionResult: []byte("result")}
		b, err := EncodeBundle([]BundleInputRecord{rec}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		if _, err := DecodeBundle(b, cfg); err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
	})

	t.Run("RoundTrips", func(t *testing.T) {
		payload := bytes.Repeat([]byte{0x7}, 4096)
		b, err := EncodeBundle([]BundleInputRecord{record(input, payload)}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		tail := append([]byte{0, 0, 0x10, 0}, payload...)
		if !bytes.HasSuffix(b, tail) {
			t.Fatalf("encoding does not end with the length prefix and payload")
		}
		got, err := DecodeBundle(b, cfg)
		if err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
		if len(got) != 1 || !bytes.Equal(got[0].ChunkData, payload) || !bytes.Equal(got[0].InputData, input) {
			t.Fatalf("round trip mismatch")
		}
	})

	t.Run("WrongLengthRejectedOnEncode", func(t *testing.T) {
		for _, n := range []int{4095, 4097} {
			if _, err := EncodeBundle([]BundleInputRecord{record(input, make([]byte, n))}, cfg); !errors.Is(err, ErrChunkDataSize) {
				t.Errorf("%d bytes: got %v, want ErrChunkDataSize", n, err)
			}
		}
	})

	t.Run("WrongLengthRejectedOnDecode", func(t *testing.T) {
		good, err := EncodeBundle([]BundleInputRecord{record(input, make([]byte, 4096))}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		// Rewrite the trailing length prefix to 4095 and drop one byte.
		short := append([]byte{}, good[:len(good)-4096-4]...)
		short = append(short, 0, 0, 0x0f, 0xff)
		short = append(short, make([]byte, 4095)...)
		if _, err := DecodeBundle(short, cfg); !errors.Is(err, ErrChunkDataSize) {
			t.Fatalf("got %v, want ErrChunkDataSize", err)
		}
	})

	t.Run("LongerPayloadRejectedOnDecode", func(t *testing.T) {
		good, err := EncodeBundle([]BundleInputRecord{record(input, make([]byte, 4096))}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		long := append([]byte{}, good[:len(good)-4096-4]...)
		long = append(long, 0, 0, 0x10, 0x01)
		long = append(long, make([]byte, 4097)...)
		if _, err := DecodeBundle(long, cfg); !errors.Is(err, ErrChunkDataSize) {
			t.Fatalf("got %v, want ErrChunkDataSize", err)
		}
	})

	t.Run("PrefixOverBoundRejectedBeforeAllocation", func(t *testing.T) {
		good, err := EncodeBundle([]BundleInputRecord{record(input, make([]byte, 4096))}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		hostile := append([]byte{}, good[:len(good)-4096-4]...)
		over := cfg.MaxChunkedPayload + 1
		hostile = append(hostile, byte(over>>24), byte(over>>16), byte(over>>8), byte(over))
		if _, err := DecodeBundle(hostile, cfg); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})

	for _, n := range []int{113, 144} {
		t.Run(fmt.Sprintf("ShortInputDataRejected/%d", n), func(t *testing.T) {
			rec := record(input[:n], nil)
			if _, err := EncodeBundle([]BundleInputRecord{rec}, cfg); !errors.Is(err, ErrTruncated) {
				t.Fatalf("EncodeBundle: got %v, want ErrTruncated", err)
			}
			w := &writer{}
			w.u64(0)
			w.bytes(input[:n])
			w.u32(0)
			w.bytes([]byte("result"))
			w.bytes(nil)
			if _, err := DecodeBundle(w.buf, cfg); !errors.Is(err, ErrTruncated) {
				t.Fatalf("DecodeBundle: got %v, want ErrTruncated", err)
			}
		})
	}

	t.Run("PayloadNeedNotMatchHash", func(t *testing.T) {
		payload := bytes.Repeat([]byte{0x1}, 4096)
		b, err := EncodeBundle([]BundleInputRecord{record(input, payload)}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		if _, err := DecodeBundle(b, cfg); err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
	})
}

// TestBundleKind8ChunkDataBounds covers the edges of a kind-8 record's
// chunk data against max_chunked_payload and its input's total_size.
func TestBundleKind8ChunkDataBounds(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	chunked := func(c RuntimeConfig, total uint64) []byte {
		b, err := Input{SourceAccountBlockHash: fillHash(0x24), Args: ChunkedInputFinalizeArgs{
			TargetContract: fillHash(0x25), PlasmaLimit: 100, PayloadHash: fillHash(0x26), TotalSize: total,
		}}.Encode(c)
		if err != nil {
			t.Fatalf("Encode input: %v", err)
		}
		return b
	}
	record := func(input, chunk []byte) BundleInputRecord {
		return BundleInputRecord{InputData: input, ExecutionResult: []byte("result"), ChunkData: chunk}
	}

	t.Run("PayloadAtMaxChunkedPayloadRoundTrips", func(t *testing.T) {
		n := int(cfg.MaxChunkedPayload)
		payload := make([]byte, n)
		b, err := EncodeBundle([]BundleInputRecord{record(chunked(cfg, uint64(n)), payload)}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		got, err := DecodeBundle(b, cfg)
		if err != nil || len(got) != 1 || len(got[0].ChunkData) != n {
			t.Fatalf("DecodeBundle: %d records, %v", len(got), err)
		}
	})

	t.Run("EmptyPayloadForZeroTotalRoundTrips", func(t *testing.T) {
		for _, chunk := range [][]byte{nil, {}} {
			b, err := EncodeBundle([]BundleInputRecord{record(chunked(cfg, 0), chunk)}, cfg)
			if err != nil {
				t.Fatalf("EncodeBundle: %v", err)
			}
			got, err := DecodeBundle(b, cfg)
			if err != nil || len(got) != 1 || len(got[0].ChunkData) != 0 {
				t.Fatalf("DecodeBundle: %v, %v", got, err)
			}
		}
	})

	t.Run("MissingPayloadRejectedOnEncode", func(t *testing.T) {
		if _, err := EncodeBundle([]BundleInputRecord{record(chunked(cfg, 1), nil)}, cfg); !errors.Is(err, ErrChunkDataSize) {
			t.Fatalf("got %v, want ErrChunkDataSize", err)
		}
	})

	t.Run("TotalSizeOverBoundRejectedByBundle", func(t *testing.T) {
		raised := cfg
		raised.MaxChunkedPayload++
		over := uint64(cfg.MaxChunkedPayload) + 1
		input := chunked(raised, over)
		if _, err := EncodeBundle([]BundleInputRecord{record(input, make([]byte, over))}, cfg); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("EncodeBundle: got %v, want ErrLimitExceeded", err)
		}
		good, err := EncodeBundle([]BundleInputRecord{record(input, make([]byte, over))}, raised)
		if err != nil {
			t.Fatalf("EncodeBundle under raised bound: %v", err)
		}
		if _, err := DecodeBundle(good, cfg); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("DecodeBundle: got %v, want ErrLimitExceeded", err)
		}
	})
}

func TestBundleWitnessProofBound(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	withProof := func(n int) []BundleInputRecord {
		return []BundleInputRecord{{
			GlobalInputIndex: 1,
			InputData:        make([]byte, 40),
			Witnesses:        []WitnessEntry{{DerivedKey: fillPath(0x01), Form: WitnessValue, Value: []byte("v"), Proof: make([]byte, n)}},
			ExecutionResult:  []byte("result"),
		}}
	}
	// handWritten writes one record whose witness proof has the given
	// length prefix and bytes.
	handWritten := func(prefix uint32, proof []byte) []byte {
		w := &writer{}
		w.u64(1)
		w.bytes(make([]byte, 40))
		w.u32(1)
		w.path(fillPath(0x01))
		w.u8(uint8(WitnessValue))
		w.bytes([]byte("v"))
		w.u32(prefix)
		w.raw(proof)
		w.bytes([]byte("result"))
		return w.buf
	}
	decoders := map[string]func([]byte) ([]BundleInputRecord, error){
		"DecodeBundle": func(b []byte) ([]BundleInputRecord, error) { return DecodeBundle(b, cfg) },
		"DecodeBundleBounded": func(b []byte) ([]BundleInputRecord, error) {
			return DecodeBundleBounded(b, cfg, 40, 6)
		},
	}

	t.Run("AtTheBound", func(t *testing.T) {
		b, err := EncodeBundle(withProof(MaxStateProofBytes), cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		for name, decode := range decoders {
			got, err := decode(b)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if len(got) != 1 || len(got[0].Witnesses[0].Proof) != MaxStateProofBytes {
				t.Fatalf("%s: proof did not round trip", name)
			}
		}
	})

	t.Run("EncodeOverTheBound", func(t *testing.T) {
		if _, err := EncodeBundle(withProof(MaxStateProofBytes+1), cfg); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})

	t.Run("DecodeOverTheBound", func(t *testing.T) {
		b := handWritten(MaxStateProofBytes+1, make([]byte, MaxStateProofBytes+1))
		for name, decode := range decoders {
			_, err := decode(b)
			if !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("%s: got %v, want ErrLimitExceeded", name, err)
			}
			if !strings.Contains(err.Error(), "witness proof is 8294 bytes") {
				t.Fatalf("%s: error %q does not name the proof length", name, err)
			}
		}
	})

	t.Run("HostileLengthPrefix", func(t *testing.T) {
		b := handWritten(^uint32(0), make([]byte, MaxStateProofBytes+1))
		for name, decode := range decoders {
			if _, err := decode(b); !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("%s: got %v, want ErrLimitExceeded", name, err)
			}
		}
	})
}

// witnessRecord is a record of non-chunked input data holding ws.
func witnessRecord(index uint64, ws ...WitnessEntry) BundleInputRecord {
	return BundleInputRecord{GlobalInputIndex: index, InputData: []byte("input"), Witnesses: ws, ExecutionResult: []byte("result")}
}

// handWrittenWitnesses writes one record of index 1 whose witness
// section is body, after a count of count entries.
func handWrittenWitnesses(count uint32, body func(w *writer)) []byte {
	w := &writer{}
	w.u64(1)
	w.bytes([]byte("input"))
	w.u32(count)
	body(w)
	w.bytes([]byte("result"))
	return w.buf
}

func TestBundleWitnessForms(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	zeros := make([]byte, 16384)
	proof := []byte{1, 2, 3}
	entries := []WitnessEntry{
		{DerivedKey: fillPath(0x01), Form: WitnessAbsent, Proof: proof},
		{DerivedKey: fillPath(0x02), Form: WitnessValue, Value: []byte("v"), Proof: proof},
		{DerivedKey: fillPath(0x03), Form: WitnessValue, Value: []byte{}, Proof: proof},
		{DerivedKey: fillPath(0x04), Form: WitnessLengthAndHash, ValueLen: 16384, ValueHash: types.NewHash(zeros), Proof: proof},
	}

	t.Run("RoundTrip", func(t *testing.T) {
		b, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, entries...)}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		got, err := DecodeBundle(b, cfg)
		if err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
		if len(got) != 1 || len(got[0].Witnesses) != len(entries) {
			t.Fatalf("got %+v", got)
		}
		for i, want := range entries {
			g := got[0].Witnesses[i]
			if g.DerivedKey != want.DerivedKey || g.Form != want.Form || !bytes.Equal(g.Value, want.Value) ||
				(g.Value == nil) != (want.Value == nil) || g.ValueLen != want.ValueLen ||
				g.ValueHash != want.ValueHash || !bytes.Equal(g.Proof, want.Proof) {
				t.Errorf("witness %d: got %+v, want %+v", i, g, want)
			}
		}
		rebuilt, err := EncodeBundle(got, cfg)
		if err != nil || !bytes.Equal(rebuilt, b) {
			t.Errorf("round trip mismatch: %v", err)
		}
	})

	t.Run("ByteLayout", func(t *testing.T) {
		base, err := EncodeBundle([]BundleInputRecord{witnessRecord(1)}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		n := len(proof)
		wants := []int{32 + 1 + 4 + n, 32 + 1 + 4 + 1 + 4 + n, 32 + 1 + 4 + 0 + 4 + n, 32 + 1 + 4 + 32 + 4 + n}
		for i, e := range entries {
			b, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, e)}, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(b) - len(base); got != wants[i] {
				t.Errorf("witness %d encodes to %d bytes, want %d", i, got, wants[i])
			}
		}
	})

	t.Run("InvalidForm", func(t *testing.T) {
		bad := WitnessEntry{DerivedKey: fillPath(0x01), Form: 3, Proof: proof}
		if _, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, bad)}, cfg); !errors.Is(err, ErrInvalidWitnessForm) {
			t.Fatalf("EncodeBundle: got %v, want ErrInvalidWitnessForm", err)
		}
		b := handWrittenWitnesses(1, func(w *writer) {
			w.path(fillPath(0x01))
			w.u8(3)
			w.bytes(nil)
		})
		if _, err := DecodeBundle(b, cfg); !errors.Is(err, ErrInvalidWitnessForm) {
			t.Fatalf("DecodeBundle: got %v, want ErrInvalidWitnessForm", err)
		}
		if _, err := DecodeBundleBounded(b, cfg, 40, 6); !errors.Is(err, ErrInvalidWitnessForm) {
			t.Fatalf("DecodeBundleBounded: got %v, want ErrInvalidWitnessForm", err)
		}
	})

	t.Run("OverMaxStateValueSize", func(t *testing.T) {
		over := cfg.MaxStateValueSize + 1
		value := WitnessEntry{DerivedKey: fillPath(0x01), Form: WitnessValue, Value: make([]byte, over)}
		length := WitnessEntry{DerivedKey: fillPath(0x01), Form: WitnessLengthAndHash, ValueLen: over}
		for name, e := range map[string]WitnessEntry{"form 1 value": value, "form 2 length": length} {
			if _, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, e)}, cfg); !errors.Is(err, ErrReservedLength) {
				t.Errorf("%s: EncodeBundle: got %v, want ErrReservedLength", name, err)
			}
		}
		b1 := handWrittenWitnesses(1, func(w *writer) {
			w.path(fillPath(0x01))
			w.u8(uint8(WitnessValue))
			w.u32(over)
		})
		if _, err := DecodeBundle(b1, cfg); !errors.Is(err, ErrReservedLength) {
			t.Errorf("form 1 value: DecodeBundle: got %v, want ErrReservedLength", err)
		}
		b2 := handWrittenWitnesses(1, func(w *writer) {
			w.path(fillPath(0x01))
			w.u8(uint8(WitnessLengthAndHash))
			w.u32(over)
			w.hash(types.Hash{})
			w.bytes(nil)
		})
		if _, err := DecodeBundle(b2, cfg); !errors.Is(err, ErrReservedLength) {
			t.Errorf("form 2 length: DecodeBundle: got %v, want ErrReservedLength", err)
		}
	})

	t.Run("MinimumEntrySize", func(t *testing.T) {
		b := handWrittenWitnesses(4, func(w *writer) {
			for k := byte(1); k <= 4; k++ {
				w.path(fillPath(k))
				w.u8(uint8(WitnessAbsent))
				w.bytes(nil)
			}
		})
		got, err := DecodeBundle(b, cfg)
		if err != nil || len(got) != 1 || len(got[0].Witnesses) != 4 {
			t.Fatalf("DecodeBundle: %v, %+v", err, got)
		}
	})
}

func TestDecodeBundleBoundedWitnessValues(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	cfg.MaxInputGas = 3200
	const bound = 32*320 + 113 + 32*(MaxOutboxPerExecution+1)
	valueRecord := func(index uint64, sizes ...int) BundleInputRecord {
		ws := make([]WitnessEntry, len(sizes))
		for i, n := range sizes {
			ws[i] = WitnessEntry{DerivedKey: fillPath(byte(i + 1)), Form: WitnessValue, Value: make([]byte, n)}
		}
		return witnessRecord(index, ws...)
	}
	decodeBounded := func(b []byte) ([]BundleInputRecord, error) {
		return DecodeBundleBounded(b, cfg, 40, 6)
	}

	t.Run("AtTheBound", func(t *testing.T) {
		b, err := EncodeBundle([]BundleInputRecord{valueRecord(1, 10000, 1409), valueRecord(2, 10000, 1409)}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeBounded(b)
		if err != nil || len(got) != 2 {
			t.Fatalf("DecodeBundleBounded: %v, %d records", err, len(got))
		}
	})

	t.Run("OverTheBound", func(t *testing.T) {
		b, err := EncodeBundle([]BundleInputRecord{valueRecord(1, 10000, 1410)}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, err = decodeBounded(b)
		if !errors.Is(err, ErrLimitExceeded) || !strings.Contains(err.Error(), "more than the input's gas can pay for") {
			t.Fatalf("DecodeBundleBounded: got %v, want ErrLimitExceeded naming the gas", err)
		}
		if _, err := DecodeBundle(b, cfg); err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
	})

	t.Run("Form2DoesNotCount", func(t *testing.T) {
		ws := make([]WitnessEntry, 3)
		for i := range ws {
			ws[i] = WitnessEntry{DerivedKey: fillPath(byte(i + 1)), Form: WitnessLengthAndHash, ValueLen: 16384}
		}
		b, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, ws...)}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := decodeBounded(b); err != nil {
			t.Fatalf("DecodeBundleBounded: %v", err)
		}
	})

	t.Run("RefusedBeforeAllocation", func(t *testing.T) {
		b := handWrittenWitnesses(1, func(w *writer) {
			w.path(fillPath(0x01))
			w.u8(uint8(WitnessValue))
			w.u32(bound + 1)
		})
		if _, err := decodeBounded(b); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})

	t.Run("MaxWitnessValueBytes", func(t *testing.T) {
		huge := cfg
		huge.MaxInputGas = math.MaxInt64 - 1
		wide := Phase1RuntimeConfig()
		wide.MaxOutboxPerExecution = 255
		for _, row := range []struct {
			cfg  RuntimeConfig
			want uint64
		}{{cfg, bound}, {Phase1RuntimeConfig(), 320001169}, {wide, 320008305}, {huge, ^uint64(0)}} {
			if got := maxWitnessValueBytes(row.cfg); got != row.want {
				t.Errorf("MaxInputGas %d: got %d, want %d", row.cfg.MaxInputGas, got, row.want)
			}
		}
	})
}

// indexedPath returns the ascending key whose first four bytes are i.
func indexedPath(i int) (p [32]byte) {
	binary.BigEndian.PutUint32(p[:], uint32(i))
	return p
}

func absentWitnesses(n int) []WitnessEntry {
	ws := make([]WitnessEntry, n)
	for i := range ws {
		ws[i] = WitnessEntry{DerivedKey: indexedPath(i), Form: WitnessAbsent}
	}
	return ws
}

func TestDecodeBundleBoundedWitnessCount(t *testing.T) {
	// 3 paid keys, 5 runtime keys, 33 custody keys and 2 state diff
	// entries.
	cfg := Phase1RuntimeConfig()
	cfg.MaxInputGas = 3*WitnessKeyGas + WitnessKeyGas - 1
	cfg.MaxExecutionResult = minExecutionResultFixedBytes + 2*minDerivedStateDiffEncodedSize + 35
	const custodyKeys = MaxOutboxPerExecution + 1
	const bound = 3 + RuntimeReadKeys + custodyKeys + 2
	decodeBounded := func(b []byte) ([]BundleInputRecord, error) {
		return DecodeBundleBounded(b, cfg, 40, 6)
	}

	t.Run("Formula", func(t *testing.T) {
		deployer := cfg
		deployer.MaxInputGas = WitnessKeyGas - 1
		deployer.MaxExecutionResult = minExecutionResultFixedBytes - 1
		wide := Phase1RuntimeConfig()
		wide.MaxOutboxPerExecution = 255
		for _, row := range []struct {
			name string
			cfg  RuntimeConfig
			want uint64
		}{
			{"Rows", cfg, bound},
			{"Phase1", Phase1RuntimeConfig(), 6250 + 5 + 33 + 908},
			{"Phase1WideOutbox", wide, 6250 + 5 + 256 + 908},
			{"DeployerGasBelowOneKey", deployer, RuntimeReadKeys + custodyKeys},
		} {
			if got := maxWitnessCount(row.cfg); got != row.want {
				t.Errorf("%s: got %d, want %d", row.name, got, row.want)
			}
		}
	})

	t.Run("AtTheBound", func(t *testing.T) {
		b, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, absentWitnesses(bound)...), witnessRecord(2, absentWitnesses(bound)...)}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeBounded(b)
		if err != nil || len(got) != 2 || len(got[1].Witnesses) != bound {
			t.Fatalf("DecodeBundleBounded: %v, %d records", err, len(got))
		}
	})

	t.Run("OverTheBound", func(t *testing.T) {
		b, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, absentWitnesses(bound+1)...)}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, err = decodeBounded(b)
		if !errors.Is(err, ErrLimitExceeded) || !strings.Contains(err.Error(), "more than the input's gas and result size allow") {
			t.Fatalf("DecodeBundleBounded: got %v, want ErrLimitExceeded naming the witness bound", err)
		}
		if _, err := DecodeBundle(b, cfg); err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
	})

	t.Run("RefusedBeforeAllocation", func(t *testing.T) {
		const count = 200000
		b := handWrittenWitnesses(count, func(w *writer) {
			w.buf = append(w.buf, make([]byte, count*minWitnessEntryEncodedSize)...)
		})
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := decodeBounded(b)
		runtime.ReadMemStats(&after)
		if !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
		if grew := after.TotalAlloc - before.TotalAlloc; grew > 64<<10 {
			t.Fatalf("a refused count allocated %d bytes", grew)
		}
	})

	t.Run("HonestWorstCaseRecord", func(t *testing.T) {
		// The most StateDiff entries an ExecutionResult of max_execution_result bytes holds,
		// with its roots, never exceeds the state diff term of the bound.
		cfg := Phase1RuntimeConfig()
		fits := func(n int) bool {
			diff := make([]StateDiffEntry, n)
			for i := range diff {
				diff[i] = StateDiffEntry{Key: indexedPath(i)}
			}
			enc, err := ExecutionResult{Version: ExecutionResultVersion, StateDiff: diff}.Encode(cfg)
			return err == nil && len(enc) <= int(cfg.MaxExecutionResult)
		}
		most := 0
		for fits(most + 1) {
			most++
		}
		paid := int(cfg.MaxInputGas / WitnessKeyGas)
		honest := most + paid + RuntimeReadKeys + custodyKeys
		if honest > int(maxWitnessCount(cfg)) {
			t.Fatalf("honest worst case %d entries, bound %d", honest, maxWitnessCount(cfg))
		}
		b, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, absentWitnesses(honest)...)}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := DecodeBundleBounded(b, cfg, 40, 6); err != nil {
			t.Fatalf("DecodeBundleBounded: %v", err)
		}
	})

	t.Run("DeployerRecord", func(t *testing.T) {
		deployer := cfg
		deployer.MaxInputGas = WitnessKeyGas - 1
		deployer.MaxExecutionResult = minExecutionResultFixedBytes
		for n, ok := range map[int]bool{RuntimeReadKeys + custodyKeys: true, RuntimeReadKeys + custodyKeys + 1: false} {
			b, err := EncodeBundle([]BundleInputRecord{witnessRecord(1, absentWitnesses(n)...)}, deployer)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeBundleBounded(b, deployer, 40, 6); (err == nil) != ok {
				t.Errorf("%d witnesses: got %v, want accepted %v", n, err, ok)
			}
		}
	})
}

func TestBundleRecordSize(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	check := func(t *testing.T, rec BundleInputRecord) {
		t.Helper()
		b, err := EncodeBundle([]BundleInputRecord{rec}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		if got := BundleRecordSize(rec); got != uint64(len(b)) {
			t.Fatalf("BundleRecordSize = %d, want %d", got, len(b))
		}
	}

	for i, rec := range sampleBundleRecords(t) {
		t.Run(fmt.Sprintf("Sample%d", i), func(t *testing.T) { check(t, rec) })
	}

	t.Run("OneWitnessOfEachForm", func(t *testing.T) {
		check(t, BundleInputRecord{
			GlobalInputIndex: 7,
			InputData:        []byte("input"),
			Witnesses: []WitnessEntry{
				{DerivedKey: fillPath(0x01), Form: WitnessAbsent, Proof: []byte{0, 1, 2}},
				{DerivedKey: fillPath(0x02), Form: WitnessValue, Value: []byte("value"), Proof: []byte{1}},
				{DerivedKey: fillPath(0x03), Form: WitnessLengthAndHash, ValueLen: 16384, ValueHash: fillHash(0x04), Proof: []byte{1, 2}},
			},
			ExecutionResult: []byte("result"),
		})
	})

	t.Run("Kind8ChunkData", func(t *testing.T) {
		input, err := Input{SourceAccountBlockHash: fillHash(0x24), Args: ChunkedInputFinalizeArgs{
			TargetContract: fillHash(0x25), PlasmaLimit: 100, PayloadHash: fillHash(0x26), TotalSize: 4096,
		}}.Encode(cfg)
		if err != nil {
			t.Fatalf("Encode input: %v", err)
		}
		check(t, BundleInputRecord{InputData: input, ExecutionResult: []byte("result"), ChunkData: make([]byte, 4096)})
	})
}

func TestDecodeBundleBoundedRecordCount(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	encode := func(n int) []byte {
		recs := make([]BundleInputRecord, n)
		for i := range recs {
			recs[i] = BundleInputRecord{GlobalInputIndex: uint64(i)}
		}
		b, err := EncodeBundle(recs, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		return b
	}
	decode := func(b []byte) ([]BundleInputRecord, error) {
		return DecodeBundleBounded(b, cfg, math.MaxUint32, math.MaxUint32)
	}

	t.Run("64 records decode", func(t *testing.T) {
		got, err := decode(encode(MaxBatchInputs))
		if err != nil || len(got) != MaxBatchInputs {
			t.Fatalf("DecodeBundleBounded: %d records, %v", len(got), err)
		}
	})

	t.Run("a 65th record is refused before it is read", func(t *testing.T) {
		_, err := decode(append(encode(MaxBatchInputs), 0x00))
		if !errors.Is(err, ErrLimitExceeded) || !strings.Contains(err.Error(), "more than 64 records") {
			t.Fatalf("got %v, want ErrLimitExceeded naming 64 records", err)
		}
	})

	t.Run("a whole 65th record", func(t *testing.T) {
		b := encode(MaxBatchInputs + 1)
		if _, err := decode(b); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
		got, err := DecodeBundle(b, cfg)
		if err != nil || len(got) != MaxBatchInputs+1 {
			t.Fatalf("DecodeBundle: %d records, %v", len(got), err)
		}
	})
}

func TestDecodeBundleBoundedRefusesTheExtraRecordWithoutDecodingIt(t *testing.T) {
	cfg := Phase1RuntimeConfig()
	build := func(n int, last []byte) []byte {
		recs := make([]BundleInputRecord, n)
		for i := range recs {
			recs[i] = BundleInputRecord{GlobalInputIndex: uint64(i)}
		}
		recs[n-1].InputData = last
		b, err := EncodeBundle(recs, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		return b
	}
	allocated := func(b []byte) (uint64, error) {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := DecodeBundleBounded(b, cfg, math.MaxUint32, math.MaxUint32)
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc, err
	}

	const big = 8 << 20
	small, err := allocated(build(MaxBatchInputs+1, nil))
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("empty 65th record: got %v, want ErrLimitExceeded", err)
	}
	large, err := allocated(build(MaxBatchInputs+1, make([]byte, big)))
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("large 65th record: got %v, want ErrLimitExceeded", err)
	}
	if large > small+64<<10 {
		t.Fatalf("a refused 65th record of %d bytes allocated %d bytes, an empty one %d", big, large, small)
	}
}

func TestWitnessFormOf(t *testing.T) {
	cases := []struct {
		present, read bool
		want          WitnessForm
	}{
		{false, false, WitnessAbsent},
		{false, true, WitnessAbsent},
		{true, true, WitnessValue},
		{true, false, WitnessLengthAndHash},
	}
	for _, c := range cases {
		if got := WitnessFormOf(c.present, c.read); got != c.want {
			t.Errorf("WitnessFormOf(present=%v, read=%v) = %d, want %d", c.present, c.read, got, c.want)
		}
	}
}

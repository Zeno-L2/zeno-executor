package codec

import (
	"bytes"
	"errors"
	"testing"

	"github.com/zenon-network/go-zenon/common/trie"
)

func sampleBundleRecords(t testing.TB) []BundleInputRecord {
	t.Helper()

	// A small leaf set, used only to produce a real non-inclusion proof via the path-native
	// trie API (scripts/check-trie-imports.sh requires path-native calls only).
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
			{DerivedKey: present, Value: []byte("v"), Proof: presentProof},
			{DerivedKey: absent, Value: nil, Proof: absentProof},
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
	b, err := EncodeBundle(records, Phase1RuntimeConfig)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	got, err := DecodeBundle(b, Phase1RuntimeConfig)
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
				!bytes.Equal(got[i].Witnesses[j].Value, rec.Witnesses[j].Value) ||
				(got[i].Witnesses[j].Value == nil) != (rec.Witnesses[j].Value == nil) ||
				!bytes.Equal(got[i].Witnesses[j].Proof, rec.Witnesses[j].Proof) {
				t.Errorf("record %d witness %d: got %+v, want %+v", i, j, got[i].Witnesses[j], rec.Witnesses[j])
			}
		}
	}

	rebuilt, err := EncodeBundle(got, Phase1RuntimeConfig)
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
	if _, err := EncodeBundle(reversed, Phase1RuntimeConfig); !errors.Is(err, ErrNotSorted) {
		t.Fatalf("got %v, want ErrNotSorted", err)
	}
}

func TestBundleDuplicateAndOutOfOrderWitnesses(t *testing.T) {
	records := sampleBundleRecords(t)

	t.Run("duplicate witness", func(t *testing.T) {
		rec := records[0]
		rec.Witnesses = []WitnessEntry{rec.Witnesses[0], rec.Witnesses[0]}
		if _, err := EncodeBundle([]BundleInputRecord{rec}, Phase1RuntimeConfig); !errors.Is(err, ErrDuplicateKey) {
			t.Fatalf("got %v, want ErrDuplicateKey", err)
		}
	})

	t.Run("out of order witnesses", func(t *testing.T) {
		rec := records[0]
		rec.Witnesses = []WitnessEntry{rec.Witnesses[1], rec.Witnesses[0]}
		if bytes.Compare(rec.Witnesses[0].DerivedKey[:], rec.Witnesses[1].DerivedKey[:]) < 0 {
			t.Skip("witnesses already ascending after swap; construction assumption violated")
		}
		if _, err := EncodeBundle([]BundleInputRecord{rec}, Phase1RuntimeConfig); !errors.Is(err, ErrNotSorted) {
			t.Fatalf("got %v, want ErrNotSorted", err)
		}
	})
}

func TestBundleTruncatedTrailingRecord(t *testing.T) {
	records := sampleBundleRecords(t)
	b, err := EncodeBundle(records, Phase1RuntimeConfig)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	// Append a partial trailing record: three bytes is not enough for even the fixed-width
	// globalInputIndex (u64) field the next record must start with.
	torn := append(append([]byte{}, b...), 0x00, 0x00, 0x00)
	if _, err := DecodeBundle(torn, Phase1RuntimeConfig); !errors.Is(err, ErrTruncated) {
		t.Fatalf("got %v, want ErrTruncated", err)
	}
}

func TestBundleEmptyRecordSetRoundTrips(t *testing.T) {
	b, err := EncodeBundle(nil, Phase1RuntimeConfig)
	if err != nil {
		t.Fatalf("EncodeBundle(nil): %v", err)
	}
	if len(b) != 0 {
		t.Fatalf("EncodeBundle(nil) = %x, want empty", b)
	}
	got, err := DecodeBundle(b, Phase1RuntimeConfig)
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
	b, err := EncodeBundle([]BundleInputRecord{rec}, Phase1RuntimeConfig)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	got, err := DecodeBundle(b, Phase1RuntimeConfig)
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
	b, err = EncodeBundle([]BundleInputRecord{rec}, Phase1RuntimeConfig)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	got, err = DecodeBundle(b, Phase1RuntimeConfig)
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if got[0].Witnesses[0].Value != nil {
		t.Fatalf("absent: got %+v, want nil", got[0].Witnesses[0].Value)
	}
}

func TestDecodeBundleBoundedFields(t *testing.T) {
	cfg := Phase1RuntimeConfig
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
	cfg := Phase1RuntimeConfig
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

	t.Run("ShortInputDataRejected", func(t *testing.T) {
		rec := record(input[:112], nil)
		if _, err := EncodeBundle([]BundleInputRecord{rec}, cfg); !errors.Is(err, ErrTruncated) {
			t.Fatalf("EncodeBundle: got %v, want ErrTruncated", err)
		}
		w := &writer{}
		w.u64(0)
		w.bytes(input[:112])
		w.u32(0)
		w.bytes([]byte("result"))
		w.bytes(nil)
		if _, err := DecodeBundle(w.buf, cfg); !errors.Is(err, ErrTruncated) {
			t.Fatalf("DecodeBundle: got %v, want ErrTruncated", err)
		}
	})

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
	cfg := Phase1RuntimeConfig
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

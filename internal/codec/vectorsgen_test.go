package codec

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
)

var updateSerializationVectors = flag.Bool("update", false,
	"regenerate internal/codec/testdata/serialization-conformance-v1.json")

// kind8TailBytes is the length of a kind-8 input encoding through its
// total_size field, the part that precedes chunks_hash.
const kind8TailBytes = 113

// TestGenerateSerializationVectors derives the fields of
// serialization-conformance-v1.json that follow from other fields and
// compares the result with the committed file. Every other field and
// every other vector is source data that it copies unchanged.
//
// It derives, in CV-INPUTROOT-1, the kind-8 input's chunks_hash, every
// input_hash_hex, the roots and the Merkle proofs; in CV-MERKLE-1, each
// rejected entry's root, element and proof; in CV-BUNDLE-1, the state
// roots, each execution result's roots, each record's witness_forms,
// the witnesses in those forms, the bundle and its hash; in
// CV-BUNDLE-2, the kind-8 input's chunks_hash, the bundle and its hash.
//
// The first assertion on every run is that decoding the committed file
// and marshalling it unchanged reproduces it byte for byte. The test
// fails when its output differs from the committed file and rewrites the
// file only under -update:
//
//	go test ./internal/codec -run TestGenerateSerializationVectors -update
func TestGenerateSerializationVectors(t *testing.T) {
	path := filepath.Join("testdata", "serialization-conformance-v1.json")
	committed, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}

	dec := json.NewDecoder(bytes.NewReader(committed))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	if got := marshalVectors(t, doc); !bytes.Equal(got, committed) {
		t.Fatalf("%s is not in generator format: first difference at byte %d", path, firstDifference(got, committed))
	}

	vectors, _ := doc["vectors"].([]any)
	byID := func(id string) map[string]any {
		t.Helper()
		for _, v := range vectors {
			if m, _ := v.(map[string]any); m != nil && m["id"] == id {
				return m
			}
		}
		t.Fatalf("no vector with id %q", id)
		return nil
	}

	inputRoot := byID("CV-INPUTROOT-1")
	deriveInputRoot(t, inputRoot)
	deriveMerkleReject(t, byID("CV-MERKLE-1"), vectorRawOf(t, inputRoot))
	deriveBundle1(t, byID("CV-BUNDLE-1"))
	deriveBundle2(t, byID("CV-BUNDLE-2"))

	out := marshalVectors(t, doc)
	if *updateSerializationVectors {
		if err := os.WriteFile(path, out, 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if !bytes.Equal(written, out) {
		t.Fatalf("%s differs from the generated vectors (first difference at byte %d): run with -update to regenerate it", path, firstDifference(out, written))
	}
}

func marshalVectors(t *testing.T, doc map[string]any) []byte {
	t.Helper()
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatalf("marshal vectors: %v", err)
	}
	return append(b, '\n')
}

func firstDifference(a, b []byte) int {
	n := min(len(a), len(b))
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// vectorRawOf returns the typed view of the vector map m.
func vectorRawOf(t *testing.T, m map[string]any) vectorRaw {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal vector: %v", err)
	}
	var v vectorRaw
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatalf("parse vector: %v", err)
	}
	return v
}

func hexStrings(bs [][]byte) []any {
	out := make([]any, len(bs))
	for i, b := range bs {
		out[i] = hex.EncodeToString(b)
	}
	return out
}

// withChunksHash returns the first kind8TailBytes of a kind-8 input
// encoding followed by chunksHash.
func withChunksHash(t *testing.T, input []byte, chunksHash []byte) []byte {
	t.Helper()
	if len(input) < kind8TailBytes || InputKind(input[0]) != ChunkedInputFinalize {
		t.Fatalf("want a kind-8 input of at least %d bytes, got %x", kind8TailBytes, input)
	}
	return append(append([]byte{}, input[:kind8TailBytes]...), chunksHash...)
}

func deriveInputRoot(t *testing.T, vec map[string]any) {
	t.Helper()
	const id = "CV-INPUTROOT-1"
	raw := vectorRawOf(t, vec)
	inputs, _ := vec["inputs"].([]any)
	if len(inputs) != len(raw.Inputs) {
		t.Fatalf("%s: inputs are not a list", id)
	}
	elements := make([][]byte, len(inputs))
	for i, iv := range raw.Inputs {
		encoded := mustHexBytes(t, iv.EncodedHex)
		if iv.Kind == "ChunkedInputFinalize" {
			chunks := fillHash(0x27)
			encoded = withChunksHash(t, encoded, chunks[:])
		}
		elements[i] = encoded
		m, _ := inputs[i].(map[string]any)
		m["encoded_hex"] = hex.EncodeToString(encoded)
		m["input_hash_hex"] = hex.EncodeToString(crypto.Hash(encoded))
	}
	root := MerkleRoot(elements)
	vec["expected_input_root"] = hex.EncodeToString(root[:])
	vec["proofs_hex"] = hexStrings(MerkleProofs(elements))

	if len(raw.PrefixProofsHex) == 0 || len(raw.PrefixProofsHex) > len(elements) {
		t.Fatalf("%s: prefix_proofs_hex has %d entries for %d inputs", id, len(raw.PrefixProofsHex), len(elements))
	}
	prefix := elements[:len(raw.PrefixProofsHex)]
	prefixRoot := MerkleRoot(prefix)
	vec["prefix_root"] = hex.EncodeToString(prefixRoot[:])
	vec["prefix_proofs_hex"] = hexStrings(MerkleProofs(prefix))
}

func deriveMerkleReject(t *testing.T, vec map[string]any, base vectorRaw) {
	t.Helper()
	rejected, _ := vec["rejected"].([]any)
	if len(rejected) != len(merkleRejectCases) {
		t.Fatalf("CV-MERKLE-1: %d rejected entries, want %d", len(rejected), len(merkleRejectCases))
	}
	for i, c := range merkleRejectCases {
		m, _ := rejected[i].(map[string]any)
		if m == nil || m["case"] != c {
			t.Fatalf("CV-MERKLE-1: rejected[%d] is not case %q", i, c)
		}
		root, element, proof := merkleRejectWant(t, base, c)
		m["root"] = root
		m["element_hex"] = hex.EncodeToString(element)
		m["proof_hex"] = hex.EncodeToString(proof)
	}
}

// bundle1WitnessForms is the form of each CV-BUNDLE-1 witness, per
// record and in observed_keys order. Record 0 reads its present key;
// record 1 observes its present key without reading it.
var bundle1WitnessForms = [][]WitnessForm{
	{WitnessAbsent, WitnessValue},
	{WitnessLengthAndHash, WitnessAbsent},
}

func deriveBundle1(t *testing.T, vec map[string]any) {
	t.Helper()
	raw := vectorRawOf(t, vec)
	paths, values := leavesFromMap(t, raw.PreStateLeaves)
	root, err := trie.RootOfLeaves(paths, values)
	if err != nil {
		t.Fatalf("CV-BUNDLE-1: RootOfLeaves(pre_state_leaves): %v", err)
	}
	vec["pre_state_root"] = hex.EncodeToString(root[:])

	recs, _ := vec["records"].([]any)
	if len(recs) != len(raw.Records) {
		t.Fatalf("CV-BUNDLE-1: records are not a list")
	}
	records := make([]BundleInputRecord, len(raw.Records))
	if len(bundle1WitnessForms) != len(raw.Records) {
		t.Fatalf("CV-BUNDLE-1: %d witness form rows for %d records", len(bundle1WitnessForms), len(raw.Records))
	}
	for i, r := range raw.Records {
		er, err := DecodeExecutionResult(mustHexBytes(t, r.ExecutionResultHex), Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("CV-BUNDLE-1 record %d: DecodeExecutionResult: %v", i, err)
		}
		er.PreStateRoot = root

		forms := bundle1WitnessForms[i]
		if len(forms) != len(r.ObservedKeys) {
			t.Fatalf("CV-BUNDLE-1 record %d: %d forms for %d observed keys", i, len(forms), len(r.ObservedKeys))
		}
		witnesses := make([]WitnessEntry, len(r.ObservedKeys))
		formInts := make([]int, len(forms))
		for j, keyHex := range r.ObservedKeys {
			var key trie.Path
			copy(key[:], mustHexBytes(t, keyHex))
			present, value, proof, err := trie.ProveByPath(paths, values, key)
			if err != nil {
				t.Fatalf("CV-BUNDLE-1 record %d: ProveByPath(%s): %v", i, keyHex, err)
			}
			if present == (forms[j] == WitnessAbsent) {
				t.Fatalf("CV-BUNDLE-1 record %d: witness %d is form %d but its key's presence is %v", i, j, forms[j], present)
			}
			w := WitnessEntry{DerivedKey: key, Form: forms[j], Proof: proof}
			switch forms[j] {
			case WitnessValue:
				w.Value = append([]byte{}, value...)
			case WitnessLengthAndHash:
				w.ValueLen = uint32(len(value))
				w.ValueHash = types.NewHash(value)
			}
			witnesses[j] = w
			formInts[j] = int(forms[j])
		}

		paths, values = replayStateDiff(paths, values, er.StateDiff)
		if root, err = trie.RootOfLeaves(paths, values); err != nil {
			t.Fatalf("CV-BUNDLE-1 record %d: RootOfLeaves(post state): %v", i, err)
		}
		er.PostStateRoot = root
		encoded, err := er.Encode(Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("CV-BUNDLE-1 record %d: Encode: %v", i, err)
		}

		m, _ := recs[i].(map[string]any)
		m["execution_result_hex"] = hex.EncodeToString(encoded)
		m["witness_forms"] = formInts
		records[i] = BundleInputRecord{
			GlobalInputIndex: r.GlobalInputIndex,
			InputData:        mustHexBytes(t, r.InputHex),
			Witnesses:        witnesses,
			ExecutionResult:  encoded,
		}
	}
	setBundle(t, vec, records)
}

func deriveBundle2(t *testing.T, vec map[string]any) {
	t.Helper()
	raw := vectorRawOf(t, vec)
	recs, _ := vec["records"].([]any)
	if len(recs) != len(raw.Records) {
		t.Fatalf("CV-BUNDLE-2: records are not a list")
	}
	records := make([]BundleInputRecord, len(raw.Records))
	for i, r := range raw.Records {
		rec := BundleInputRecord{
			GlobalInputIndex: r.GlobalInputIndex,
			InputData:        mustHexBytes(t, r.InputHex),
			ExecutionResult:  mustHexBytes(t, r.ExecutionResultHex),
		}
		if r.ChunkDataHex != "" {
			rec.ChunkData = mustHexBytes(t, r.ChunkDataHex)
		}
		if i == 0 {
			if rec.ChunkData == nil {
				t.Fatalf("CV-BUNDLE-2 record 0: want a kind-8 record carrying chunk_data_hex")
			}
			chunks := PayloadChunksHash(rec.ChunkData)
			rec.InputData = withChunksHash(t, rec.InputData, chunks[:])
			m, _ := recs[i].(map[string]any)
			m["input_hex"] = hex.EncodeToString(rec.InputData)
		}
		records[i] = rec
	}
	setBundle(t, vec, records)
}

// setBundle sets vec's bundle_hex to the encoding of records and its
// expected_da_hash to the hash of that encoding.
func setBundle(t *testing.T, vec map[string]any, records []BundleInputRecord) {
	t.Helper()
	bundle, err := EncodeBundle(records, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("%v: EncodeBundle: %v", vec["id"], err)
	}
	vec["bundle_hex"] = hex.EncodeToString(bundle)
	vec["expected_da_hash"] = hex.EncodeToString(crypto.Hash(bundle))
}

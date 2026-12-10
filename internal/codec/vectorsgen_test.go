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
// every other vector is source data that it copies unchanged. Each
// derived value comes from a want function in vectors_test.go, which
// the vector's test recomputes from the source fields.
//
// It derives:
//   - CV-COMMIT-5 and 6: encoded_hex.
//   - CV-ASSETFLOW-1: asset_flow_summary and encoded_hex.
//     CV-ASSETFLOW-2: each rejected encoded_hex. assetFlowOf restates
//     the totals internal/batch computes, which this package cannot
//     import, so the vector does not follow a change to the builder.
//   - CV-OUTBOX-1: each rejected encoded_hex. CV-OUTBOX-2: encoded_hex.
//   - CV-RUNTIMECONFIG-1: each entry's encoded_hex and
//     runtime_config_hash_hex. CV-RUNTIMECONFIG-2: each rejected
//     encoded_hex.
//   - CV-DEPLOYERCALL-1: each call's encoded_hex. CV-DEPLOYERCALL-2:
//     each rejected encoded_hex.
//   - CV-INPUTROOT-1: the kind-8 input's chunks_hash, the retired
//     input's encoded_hex and every input_hash_hex. CV-MERKLE-2:
//     elements_hex, root, proofs_hex, prefix_root and
//     prefix_proofs_hex. CV-MERKLE-1: each rejected entry's root,
//     element and proof.
//   - CV-INPUTRECORD-1 and CV-INPUTCHAIN-1 to 3: in each record, its
//     encoded_hex and chain_value_hex, and when it names a
//     runtime_config its runtime_config_hash_hex and admitted_by. A
//     record of CV-INPUTCHAIN-1 or 2 that names none keeps its typed
//     runtime_config_hash_hex. CV-INPUTCHAIN-3 also derives the kind-8
//     record's chunks_hash and supplied_chunks_hash_hex.
//   - CV-BUNDLE-1: the state roots, each execution result's roots, each
//     record's witness_forms, the witnesses in those forms, the bundle
//     and its hash. CV-BUNDLE-2: the kind-8 input's chunks_hash, the
//     bundle and its hash. CV-BUNDLE-3: each record's
//     execution_result_hex, runtime_config_hash_hex and admitted_by
//     (the entries that admit its input, its execution result and its
//     one-record bundle), the bundle and its hash. CV-BUNDLE-4: each
//     rejected bundle_hex.
//   - CV-PUBLICOUTPUTS-1 to 4: encoded_hex and
//     committed_values_digest_hex. CV-PUBLICOUTPUTS-5: each rejected
//     encoded_hex, and in the four summary cases the
//     asset_flow_summary of the CV-ASSETFLOW-2 case of the same name.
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

	vf := fileRawOf(t, doc)
	checkRuntimeConfigNames(t, vf)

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
	deriveMerkle2(t, byID("CV-MERKLE-2"), vectorRawOf(t, inputRoot))
	deriveMerkleReject(t, byID("CV-MERKLE-1"), vectorRawOf(t, byID("CV-MERKLE-2")))
	deriveBundle1(t, byID("CV-BUNDLE-1"))
	deriveBundle2(t, byID("CV-BUNDLE-2"))
	deriveBundle3(t, byID("CV-BUNDLE-3"), vf)
	deriveChunkBounds(t, byID("CV-INPUT-1"), byID("CV-BUNDLE-5"), vectorRawOf(t, inputRoot), vf)
	deriveWrongForm(t, byID("CV-BUNDLE-4"), vectorRawOf(t, byID("CV-BUNDLE-1")))
	deriveOutbox(t, byID("CV-OUTBOX-1"), byID("CV-OUTBOX-2"))
	deriveCommitVersions(t, byID("CV-COMMIT-5"), vf)
	deriveCommitVersions(t, byID("CV-COMMIT-6"), vf)
	deriveCommitVersions(t, byID("CV-COMMIT-7"), vf)
	deriveAssetFlow1(t, byID("CV-ASSETFLOW-1"), vf)
	deriveAssetFlow2(t, byID("CV-ASSETFLOW-2"), vf)
	deriveDeployer(t, byID("CV-DEPLOYERCALL-1"), byID("CV-DEPLOYERCALL-2"))
	deriveRecords(t, byID("CV-INPUTRECORD-1"), vf, false)
	deriveRecords(t, byID("CV-INPUTCHAIN-1"), vf, true)
	deriveRecords(t, byID("CV-INPUTCHAIN-2"), vf, true)
	deriveInputChain3(t, byID("CV-INPUTCHAIN-3"), vf)
	deriveRuntimeConfig1(t, byID("CV-RUNTIMECONFIG-1"), vf)
	deriveRuntimeConfigReject(t, byID("CV-RUNTIMECONFIG-2"), vf)
	derivePublicOutputs(t, []map[string]any{
		byID("CV-PUBLICOUTPUTS-1"), byID("CV-PUBLICOUTPUTS-2"),
		byID("CV-PUBLICOUTPUTS-3"), byID("CV-PUBLICOUTPUTS-4"),
	}, byID("CV-PUBLICOUTPUTS-5"), vectorRawOf(t, byID("CV-ASSETFLOW-2")))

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

// fileRawOf returns the typed view of the whole document doc.
func fileRawOf(t *testing.T, doc map[string]any) vectorFile {
	t.Helper()
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal suite: %v", err)
	}
	var vf vectorFile
	if err := json.Unmarshal(b, &vf); err != nil {
		t.Fatalf("parse suite: %v", err)
	}
	return vf
}

// entriesOf returns the maps of the list vec[key].
func entriesOf(t *testing.T, vec map[string]any, key string) []map[string]any {
	t.Helper()
	list, _ := vec[key].([]any)
	out := make([]map[string]any, len(list))
	for i, e := range list {
		m, _ := e.(map[string]any)
		if m == nil {
			t.Fatalf("%v: %s[%d] is not an object", vec["id"], key, i)
		}
		out[i] = m
	}
	return out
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
	for i, iv := range raw.Inputs {
		encoded := mustHexBytes(t, iv.EncodedHex)
		switch iv.Kind {
		case "ChunkedInputFinalize":
			chunks := fillHash(0x27)
			encoded = withChunksHash(t, encoded, chunks[:])
		case "Retired":
			var err error
			if encoded, err = CanonicalInput(mustHexBytes(t, iv.PayloadHex), Phase1RuntimeConfig()); err != nil {
				t.Fatalf("%s: input %d: CanonicalInput: %v", id, i, err)
			}
		}
		m, _ := inputs[i].(map[string]any)
		m["encoded_hex"] = hex.EncodeToString(encoded)
		m["input_hash_hex"] = hex.EncodeToString(crypto.Hash(encoded))
	}
}

func deriveMerkle2(t *testing.T, vec map[string]any, inputs vectorRaw) {
	t.Helper()
	const id = "CV-MERKLE-2"
	raw := vectorRawOf(t, vec)
	elements := make([][]byte, len(inputs.Inputs))
	for i, iv := range inputs.Inputs {
		elements[i] = mustHexBytes(t, iv.EncodedHex)
	}
	if raw.PrefixLength < 1 || raw.PrefixLength > len(elements) {
		t.Fatalf("%s: prefix_length %d for %d inputs", id, raw.PrefixLength, len(elements))
	}
	vec["elements_hex"] = hexStrings(elements)
	root := MerkleRoot(elements)
	vec["root"] = hex.EncodeToString(root[:])
	vec["proofs_hex"] = hexStrings(MerkleProofs(elements))
	prefix := elements[:raw.PrefixLength]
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
// record 1 observes its present key without reading it; record 2
// observes its present key in length and hash form, as a storage_read
// that ran out of gas at its value charge leaves it.
var bundle1WitnessForms = [][]WitnessForm{
	{WitnessAbsent, WitnessValue},
	{WitnessLengthAndHash, WitnessAbsent},
	{WitnessLengthAndHash},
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
	setBundle(t, vec, records, Phase1RuntimeConfig())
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
	setBundle(t, vec, records, Phase1RuntimeConfig())
}

// setBundle sets vec's bundle_hex to the encoding of records under cfg
// and its expected_da_hash to the hash of that encoding.
func setBundle(t *testing.T, vec map[string]any, records []BundleInputRecord, cfg RuntimeConfig) {
	t.Helper()
	bundle, err := EncodeBundle(records, cfg)
	if err != nil {
		t.Fatalf("%v: EncodeBundle: %v", vec["id"], err)
	}
	vec["bundle_hex"] = hex.EncodeToString(bundle)
	vec["expected_da_hash"] = hex.EncodeToString(crypto.Hash(bundle))
}

func deriveRuntimeConfig1(t *testing.T, vec map[string]any, vf vectorFile) {
	t.Helper()
	for _, m := range entriesOf(t, vec, "configs") {
		name, _ := m["runtime_config"].(string)
		cfg := namedConfig(t, vf, name)
		hash := runtimeConfigHash(cfg)
		m["encoded_hex"] = hex.EncodeToString(cfg.Encode())
		m["runtime_config_hash_hex"] = hex.EncodeToString(hash[:])
	}
}

func deriveRuntimeConfigReject(t *testing.T, vec map[string]any, vf vectorFile) {
	t.Helper()
	base := namedConfig(t, vf, vectorRawOf(t, vec).RuntimeConfig)
	rejected := entriesOf(t, vec, "rejected")
	if len(rejected) != len(runtimeConfigRejectCases) {
		t.Fatalf("CV-RUNTIMECONFIG-2: %d rejected entries, want %d", len(rejected), len(runtimeConfigRejectCases))
	}
	for i, c := range runtimeConfigRejectCases {
		if rejected[i]["case"] != c {
			t.Fatalf("CV-RUNTIMECONFIG-2: rejected[%d] is not case %q", i, c)
		}
		rejected[i]["encoded_hex"] = hex.EncodeToString(runtimeConfigRejectWant(t, base, c))
	}
}

func derivePublicOutputs(t *testing.T, accepts []map[string]any, reject map[string]any, flow vectorRaw) {
	t.Helper()
	for _, vec := range accepts {
		raw := vectorRawOf(t, vec)
		if raw.Fields == nil {
			t.Fatalf("%s: fields are absent", raw.ID)
		}
		encoded, digest := publicOutputsAcceptWant(t, *raw.Fields)
		vec["encoded_hex"] = hex.EncodeToString(encoded)
		vec["committed_values_digest_hex"] = hex.EncodeToString(digest[:])
	}
	// The base is -1's encoding from its fields, not its committed
	// encoded_hex.
	baseRaw := vectorRawOf(t, accepts[0])
	base, _ := publicOutputsAcceptWant(t, *baseRaw.Fields)
	rejected := entriesOf(t, reject, "rejected")
	if len(rejected) != len(publicOutputsRejectCases) {
		t.Fatalf("CV-PUBLICOUTPUTS-5: %d rejected entries, want %d", len(rejected), len(publicOutputsRejectCases))
	}
	for i, c := range publicOutputsRejectCases {
		if rejected[i]["case"] != c {
			t.Fatalf("CV-PUBLICOUTPUTS-5: rejected[%d] is not case %q", i, c)
		}
		encoded, summary := publicOutputsRejectWant(t, base, c, flow)
		rejected[i]["encoded_hex"] = hex.EncodeToString(encoded)
		if summary != nil {
			rejected[i]["asset_flow_summary"] = assetFlowEntriesJSON(summary)
		}
	}
}

func deriveCommitVersions(t *testing.T, vec map[string]any, vf vectorFile) {
	t.Helper()
	raw := vectorRawOf(t, vec)
	if raw.Versions == nil {
		t.Fatalf("%v: versions are absent", vec["id"])
	}
	vec["encoded_hex"] = hex.EncodeToString(commitVersionsWant(t, commitBase(t, vf), *raw.Versions))
}

// assetFlowEntriesJSON returns entries as generic JSON values.
func assetFlowEntriesJSON(entries []assetFlowEntryRaw) []any {
	out := make([]any, len(entries))
	for i, e := range entries {
		out[i] = map[string]any{
			"asset_id_hex":     e.AssetIDHex,
			"deposit_credit":   e.DepositCredit,
			"withdrawal_debit": e.WithdrawalDebit,
		}
	}
	return out
}

func deriveAssetFlow1(t *testing.T, vec map[string]any, vf vectorFile) {
	t.Helper()
	summary, encoded := assetFlowAcceptWant(t, commitBase(t, vf), vectorRawOf(t, vec))
	vec["asset_flow_summary"] = assetFlowEntriesJSON(assetFlowRawOf(summary))
	vec["encoded_hex"] = hex.EncodeToString(encoded)
}

func deriveAssetFlow2(t *testing.T, vec map[string]any, vf vectorFile) {
	t.Helper()
	base := commitBase(t, vf)
	rejected := entriesOf(t, vec, "rejected")
	raw := vectorRawOf(t, vec)
	if len(rejected) != len(assetFlowRejectCases) {
		t.Fatalf("CV-ASSETFLOW-2: %d rejected entries, want %d", len(rejected), len(assetFlowRejectCases))
	}
	for i, c := range assetFlowRejectCases {
		if rejected[i]["case"] != c {
			t.Fatalf("CV-ASSETFLOW-2: rejected[%d] is not case %q", i, c)
		}
		rejected[i]["encoded_hex"] = hex.EncodeToString(assetFlowRejectWant(t, base, raw.Rejected[i].AssetFlowSummary))
	}
}

func deriveOutbox(t *testing.T, reject, accept map[string]any) {
	t.Helper()
	rejected := entriesOf(t, reject, "rejected")
	raw := vectorRawOf(t, reject)
	if len(rejected) != len(outboxRejectCases) {
		t.Fatalf("CV-OUTBOX-1: %d rejected entries, want %d", len(rejected), len(outboxRejectCases))
	}
	for i, c := range outboxRejectCases {
		if rejected[i]["case"] != c || raw.Rejected[i].Fields == nil {
			t.Fatalf("CV-OUTBOX-1: rejected[%d] is not case %q with fields", i, c)
		}
		rejected[i]["encoded_hex"] = hex.EncodeToString(outboxRejectWant(t, *raw.Rejected[i].Fields))
	}

	f := vectorRawOf(t, accept).Fields
	if f == nil {
		t.Fatalf("CV-OUTBOX-2: fields are absent")
	}
	encoded, err := outboxOf(t, *f).Encode()
	if err != nil {
		t.Fatalf("CV-OUTBOX-2: Encode: %v", err)
	}
	accept["encoded_hex"] = hex.EncodeToString(encoded)
}

func deriveDeployer(t *testing.T, accept, reject map[string]any) {
	t.Helper()
	calls := entriesOf(t, accept, "calls")
	for i, call := range vectorRawOf(t, accept).Calls {
		calls[i]["encoded_hex"] = hex.EncodeToString(deployerCallOf(t, call.Fields).Encode())
	}
	rejected := entriesOf(t, reject, "rejected")
	raw := vectorRawOf(t, reject)
	if len(rejected) != len(deployerRejectCases) {
		t.Fatalf("CV-DEPLOYERCALL-2: %d rejected entries, want %d", len(rejected), len(deployerRejectCases))
	}
	for i, c := range deployerRejectCases {
		if rejected[i]["case"] != c || raw.Rejected[i].Fields == nil {
			t.Fatalf("CV-DEPLOYERCALL-2: rejected[%d] is not case %q with fields", i, c)
		}
		rejected[i]["encoded_hex"] = hex.EncodeToString(deployerRejectWant(t, c, *raw.Rejected[i].Fields))
	}
}

// deriveRecords writes the derived fields of vec's InputRecord or
// InputChain records.
func deriveRecords(t *testing.T, vec map[string]any, vf vectorFile, chained bool) {
	t.Helper()
	id, _ := vec["id"].(string)
	raw := vectorRawOf(t, vec)
	wants := inputRecordWants(t, vf, id, raw.Records, chained)
	for i, m := range entriesOf(t, vec, "records") {
		w := wants[i]
		if raw.Records[i].RuntimeConfig != "" {
			m["runtime_config_hash_hex"] = hex.EncodeToString(w.hash[:])
			admitted := make([]any, len(w.admittedBy))
			for j, n := range w.admittedBy {
				admitted[j] = n
			}
			m["admitted_by"] = admitted
		}
		m["encoded_hex"] = hex.EncodeToString(w.encoded)
		m["chain_value_hex"] = hex.EncodeToString(w.chain[:])
	}
}

// deriveInputChain3 writes the kind-8 record's chunks_hash and supplied
// chunks hash, then the derived fields of every record.
func deriveInputChain3(t *testing.T, vec map[string]any, vf vectorFile) {
	t.Helper()
	raw := vectorRawOf(t, vec)
	recs := entriesOf(t, vec, "records")
	if len(recs) != 3 {
		t.Fatalf("CV-INPUTCHAIN-3: %d records, want 3", len(recs))
	}
	input, supplied := chunkedRecordWant(t, raw.Records[1])
	recs[1]["input_hex"] = hex.EncodeToString(input)
	recs[1]["supplied_chunks_hash_hex"] = hex.EncodeToString(supplied[:])
	deriveRecords(t, vec, vf, true)
}

func deriveBundle3(t *testing.T, vec map[string]any, vf vectorFile) {
	t.Helper()
	wants := bundle3Wants(t, vf, vectorRawOf(t, vec).Records)
	records := make([]BundleInputRecord, len(wants))
	for i, m := range entriesOf(t, vec, "records") {
		w := wants[i]
		m["execution_result_hex"] = hex.EncodeToString(w.record.ExecutionResult)
		m["runtime_config_hash_hex"] = hex.EncodeToString(w.hash[:])
		admitted := make([]any, len(w.admittedBy))
		for j, n := range w.admittedBy {
			admitted[j] = n
		}
		m["admitted_by"] = admitted
		records[i] = w.record
	}
	setBundle(t, vec, records, WidestRuntimeConfig())
}

func deriveWrongForm(t *testing.T, vec map[string]any, base vectorRaw) {
	t.Helper()
	rejected := entriesOf(t, vec, "rejected")
	raw := vectorRawOf(t, vec)
	if len(rejected) != len(wrongFormCases) {
		t.Fatalf("CV-BUNDLE-4: %d rejected entries, want %d", len(rejected), len(wrongFormCases))
	}
	for i, c := range wrongFormCases {
		if rejected[i]["case"] != c {
			t.Fatalf("CV-BUNDLE-4: rejected[%d] is not case %q", i, c)
		}
		rejected[i]["bundle_hex"] = hex.EncodeToString(wrongFormWant(t, base, raw.Rejected[i]))
	}
}

func deriveChunkBounds(t *testing.T, input, bundle map[string]any, inputs vectorRaw, vf vectorFile) {
	t.Helper()
	cfg := namedConfig(t, vf, vectorRawOf(t, input).RuntimeConfig)
	input["encoded_hex"] = hex.EncodeToString(kind8WithTotalSize(t, inputs, uint64(cfg.MaxChunkedPayload)+1))

	raw := vectorRawOf(t, bundle)
	in, b := chunkDataBoundWant(t, inputs, mustHexBytes(t, raw.ChunkDataHex))
	bundle["input_hex"] = hex.EncodeToString(in)
	bundle["bundle_hex"] = hex.EncodeToString(b)
}

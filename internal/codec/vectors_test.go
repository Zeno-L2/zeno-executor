package codec

// Conformance test against
// internal/codec/testdata/serialization-conformance-v1.json, the
// serialization, commitment and bundle vector suite this package
// authors. This file is the normative companion artifact's consumer;
// CV-COMMIT-1's encoded_hex is the byte-level contract Settlement must
// reproduce.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
)

type vectorFile struct {
	RuntimeConfigs map[string]runtimeConfigRaw `json:"runtime_configs"`
	Vectors        []vectorRaw                 `json:"vectors"`
}

// runtimeConfigRaw is one runtime_configs entry: the eleven bound
// fields of a RuntimeConfig, with no version, encoding or hash.
type runtimeConfigRaw struct {
	MaxCallPayload        uint32 `json:"max_call_payload"`
	MaxInputGas           uint64 `json:"max_input_gas"`
	MaxReturnData         uint32 `json:"max_return_data"`
	MaxExecutionResult    uint32 `json:"max_execution_result"`
	MaxStateValueSize     uint32 `json:"max_state_value_size"`
	MaxEventsPerExecution uint16 `json:"max_events_per_execution"`
	MaxEventDataSize      uint32 `json:"max_event_data_size"`
	MaxTopicsPerEvent     uint8  `json:"max_topics_per_event"`
	MaxOutboxPerExecution uint16 `json:"max_outbox_per_execution"`
	MaxChunkedPayload     uint32 `json:"max_chunked_payload"`
	StorageFees           uint8  `json:"storage_fees"`
}

func (r runtimeConfigRaw) config() RuntimeConfig { return RuntimeConfig(r) }

// configEntryRaw is one CV-RUNTIMECONFIG-1 entry.
type configEntryRaw struct {
	RuntimeConfig        string `json:"runtime_config"`
	EncodedHex           string `json:"encoded_hex"`
	RuntimeConfigHashHex string `json:"runtime_config_hash_hex"`
}

type vectorRaw struct {
	ID                  string              `json:"id"`
	Structure           string              `json:"structure"`
	Expect              string              `json:"expect"`
	EncodedHex          string              `json:"encoded_hex"`
	TrailingBytesHex    string              `json:"trailing_bytes_hex"`
	RejectReason        string              `json:"reject_reason"`
	Inputs              []inputVectorRaw    `json:"inputs"`
	PrefixLength        int                 `json:"prefix_length"`
	ElementsHex         []string            `json:"elements_hex"`
	Root                string              `json:"root"`
	ProofsHex           []string            `json:"proofs_hex"`
	PrefixRoot          string              `json:"prefix_root"`
	PrefixProofsHex     []string            `json:"prefix_proofs_hex"`
	ZtsBech32           string              `json:"zts_bech32"`
	ZtsHex              string              `json:"zts_hex"`
	AssetIDHex          string              `json:"asset_id_hex"`
	RejectedAssetIDsHex []string            `json:"rejected_asset_ids_hex"`
	PreStateLeaves      map[string]string   `json:"pre_state_leaves"`
	PreStateRoot        string              `json:"pre_state_root"`
	Records             []recordRaw         `json:"records"`
	BundleHex           string              `json:"bundle_hex"`
	ExpectedDAHash      string              `json:"expected_da_hash"`
	Rejected            []metaRejectRaw     `json:"rejected"`
	Fields              *fieldsRaw          `json:"fields"`
	RuntimeConfig       string              `json:"runtime_config"`
	Configs             []configEntryRaw    `json:"configs"`
	InputHex            string              `json:"input_hex"`
	ChunkDataHex        string              `json:"chunk_data_hex"`
	Calls               []callRaw           `json:"calls"`
	Versions            *commitVersionsRaw  `json:"versions"`
	Deposits            []flowDepositRaw    `json:"deposits"`
	Outbox              []flowOutboxRaw     `json:"outbox"`
	AssetFlowSummary    []assetFlowEntryRaw `json:"asset_flow_summary"`

	CommittedValuesDigestHex string `json:"committed_values_digest_hex"`
}

// commitVersionsRaw is the three version fields a BatchCommitment
// vector writes first, in wire order.
type commitVersionsRaw struct {
	ProtocolVersion uint16 `json:"protocol_version"`
	OutboxVersion   uint16 `json:"outbox_version"`
	DAModeVersion   uint16 `json:"damode_version"`
}

// flowDepositRaw is one deposit of a batch, source of an asset flow
// summary.
type flowDepositRaw struct {
	AssetIDHex string `json:"asset_id_hex"`
	Amount     string `json:"amount"`
}

// flowOutboxRaw is one outbox message of a batch, source of an asset
// flow summary.
type flowOutboxRaw struct {
	Kind              uint8  `json:"kind"`
	SourceContractHex string `json:"source_contract_hex"`
	AssetIDHex        string `json:"asset_id_hex"`
	Amount            string `json:"amount"`
}

// assetFlowEntryRaw is one asset flow summary entry; a rejected case
// writes it without any check.
type assetFlowEntryRaw struct {
	AssetIDHex      string `json:"asset_id_hex"`
	DepositCredit   string `json:"deposit_credit"`
	WithdrawalDebit string `json:"withdrawal_debit"`
}

type metaRejectRaw struct {
	Case         string `json:"case"`
	Root         string `json:"root"`
	ElementHex   string `json:"element_hex"`
	ProofHex     string `json:"proof_hex"`
	EncodedHex   string `json:"encoded_hex"`
	RejectReason string `json:"reject_reason"`

	AssetFlowSummary []assetFlowEntryRaw `json:"asset_flow_summary"`
	Fields           *fieldsRaw          `json:"fields"`

	// CV-BUNDLE-4.
	Record    int    `json:"record"`
	Witness   int    `json:"witness"`
	Form      int    `json:"form"`
	RefusedBy string `json:"refused_by"`
	BundleHex string `json:"bundle_hex"`
	// Corrupt names what a form 2 entry gets wrong: its "length" or
	// its "hash".
	Corrupt string `json:"corrupt"`
}

// fieldsRaw is a vector's fields object. Each vector uses the fields of
// its own structure and leaves the others zero.
type fieldsRaw struct {
	// ContractMetadata.
	MetadataVersion uint16 `json:"metadata_version"`
	UpgradePolicy   uint8  `json:"upgrade_policy"`
	OwnerHex        string `json:"owner_hex"`

	// OutboxMessage.
	SourceContractHex string `json:"source_contract_hex"`
	InputIndex        uint64 `json:"input_index"`
	OutboxIndex       uint32 `json:"outbox_index"`
	Kind              uint8  `json:"kind"`
	RecipientL1Hex    string `json:"recipient_l1_hex"`
	AssetIDHex        string `json:"asset_id_hex"`
	Amount            string `json:"amount"`
	PayloadHex        string `json:"payload_hex"`

	// DeployerCall.
	Op            uint8  `json:"op"`
	ContractIDHex string `json:"contract_id_hex"`
	MetadataHex   string `json:"metadata_hex"`
	BytecodeHex   string `json:"bytecode_hex"`

	// PublicOutputs.
	DomainID                uint32              `json:"domain_id"`
	BatchID                 uint64              `json:"batch_id"`
	FirstInputSeq           uint64              `json:"first_input_seq"`
	LastInputSeq            uint64              `json:"last_input_seq"`
	PreStateRootHex         string              `json:"pre_state_root_hex"`
	PostStateRootHex        string              `json:"post_state_root_hex"`
	InputChainValueAfterHex string              `json:"input_chain_value_after_hex"`
	OutboxRootHex           string              `json:"outbox_root_hex"`
	ReceiptRootHex          string              `json:"receipt_root_hex"`
	SubmitterHex            string              `json:"submitter_hex"`
	FeeTotal                string              `json:"fee_total"`
	AssetFlowSummary        []assetFlowEntryRaw `json:"asset_flow_summary"`
}

// callRaw is one CV-DEPLOYERCALL-1 case.
type callRaw struct {
	Case       string    `json:"case"`
	Fields     fieldsRaw `json:"fields"`
	EncodedHex string    `json:"encoded_hex"`
}

type inputVectorRaw struct {
	Kind         string `json:"kind"`
	PayloadHex   string `json:"payload_hex"`
	EncodedHex   string `json:"encoded_hex"`
	InputHashHex string `json:"input_hash_hex"`
}

type recordRaw struct {
	GlobalInputIndex   uint64   `json:"global_input_index"`
	InputHex           string   `json:"input_hex"`
	ExecutionResultHex string   `json:"execution_result_hex"`
	ObservedKeys       []string `json:"observed_keys"`
	WitnessForms       []int    `json:"witness_forms"`
	ChunkDataHex       string   `json:"chunk_data_hex"`
	RuntimeConfig      string   `json:"runtime_config"`
	AdmittedBy         []string `json:"admitted_by"`
	RuntimeConfigHash  string   `json:"runtime_config_hash_hex"`

	// InputRecord and InputChain records.
	MomentumInputOrdinal uint32 `json:"momentum_input_ordinal"`
	MomentumHeight       uint64 `json:"momentum_height"`
	MomentumTime         uint64 `json:"momentum_time"`
	MomentumHashHex      string `json:"momentum_hash_hex"`
	L1SenderHex          string `json:"l1_sender_hex"`
	UsedPlasma           uint64 `json:"used_plasma"`
	Fee                  string `json:"fee"`
	EncodedHex           string `json:"encoded_hex"`
	ChainValueHex        string `json:"chain_value_hex"`

	// A kind-8 record whose supplied chunk bytes are not the accepted
	// chunks.
	AcceptedChunkHashesHex []string `json:"accepted_chunk_hashes_hex"`
	SuppliedChunkDataHex   string   `json:"supplied_chunk_data_hex"`
	SuppliedChunksHashHex  string   `json:"supplied_chunks_hash_hex"`
}

func loadConformanceVectors(t *testing.T) vectorFile {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "serialization-conformance-v1.json"))
	if err != nil {
		t.Fatalf("read vectors: %v", err)
	}
	var vf vectorFile
	if err := json.Unmarshal(data, &vf); err != nil {
		t.Fatalf("parse vectors: %v", err)
	}
	return vf
}

func mustHexBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex %q: %v", s, err)
	}
	return b
}

func rejectSentinel(reason string) error {
	switch reason {
	case "non_empty_proof_data":
		return ErrNonEmptyProofData
	case "trailing_bytes":
		return ErrTrailingBytes
	case "non_empty_withdrawal_payload":
		return ErrNonEmptyWithdrawalPayload
	case "invalid_asset_id":
		return ErrInvalidAssetID
	case "unknown_version":
		return ErrUnknownVersion
	case "truncated":
		return ErrTruncated
	case "invalid_upgrade_policy":
		return ErrInvalidPolicy
	case "invalid_owner":
		return ErrInvalidOwner
	case "overflow":
		return ErrOverflow
	case "not_sorted":
		return ErrNotSorted
	case "duplicate_key":
		return ErrDuplicateKey
	case "index_mismatch":
		return ErrIndexMismatch
	case "limit_exceeded":
		return ErrLimitExceeded
	case "invalid_proof_side":
		return ErrInvalidProofSide
	case "proof_mismatch":
		return ErrProofMismatch
	case "invalid_da_mode":
		return ErrInvalidDAMode
	case "non_zero_submitted_at_height":
		return ErrNonZeroSubmittedAtHeight
	case "non_empty_burn_payload":
		return ErrNonEmptyBurnPayload
	case "empty_asset_flow_entry":
		return ErrEmptyAssetFlowEntry
	case "invalid_kind":
		return ErrInvalidKind
	case "deployer_row":
		return ErrDeployerRow
	case "invalid_witness_form":
		return ErrInvalidWitnessForm
	case "runtime_config_out_of_bounds":
		return ErrRuntimeConfigOutOfBounds
	default:
		return nil
	}
}

// runtimeConfigNames returns every runtime_config name vec carries, at
// its top level, in its configs entries and in its records.
func runtimeConfigNames(vec vectorRaw) []string {
	var names []string
	add := func(n string) {
		if n != "" {
			names = append(names, n)
		}
	}
	add(vec.RuntimeConfig)
	for _, c := range vec.Configs {
		add(c.RuntimeConfig)
	}
	for _, r := range vec.Records {
		add(r.RuntimeConfig)
	}
	return names
}

// checkRuntimeConfigNames fails unless every runtime_config name in vf
// is a key of runtime_configs.
func checkRuntimeConfigNames(t *testing.T, vf vectorFile) {
	t.Helper()
	for _, vec := range vf.Vectors {
		for _, n := range runtimeConfigNames(vec) {
			if _, ok := vf.RuntimeConfigs[n]; !ok {
				t.Fatalf("%s: runtime_config %q is not a runtime_configs entry", vec.ID, n)
			}
		}
	}
}

// checkRuntimeConfigHeader checks the runtime_configs header: phase1
// is Phase1RuntimeConfig, every entry survives DecodeRuntimeConfig of
// its encoding unchanged, and every name used is an entry.
func checkRuntimeConfigHeader(t *testing.T, vf vectorFile) {
	t.Helper()
	phase1, ok := vf.RuntimeConfigs["phase1"]
	if !ok || phase1.config() != Phase1RuntimeConfig() {
		t.Fatalf("runtime_configs.phase1 = %+v, want %+v", phase1, Phase1RuntimeConfig())
	}
	for name, entry := range vf.RuntimeConfigs {
		cfg := entry.config()
		got, err := DecodeRuntimeConfig(cfg.Encode())
		if err != nil || got != cfg {
			t.Fatalf("runtime_configs.%s: DecodeRuntimeConfig(Encode) = %+v, %v; want %+v", name, got, err, cfg)
		}
	}
	checkRuntimeConfigNames(t, vf)
}

// namedConfig returns the runtime_configs entry called name.
func namedConfig(t *testing.T, vf vectorFile, name string) RuntimeConfig {
	t.Helper()
	entry, ok := vf.RuntimeConfigs[name]
	if !ok {
		t.Fatalf("runtime_config %q is not a runtime_configs entry", name)
	}
	return entry.config()
}

func TestConformanceVectors(t *testing.T) {
	vf := loadConformanceVectors(t)
	checkRuntimeConfigHeader(t, vf)

	for _, vec := range vf.Vectors {
		vec := vec
		t.Run(vec.ID, func(t *testing.T) {
			switch vec.ID {
			case "CV-COMMIT-1":
				testCommitAccept(t, vec)
			case "CV-COMMIT-2", "CV-COMMIT-3", "CV-COMMIT-4":
				testGenericReject(t, vec, func(b []byte) error { _, err := DecodeBatchCommitment(b); return err })
			case "CV-COMMIT-5", "CV-COMMIT-6", "CV-COMMIT-7":
				testCommitVersions(t, vec, commitBase(t, vf))
			case "CV-ASSETFLOW-1":
				testAssetFlowAccept(t, vec, commitBase(t, vf))
			case "CV-ASSETFLOW-2":
				testAssetFlowReject(t, vec, commitBase(t, vf))
			case "CV-DEPLOYERCALL-1":
				testDeployerAccept(t, vec, vectorByID(t, vf, "CV-META-1"))
			case "CV-DEPLOYERCALL-2":
				testDeployerReject(t, vec)
			case "CV-INPUTRECORD-1":
				testInputRecord1(t, vec, vf, vectorByID(t, vf, "CV-INPUTROOT-1"))
			case "CV-INPUTCHAIN-1":
				testInputChain1(t, vec, vf, vectorByID(t, vf, "CV-INPUTROOT-1"))
			case "CV-INPUTCHAIN-2":
				testInputChain2(t, vec, vf)
			case "CV-INPUTCHAIN-3":
				testInputChain3(t, vec, vf)
			case "CV-INPUT-1":
				testChunkedTotalSize(t, vec, namedConfig(t, vf, vec.RuntimeConfig), vectorByID(t, vf, "CV-INPUTROOT-1"))
			case "CV-BUNDLE-5":
				testChunkDataBound(t, vec, vf, vectorByID(t, vf, "CV-INPUTROOT-1"))
			case "CV-INPUTROOT-1":
				testInputRoot(t, vec)
			case "CV-ASSET-1":
				testAssetAccept(t, vec)
			case "CV-ASSET-2":
				testAssetReject(t, vec)
			case "CV-OUTBOX-1":
				testOutboxReject(t, vec)
			case "CV-OUTBOX-2":
				testOutboxAccept(t, vec)
			case "CV-RESULT-1":
				testResultAccept(t, vec)
			case "CV-RESULT-2":
				testResultReject(t, vec, vectorByID(t, vf, "CV-RESULT-1"))
			case "CV-RESULT-OUTBOX-1":
				testResultOutboxAccept(t, vec, namedConfig(t, vf, vec.RuntimeConfig))
			case "CV-RESULT-OUTBOX-2":
				testResultOutboxReject(t, vec, vectorByID(t, vf, "CV-RESULT-OUTBOX-1"), namedConfig(t, vf, vec.RuntimeConfig))
			case "CV-MERKLE-1":
				testMerkleReject(t, vec, vectorByID(t, vf, "CV-MERKLE-2"))
			case "CV-MERKLE-2":
				testMerkleTree(t, vec, vectorByID(t, vf, "CV-INPUTROOT-1"))
			case "CV-BUNDLE-1":
				testBundle(t, vec)
			case "CV-BUNDLE-3":
				testBundle3(t, vec, vf, vectorByID(t, vf, "CV-INPUTCHAIN-3"))
			case "CV-BUNDLE-4":
				testWrongForm(t, vec, vectorByID(t, vf, "CV-BUNDLE-1"))
			case "CV-BUNDLE-2":
				testBundle2(t, vec)
			case "CV-META-1":
				testMeta1(t, vec)
			case "CV-META-2":
				testMeta2(t, vec)
			case "CV-RUNTIMECONFIG-1":
				testRuntimeConfigAccept(t, vec, vf)
			case "CV-RUNTIMECONFIG-2":
				testRuntimeConfigReject(t, vec, namedConfig(t, vf, vec.RuntimeConfig))
			case "CV-PUBLICOUTPUTS-1":
				testPublicOutputsAccept(t, vec)
				testPublicOutputsCommit(t, vec, commitBase(t, vf))
			case "CV-PUBLICOUTPUTS-2":
				testPublicOutputsAccept(t, vec)
				testPublicOutputsEntries(t, vec, 1)
			case "CV-PUBLICOUTPUTS-3":
				testPublicOutputsAccept(t, vec)
				testPublicOutputsLargest(t, vec)
			case "CV-PUBLICOUTPUTS-4":
				testPublicOutputsAccept(t, vec)
				testPublicOutputsSubmitter(t, vec, vectorByID(t, vf, "CV-PUBLICOUTPUTS-2"))
			case "CV-PUBLICOUTPUTS-5":
				testPublicOutputsReject(t, vec, vf)
			default:
				t.Fatalf("unhandled vector id %q", vec.ID)
			}
		})
	}
}

func testCommitAccept(t *testing.T, vec vectorRaw) {
	t.Helper()
	encoded := mustHexBytes(t, vec.EncodedHex)
	c, err := DecodeBatchCommitment(encoded)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	got, err := c.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !bytes.Equal(got, encoded) {
		t.Fatalf("Encode did not reproduce encoded_hex:\n got  %x\n want %x", got, encoded)
	}

	if vec.TrailingBytesHex != "" {
		trailing := mustHexBytes(t, vec.TrailingBytesHex)
		if _, err := DecodeBatchCommitment(trailing); !errors.Is(err, ErrTrailingBytes) {
			t.Fatalf("trailing_bytes_hex: got %v, want ErrTrailingBytes", err)
		}
	}
}

func testGenericReject(t *testing.T, vec vectorRaw, decode func([]byte) error) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	want := rejectSentinel(vec.RejectReason)
	if want == nil {
		t.Fatalf("vector %s: unmapped reject_reason %q", vec.ID, vec.RejectReason)
	}
	encoded := mustHexBytes(t, vec.EncodedHex)
	if err := decode(encoded); !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

// commitBase returns CV-COMMIT-1's commitment, the base of the
// BatchCommitment vectors that change one part of it.
func commitBase(t *testing.T, vf vectorFile) BatchCommitment {
	t.Helper()
	c, err := DecodeBatchCommitment(mustHexBytes(t, vectorByID(t, vf, "CV-COMMIT-1").EncodedHex))
	if err != nil {
		t.Fatalf("decode CV-COMMIT-1: %v", err)
	}
	return c
}

// parseU256 reads a u256 from a decimal string, failing on a sign, a
// non-digit or a value of 2^256 or more.
func parseU256(t *testing.T, s string) U256 {
	t.Helper()
	for _, ch := range s {
		if ch < '0' || ch > '9' {
			t.Fatalf("u256 %q is not a decimal string", s)
		}
	}
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		t.Fatalf("u256 %q is not a decimal string", s)
	}
	u, err := U256FromBig(v)
	if err != nil {
		t.Fatalf("u256 %q: %v", s, err)
	}
	return u
}

// u256Decimal returns v as a decimal string.
func u256Decimal(v U256) string { return new(big.Int).SetBytes(v[:]).String() }

func mustAssetID(t *testing.T, s string) AssetID {
	t.Helper()
	b := mustHexBytes(t, s)
	if len(b) != len(AssetID{}) {
		t.Fatalf("asset id %q has %d bytes, want %d", s, len(b), len(AssetID{}))
	}
	return AssetID(b)
}

// commitVersionsWant returns base's encoding with its three version
// fields set to v, written without any check.
func commitVersionsWant(t *testing.T, base BatchCommitment, v commitVersionsRaw) []byte {
	t.Helper()
	base.Versions = Versions{ProtocolVersion: v.ProtocolVersion, OutboxVersion: v.OutboxVersion, DAModeVersion: v.DAModeVersion}
	w := &writer{}
	if err := writeBatchCommitment(w, base); err != nil {
		t.Fatalf("writeBatchCommitment: %v", err)
	}
	return w.buf
}

// testCommitVersions checks CV-COMMIT-5 and CV-COMMIT-6: encoded_hex
// is the base commitment with the vector's versions, those versions
// are the first three u16 of encoded_hex, and DecodeBatchCommitment
// fails with the reject_reason. CV-COMMIT-5's three versions differ.
func testCommitVersions(t *testing.T, vec vectorRaw, base BatchCommitment) {
	t.Helper()
	if vec.Expect != "reject" || vec.Versions == nil {
		t.Fatalf("vector %s: want a reject vector with versions", vec.ID)
	}
	v := *vec.Versions
	encoded := mustHexBytes(t, vec.EncodedHex)
	if want := commitVersionsWant(t, base, v); !bytes.Equal(encoded, want) {
		t.Fatalf("encoded_hex %x, want %x", encoded, want)
	}
	for i, field := range []uint16{v.ProtocolVersion, v.OutboxVersion, v.DAModeVersion} {
		if got := binary.BigEndian.Uint16(encoded[2*i:]); got != field {
			t.Fatalf("encoded_hex bytes %d-%d are %d, want versions field %d (%d)", 2*i, 2*i+1, got, i, field)
		}
	}
	if vec.ID == "CV-COMMIT-5" && (v.ProtocolVersion == v.OutboxVersion || v.ProtocolVersion == v.DAModeVersion || v.OutboxVersion == v.DAModeVersion) {
		t.Fatalf("versions %+v are not pairwise distinct", v)
	}
	sentinel := rejectSentinel(vec.RejectReason)
	if sentinel != ErrUnknownVersion {
		t.Fatalf("reject_reason %q maps to %v, want ErrUnknownVersion", vec.RejectReason, sentinel)
	}
	if _, err := DecodeBatchCommitment(encoded); !errors.Is(err, sentinel) {
		t.Fatalf("got %v, want %v", err, sentinel)
	}
}

// assetFlowOf returns the asset flow summary of a batch of deposits
// and outbox messages, ascending by asset: deposit_credit sums the
// deposits of the asset, withdrawal_debit sums the amounts of its
// kind-1 and kind-2 messages, refunds included, kind-0 messages count
// nowhere, and an asset with both sums zero has no entry. It restates
// the totals internal/batch computes, which this package cannot
// import.
func assetFlowOf(t *testing.T, deposits []flowDepositRaw, outbox []flowOutboxRaw) AssetFlowSummary {
	t.Helper()
	type sums struct{ credit, debit *big.Int }
	totals := map[AssetID]*sums{}
	entry := func(a AssetID) *sums {
		if totals[a] == nil {
			totals[a] = &sums{new(big.Int), new(big.Int)}
		}
		return totals[a]
	}
	for _, d := range deposits {
		amount := parseU256(t, d.Amount)
		e := entry(mustAssetID(t, d.AssetIDHex))
		e.credit.Add(e.credit, new(big.Int).SetBytes(amount[:]))
	}
	for _, m := range outbox {
		if m.Kind != KindL1Withdrawal && m.Kind != KindL1Burn {
			continue
		}
		amount := parseU256(t, m.Amount)
		e := entry(mustAssetID(t, m.AssetIDHex))
		e.debit.Add(e.debit, new(big.Int).SetBytes(amount[:]))
	}
	var out AssetFlowSummary
	for a, e := range totals {
		if e.credit.Sign() == 0 && e.debit.Sign() == 0 {
			continue
		}
		credit, err := U256FromBig(e.credit)
		if err != nil {
			t.Fatalf("deposit_credit of %x: %v", a, err)
		}
		debit, err := U256FromBig(e.debit)
		if err != nil {
			t.Fatalf("withdrawal_debit of %x: %v", a, err)
		}
		out = append(out, AssetFlowEntry{Asset: a, DepositCredit: credit, WithdrawalDebit: debit})
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Asset[:], out[j].Asset[:]) < 0 })
	return out
}

// assetFlowRawOf returns the vector fields of summary s.
func assetFlowRawOf(s AssetFlowSummary) []assetFlowEntryRaw {
	out := make([]assetFlowEntryRaw, len(s))
	for i, e := range s {
		out[i] = assetFlowEntryRaw{AssetIDHex: hex.EncodeToString(e.Asset[:]), DepositCredit: u256Decimal(e.DepositCredit), WithdrawalDebit: u256Decimal(e.WithdrawalDebit)}
	}
	return out
}

// assetFlowSummaryOf returns the summary the vector fields describe.
func assetFlowSummaryOf(t *testing.T, entries []assetFlowEntryRaw) AssetFlowSummary {
	t.Helper()
	out := make(AssetFlowSummary, len(entries))
	for i, e := range entries {
		out[i] = AssetFlowEntry{Asset: mustAssetID(t, e.AssetIDHex), DepositCredit: parseU256(t, e.DepositCredit), WithdrawalDebit: parseU256(t, e.WithdrawalDebit)}
	}
	return out
}

// assetFlowAcceptWant returns the asset flow summary and the encoding
// of base with that summary that CV-ASSETFLOW-1 must carry.
func assetFlowAcceptWant(t *testing.T, base BatchCommitment, vec vectorRaw) (AssetFlowSummary, []byte) {
	t.Helper()
	base.AssetFlowSummary = assetFlowOf(t, vec.Deposits, vec.Outbox)
	encoded, err := base.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	return base.AssetFlowSummary, encoded
}

// assetFlowCountOffset is the offset of a BatchCommitment's asset flow
// summary count, after submittedAtHeight.
const assetFlowCountOffset = 223

// assetFlowRejectWant returns base's encoding with its asset flow
// summary replaced by the count and raw entries of entries, written
// without any check.
func assetFlowRejectWant(t *testing.T, base BatchCommitment, entries []assetFlowEntryRaw) []byte {
	t.Helper()
	base.AssetFlowSummary = nil
	w := &writer{}
	if err := writeBatchCommitment(w, base); err != nil {
		t.Fatalf("writeBatchCommitment: %v", err)
	}
	if !bytes.Equal(w.buf[assetFlowCountOffset:assetFlowCountOffset+4], make([]byte, 4)) {
		t.Fatalf("bytes %d-%d are %x, want a zero summary count", assetFlowCountOffset, assetFlowCountOffset+3, w.buf[assetFlowCountOffset:assetFlowCountOffset+4])
	}
	raw := &writer{}
	raw.u32(uint32(len(entries)))
	for _, e := range entries {
		a := mustAssetID(t, e.AssetIDHex)
		raw.raw(a[:])
		raw.u256(parseU256(t, e.DepositCredit))
		raw.u256(parseU256(t, e.WithdrawalDebit))
	}
	out := append([]byte{}, w.buf[:assetFlowCountOffset]...)
	out = append(out, raw.buf...)
	return append(out, w.buf[assetFlowCountOffset+4:]...)
}

// testAssetFlowAccept checks CV-ASSETFLOW-1: the summary and the
// encoding follow from the deposits and outbox messages, and decoding
// and re-encoding reproduce them.
func testAssetFlowAccept(t *testing.T, vec vectorRaw, base BatchCommitment) {
	t.Helper()
	wantSummary, wantEncoded := assetFlowAcceptWant(t, base, vec)
	if got := assetFlowSummaryOf(t, vec.AssetFlowSummary); !equalSummary(got, wantSummary) {
		t.Fatalf("asset_flow_summary %+v, want %+v", got, wantSummary)
	}
	encoded := mustHexBytes(t, vec.EncodedHex)
	if !bytes.Equal(encoded, wantEncoded) {
		t.Fatalf("encoded_hex %x, want %x", encoded, wantEncoded)
	}
	c, err := DecodeBatchCommitment(encoded)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !equalSummary(c.AssetFlowSummary, wantSummary) {
		t.Fatalf("decoded summary %+v, want %+v", c.AssetFlowSummary, wantSummary)
	}
	got, err := c.Encode()
	if err != nil || !bytes.Equal(got, encoded) {
		t.Fatalf("Encode = %x, %v; want encoded_hex", got, err)
	}
}

func equalSummary(a, b AssetFlowSummary) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// assetFlowRejectCases is the case order of CV-ASSETFLOW-2.
var assetFlowRejectCases = []string{
	"not_sorted",
	"duplicate_key",
	"empty_asset_flow_entry",
	"limit_exceeded",
}

// testAssetFlowReject checks CV-ASSETFLOW-2: each rejected encoding is
// base with the case's raw summary, and DecodeBatchCommitment fails
// with its reject_reason.
func testAssetFlowReject(t *testing.T, vec vectorRaw, base BatchCommitment) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	if len(vec.Rejected) != len(assetFlowRejectCases) {
		t.Fatalf("%s: %d rejected entries, want %d", vec.ID, len(vec.Rejected), len(assetFlowRejectCases))
	}
	for i, rej := range vec.Rejected {
		if rej.Case != assetFlowRejectCases[i] {
			t.Fatalf("rejected[%d]: case %q, want %q", i, rej.Case, assetFlowRejectCases[i])
		}
		want := assetFlowRejectWant(t, base, rej.AssetFlowSummary)
		if got := mustHexBytes(t, rej.EncodedHex); !bytes.Equal(got, want) {
			t.Fatalf("%s: encoded_hex %x, want %x", rej.Case, got, want)
		}
		sentinel := rejectSentinel(rej.RejectReason)
		if sentinel == nil {
			t.Fatalf("%s: unmapped reject_reason %q", rej.Case, rej.RejectReason)
		}
		if _, err := DecodeBatchCommitment(want); !errors.Is(err, sentinel) {
			t.Fatalf("%s: got %v, want %v", rej.Case, err, sentinel)
		}
	}
}

// outboxOf returns the OutboxMessage a fields object describes, of
// kind 1 or 2.
func outboxOf(t *testing.T, f fieldsRaw) OutboxMessage {
	t.Helper()
	m := OutboxMessage{
		SourceContract: hashOf(mustHexBytes(t, f.SourceContractHex)),
		InputIndex:     f.InputIndex,
		OutboxIndex:    f.OutboxIndex,
		Payload:        mustHexBytes(t, f.PayloadHex),
	}
	asset, amount := mustAssetID(t, f.AssetIDHex), parseU256(t, f.Amount)
	switch f.Kind {
	case KindL1Withdrawal:
		recipient := mustHexBytes(t, f.RecipientL1Hex)
		if len(recipient) != len(types.Address{}) {
			t.Fatalf("recipient_l1_hex has %d bytes, want %d", len(recipient), len(types.Address{}))
		}
		m.Target = L1Withdrawal{RecipientL1: types.Address(recipient), Asset: asset, Amount: amount}
	case KindL1Burn:
		m.Target = L1Burn{Asset: asset, Amount: amount}
	default:
		t.Fatalf("outbox fields of kind %d: want 1 or 2", f.Kind)
	}
	return m
}

// outboxRejectCases is the case order of CV-OUTBOX-1.
var outboxRejectCases = []string{"withdrawal_payload", "burn_payload"}

// outboxRejectWant returns the encoding of the message f describes
// with its payload bytes written after an empty-payload encoding,
// which Encode would refuse for a withdrawal or a burn.
func outboxRejectWant(t *testing.T, f fieldsRaw) []byte {
	t.Helper()
	payload := mustHexBytes(t, f.PayloadHex)
	m := outboxOf(t, f)
	m.Payload = nil
	enc, err := m.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	n := len(enc) - 4
	if !bytes.Equal(enc[n:], make([]byte, 4)) {
		t.Fatalf("last 4 bytes are %x, want a zero payload length", enc[n:])
	}
	w := &writer{buf: append([]byte{}, enc[:n]...)}
	w.bytes(payload)
	return w.buf
}

// testOutboxReject checks CV-OUTBOX-1: each rejected encoding is its
// fields with a non-empty payload, and DecodeOutboxMessage fails with
// its reject_reason.
func testOutboxReject(t *testing.T, vec vectorRaw) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	if len(vec.Rejected) != len(outboxRejectCases) {
		t.Fatalf("%s: %d rejected entries, want %d", vec.ID, len(vec.Rejected), len(outboxRejectCases))
	}
	for i, rej := range vec.Rejected {
		if rej.Case != outboxRejectCases[i] || rej.Fields == nil {
			t.Fatalf("rejected[%d]: case %q with fields %v, want case %q with fields", i, rej.Case, rej.Fields, outboxRejectCases[i])
		}
		want := outboxRejectWant(t, *rej.Fields)
		if got := mustHexBytes(t, rej.EncodedHex); !bytes.Equal(got, want) {
			t.Fatalf("%s: encoded_hex %x, want %x", rej.Case, got, want)
		}
		sentinel := rejectSentinel(rej.RejectReason)
		if sentinel == nil {
			t.Fatalf("%s: unmapped reject_reason %q", rej.Case, rej.RejectReason)
		}
		if _, err := DecodeOutboxMessage(want); !errors.Is(err, sentinel) {
			t.Fatalf("%s: got %v, want %v", rej.Case, err, sentinel)
		}
	}
}

// testOutboxAccept checks CV-OUTBOX-2: encoded_hex is the message the
// fields describe, and decoding then re-encoding reproduces it.
func testOutboxAccept(t *testing.T, vec vectorRaw) {
	t.Helper()
	if vec.Expect != "accept" || vec.Fields == nil {
		t.Fatalf("vector %s: want an accept vector with fields", vec.ID)
	}
	want := outboxOf(t, *vec.Fields)
	wantBytes, err := want.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	encoded := mustHexBytes(t, vec.EncodedHex)
	if !bytes.Equal(encoded, wantBytes) {
		t.Fatalf("encoded_hex %x, want %x", encoded, wantBytes)
	}
	got, err := DecodeOutboxMessage(encoded)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.SourceContract != want.SourceContract || got.InputIndex != want.InputIndex || got.OutboxIndex != want.OutboxIndex ||
		got.Target != want.Target || !bytes.Equal(got.Payload, want.Payload) {
		t.Fatalf("decoded %+v, want %+v", got, want)
	}
	if _, ok := got.Target.(L1Burn); !ok {
		t.Fatalf("target %T, want L1Burn", got.Target)
	}
	if again, err := got.Encode(); err != nil || !bytes.Equal(again, encoded) {
		t.Fatalf("Encode = %x, %v; want encoded_hex", again, err)
	}
}

// deployerCallOf returns the DeployerCall a fields object describes.
func deployerCallOf(t *testing.T, f fieldsRaw) DeployerCall {
	t.Helper()
	id := mustHexBytes(t, f.ContractIDHex)
	if len(id) != len(types.Hash{}) {
		t.Fatalf("contract_id_hex has %d bytes, want %d", len(id), len(types.Hash{}))
	}
	return DeployerCall{
		Op:         DeployerOp(f.Op),
		ContractID: types.Hash(id),
		Metadata:   mustHexBytes(t, f.MetadataHex),
		Bytecode:   mustHexBytes(t, f.BytecodeHex),
	}
}

// deployerRejectCases is the case order of CV-DEPLOYERCALL-2.
var deployerRejectCases = []string{
	"op_3",
	"deploy_with_contract_id",
	"upgrade_with_metadata",
	"transfer_owner_19_bytes",
	"transfer_with_bytecode",
	"trailing_byte",
}

// deployerRejectWant returns the encoding of case c's fields: the
// DeployerCall they describe, with a trailing byte for trailing_byte.
func deployerRejectWant(t *testing.T, c string, f fieldsRaw) []byte {
	t.Helper()
	enc := deployerCallOf(t, f).Encode()
	if c == "trailing_byte" {
		enc = append(enc, 0x00)
	}
	return enc
}

// testDeployerAccept checks CV-DEPLOYERCALL-1: each case decodes to its
// fields and re-encodes to its encoded_hex, and the deploy case carries
// CV-META-1's metadata.
func testDeployerAccept(t *testing.T, vec, meta vectorRaw) {
	t.Helper()
	cases := []string{"deploy", "upgrade", "transfer_ownership"}
	if len(vec.Calls) != len(cases) {
		t.Fatalf("%s: %d calls, want %d", vec.ID, len(vec.Calls), len(cases))
	}
	for i, call := range vec.Calls {
		if call.Case != cases[i] {
			t.Fatalf("calls[%d]: case %q, want %q", i, call.Case, cases[i])
		}
		want := deployerCallOf(t, call.Fields)
		if call.Case == "deploy" && call.Fields.MetadataHex != meta.EncodedHex {
			t.Fatalf("deploy: metadata_hex is not %s's encoded_hex", meta.ID)
		}
		encoded := mustHexBytes(t, call.EncodedHex)
		if !bytes.Equal(encoded, want.Encode()) {
			t.Fatalf("%s: encoded_hex %x, want %x", call.Case, encoded, want.Encode())
		}
		got, err := DecodeDeployerCall(encoded)
		if err != nil {
			t.Fatalf("%s: Decode: %v", call.Case, err)
		}
		if got.Op != want.Op || got.ContractID != want.ContractID || !bytes.Equal(got.Metadata, want.Metadata) || !bytes.Equal(got.Bytecode, want.Bytecode) {
			t.Fatalf("%s: decoded %+v, want %+v", call.Case, got, want)
		}
		if !bytes.Equal(got.Encode(), encoded) {
			t.Fatalf("%s: Encode did not reproduce encoded_hex", call.Case)
		}
	}
}

// testDeployerReject checks CV-DEPLOYERCALL-2: each rejected encoding
// is its fields' DeployerCall, and DecodeDeployerCall fails with its
// reject_reason.
func testDeployerReject(t *testing.T, vec vectorRaw) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	if len(vec.Rejected) != len(deployerRejectCases) {
		t.Fatalf("%s: %d rejected entries, want %d", vec.ID, len(vec.Rejected), len(deployerRejectCases))
	}
	for i, rej := range vec.Rejected {
		if rej.Case != deployerRejectCases[i] || rej.Fields == nil {
			t.Fatalf("rejected[%d]: case %q with fields %v, want case %q with fields", i, rej.Case, rej.Fields, deployerRejectCases[i])
		}
		want := deployerRejectWant(t, rej.Case, *rej.Fields)
		if got := mustHexBytes(t, rej.EncodedHex); !bytes.Equal(got, want) {
			t.Fatalf("%s: encoded_hex %x, want %x", rej.Case, got, want)
		}
		sentinel := rejectSentinel(rej.RejectReason)
		if sentinel == nil {
			t.Fatalf("%s: unmapped reject_reason %q", rej.Case, rej.RejectReason)
		}
		if _, err := DecodeDeployerCall(want); !errors.Is(err, sentinel) {
			t.Fatalf("%s: got %v, want %v", rej.Case, err, sentinel)
		}
	}
}

// recordWant is what an InputRecord or InputChain record must carry,
// derived from its source fields.
type recordWant struct {
	hash       types.Hash
	admittedBy []string // nil for a record that names no runtime_config
	record     InputRecord
	encoded    []byte
	chain      types.Hash
}

// typedHashVectors are the vectors whose records carry
// runtime_config_hash_hex as source: they reproduce fill-pattern hashes
// that are the hash of no runtime config.
var typedHashVectors = map[string]bool{"CV-INPUTCHAIN-1": true, "CV-INPUTCHAIN-2": true}

// recordHashOf returns the runtime config hash of rec: derived from its
// named runtime_config, or typed for a record of a typedHashVectors
// vector.
func recordHashOf(t *testing.T, vf vectorFile, vecID string, rec recordRaw) types.Hash {
	t.Helper()
	if rec.RuntimeConfig != "" {
		return runtimeConfigHash(namedConfig(t, vf, rec.RuntimeConfig))
	}
	if !typedHashVectors[vecID] || rec.RuntimeConfigHash == "" {
		t.Fatalf("%s record %d: want a runtime_config name, or a typed runtime_config_hash_hex in %v", vecID, rec.GlobalInputIndex, typedHashVectors)
	}
	return hashOf(mustHexBytes(t, rec.RuntimeConfigHash))
}

// admittedBy returns the sorted names of the runtime_configs entries
// under which DecodeInput accepts input. In an InputRecord or
// InputChain record, admitted_by means this input admission alone.
func admittedBy(t *testing.T, vf vectorFile, input []byte) []string {
	t.Helper()
	names := []string{}
	for name, entry := range vf.RuntimeConfigs {
		if _, err := DecodeInput(input, entry.config()); err == nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func inputRecordOf(t *testing.T, rec recordRaw, hash types.Hash) InputRecord {
	t.Helper()
	sender := mustHexBytes(t, rec.L1SenderHex)
	if len(sender) != len(types.Address{}) {
		t.Fatalf("l1_sender_hex has %d bytes, want %d", len(sender), len(types.Address{}))
	}
	return InputRecord{
		InputEncoding:        mustHexBytes(t, rec.InputHex),
		GlobalInputIndex:     rec.GlobalInputIndex,
		MomentumInputOrdinal: rec.MomentumInputOrdinal,
		MomentumHeight:       rec.MomentumHeight,
		MomentumTime:         rec.MomentumTime,
		MomentumHash:         hashOf(mustHexBytes(t, rec.MomentumHashHex)),
		L1Sender:             types.Address(sender),
		UsedPlasma:           rec.UsedPlasma,
		Fee:                  parseU256(t, rec.Fee),
		RuntimeConfigHash:    hash,
	}
}

// inputRecordWants returns the derived fields of recs. An InputChain
// folds the records in order from a zero chain value; independent
// records each fold from a zero chain value.
func inputRecordWants(t *testing.T, vf vectorFile, vecID string, recs []recordRaw, chained bool) []recordWant {
	t.Helper()
	out := make([]recordWant, len(recs))
	var prev types.Hash
	for i, rec := range recs {
		w := recordWant{hash: recordHashOf(t, vf, vecID, rec)}
		w.record = inputRecordOf(t, rec, w.hash)
		if rec.RuntimeConfig != "" {
			w.admittedBy = admittedBy(t, vf, w.record.InputEncoding)
			if !containsString(w.admittedBy, rec.RuntimeConfig) {
				t.Fatalf("%s record %d: runtime_config %q does not admit its input; admitted by %v", vecID, i, rec.RuntimeConfig, w.admittedBy)
			}
		}
		w.encoded = w.record.Encode()
		w.chain = NextInputChainValue(prev, w.record)
		if chained {
			prev = w.chain
		}
		out[i] = w
	}
	return out
}

// settlementRecordOf returns r as go-zenon's InputRecord.
func settlementRecordOf(r InputRecord) definition.InputRecord {
	return definition.InputRecord{
		InputEncoding:        r.InputEncoding,
		GlobalInputIndex:     r.GlobalInputIndex,
		MomentumInputOrdinal: r.MomentumInputOrdinal,
		MomentumHeight:       r.MomentumHeight,
		MomentumTime:         r.MomentumTime,
		MomentumHash:         r.MomentumHash,
		L1Sender:             r.L1Sender,
		UsedPlasma:           r.UsedPlasma,
		Fee:                  new(big.Int).SetBytes(r.Fee[:]),
		RuntimeConfigHash:    r.RuntimeConfigHash,
	}
}

// checkRecords checks every derived field of recs against its want,
// that a named record is in its own admitted_by, and that go-zenon's
// InputRecord.Encode and NextInputChainValue reproduce encoded_hex and
// chain_value_hex.
func checkRecords(t *testing.T, vf vectorFile, vecID string, recs []recordRaw, chained bool) []recordWant {
	t.Helper()
	wants := inputRecordWants(t, vf, vecID, recs, chained)
	var prev types.Hash
	for i, rec := range recs {
		w := wants[i]
		if rec.RuntimeConfig != "" && rec.RuntimeConfigHash != hex.EncodeToString(w.hash[:]) {
			t.Fatalf("record %d: runtime_config_hash_hex %s, want %x", i, rec.RuntimeConfigHash, w.hash)
		}
		if !equalStrings(rec.AdmittedBy, w.admittedBy) {
			t.Fatalf("record %d: admitted_by %v, want %v", i, rec.AdmittedBy, w.admittedBy)
		}
		if rec.RuntimeConfig != "" && !containsString(w.admittedBy, rec.RuntimeConfig) {
			t.Fatalf("record %d: runtime_config %q is not in its admitted_by %v", i, rec.RuntimeConfig, w.admittedBy)
		}
		if rec.EncodedHex != hex.EncodeToString(w.encoded) {
			t.Fatalf("record %d: encoded_hex %s, want %x", i, rec.EncodedHex, w.encoded)
		}
		if rec.ChainValueHex != hex.EncodeToString(w.chain[:]) {
			t.Fatalf("record %d: chain_value_hex %s, want %x", i, rec.ChainValueHex, w.chain)
		}

		d := settlementRecordOf(w.record)
		if got := d.Encode(); !bytes.Equal(got, w.encoded) {
			t.Fatalf("record %d: Settlement's Encode %x, want %x", i, got, w.encoded)
		}
		if got := definition.NextInputChainValue(prev, &d); got != w.chain {
			t.Fatalf("record %d: Settlement's chain value %x, want %x", i, got, w.chain)
		}
		if chained {
			prev = w.chain
		}
	}
	return wants
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func containsString(list []string, s string) bool {
	for _, e := range list {
		if e == s {
			return true
		}
	}
	return false
}

// inputOfKind returns the encoded_hex of the vector's input of kind.
func inputOfKind(t *testing.T, vec vectorRaw, kind string) string {
	t.Helper()
	for _, in := range vec.Inputs {
		if in.Kind == kind {
			return in.EncodedHex
		}
	}
	t.Fatalf("%s has no %s input", vec.ID, kind)
	return ""
}

// testInputRecord1 checks CV-INPUTRECORD-1: two records that differ
// only in global_input_index, whose encodings differ only in those
// eight bytes and whose chain values differ.
func testInputRecord1(t *testing.T, vec vectorRaw, vf vectorFile, inputs vectorRaw) {
	t.Helper()
	if len(vec.Records) != 2 {
		t.Fatalf("%s: %d records, want 2", vec.ID, len(vec.Records))
	}
	wants := checkRecords(t, vf, vec.ID, vec.Records, false)
	callL2 := inputOfKind(t, inputs, "CallL2")
	for i, rec := range vec.Records {
		if rec.InputHex != callL2 {
			t.Fatalf("record %d: input_hex is not %s's CallL2 encoded_hex", i, inputs.ID)
		}
	}
	if vec.Records[0].GlobalInputIndex != 7 || vec.Records[1].GlobalInputIndex != 8 {
		t.Fatalf("global_input_index %d and %d, want 7 and 8", vec.Records[0].GlobalInputIndex, vec.Records[1].GlobalInputIndex)
	}
	a, b := wants[0].encoded, wants[1].encoded
	if len(a) != len(b) {
		t.Fatalf("encoded_hex lengths %d and %d differ", len(a), len(b))
	}
	indexAt := 4 + len(wants[0].record.InputEncoding)
	for i := range a {
		inIndex := i >= indexAt && i < indexAt+8
		if (a[i] != b[i]) && !inIndex {
			t.Fatalf("encoded_hex differ at byte %d, outside the global_input_index bytes %d-%d", i, indexAt, indexAt+7)
		}
	}
	if bytes.Equal(a, b) || wants[0].chain == wants[1].chain {
		t.Fatalf("the two records share an encoding or a chain value")
	}
}

// goZenonChainValues are the chain values go-zenon's
// TestInputChain_FixtureYieldsPinnedValues pins for its three-record
// fixture.
var goZenonChainValues = []string{
	"c73a6051eb85150f680d10a9fd36cfb3deaf0dc6681801cd085ef30b68d1bf9d",
	"93c04463059ff4345ab9c0b535d7bb3c4aac7c0ac727a1e8b28421109fc4bc57",
	"6ccc43d9dbe413a8f864416a2cd014b299f397da225cd2569412446d06536125",
}

// testInputChain1 checks CV-INPUTCHAIN-1: go-zenon's records A and B,
// whose encodings are go-zenon's wantA and wantB.
func testInputChain1(t *testing.T, vec vectorRaw, vf vectorFile, inputs vectorRaw) {
	t.Helper()
	if len(vec.Records) != 2 {
		t.Fatalf("%s: %d records, want 2", vec.ID, len(vec.Records))
	}
	wants := checkRecords(t, vf, vec.ID, vec.Records, true)
	if got := vec.Records[0].InputHex; got != inputOfKind(t, inputs, "ChunkedInputFinalize") {
		t.Fatalf("record A input_hex is not %s's kind-8 encoded_hex", inputs.ID)
	}
	a, b, wantA, wantB := vectorRecords(t)
	if len(wantA) != 301 || len(wantB) != 189 {
		t.Fatalf("go-zenon encodings have %d and %d bytes, want 301 and 189", len(wantA), len(wantB))
	}
	if !bytes.Equal(wants[0].encoded, wantA) || !bytes.Equal(wants[1].encoded, wantB) {
		t.Fatalf("encoded_hex are not go-zenon's wantA and wantB")
	}
	v1 := NextInputChainValue(types.Hash{}, a)
	if wants[0].chain != v1 || wants[1].chain != NextInputChainValue(v1, b) {
		t.Fatalf("chain values are not go-zenon's for records A and B")
	}
}

// testInputChain2 checks CV-INPUTCHAIN-2: go-zenon's three-record
// fixture across a momentum boundary, with its pinned chain values.
func testInputChain2(t *testing.T, vec vectorRaw, vf vectorFile) {
	t.Helper()
	if len(vec.Records) != len(goZenonChainValues) {
		t.Fatalf("%s: %d records, want %d", vec.ID, len(vec.Records), len(goZenonChainValues))
	}
	checkRecords(t, vf, vec.ID, vec.Records, true)
	for i, rec := range vec.Records {
		if rec.ChainValueHex != goZenonChainValues[i] {
			t.Fatalf("record %d: chain_value_hex %s, want go-zenon's %s", i, rec.ChainValueHex, goZenonChainValues[i])
		}
	}
	if vec.Records[2].InputHex != "" {
		t.Fatalf("record 2: input_hex %q, want empty", vec.Records[2].InputHex)
	}
	if h := vec.Records[1].MomentumHeight; h != vec.Records[2].MomentumHeight || vec.Records[1].MomentumInputOrdinal == vec.Records[2].MomentumInputOrdinal {
		t.Fatalf("records 1 and 2 are not two inputs of one momentum")
	}
}

// chunkedRecordWant returns the input_hex a kind-8 record must carry,
// its chunks_hash the SHA3-256 of the concatenated accepted chunk
// hashes, and the chunks hash of the supplied chunk bytes.
func chunkedRecordWant(t *testing.T, rec recordRaw) (input []byte, supplied types.Hash) {
	t.Helper()
	var accepted []byte
	for _, h := range rec.AcceptedChunkHashesHex {
		accepted = append(accepted, mustHexBytes(t, h)...)
	}
	chunks := hashOf(crypto.Hash(accepted))
	input = withChunksHash(t, mustHexBytes(t, rec.InputHex), chunks[:])
	return input, PayloadChunksHash(mustHexBytes(t, rec.SuppliedChunkDataHex))
}

// testInputChain3 checks CV-INPUTCHAIN-3: one batch across a config
// change, and a kind-8 record whose supplied chunk bytes are not the
// accepted chunks.
func testInputChain3(t *testing.T, vec vectorRaw, vf vectorFile) {
	t.Helper()
	if len(vec.Records) != 3 {
		t.Fatalf("%s: %d records, want 3", vec.ID, len(vec.Records))
	}
	checkRecords(t, vf, vec.ID, vec.Records, true)
	r0, r1, r2 := vec.Records[0], vec.Records[1], vec.Records[2]
	if r0.RuntimeConfig != "phase1" || r1.RuntimeConfig != "phase1" || r2.RuntimeConfig != "narrow_call_payload" {
		t.Fatalf("runtime_config %q, %q, %q, want phase1, phase1, narrow_call_payload", r0.RuntimeConfig, r1.RuntimeConfig, r2.RuntimeConfig)
	}
	if !equalStrings(r0.AdmittedBy, []string{"phase1"}) {
		t.Fatalf("record 0: admitted_by %v, want [phase1]", r0.AdmittedBy)
	}
	if r0.RuntimeConfigHash == r2.RuntimeConfigHash {
		t.Fatalf("records 0 and 2 share runtime_config_hash_hex")
	}
	input, supplied := chunkedRecordWant(t, r1)
	if r1.InputHex != hex.EncodeToString(input) {
		t.Fatalf("record 1: input_hex %s, want %x", r1.InputHex, input)
	}
	if r1.SuppliedChunksHashHex != hex.EncodeToString(supplied[:]) {
		t.Fatalf("record 1: supplied_chunks_hash_hex %s, want %x", r1.SuppliedChunksHashHex, supplied)
	}
	if bytes.Equal(input[kind8TailBytes:], supplied[:]) {
		t.Fatalf("record 1: the accepted and the supplied chunks hash are equal")
	}
}

// kind8TotalSizeOffset is the offset of a kind-8 input's total_size:
// kind, source hash, target contract, plasma limit and payload hash
// precede it.
const kind8TotalSizeOffset = 1 + 32 + 32 + 8 + 32

// kind8WithTotalSize returns the kind-8 input of inputs with its
// total_size set to total.
func kind8WithTotalSize(t *testing.T, inputs vectorRaw, total uint64) []byte {
	t.Helper()
	b := mustHexBytes(t, inputOfKind(t, inputs, "ChunkedInputFinalize"))
	binary.BigEndian.PutUint64(b[kind8TotalSizeOffset:], total)
	return b
}

// testChunkedTotalSize checks CV-INPUT-1: encoded_hex is the kind-8
// input of base with total_size one above cfg.MaxChunkedPayload, which
// DecodeInput refuses under cfg while it accepts the bound itself.
func testChunkedTotalSize(t *testing.T, vec vectorRaw, cfg RuntimeConfig, base vectorRaw) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	want := kind8WithTotalSize(t, base, uint64(cfg.MaxChunkedPayload)+1)
	if got := mustHexBytes(t, vec.EncodedHex); !bytes.Equal(got, want) {
		t.Fatalf("encoded_hex %x, want %x", got, want)
	}
	if _, err := DecodeInput(kind8WithTotalSize(t, base, uint64(cfg.MaxChunkedPayload)), cfg); err != nil {
		t.Fatalf("total_size at the bound: %v", err)
	}
	sentinel := rejectSentinel(vec.RejectReason)
	if sentinel == nil {
		t.Fatalf("unmapped reject_reason %q", vec.RejectReason)
	}
	if _, err := DecodeInput(want, cfg); !errors.Is(err, sentinel) {
		t.Fatalf("got %v, want %v", err, sentinel)
	}
}

// chunkDataBoundWant returns the kind-8 input and the one-record bundle
// that CV-BUNDLE-5 must carry: the base kind-8 input with total_size
// and chunks_hash of chunk, and an empty execution result.
func chunkDataBoundWant(t *testing.T, inputs vectorRaw, chunk []byte) (input, bundle []byte) {
	t.Helper()
	chunks := PayloadChunksHash(chunk)
	input = withChunksHash(t, kind8WithTotalSize(t, inputs, uint64(len(chunk))), chunks[:])
	result, err := ExecutionResult{Version: ExecutionResultVersion}.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode execution result: %v", err)
	}
	bundle, err = EncodeBundle([]BundleInputRecord{{InputData: input, ExecutionResult: result, ChunkData: chunk}}, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	return input, bundle
}

// testChunkDataBound checks CV-BUNDLE-5: a kind-8 record whose chunk
// data is one byte above cfg.MaxChunkedPayload. DecodeBundle accepts
// the bundle under phase1 and refuses it under the vector's config.
func testChunkDataBound(t *testing.T, vec vectorRaw, vf vectorFile, inputs vectorRaw) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	cfg := namedConfig(t, vf, vec.RuntimeConfig)
	chunk := mustHexBytes(t, vec.ChunkDataHex)
	if len(chunk) != int(cfg.MaxChunkedPayload)+1 {
		t.Fatalf("chunk_data_hex has %d bytes, want max_chunked_payload + 1 = %d", len(chunk), cfg.MaxChunkedPayload+1)
	}
	input, bundle := chunkDataBoundWant(t, inputs, chunk)
	if vec.InputHex != hex.EncodeToString(input) {
		t.Fatalf("input_hex %s, want %x", vec.InputHex, input)
	}
	if vec.BundleHex != hex.EncodeToString(bundle) {
		t.Fatalf("bundle_hex %s, want %x", vec.BundleHex, bundle)
	}
	if _, err := DecodeBundle(bundle, Phase1RuntimeConfig()); err != nil {
		t.Fatalf("DecodeBundle under phase1: %v", err)
	}
	sentinel := rejectSentinel(vec.RejectReason)
	if sentinel == nil {
		t.Fatalf("unmapped reject_reason %q", vec.RejectReason)
	}
	if _, err := DecodeBundle(bundle, cfg); !errors.Is(err, sentinel) {
		t.Fatalf("got %v, want %v", err, sentinel)
	}
}

// vectorByID returns the vector with the given id, failing when there is none.
func vectorByID(t *testing.T, vf vectorFile, id string) vectorRaw {
	t.Helper()
	for _, v := range vf.Vectors {
		if v.ID == id {
			return v
		}
	}
	t.Fatalf("no vector with id %q", id)
	return vectorRaw{}
}

// encodeResultUnchecked writes e's nine fields in ExecutionResult order
// without the list-order, index and count checks of
// encodeExecutionResultBody, so a test can build a non-canonical encoding.
func encodeResultUnchecked(t *testing.T, e ExecutionResult) []byte {
	t.Helper()
	w := &writer{}
	w.u16(e.Version)
	w.u64(e.GlobalInputIndex)
	w.hash(e.PreStateRoot)
	w.hash(e.PostStateRoot)
	w.u32(uint32(len(e.StateDiff)))
	for _, s := range e.StateDiff {
		if err := encodeStateDiffEntry(w, s, Phase1RuntimeConfig()); err != nil {
			t.Fatalf("encode state diff entry: %v", err)
		}
	}
	w.u32(uint32(len(e.Events)))
	for _, ev := range e.Events {
		if err := encodeEventBody(w, ev, Phase1RuntimeConfig()); err != nil {
			t.Fatalf("encode event: %v", err)
		}
	}
	w.u32(uint32(len(e.Outbox)))
	for _, m := range e.Outbox {
		if err := encodeOutboxMessageBody(w, m); err != nil {
			t.Fatalf("encode outbox message: %v", err)
		}
	}
	w.bytes(e.ReturnData)
	w.u256(e.ClaimedDeposit)
	return w.buf
}

// testResultAccept checks CV-RESULT-1: decode, re-encode, and the
// unchecked writer, all reproducing encoded_hex.
func testResultAccept(t *testing.T, vec vectorRaw) {
	t.Helper()
	if vec.Expect != "accept" {
		t.Fatalf("vector %s: expect field is %q, want accept", vec.ID, vec.Expect)
	}
	encoded := mustHexBytes(t, vec.EncodedHex)
	r, err := DecodeExecutionResult(encoded, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	got, err := r.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !bytes.Equal(got, encoded) {
		t.Fatalf("Encode did not reproduce encoded_hex:\n got  %x\n want %x", got, encoded)
	}
	if got := encodeResultUnchecked(t, r); !bytes.Equal(got, encoded) {
		t.Fatalf("encodeResultUnchecked did not reproduce encoded_hex:\n got  %x\n want %x", got, encoded)
	}
}

// resultRejectCases is the case order of CV-RESULT-2.
var resultRejectCases = []string{
	"trailing_byte",
	"roots_after_claimed_deposit",
	"state_diff_descending",
	"state_diff_duplicate_key",
	"event_input_index",
	"outbox_input_index",
}

// testResultReject checks CV-RESULT-2: each rejected encoding is
// CV-RESULT-1 with exactly its named defect, and fails to decode with
// its reject_reason.
func testResultReject(t *testing.T, vec, base vectorRaw) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	baseBytes := mustHexBytes(t, base.EncodedHex)
	b, err := DecodeExecutionResult(baseBytes, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("decode %s: %v", base.ID, err)
	}
	if len(b.StateDiff) != 2 || len(b.Events) < 1 || len(b.Outbox) < 1 {
		t.Fatalf("%s: want 2 state diff entries and at least one event and outbox message, got %d, %d, %d",
			base.ID, len(b.StateDiff), len(b.Events), len(b.Outbox))
	}
	if len(vec.Rejected) != len(resultRejectCases) {
		t.Fatalf("%s: %d rejected entries, want %d", vec.ID, len(vec.Rejected), len(resultRejectCases))
	}
	for i, rej := range vec.Rejected {
		if rej.Case != resultRejectCases[i] {
			t.Fatalf("rejected[%d]: case %q, want %q", i, rej.Case, resultRejectCases[i])
		}
		var want []byte
		mutated := b
		switch rej.Case {
		case "trailing_byte":
			want = append(append([]byte{}, baseBytes...), 0x00)
		case "roots_after_claimed_deposit":
			want = append(append(append([]byte{}, baseBytes[0:10]...), baseBytes[74:]...), baseBytes[10:74]...)
			if bytes.Equal(want, baseBytes) {
				t.Fatalf("%s: moved roots equal the base", rej.Case)
			}
		case "state_diff_descending":
			mutated.StateDiff = append([]StateDiffEntry{}, b.StateDiff...)
			mutated.StateDiff[0], mutated.StateDiff[1] = b.StateDiff[1], b.StateDiff[0]
			want = encodeResultUnchecked(t, mutated)
		case "state_diff_duplicate_key":
			mutated.StateDiff = append([]StateDiffEntry{}, b.StateDiff...)
			mutated.StateDiff[1].Key = b.StateDiff[0].Key
			want = encodeResultUnchecked(t, mutated)
		case "event_input_index":
			mutated.Events = append([]Event{}, b.Events...)
			mutated.Events[0].InputIndex = 8
			want = encodeResultUnchecked(t, mutated)
		case "outbox_input_index":
			mutated.Outbox = append([]OutboxMessage{}, b.Outbox...)
			mutated.Outbox[0].InputIndex = 8
			want = encodeResultUnchecked(t, mutated)
		}
		if got := mustHexBytes(t, rej.EncodedHex); !bytes.Equal(got, want) {
			t.Fatalf("%s: encoded_hex is not %s with only its defect:\n got  %x\n want %x", rej.Case, base.ID, got, want)
		}
		sentinel := rejectSentinel(rej.RejectReason)
		if sentinel == nil {
			t.Fatalf("%s: unmapped reject_reason %q", rej.Case, rej.RejectReason)
		}
		if _, err := DecodeExecutionResult(want, Phase1RuntimeConfig()); !errors.Is(err, sentinel) {
			t.Fatalf("%s: got %v, want %v", rej.Case, err, sentinel)
		}
	}
}

// testResultOutboxAccept checks CV-RESULT-OUTBOX-1: the contract's
// cfg.MaxOutboxPerExecution messages plus the last, a deposit refund,
// decode and re-encode under cfg.
func testResultOutboxAccept(t *testing.T, vec vectorRaw, cfg RuntimeConfig) {
	t.Helper()
	if vec.Expect != "accept" {
		t.Fatalf("vector %s: expect field is %q, want accept", vec.ID, vec.Expect)
	}
	max := int(cfg.MaxOutboxPerExecution)
	encoded := mustHexBytes(t, vec.EncodedHex)
	r, err := DecodeExecutionResult(encoded, cfg)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	got, err := r.Encode(cfg)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !bytes.Equal(got, encoded) {
		t.Fatalf("Encode did not reproduce encoded_hex:\n got  %x\n want %x", got, encoded)
	}
	if len(r.Outbox) != max+1 {
		t.Fatalf("outbox has %d messages, want %d", len(r.Outbox), max+1)
	}
	for i, m := range r.Outbox[:max] {
		if m.SourceContract == (types.Hash{}) {
			t.Fatalf("outbox[%d]: zero SourceContract", i)
		}
	}
	refund := r.Outbox[max]
	if refund.SourceContract != (types.Hash{}) {
		t.Fatalf("outbox[%d]: SourceContract %x, want zero", max, refund.SourceContract)
	}
	if _, ok := refund.Target.(L1Withdrawal); !ok {
		t.Fatalf("outbox[%d]: target %T, want L1Withdrawal", max, refund.Target)
	}
	if len(refund.Payload) != 0 {
		t.Fatalf("outbox[%d]: payload has %d bytes, want 0", max, len(refund.Payload))
	}
}

// testResultOutboxReject checks CV-RESULT-OUTBOX-2: CV-RESULT-OUTBOX-1
// with one more contract message fails under cfg with ErrLimitExceeded.
func testResultOutboxReject(t *testing.T, vec, base vectorRaw, cfg RuntimeConfig) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	sentinel := rejectSentinel(vec.RejectReason)
	if sentinel != ErrLimitExceeded {
		t.Fatalf("vector %s: reject_reason %q maps to %v, want ErrLimitExceeded", vec.ID, vec.RejectReason, sentinel)
	}
	max := int(cfg.MaxOutboxPerExecution)
	b, err := DecodeExecutionResult(mustHexBytes(t, base.EncodedHex), cfg)
	if err != nil {
		t.Fatalf("decode %s: %v", base.ID, err)
	}
	if len(b.Outbox) != max+1 {
		t.Fatalf("%s: outbox has %d messages, want %d", base.ID, len(b.Outbox), max+1)
	}
	outbox := append([]OutboxMessage{}, b.Outbox[:max]...)
	extra := b.Outbox[max-1]
	extra.OutboxIndex = uint32(max)
	refund := b.Outbox[max]
	refund.OutboxIndex = uint32(max + 1)
	b.Outbox = append(outbox, extra, refund)

	want := encodeResultUnchecked(t, b)
	if got := mustHexBytes(t, vec.EncodedHex); !bytes.Equal(got, want) {
		t.Fatalf("encoded_hex is not %s with one more contract message:\n got  %x\n want %x", base.ID, got, want)
	}
	if _, err := DecodeExecutionResult(want, cfg); !errors.Is(err, sentinel) {
		t.Fatalf("got %v, want %v", err, sentinel)
	}
}

// refFold folds proof's steps over node with refNodeHash, with no
// depth bound, and fails unless the proof is a whole number of steps
// matching its step_count, each with side 0 or 1.
func refFold(t *testing.T, node types.Hash, proof []byte) types.Hash {
	t.Helper()
	if len(proof) < 4 {
		t.Fatalf("proof has %d bytes, want at least 4", len(proof))
	}
	count := int(binary.BigEndian.Uint32(proof))
	if len(proof) != 4+33*count {
		t.Fatalf("proof has %d bytes for step_count %d, want %d", len(proof), count, 4+33*count)
	}
	for off := 4; off < len(proof); off += 33 {
		sibling := hashOf(proof[off+1 : off+33])
		switch proof[off] {
		case 0:
			node = refNodeHash(sibling, node)
		case 1:
			node = refNodeHash(node, sibling)
		default:
			t.Fatalf("proof step at byte %d: side %d, want 0 or 1", off, proof[off])
		}
	}
	return node
}

// merkleRejectCases is the case order of CV-MERKLE-1.
var merkleRejectCases = []string{
	"side_2",
	"side_2_from_left",
	"step_count_above_depth",
	"trailing_byte",
	"leaf_hash_as_element",
	"empty_set_root",
}

// merkleRejectWant returns the root, element and proof that case c of
// CV-MERKLE-1 must carry, derived from base, the CV-MERKLE-2 vector.
func merkleRejectWant(t *testing.T, base vectorRaw, c string) (root string, element, proof []byte) {
	t.Helper()
	if len(base.ElementsHex) < 2 || len(base.ProofsHex) < 2 {
		t.Fatalf("%s: want at least 2 elements and proofs", base.ID)
	}
	rootHex := base.Root
	e := mustHexBytes(t, base.ElementsHex[0])
	p := mustHexBytes(t, base.ProofsHex[0])
	e1 := mustHexBytes(t, base.ElementsHex[1])
	p1 := mustHexBytes(t, base.ProofsHex[1])

	withSide2 := func(proof []byte) []byte {
		out := append([]byte{}, proof...)
		out[4] = 0x02
		return out
	}

	root = rootHex
	switch c {
	case "side_2":
		if p[4] != 0x01 {
			t.Fatalf("%s: step 0 side is %d, want 1 (a right sibling)", c, p[4])
		}
		return root, e, withSide2(p)
	case "side_2_from_left":
		if p1[4] != 0x00 {
			t.Fatalf("%s: step 0 side is %d, want 0 (a left sibling)", c, p1[4])
		}
		return root, e1, withSide2(p1)
	case "step_count_above_depth":
		d := binary.BigEndian.AppendUint32(nil, MaxMerkleProofDepth+1)
		sibling := fillHash(0x33)
		for i := 0; i < MaxMerkleProofDepth+1; i++ {
			d = append(append(d, 0x01), sibling[:]...)
		}
		rd := refFold(t, refLeafHash(e), d)
		return hex.EncodeToString(rd[:]), e, d
	case "trailing_byte":
		return root, e, append(append([]byte{}, p...), 0x00)
	case "leaf_hash_as_element":
		leaf := refLeafHash(e)
		if refFold(t, leaf, p) != hashOf(mustHexBytes(t, rootHex)) {
			t.Fatalf("%s: the leaf hash does not fold to the root over the first proof", c)
		}
		return root, leaf[:], p
	case "empty_set_root":
		return hex.EncodeToString(make([]byte, 32)), e, p
	}
	t.Fatalf("unknown CV-MERKLE-1 case %q", c)
	return
}

// testMerkleReject checks CV-MERKLE-1: each rejected proof is built
// from CV-MERKLE-2 with exactly its named defect, and
// VerifyMerkleProof fails with its reject_reason.
func testMerkleReject(t *testing.T, vec, base vectorRaw) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	if len(vec.Rejected) != len(merkleRejectCases) {
		t.Fatalf("%s: %d rejected entries, want %d", vec.ID, len(vec.Rejected), len(merkleRejectCases))
	}
	for i, rej := range vec.Rejected {
		if rej.Case != merkleRejectCases[i] {
			t.Fatalf("rejected[%d]: case %q, want %q", i, rej.Case, merkleRejectCases[i])
		}
		wantRoot, wantElement, wantProof := merkleRejectWant(t, base, rej.Case)
		if rej.Root != wantRoot {
			t.Fatalf("%s: root %s, want %s", rej.Case, rej.Root, wantRoot)
		}
		if rej.ElementHex != hex.EncodeToString(wantElement) {
			t.Fatalf("%s: element_hex %s, want %x", rej.Case, rej.ElementHex, wantElement)
		}
		if rej.ProofHex != hex.EncodeToString(wantProof) {
			t.Fatalf("%s: proof_hex %s, want %x", rej.Case, rej.ProofHex, wantProof)
		}
		sentinel := rejectSentinel(rej.RejectReason)
		if sentinel == nil {
			t.Fatalf("%s: unmapped reject_reason %q", rej.Case, rej.RejectReason)
		}
		got := VerifyMerkleProof(hashOf(mustHexBytes(t, rej.Root)), mustHexBytes(t, rej.ElementHex), mustHexBytes(t, rej.ProofHex))
		if !errors.Is(got, sentinel) {
			t.Fatalf("%s: got %v, want %v", rej.Case, got, sentinel)
		}
	}
}

// testInputRoot checks CV-INPUTROOT-1: each defined kind decodes and
// re-encodes to its encoded_hex, a retired kind's payload reaches the
// 33-byte prefix through CanonicalInput, and every input_hash_hex is
// the SHA3-256 of its encoded_hex.
func testInputRoot(t *testing.T, vec vectorRaw) {
	t.Helper()
	for i, iv := range vec.Inputs {
		encoded := mustHexBytes(t, iv.EncodedHex)
		if iv.Kind == "Retired" {
			payload := mustHexBytes(t, iv.PayloadHex)
			got, err := CanonicalInput(payload, Phase1RuntimeConfig())
			if err != nil || !bytes.Equal(got, encoded) {
				t.Fatalf("input %d (%s): CanonicalInput = %x, %v; want encoded_hex %x", i, iv.Kind, got, err, encoded)
			}
			if len(encoded) != 33 {
				t.Fatalf("input %d (%s): encoded_hex has %d bytes, want 33", i, iv.Kind, len(encoded))
			}
			if _, err := DecodeInput(encoded, Phase1RuntimeConfig()); !errors.Is(err, ErrInvalidKind) {
				t.Fatalf("input %d (%s): DecodeInput got %v, want ErrInvalidKind", i, iv.Kind, err)
			}
		} else {
			in, err := DecodeInput(encoded, Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("input %d (%s): Decode: %v", i, iv.Kind, err)
			}
			gotEncoded, err := in.Encode(Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("input %d (%s): Encode: %v", i, iv.Kind, err)
			}
			if !bytes.Equal(gotEncoded, encoded) {
				t.Fatalf("input %d (%s): Encode did not reproduce encoded_hex", i, iv.Kind)
			}
		}
		gotHash := hashOf(crypto.Hash(encoded))
		if hex.EncodeToString(gotHash[:]) != iv.InputHashHex {
			t.Fatalf("input %d (%s): input_hash_hex mismatch: got %x, want %s", i, iv.Kind, gotHash, iv.InputHashHex)
		}
	}
}

// testMerkleTree checks CV-MERKLE-2: its elements are CV-INPUTROOT-1's
// encoded inputs in order, MerkleRoot and an independent recomputation
// agree with root, and the frozen proofs of the whole tree and of its
// first prefix_length elements verify.
func testMerkleTree(t *testing.T, vec, inputs vectorRaw) {
	t.Helper()
	if len(vec.ElementsHex) != len(inputs.Inputs) {
		t.Fatalf("%s: %d elements, want %d", vec.ID, len(vec.ElementsHex), len(inputs.Inputs))
	}
	elements := make([][]byte, len(vec.ElementsHex))
	for i, e := range vec.ElementsHex {
		if e != inputs.Inputs[i].EncodedHex {
			t.Fatalf("%s: elements_hex[%d] is not %s input %d's encoded_hex", vec.ID, i, inputs.ID, i)
		}
		elements[i] = mustHexBytes(t, e)
	}

	got := MerkleRoot(elements)
	want := refMerkleRoot(elements)
	if got != want {
		t.Fatalf("MerkleRoot mismatch: got %x, want %x (independent Merkle recomputation)", got, want)
	}
	if hex.EncodeToString(got[:]) != vec.Root {
		t.Fatalf("root mismatch: got %x, want %s", got, vec.Root)
	}
	checkFrozenProofs(t, "proofs_hex", elements, vec.Root, vec.ProofsHex)

	if vec.PrefixLength < 1 || vec.PrefixLength > len(elements) {
		t.Fatalf("prefix_length %d for %d elements", vec.PrefixLength, len(elements))
	}
	prefix := elements[:vec.PrefixLength]
	if gotPrefix := MerkleRoot(prefix); hex.EncodeToString(gotPrefix[:]) != vec.PrefixRoot {
		t.Fatalf("prefix_root mismatch: got %x, want %s", gotPrefix, vec.PrefixRoot)
	}
	checkFrozenProofs(t, "prefix_proofs_hex", prefix, vec.PrefixRoot, vec.PrefixProofsHex)
}

// checkFrozenProofs checks that MerkleProofs reproduces the frozen
// proof of every element, that each frozen proof verifies against
// rootHex, and that changing its last (sibling) byte yields
// ErrProofMismatch.
func checkFrozenProofs(t *testing.T, name string, elements [][]byte, rootHex string, frozen []string) {
	t.Helper()
	if len(frozen) == 0 || len(frozen) != len(elements) {
		t.Fatalf("%s: %d proofs for %d elements", name, len(frozen), len(elements))
	}
	rootBytes, err := hex.DecodeString(rootHex)
	if err != nil || len(rootBytes) != len(types.Hash{}) {
		t.Fatalf("%s: bad root %q", name, rootHex)
	}
	root := hashOf(rootBytes)

	built := MerkleProofs(elements)
	if len(built) != len(elements) {
		t.Fatalf("%s: MerkleProofs returned %d proofs for %d elements", name, len(built), len(elements))
	}
	for i, element := range elements {
		if got := hex.EncodeToString(built[i]); got != frozen[i] {
			t.Fatalf("%s[%d]: MerkleProofs mismatch: got %s, want %s", name, i, got, frozen[i])
		}
		proof, err := hex.DecodeString(frozen[i])
		if err != nil {
			t.Fatalf("%s[%d]: %v", name, i, err)
		}
		if err := VerifyMerkleProof(root, element, proof); err != nil {
			t.Fatalf("%s[%d]: VerifyMerkleProof: %v", name, i, err)
		}
		proof[len(proof)-1] ^= 0x01
		if err := VerifyMerkleProof(root, element, proof); !errors.Is(err, ErrProofMismatch) {
			t.Fatalf("%s[%d]: tampered proof: got %v, want ErrProofMismatch", name, i, err)
		}
	}
}

func testAssetAccept(t *testing.T, vec vectorRaw) {
	t.Helper()
	zts, err := types.ParseZTS(vec.ZtsBech32)
	if err != nil {
		t.Fatalf("ParseZTS(%q): %v", vec.ZtsBech32, err)
	}
	if hex.EncodeToString(zts[:]) != vec.ZtsHex {
		t.Fatalf("zts_hex mismatch: got %x, want %s", zts, vec.ZtsHex)
	}

	assetID := AssetIDFromZTS(zts)
	if hex.EncodeToString(assetID[:]) != vec.AssetIDHex {
		t.Fatalf("asset_id_hex mismatch: got %x, want %s", assetID, vec.AssetIDHex)
	}

	gotZTS, err := assetID.ZTS()
	if err != nil {
		t.Fatalf("ZTS(): %v", err)
	}
	if gotZTS != zts {
		t.Fatalf("round trip mismatch: got %x, want %x", gotZTS, zts)
	}
}

func testAssetReject(t *testing.T, vec vectorRaw) {
	t.Helper()
	for _, hexStr := range vec.RejectedAssetIDsHex {
		var a AssetID
		copy(a[:], mustHexBytes(t, hexStr))
		if err := a.Validate(); !errors.Is(err, ErrInvalidAssetID) {
			t.Fatalf("Validate(%s): got %v, want ErrInvalidAssetID", hexStr, err)
		}
	}
}

// testBundle checks CV-BUNDLE-1. For each record in order it checks the
// witnesses against the record's pre-state, replays the record's state
// diff onto that pre-state and checks the result against the record's
// post-state root, which the next record takes as its pre-state root.
// It then checks that the bundle round-trips and hashes to
// expected_da_hash.
func testBundle(t *testing.T, vec vectorRaw) {
	t.Helper()

	// pre_state_leaves hashes to pre_state_root.
	paths, values := leavesFromMap(t, vec.PreStateLeaves)
	root, err := trie.RootOfLeaves(paths, values)
	if err != nil {
		t.Fatalf("RootOfLeaves(pre_state_leaves): %v", err)
	}
	wantPreRoot := mustHexBytes(t, vec.PreStateRoot)
	if !bytes.Equal(root[:], wantPreRoot) {
		t.Fatalf("pre_state_root mismatch: got %x, want %x", root, wantPreRoot)
	}

	if len(vec.Records) == 0 {
		t.Fatalf("%s has no records", vec.ID)
	}
	bundleBytes := mustHexBytes(t, vec.BundleHex)
	bundleRecords, err := DecodeBundle(bundleBytes, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(bundleRecords) != len(vec.Records) {
		t.Fatalf("expected %d bundle records, got %d", len(vec.Records), len(bundleRecords))
	}

	for i, r := range vec.Records {
		label := fmt.Sprintf("record %d", i)
		got := bundleRecords[i]
		if got.GlobalInputIndex != r.GlobalInputIndex {
			t.Fatalf("%s: bundle global_input_index %d, want %d", label, got.GlobalInputIndex, r.GlobalInputIndex)
		}
		if hex.EncodeToString(got.InputData) != r.InputHex {
			t.Fatalf("%s: input_hex does not match bundle_hex", label)
		}
		if hex.EncodeToString(got.ExecutionResult) != r.ExecutionResultHex {
			t.Fatalf("%s: execution_result_hex does not match bundle_hex", label)
		}
		if got.ChunkData != nil {
			t.Fatalf("%s: ChunkData = %x, want nil", label, got.ChunkData)
		}

		// The record's pre-state root is the root of the state its
		// witnesses are proved against.
		er, err := DecodeExecutionResult(mustHexBytes(t, r.ExecutionResultHex), Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("%s: DecodeExecutionResult: %v", label, err)
		}
		if er.PreStateRoot != root {
			t.Fatalf("%s: PreStateRoot mismatch: got %x, want %x", label, er.PreStateRoot, root)
		}

		// Every observed key proves against the pre-state to the
		// witness decoded from bundle_hex.
		checkWitnesses(t, label, r.ObservedKeys, r.WitnessForms, got.Witnesses,
			paths, values, er.PreStateRoot, leavesMapFromSlices(paths, values))

		// Replaying the record's StateDiff gives the next pre-state and
		// the record's PostStateRoot.
		paths, values = replayStateDiff(paths, values, er.StateDiff)
		if root, err = trie.RootOfLeaves(paths, values); err != nil {
			t.Fatalf("%s: RootOfLeaves(post state): %v", label, err)
		}
		if root != er.PostStateRoot {
			t.Fatalf("%s: PostStateRoot mismatch: got %x, want %x", label, er.PostStateRoot, root)
		}
	}

	// DecodeBundle round-trips byte-for-byte, and
	// crypto.Hash(bundle_hex), recomputed inline, equals
	// expected_da_hash.
	rebuilt, err := EncodeBundle(bundleRecords, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	if !bytes.Equal(rebuilt, bundleBytes) {
		t.Fatalf("bundle round trip mismatch:\n got  %x\n want %x", rebuilt, bundleBytes)
	}
	gotDAHash := hashOf(crypto.Hash(bundleBytes))
	wantDAHash := mustHexBytes(t, vec.ExpectedDAHash)
	if !bytes.Equal(gotDAHash[:], wantDAHash) {
		t.Fatalf("expected_da_hash mismatch: got %x, want %x", gotDAHash, wantDAHash)
	}
}

// bundle3Want is what a CV-BUNDLE-3 record must carry.
type bundle3Want struct {
	record     BundleInputRecord
	hash       types.Hash
	admittedBy []string
}

// recordAdmittedBy returns the sorted names of the runtime_configs
// entries under which rec is admitted to a bundle: DecodeInput accepts
// its input, DecodeExecutionResult accepts its execution result and
// EncodeBundle accepts the record alone.
func recordAdmittedBy(t *testing.T, vf vectorFile, rec BundleInputRecord) []string {
	t.Helper()
	names := []string{}
	for name, entry := range vf.RuntimeConfigs {
		cfg := entry.config()
		if _, err := DecodeInput(rec.InputData, cfg); err != nil {
			continue
		}
		if _, err := DecodeExecutionResult(rec.ExecutionResult, cfg); err != nil {
			continue
		}
		if _, err := EncodeBundle([]BundleInputRecord{rec}, cfg); err != nil {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// bundle3Wants returns the derived fields of CV-BUNDLE-3's records: an
// empty execution result encoded under the record's own config, that
// config's hash and the entries that admit the record.
func bundle3Wants(t *testing.T, vf vectorFile, recs []recordRaw) []bundle3Want {
	t.Helper()
	out := make([]bundle3Want, len(recs))
	for i, r := range recs {
		cfg := namedConfig(t, vf, r.RuntimeConfig)
		result, err := ExecutionResult{Version: ExecutionResultVersion, GlobalInputIndex: r.GlobalInputIndex}.Encode(cfg)
		if err != nil {
			t.Fatalf("record %d: Encode execution result: %v", i, err)
		}
		rec := BundleInputRecord{GlobalInputIndex: r.GlobalInputIndex, InputData: mustHexBytes(t, r.InputHex), ExecutionResult: result}
		out[i] = bundle3Want{record: rec, hash: runtimeConfigHash(cfg), admittedBy: recordAdmittedBy(t, vf, rec)}
		if !containsString(out[i].admittedBy, r.RuntimeConfig) {
			t.Fatalf("record %d: runtime_config %q does not admit it; admitted by %v", i, r.RuntimeConfig, out[i].admittedBy)
		}
	}
	return out
}

// bundle3Bundle returns the bundle of wants' records under the widest
// runtime config.
func bundle3Bundle(t *testing.T, wants []bundle3Want) []byte {
	t.Helper()
	records := make([]BundleInputRecord, len(wants))
	for i, w := range wants {
		records[i] = w.record
	}
	bundle, err := EncodeBundle(records, WidestRuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	return bundle
}

// testBundle3 checks CV-BUNDLE-3: a bundle of two records, each
// encoded under its own config and decoded under the widest one.
func testBundle3(t *testing.T, vec vectorRaw, vf vectorFile, chain vectorRaw) {
	t.Helper()
	if len(vec.Records) != 2 || len(chain.Records) != 3 {
		t.Fatalf("%s has %d records and %s %d, want 2 and 3", vec.ID, len(vec.Records), chain.ID, len(chain.Records))
	}
	if vec.Records[0].InputHex != chain.Records[0].InputHex || vec.Records[1].InputHex != chain.Records[2].InputHex {
		t.Fatalf("input_hex of the records are not %s's records 0 and 2", chain.ID)
	}
	wants := bundle3Wants(t, vf, vec.Records)
	for i, rec := range vec.Records {
		w := wants[i]
		if rec.ExecutionResultHex != hex.EncodeToString(w.record.ExecutionResult) {
			t.Fatalf("record %d: execution_result_hex %s, want %x", i, rec.ExecutionResultHex, w.record.ExecutionResult)
		}
		if rec.RuntimeConfigHash != hex.EncodeToString(w.hash[:]) {
			t.Fatalf("record %d: runtime_config_hash_hex %s, want %x", i, rec.RuntimeConfigHash, w.hash)
		}
		if !equalStrings(rec.AdmittedBy, w.admittedBy) {
			t.Fatalf("record %d: admitted_by %v, want %v", i, rec.AdmittedBy, w.admittedBy)
		}
		if !containsString(w.admittedBy, rec.RuntimeConfig) {
			t.Fatalf("record %d: runtime_config %q is not in its admitted_by %v", i, rec.RuntimeConfig, w.admittedBy)
		}
	}
	if !equalStrings(vec.Records[0].AdmittedBy, []string{"phase1"}) {
		t.Fatalf("record 0: admitted_by %v, want [phase1]", vec.Records[0].AdmittedBy)
	}
	if vec.Records[0].RuntimeConfigHash == vec.Records[1].RuntimeConfigHash {
		t.Fatalf("the two records share runtime_config_hash_hex")
	}

	bundle := bundle3Bundle(t, wants)
	if vec.BundleHex != hex.EncodeToString(bundle) {
		t.Fatalf("bundle_hex %s, want %x", vec.BundleHex, bundle)
	}
	daHash := hashOf(crypto.Hash(bundle))
	if vec.ExpectedDAHash != hex.EncodeToString(daHash[:]) {
		t.Fatalf("expected_da_hash %s, want %x", vec.ExpectedDAHash, daHash)
	}
	decoded, err := DecodeBundle(bundle, WidestRuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	again, err := EncodeBundle(decoded, WidestRuntimeConfig())
	if err != nil || !bytes.Equal(again, bundle) {
		t.Fatalf("bundle round trip = %x, %v; want bundle_hex", again, err)
	}
}

// leafSet is a state's leaves as parallel path and value slices.
type leafSet struct {
	paths  []trie.Path
	values [][]byte
}

// lookup returns whether key is in s and its value.
func (s leafSet) lookup(key trie.Path) (bool, []byte) {
	for i, p := range s.paths {
		if p == key {
			return true, s.values[i]
		}
	}
	return false, nil
}

// bundlePreStates returns the state before each record of base, the
// CV-BUNDLE-1 vector: pre_state_leaves, then each record's state diff
// replayed in turn.
func bundlePreStates(t *testing.T, base vectorRaw, records []BundleInputRecord) []leafSet {
	t.Helper()
	paths, values := leavesFromMap(t, base.PreStateLeaves)
	out := make([]leafSet, len(records))
	for i, rec := range records {
		out[i] = leafSet{paths, values}
		er, err := DecodeExecutionResult(rec.ExecutionResult, Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("record %d: DecodeExecutionResult: %v", i, err)
		}
		paths, values = replayStateDiff(paths, values, er.StateDiff)
	}
	return out
}

// wrongFormCases is the case order of CV-BUNDLE-4.
var wrongFormCases = []string{
	"form_3",
	"absent_form_for_present_key",
	"value_form_for_absent_key",
	"length_form_for_absent_key",
	"value_as_length_and_hash",
	"length_and_hash_as_value",
	"form_2_wrong_length",
	"form_2_wrong_hash",
}

// witnessFormOffset returns the offset in the bundle of records of the
// form byte of witness w of record rec.
func witnessFormOffset(records []BundleInputRecord, rec, w int) int {
	n := 0
	for _, r := range records[:rec] {
		n += int(BundleRecordSize(r))
	}
	r := records[rec]
	n += 8 + 4 + len(r.InputData) + 4
	for _, we := range r.Witnesses[:w] {
		n += int(BundleRecordSize(BundleInputRecord{Witnesses: []WitnessEntry{we}})) - (8 + 4 + 4 + 4)
	}
	return n + 32
}

// wrongFormWant returns the bundle case c of CV-BUNDLE-4 must carry:
// base's bundle with the one witness entry c names set to c.Form. The
// entry keeps its proof; a form 1 entry carries the key's value in the
// record's pre-state (empty when absent) and a form 2 entry that
// value's length and hash. Form 3 is written over a form 0 entry's
// form byte.
func wrongFormWant(t *testing.T, base vectorRaw, c metaRejectRaw) []byte {
	t.Helper()
	records, err := DecodeBundle(mustHexBytes(t, base.BundleHex), Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("decode %s: %v", base.ID, err)
	}
	if c.Record >= len(records) || c.Witness >= len(records[c.Record].Witnesses) {
		t.Fatalf("%s: record %d witness %d is not in %s", c.Case, c.Record, c.Witness, base.ID)
	}
	entry := &records[c.Record].Witnesses[c.Witness]
	_, value := bundlePreStates(t, base, records)[c.Record].lookup(entry.DerivedKey)

	*entry = WitnessEntry{DerivedKey: entry.DerivedKey, Proof: entry.Proof}
	switch c.Form {
	case 0, 3:
		entry.Form = WitnessAbsent
	case 1:
		entry.Form = WitnessValue
		entry.Value = append([]byte{}, value...)
	case 2:
		entry.Form = WitnessLengthAndHash
		entry.ValueLen = uint32(len(value))
		entry.ValueHash = types.NewHash(value)
	default:
		t.Fatalf("%s: form %d", c.Case, c.Form)
	}
	switch c.Corrupt {
	case "":
	case "length":
		entry.ValueLen++
	case "hash":
		entry.ValueHash[0] ^= 0xff
	default:
		t.Fatalf("%s: corrupt %q", c.Case, c.Corrupt)
	}
	if c.Corrupt != "" && c.Form != 2 {
		t.Fatalf("%s: corrupt %q on form %d, want form 2", c.Case, c.Corrupt, c.Form)
	}
	bundle, err := EncodeBundle(records, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("%s: EncodeBundle: %v", c.Case, err)
	}
	if c.Form == 3 {
		at := witnessFormOffset(records, c.Record, c.Witness)
		if bundle[at] != byte(WitnessAbsent) {
			t.Fatalf("%s: form byte at %d is %d, want 0", c.Case, at, bundle[at])
		}
		bundle[at] = 3
	}
	return bundle
}

// witnessMatchesPreState reports whether a witness entry agrees with
// the key's presence and value in the input's pre-state: its form
// matches the presence, and its value, or its length and hash, are the
// key's.
func witnessMatchesPreState(present bool, value []byte, w WitnessEntry) bool {
	switch {
	case w.Form == WitnessAbsent && present:
		return false
	case w.Form != WitnessAbsent && !present:
		return false
	case w.Form == WitnessValue && !bytes.Equal(w.Value, value):
		return false
	case w.Form == WitnessLengthAndHash && (w.ValueLen != uint32(len(value)) || w.ValueHash != types.NewHash(value)):
		return false
	}
	return true
}

// testWrongForm checks CV-BUNDLE-4: each bundle is CV-BUNDLE-1's with
// one witness entry changed, and the refuser it names refuses it. The
// decoder refuses form 3. The pre-state replayer refuses an entry whose
// form or value disagrees with the pre-state. The re-executing replayer
// accepts an entry that agrees with the pre-state in a form other than
// the one CV-BUNDLE-1 records.
func testWrongForm(t *testing.T, vec, base vectorRaw) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	if len(vec.Rejected) != len(wrongFormCases) {
		t.Fatalf("%s: %d rejected entries, want %d", vec.ID, len(vec.Rejected), len(wrongFormCases))
	}
	baseRecords, err := DecodeBundle(mustHexBytes(t, base.BundleHex), Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("decode %s: %v", base.ID, err)
	}
	states := bundlePreStates(t, base, baseRecords)
	seen := map[string]bool{}
	for i, rej := range vec.Rejected {
		if rej.Case != wrongFormCases[i] {
			t.Fatalf("rejected[%d]: case %q, want %q", i, rej.Case, wrongFormCases[i])
		}
		want := wrongFormWant(t, base, rej)
		if rej.BundleHex != hex.EncodeToString(want) {
			t.Fatalf("%s: bundle_hex %s, want %x", rej.Case, rej.BundleHex, want)
		}
		seen[rej.RefusedBy] = true

		if rej.RefusedBy == "decoder" {
			sentinel := rejectSentinel(rej.RejectReason)
			if sentinel == nil {
				t.Fatalf("%s: unmapped reject_reason %q", rej.Case, rej.RejectReason)
			}
			if _, err := DecodeBundle(want, Phase1RuntimeConfig()); !errors.Is(err, sentinel) {
				t.Fatalf("%s: got %v, want %v", rej.Case, err, sentinel)
			}
			continue
		}

		records, err := DecodeBundle(want, Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("%s: DecodeBundle: %v", rej.Case, err)
		}
		if len(records) != len(baseRecords) {
			t.Fatalf("%s: %d records, want %d", rej.Case, len(records), len(baseRecords))
		}
		for ri := range records {
			for wi := range baseRecords[ri].Witnesses {
				if ri == rej.Record && wi == rej.Witness {
					continue
				}
				if !reflect.DeepEqual(records[ri].Witnesses[wi], baseRecords[ri].Witnesses[wi]) {
					t.Fatalf("%s: record %d witness %d differs from %s", rej.Case, ri, wi, base.ID)
				}
			}
			if records[ri].GlobalInputIndex != baseRecords[ri].GlobalInputIndex ||
				!bytes.Equal(records[ri].InputData, baseRecords[ri].InputData) ||
				!bytes.Equal(records[ri].ExecutionResult, baseRecords[ri].ExecutionResult) {
				t.Fatalf("%s: record %d differs from %s", rej.Case, ri, base.ID)
			}
		}
		w := records[rej.Record].Witnesses[rej.Witness]
		present, value := states[rej.Record].lookup(w.DerivedKey)
		matches := witnessMatchesPreState(present, value, w)
		switch rej.RefusedBy {
		case "pre_state_replayer":
			if matches {
				t.Fatalf("%s: the pre-state check accepts the entry", rej.Case)
			}
		case "re_executing_replayer":
			if !matches {
				t.Fatalf("%s: the pre-state check refuses the entry", rej.Case)
			}
			if int(w.Form) == base.Records[rej.Record].WitnessForms[rej.Witness] {
				t.Fatalf("%s: form %d is the form %s records", rej.Case, w.Form, base.ID)
			}
		default:
			t.Fatalf("%s: refused_by %q", rej.Case, rej.RefusedBy)
		}
	}
	for _, refuser := range []string{"decoder", "pre_state_replayer", "re_executing_replayer"} {
		if !seen[refuser] {
			t.Fatalf("no case is refused by %s", refuser)
		}
	}
}

// testBundle2 checks CV-BUNDLE-2: a kind-8 record carrying chunkData followed by a
// kind-7 record, both with real canonical inputs and a real encoded empty SUCCESS
// ExecutionResult, no witnesses.
func testBundle2(t *testing.T, vec vectorRaw) {
	t.Helper()

	if len(vec.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(vec.Records))
	}

	var records []BundleInputRecord
	for i, r := range vec.Records {
		rec := BundleInputRecord{
			GlobalInputIndex: r.GlobalInputIndex,
			InputData:        mustHexBytes(t, r.InputHex),
			ExecutionResult:  mustHexBytes(t, r.ExecutionResultHex),
		}
		if r.ChunkDataHex != "" {
			rec.ChunkData = mustHexBytes(t, r.ChunkDataHex)
		}
		records = append(records, rec)
		if i == 0 && rec.ChunkData == nil {
			t.Fatalf("record 0: want a kind-8 record carrying ChunkData")
		}
	}

	bundleBytes := mustHexBytes(t, vec.BundleHex)
	got, err := EncodeBundle(records, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	if !bytes.Equal(got, bundleBytes) {
		t.Fatalf("EncodeBundle mismatch:\n got  %x\n want %x", got, bundleBytes)
	}

	decoded, err := DecodeBundle(bundleBytes, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(decoded) != 2 {
		t.Fatalf("DecodeBundle: got %d records, want 2", len(decoded))
	}
	if decoded[1].ChunkData != nil {
		t.Fatalf("record 1 (the kind-7 record): ChunkData = %x, want nil", decoded[1].ChunkData)
	}

	gotDAHash := hashOf(crypto.Hash(bundleBytes))
	wantDAHash := mustHexBytes(t, vec.ExpectedDAHash)
	if !bytes.Equal(gotDAHash[:], wantDAHash) {
		t.Fatalf("expected_da_hash mismatch: got %x, want %x", gotDAHash, wantDAHash)
	}
}

// testMeta1 checks CV-META-1: decode, compare the fields, and re-encode to reproduce
// encoded_hex.
func testMeta1(t *testing.T, vec vectorRaw) {
	t.Helper()
	encoded := mustHexBytes(t, vec.EncodedHex)
	m, err := DecodeContractMetadata(encoded)
	if err != nil {
		t.Fatalf("DecodeContractMetadata: %v", err)
	}

	if vec.Fields == nil {
		t.Fatalf("vector %s: fields is absent", vec.ID)
	}
	if m.Version != vec.Fields.MetadataVersion {
		t.Fatalf("Version = %d, want fields.metadata_version %d", m.Version, vec.Fields.MetadataVersion)
	}
	if m.UpgradePolicy != vec.Fields.UpgradePolicy {
		t.Fatalf("UpgradePolicy = %d, want fields.upgrade_policy %d", m.UpgradePolicy, vec.Fields.UpgradePolicy)
	}
	if hex.EncodeToString(m.Owner[:]) != vec.Fields.OwnerHex {
		t.Fatalf("Owner = %s, want fields.owner_hex %s", hex.EncodeToString(m.Owner[:]), vec.Fields.OwnerHex)
	}

	got := m.Encode()
	if !bytes.Equal(got, encoded) {
		t.Fatalf("Encode did not reproduce encoded_hex:\n got  %x\n want %x", got, encoded)
	}
}

// testMeta2 checks CV-META-2: every rejected shape fails DecodeContractMetadata with its
// mapped sentinel.
func testMeta2(t *testing.T, vec vectorRaw) {
	t.Helper()
	for _, r := range vec.Rejected {
		want := rejectSentinel(r.RejectReason)
		if want == nil {
			t.Fatalf("unmapped reject_reason %q", r.RejectReason)
		}
		encoded := mustHexBytes(t, r.EncodedHex)
		if _, err := DecodeContractMetadata(encoded); !errors.Is(err, want) {
			t.Fatalf("%s: got %v, want %v", r.RejectReason, err, want)
		}
	}
}

// runtimeConfigHash returns the SHA3-256 of cfg's encoding.
func runtimeConfigHash(cfg RuntimeConfig) types.Hash {
	return hashOf(crypto.Hash(cfg.Encode()))
}

// runtimeConfigRejectCases is the case order of CV-RUNTIMECONFIG-2.
var runtimeConfigRejectCases = []string{
	"version_2",
	"truncated",
	"trailing_byte",
	"max_chunked_payload_above_ceiling",
	"max_execution_result_above_ceiling",
	"max_state_value_size_above_ceiling",
	"max_event_data_size_above_ceiling",
}

// runtimeConfigRejectWant returns the encoding that case c of
// CV-RUNTIMECONFIG-2 must carry: base's encoding with exactly c's
// defect.
func runtimeConfigRejectWant(t *testing.T, base RuntimeConfig, c string) []byte {
	t.Helper()
	enc := base.Encode()
	switch c {
	case "version_2":
		enc[1] = 2
		return enc
	case "truncated":
		return enc[:len(enc)-1]
	case "trailing_byte":
		return append(enc, 0x00)
	case "max_chunked_payload_above_ceiling":
		base.MaxChunkedPayload = constants.MaxRuntimeValueCeiling + 1
		return base.Encode()
	case "max_execution_result_above_ceiling":
		base.MaxExecutionResult = constants.MaxRuntimeValueCeiling + 1
		return base.Encode()
	case "max_state_value_size_above_ceiling":
		base.MaxStateValueSize = constants.MaxRuntimeValueCeiling + 1
		return base.Encode()
	case "max_event_data_size_above_ceiling":
		base.MaxEventDataSize = constants.MaxRuntimeValueCeiling + 1
		return base.Encode()
	}
	t.Fatalf("unknown CV-RUNTIMECONFIG-2 case %q", c)
	return nil
}

// testRuntimeConfigAccept checks CV-RUNTIMECONFIG-1: each entry's
// encoded_hex is Settlement's encoding of the named header entry,
// decodes back to it, and hashes to runtime_config_hash_hex.
func testRuntimeConfigAccept(t *testing.T, vec vectorRaw, vf vectorFile) {
	t.Helper()
	if len(vec.Configs) != 2 {
		t.Fatalf("%s: %d configs, want 2", vec.ID, len(vec.Configs))
	}
	for _, entry := range vec.Configs {
		cfg := namedConfig(t, vf, entry.RuntimeConfig)
		want := encodeRuntimeConfig(cfg)
		if got := mustHexBytes(t, entry.EncodedHex); !bytes.Equal(got, want) {
			t.Fatalf("%s: encoded_hex %x, want Settlement's %x", entry.RuntimeConfig, got, want)
		}
		if !bytes.Equal(cfg.Encode(), want) {
			t.Fatalf("%s: Encode differs from Settlement's encoding", entry.RuntimeConfig)
		}
		got, err := DecodeRuntimeConfig(want)
		if err != nil || got != cfg {
			t.Fatalf("%s: DecodeRuntimeConfig = %+v, %v; want %+v", entry.RuntimeConfig, got, err, cfg)
		}
		hash := runtimeConfigHash(cfg)
		if entry.RuntimeConfigHashHex != hex.EncodeToString(hash[:]) {
			t.Fatalf("%s: runtime_config_hash_hex %s, want %x", entry.RuntimeConfig, entry.RuntimeConfigHashHex, hash)
		}
	}
}

// testRuntimeConfigReject checks CV-RUNTIMECONFIG-2: each rejected
// encoding is base's with exactly its named defect, and
// DecodeRuntimeConfig fails with its reject_reason.
func testRuntimeConfigReject(t *testing.T, vec vectorRaw, base RuntimeConfig) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	if len(vec.Rejected) != len(runtimeConfigRejectCases) {
		t.Fatalf("%s: %d rejected entries, want %d", vec.ID, len(vec.Rejected), len(runtimeConfigRejectCases))
	}
	for i, rej := range vec.Rejected {
		if rej.Case != runtimeConfigRejectCases[i] {
			t.Fatalf("rejected[%d]: case %q, want %q", i, rej.Case, runtimeConfigRejectCases[i])
		}
		want := runtimeConfigRejectWant(t, base, rej.Case)
		if got := mustHexBytes(t, rej.EncodedHex); !bytes.Equal(got, want) {
			t.Fatalf("%s: encoded_hex %x, want %x", rej.Case, got, want)
		}
		sentinel := rejectSentinel(rej.RejectReason)
		if sentinel == nil {
			t.Fatalf("%s: unmapped reject_reason %q", rej.Case, rej.RejectReason)
		}
		if _, err := DecodeRuntimeConfig(want); !errors.Is(err, sentinel) {
			t.Fatalf("%s: got %v, want %v", rej.Case, err, sentinel)
		}
	}
}

// leavesFromMap parses a pre_state_leaves object (derived-path hex -> value hex, "" ==
// present-empty) into parallel path/value slices.
func leavesFromMap(t *testing.T, m map[string]string) ([]trie.Path, [][]byte) {
	t.Helper()
	paths := make([]trie.Path, 0, len(m))
	values := make([][]byte, 0, len(m))
	for pathHex, valueHex := range m {
		var p trie.Path
		copy(p[:], mustHexBytes(t, pathHex))
		paths = append(paths, p)
		if valueHex == "" {
			values = append(values, []byte{})
		} else {
			values = append(values, mustHexBytes(t, valueHex))
		}
	}
	return paths, values
}

// leavesMapFromSlices builds a hex-keyed map from parallel path/value slices, for feeding
// checkWitnesses' presence lookup.
func leavesMapFromSlices(paths []trie.Path, values [][]byte) map[string]string {
	m := make(map[string]string, len(paths))
	for i, p := range paths {
		m[hex.EncodeToString(p[:])] = hex.EncodeToString(values[i])
	}
	return m
}

// replayStateDiff applies diff onto the leaf set given by paths/values
// (nil deletes, any other value sets), returning the resulting
// parallel slices.
func replayStateDiff(paths []trie.Path, values [][]byte, diff []StateDiffEntry) ([]trie.Path, [][]byte) {
	leaves := make(map[trie.Path][]byte, len(paths)+len(diff))
	for i, p := range paths {
		leaves[p] = values[i]
	}
	for _, e := range diff {
		if e.Value == nil {
			delete(leaves, e.Key)
			continue
		}
		leaves[e.Key] = e.Value
	}
	outPaths := make([]trie.Path, 0, len(leaves))
	outValues := make([][]byte, 0, len(leaves))
	for p, v := range leaves {
		outPaths = append(outPaths, p)
		outValues = append(outValues, v)
	}
	return outPaths, outValues
}

// checkWitnesses proves every observed key in order against the given leaf set (the same
// call Store.Prove makes), asserting the proof matches the corresponding WitnessEntry decoded
// from the bundle and that presence matches membership in presentLeaves. For an absent key,
// it additionally asserts VerifyAbsenceByPath accepts the proof against preStateRoot. Each
// entry's form must equal the record's witness_forms, form 0 exactly for an absent key, and
// the entry must carry the value (form 1) or the value's length and hash (form 2).
func checkWitnesses(t *testing.T, label string, observedKeys []string, forms []int, witnesses []WitnessEntry,
	paths []trie.Path, values [][]byte, preStateRoot types.Hash, presentLeaves map[string]string) {
	t.Helper()

	if len(observedKeys) != len(witnesses) {
		t.Fatalf("%s: observed_keys has %d entries, witnesses has %d", label, len(observedKeys), len(witnesses))
	}
	if len(forms) != len(witnesses) {
		t.Fatalf("%s: witness_forms has %d entries, witnesses has %d", label, len(forms), len(witnesses))
	}

	for i, keyHex := range observedKeys {
		var key trie.Path
		copy(key[:], mustHexBytes(t, keyHex))

		if witnesses[i].DerivedKey != key {
			t.Fatalf("%s: witness %d key mismatch: got %x, want %x", label, i, witnesses[i].DerivedKey, key)
		}

		present, value, proof, err := trie.ProveByPath(paths, values, key)
		if err != nil {
			t.Fatalf("%s: ProveByPath(%s): %v", label, keyHex, err)
		}
		if !bytes.Equal(proof, witnesses[i].Proof) {
			t.Fatalf("%s: witness %d proof mismatch:\n got  %x\n want %x", label, i, witnesses[i].Proof, proof)
		}

		_, wantPresent := presentLeaves[keyHex]
		if present != wantPresent {
			t.Fatalf("%s: witness %d present = %v, want %v", label, i, present, wantPresent)
		}
		if int(witnesses[i].Form) != forms[i] {
			t.Fatalf("%s: witness %d form = %d, want %d", label, i, witnesses[i].Form, forms[i])
		}
		w := witnesses[i]
		switch {
		case !present:
			if w.Form != WitnessAbsent || w.Value != nil || w.ValueLen != 0 || w.ValueHash != (types.Hash{}) {
				t.Fatalf("%s: witness %d is absent but carries form %d, value %x, length %d", label, i, w.Form, w.Value, w.ValueLen)
			}
		case w.Form == WitnessValue:
			if !bytes.Equal(w.Value, value) || w.Value == nil {
				t.Fatalf("%s: witness %d value mismatch: got %x, want %x", label, i, w.Value, value)
			}
		case w.Form == WitnessLengthAndHash:
			if w.Value != nil || w.ValueLen != uint32(len(value)) || w.ValueHash != types.NewHash(value) {
				t.Fatalf("%s: witness %d length and hash mismatch: got %d, %x, value %x", label, i, w.ValueLen, w.ValueHash, w.Value)
			}
		default:
			t.Fatalf("%s: witness %d of a present key has form %d", label, i, w.Form)
		}

		if !present {
			ok, err := trie.VerifyAbsenceByPath(preStateRoot, key, proof)
			if err != nil || !ok {
				t.Fatalf("%s: VerifyAbsenceByPath(%s) = %v, %v; want (true, nil)", label, keyHex, ok, err)
			}
		}
	}
}

// publicOutputsHash reads a 32-byte hash field, failing on any other
// length.
func publicOutputsHash(t *testing.T, name, s string) types.Hash {
	t.Helper()
	b := mustHexBytes(t, s)
	if len(b) != types.HashSize {
		t.Fatalf("%s has %d bytes, want %d", name, len(b), types.HashSize)
	}
	var h types.Hash
	copy(h[:], b)
	return h
}

// publicOutputsOf returns the PublicOutputs the vector fields describe.
func publicOutputsOf(t *testing.T, f fieldsRaw) PublicOutputs {
	t.Helper()
	submitter := mustHexBytes(t, f.SubmitterHex)
	if len(submitter) != types.AddressSize {
		t.Fatalf("submitter_hex has %d bytes, want %d", len(submitter), types.AddressSize)
	}
	var addr types.Address
	copy(addr[:], submitter)
	return PublicOutputs{
		DomainID:             f.DomainID,
		BatchID:              f.BatchID,
		FirstInputSeq:        f.FirstInputSeq,
		LastInputSeq:         f.LastInputSeq,
		PreStateRoot:         publicOutputsHash(t, "pre_state_root_hex", f.PreStateRootHex),
		PostStateRoot:        publicOutputsHash(t, "post_state_root_hex", f.PostStateRootHex),
		InputChainValueAfter: publicOutputsHash(t, "input_chain_value_after_hex", f.InputChainValueAfterHex),
		OutboxRoot:           publicOutputsHash(t, "outbox_root_hex", f.OutboxRootHex),
		ReceiptRoot:          publicOutputsHash(t, "receipt_root_hex", f.ReceiptRootHex),
		Submitter:            addr,
		FeeTotal:             parseU256(t, f.FeeTotal),
		AssetFlowSummary:     assetFlowSummaryOf(t, f.AssetFlowSummary),
	}
}

// publicOutputsAcceptWant returns the encoding of the vector fields and
// its committed values digest.
func publicOutputsAcceptWant(t *testing.T, f fieldsRaw) ([]byte, [32]byte) {
	t.Helper()
	encoded, err := publicOutputsOf(t, f).Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	return encoded, CommittedValuesDigest(encoded)
}

// publicOutputsRejectCases is the case order of CV-PUBLICOUTPUTS-5.
var publicOutputsRejectCases = []string{
	"version_2",
	"version_2_short",
	"truncated",
	"trailing_byte",
	"not_sorted",
	"duplicate_key",
	"empty_asset_flow_entry",
	"limit_exceeded",
}

// publicOutputsSummaryCountOffset is the offset of a PublicOutputs
// asset flow summary count, after fee_total.
const publicOutputsSummaryCountOffset = 242

// publicOutputsRejectWant returns the encoding that case c of
// CV-PUBLICOUTPUTS-5 must carry: base with exactly c's defect. The
// four summary cases replace base's zero summary count with the count
// and raw entries of the same-named case of flow (CV-ASSETFLOW-2),
// returned as summary; the other cases return a nil summary.
func publicOutputsRejectWant(t *testing.T, base []byte, c string, flow vectorRaw) ([]byte, []assetFlowEntryRaw) {
	t.Helper()
	enc := append([]byte{}, base...)
	switch c {
	case "version_2":
		if !bytes.Equal(enc[:2], []byte{0x00, 0x01}) {
			t.Fatalf("bytes 0-1 are %x, want 0001", enc[:2])
		}
		enc[1] = 2
		return enc, nil
	case "version_2_short":
		return []byte{0x00, 0x02}, nil
	case "truncated":
		return enc[:len(enc)-1], nil
	case "trailing_byte":
		return append(enc, 0x00), nil
	case "not_sorted", "duplicate_key", "empty_asset_flow_entry", "limit_exceeded":
		tail := len(enc) - 4
		if tail != publicOutputsSummaryCountOffset || !bytes.Equal(enc[tail:], make([]byte, 4)) {
			t.Fatalf("base: last 4 bytes at offset %d are %x, want a zero summary count at offset %d", tail, enc[tail:], publicOutputsSummaryCountOffset)
		}
		for _, rej := range flow.Rejected {
			if rej.Case != c {
				continue
			}
			raw := &writer{}
			raw.u32(uint32(len(rej.AssetFlowSummary)))
			for _, e := range rej.AssetFlowSummary {
				a := mustAssetID(t, e.AssetIDHex)
				raw.raw(a[:])
				raw.u256(parseU256(t, e.DepositCredit))
				raw.u256(parseU256(t, e.WithdrawalDebit))
			}
			return append(enc[:tail], raw.buf...), rej.AssetFlowSummary
		}
		t.Fatalf("%s has no case %q", flow.ID, c)
	}
	t.Fatalf("unknown CV-PUBLICOUTPUTS-5 case %q", c)
	return nil, nil
}

// checkPublicOutputsLayout reads each field of encoded at its offset
// and compares it with the source field f. It uses neither Encode nor
// DecodePublicOutputs.
func checkPublicOutputsLayout(t *testing.T, encoded []byte, f fieldsRaw) {
	t.Helper()
	want := publicOutputsOf(t, f)
	n := len(want.AssetFlowSummary)
	if len(encoded) != 246+96*n {
		t.Fatalf("encoded length %d, want %d for %d summary entries", len(encoded), 246+96*n, n)
	}
	if got := binary.BigEndian.Uint16(encoded[0:]); got != 1 {
		t.Fatalf("version %d, want 1", got)
	}
	if got := binary.BigEndian.Uint32(encoded[2:]); got != want.DomainID {
		t.Fatalf("domain_id %d, want %d", got, want.DomainID)
	}
	for _, u := range []struct {
		name   string
		offset int
		want   uint64
	}{
		{"batch_id", 6, want.BatchID},
		{"first_input_seq", 14, want.FirstInputSeq},
		{"last_input_seq", 22, want.LastInputSeq},
	} {
		if got := binary.BigEndian.Uint64(encoded[u.offset:]); got != u.want {
			t.Fatalf("%s %d, want %d", u.name, got, u.want)
		}
	}
	for _, b := range []struct {
		name   string
		offset int
		want   []byte
	}{
		{"pre_state_root", 30, want.PreStateRoot[:]},
		{"post_state_root", 62, want.PostStateRoot[:]},
		{"input_chain_value_after", 94, want.InputChainValueAfter[:]},
		{"outbox_root", 126, want.OutboxRoot[:]},
		{"receipt_root", 158, want.ReceiptRoot[:]},
		{"submitter", 190, want.Submitter[:]},
		{"fee_total", 210, want.FeeTotal[:]},
	} {
		if got := encoded[b.offset : b.offset+len(b.want)]; !bytes.Equal(got, b.want) {
			t.Fatalf("%s at offset %d is %x, want %x", b.name, b.offset, got, b.want)
		}
	}
	if got := binary.BigEndian.Uint32(encoded[242:]); got != uint32(n) {
		t.Fatalf("entry count %d, want %d", got, n)
	}
	for i, e := range want.AssetFlowSummary {
		o := 246 + 96*i
		if !bytes.Equal(encoded[o:o+32], e.Asset[:]) ||
			!bytes.Equal(encoded[o+32:o+64], e.DepositCredit[:]) ||
			!bytes.Equal(encoded[o+64:o+96], e.WithdrawalDebit[:]) {
			t.Fatalf("entry %d at offset %d is %x, want %x%x%x", i, o, encoded[o:o+96], e.Asset[:], e.DepositCredit[:], e.WithdrawalDebit[:])
		}
	}
}

// testPublicOutputsAccept checks an accepting PublicOutputs vector:
// encoded_hex and committed_values_digest_hex follow from the fields,
// the layout and the digest hold independently of the codec, and
// decoding and re-encoding reproduce the bytes.
func testPublicOutputsAccept(t *testing.T, vec vectorRaw) {
	t.Helper()
	if vec.Structure != "PublicOutputs" || vec.Expect != "accept" || vec.Fields == nil {
		t.Fatalf("vector %s: want an accept PublicOutputs vector with fields", vec.ID)
	}
	wantEncoded, wantDigest := publicOutputsAcceptWant(t, *vec.Fields)
	encoded := mustHexBytes(t, vec.EncodedHex)
	if !bytes.Equal(encoded, wantEncoded) {
		t.Fatalf("encoded_hex %x, want %x", encoded, wantEncoded)
	}
	if vec.CommittedValuesDigestHex != hex.EncodeToString(wantDigest[:]) {
		t.Fatalf("committed_values_digest_hex %s, want %x", vec.CommittedValuesDigestHex, wantDigest)
	}

	checkPublicOutputsLayout(t, encoded, *vec.Fields)

	sum := sha256.Sum256(encoded)
	sum[0] &= 0x1f
	if vec.CommittedValuesDigestHex != hex.EncodeToString(sum[:]) {
		t.Fatalf("committed_values_digest_hex %s, want masked SHA-256 %x", vec.CommittedValuesDigestHex, sum)
	}

	got, err := DecodePublicOutputs(encoded)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if re, err := got.Encode(); err != nil || !bytes.Equal(re, encoded) {
		t.Fatalf("Encode of the decoded value = %x, %v; want encoded_hex", re, err)
	}
	want := publicOutputsOf(t, *vec.Fields)
	if !equalSummary(got.AssetFlowSummary, want.AssetFlowSummary) {
		t.Fatalf("decoded summary %+v, want %+v", got.AssetFlowSummary, want.AssetFlowSummary)
	}
	got.AssetFlowSummary, want.AssetFlowSummary = nil, nil
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded %+v, want %+v", got, want)
	}
}

// testPublicOutputsEntries checks that vec carries exactly n summary
// entries.
func testPublicOutputsEntries(t *testing.T, vec vectorRaw, n int) {
	t.Helper()
	if got := len(vec.Fields.AssetFlowSummary); got != n {
		t.Fatalf("%s: %d summary entries, want %d", vec.ID, got, n)
	}
}

// testPublicOutputsCommit checks CV-PUBLICOUTPUTS-1: no summary entry,
// five pairwise distinct hash fields, and the fields CV-COMMIT-1's
// commitment shares with it.
func testPublicOutputsCommit(t *testing.T, vec vectorRaw, commit BatchCommitment) {
	t.Helper()
	testPublicOutputsEntries(t, vec, 0)
	p := publicOutputsOf(t, *vec.Fields)
	hashes := []types.Hash{p.PreStateRoot, p.PostStateRoot, p.InputChainValueAfter, p.OutboxRoot, p.ReceiptRoot}
	for i := range hashes {
		for j := i + 1; j < len(hashes); j++ {
			if hashes[i] == hashes[j] {
				t.Fatalf("hash fields %d and %d are equal (%x)", i, j, hashes[i])
			}
		}
	}
	for _, c := range []struct {
		name      string
		got, want any
	}{
		{"DomainID", p.DomainID, commit.DomainID},
		{"BatchID", p.BatchID, commit.BatchID},
		{"FirstInputSeq", p.FirstInputSeq, commit.FirstInputSeq},
		{"LastInputSeq", p.LastInputSeq, commit.LastInputSeq},
		{"PreStateRoot", p.PreStateRoot, commit.PreStateRoot},
		{"PostStateRoot", p.PostStateRoot, commit.PostStateRoot},
		{"OutboxRoot", p.OutboxRoot, commit.OutboxRoot},
		{"ReceiptRoot", p.ReceiptRoot, commit.ReceiptRoot},
		{"FeeTotal", p.FeeTotal, commit.FeeTotal},
		{"Submitter", p.Submitter, commit.ExecutorID},
	} {
		if c.got != c.want {
			t.Fatalf("%s %v, want CV-COMMIT-1's %v", c.name, c.got, c.want)
		}
	}
}

// testPublicOutputsLargest checks CV-PUBLICOUTPUTS-3: 16 entries, 1782
// bytes, every integer at its maximum and every root and the submitter
// all 0xff.
func testPublicOutputsLargest(t *testing.T, vec vectorRaw) {
	t.Helper()
	testPublicOutputsEntries(t, vec, MaxAssetsPerBatch)
	if got := len(mustHexBytes(t, vec.EncodedHex)); got != 1782 {
		t.Fatalf("encoded length %d, want 1782", got)
	}
	p := publicOutputsOf(t, *vec.Fields)
	max256 := parseU256(t, "115792089237316195423570985008687907853269984665640564039457584007913129639935")
	if p.DomainID != math.MaxUint32 || p.BatchID != math.MaxUint64 || p.FirstInputSeq != math.MaxUint64 || p.LastInputSeq != math.MaxUint64 {
		t.Fatalf("integers %d %d %d %d, want the maxima", p.DomainID, p.BatchID, p.FirstInputSeq, p.LastInputSeq)
	}
	ff := bytes.Repeat([]byte{0xff}, 32)
	for name, h := range map[string][]byte{
		"pre_state_root": p.PreStateRoot[:], "post_state_root": p.PostStateRoot[:],
		"input_chain_value_after": p.InputChainValueAfter[:], "outbox_root": p.OutboxRoot[:],
		"receipt_root": p.ReceiptRoot[:], "submitter": p.Submitter[:],
	} {
		if !bytes.Equal(h, ff[:len(h)]) {
			t.Fatalf("%s is %x, want all 0xff", name, h)
		}
	}
	if p.FeeTotal != max256 {
		t.Fatalf("fee_total %x, want 2^256 - 1", p.FeeTotal)
	}
	for i, e := range p.AssetFlowSummary {
		if e.DepositCredit != max256 || e.WithdrawalDebit != max256 {
			t.Fatalf("entry %d amounts %x %x, want 2^256 - 1", i, e.DepositCredit, e.WithdrawalDebit)
		}
	}
}

// testPublicOutputsSubmitter checks CV-PUBLICOUTPUTS-4: other is the
// same PublicOutputs with another submitter, so the encodings differ
// only in the submitter bytes and the digests differ.
func testPublicOutputsSubmitter(t *testing.T, vec, other vectorRaw) {
	t.Helper()
	a, b := *vec.Fields, *other.Fields
	if a.SubmitterHex == b.SubmitterHex {
		t.Fatalf("submitter_hex is %s in both vectors", a.SubmitterHex)
	}
	a.SubmitterHex = b.SubmitterHex
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("fields differ beyond submitter_hex: %+v and %+v", *vec.Fields, b)
	}
	x, y := mustHexBytes(t, vec.EncodedHex), mustHexBytes(t, other.EncodedHex)
	if len(x) != len(y) {
		t.Fatalf("encoded lengths %d and %d differ", len(x), len(y))
	}
	for i := range x {
		if x[i] != y[i] && (i < 190 || i >= 210) {
			t.Fatalf("encodings differ at byte %d, outside the submitter bytes 190 to 209", i)
		}
	}
	if vec.CommittedValuesDigestHex == other.CommittedValuesDigestHex {
		t.Fatalf("committed_values_digest_hex is %s in both vectors", vec.CommittedValuesDigestHex)
	}
}

// testPublicOutputsReject checks CV-PUBLICOUTPUTS-5: each rejected
// encoding is CV-PUBLICOUTPUTS-1's with exactly its named defect, and
// DecodePublicOutputs fails with its reject_reason.
func testPublicOutputsReject(t *testing.T, vec vectorRaw, vf vectorFile) {
	t.Helper()
	if vec.Expect != "reject" {
		t.Fatalf("vector %s: expect field is %q, want reject", vec.ID, vec.Expect)
	}
	if len(vec.Rejected) != len(publicOutputsRejectCases) {
		t.Fatalf("%s: %d rejected entries, want %d", vec.ID, len(vec.Rejected), len(publicOutputsRejectCases))
	}
	base, _ := publicOutputsAcceptWant(t, *vectorByID(t, vf, "CV-PUBLICOUTPUTS-1").Fields)
	flow := vectorByID(t, vf, "CV-ASSETFLOW-2")
	for i, rej := range vec.Rejected {
		if rej.Case != publicOutputsRejectCases[i] {
			t.Fatalf("rejected[%d]: case %q, want %q", i, rej.Case, publicOutputsRejectCases[i])
		}
		want, summary := publicOutputsRejectWant(t, base, rej.Case, flow)
		if got := mustHexBytes(t, rej.EncodedHex); !bytes.Equal(got, want) {
			t.Fatalf("%s: encoded_hex %x, want %x", rej.Case, got, want)
		}
		if len(rej.AssetFlowSummary) != len(summary) || (len(summary) > 0 && !reflect.DeepEqual(rej.AssetFlowSummary, summary)) {
			t.Fatalf("%s: asset_flow_summary %+v, want %+v", rej.Case, rej.AssetFlowSummary, summary)
		}
		sentinel := rejectSentinel(rej.RejectReason)
		if sentinel == nil {
			t.Fatalf("%s: unmapped reject_reason %q", rej.Case, rej.RejectReason)
		}
		if _, err := DecodePublicOutputs(want); !errors.Is(err, sentinel) {
			t.Fatalf("%s: got %v, want %v", rej.Case, err, sentinel)
		}
	}
}

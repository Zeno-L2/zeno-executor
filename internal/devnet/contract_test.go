//go:build devnet

package devnet

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/state"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/zenoexec"
)

// deployAttempts is the most chunked deploys the contract phase sends
// before it fails: each attempt whose last chunk and finalize reach
// Settlement in different momenta is deployed again with another
// module.
const deployAttempts = 3

var (
	counterKey     = []byte("counter")
	counterValue   = []byte{0x00, 0x00, 0x00, 0x2a}
	deployMetadata = codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyImmutable}.Encode()

	// The reserved local keys of a contract.
	codeHashKey       = []byte{0x00, 0x01}
	sourceCodeHashKey = []byte{0x00, 0x02}
	upgradePolicyKey  = []byte{0x00, 0x03}
	ownerKey          = []byte{0x00, 0x04}
	quotaKey          = []byte{0x00, 0x05}
)

// Offsets of the counter module's memory: the effects blob, and a
// filler that makes the deploy payload span two chunks.
const (
	blobOffset   = 1024
	fillerOffset = 4096
	fillerSize   = 16384
	// frameInputIndexOffset is where the input frame holds input_index;
	// the blob's global input index is its bytes 2 to 9.
	frameInputIndexOffset = 178
)

func appendU32(b []byte, v uint32) []byte {
	for {
		c := byte(v & 0x7f)
		v >>= 7
		if v == 0 {
			return append(b, c)
		}
		b = append(b, c|0x80)
	}
}

func appendS64(b []byte, v int64) []byte {
	for {
		c := byte(v & 0x7f)
		v >>= 7
		if (v == 0 && c&0x40 == 0) || (v == -1 && c&0x40 != 0) {
			return append(b, c)
		}
		b = append(b, c|0x80)
	}
}

func wasmSection(id byte, body []byte) []byte {
	return append(append([]byte{id}, appendU32(nil, uint32(len(body)))...), body...)
}

func wasmName(b []byte, name string) []byte {
	return append(appendU32(b, uint32(len(name))), name...)
}

// counterModule returns a one-page WASM module with no imports whose
// run copies the input frame's input_index into a static effects blob
// and returns it. The blob writes local key counterKey. A 16 KiB data
// segment holds nonce in its first 8 bytes, so modules of different
// nonces differ and the deploy payload spans two chunks.
func counterModule(nonce uint64) []byte {
	blob, err := codec.ContractEffects{
		Version:   codec.ExecutionResultVersion,
		StateDiff: []codec.LocalStateDiffEntry{{LocalKey: counterKey, Value: counterValue}},
	}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		panic(fmt.Sprintf("encode the counter effects: %v", err))
	}

	// i32.const dst; i32.const src; i64.load; i64.store copies the
	// frame's input_index into the blob, then run returns
	// (blobOffset << 32) | len(blob).
	body := []byte{0x00, 0x41}
	body = appendS64(body, blobOffset+2)
	body = append(body, 0x41)
	body = appendS64(body, frameInputIndexOffset)
	body = append(body, 0x29, 0x00, 0x00, 0x37, 0x00, 0x00, 0x42)
	body = appendS64(body, int64(blobOffset)<<32|int64(len(blob)))
	body = append(body, 0x0B)

	filler := make([]byte, fillerSize)
	binary.BigEndian.PutUint64(filler, nonce)

	out := []byte{0x00, 'a', 's', 'm', 0x01, 0x00, 0x00, 0x00}
	out = append(out, wasmSection(1, []byte{0x01, 0x60, 0x02, 0x7F, 0x7F, 0x01, 0x7E})...)
	out = append(out, wasmSection(3, []byte{0x01, 0x00})...)
	out = append(out, wasmSection(5, []byte{0x01, 0x00, 0x01})...)
	exports := wasmName([]byte{0x02}, "memory")
	exports = append(exports, 0x02, 0x00)
	exports = wasmName(exports, "run")
	exports = append(exports, 0x00, 0x00)
	out = append(out, wasmSection(7, exports)...)
	code := appendU32([]byte{0x01}, uint32(len(body)))
	out = append(out, wasmSection(10, append(code, body...))...)
	data := []byte{0x02}
	for _, seg := range []struct {
		offset int64
		bytes  []byte
	}{{blobOffset, blob}, {fillerOffset, filler}} {
		data = append(data, 0x00, 0x41)
		data = appendS64(data, seg.offset)
		data = append(data, 0x0B)
		data = appendU32(data, uint32(len(seg.bytes)))
		data = append(data, seg.bytes...)
	}
	return append(out, wasmSection(11, data)...)
}

// deployPayload is the WASM_DEPLOYER call that deploys module with
// deployMetadata.
func deployPayload(module []byte) []byte {
	return codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: deployMetadata, Bytecode: module}.Encode()
}

// sha3Hash is the SHA3-256 of the concatenated parts.
func sha3Hash(parts ...[]byte) types.Hash {
	return types.BytesToHashPanic(crypto.Hash(parts...))
}

// contractIDOf derives the id of the contract deployer deploys at
// globalInputIndex: SHA3-256(deployer(20) ‖ globalInputIndex(8, BE) ‖
// SHA3-256("ZENON_WASM_L2:" ‖ networkName)).
func contractIDOf(deployer types.Address, globalInputIndex uint64, networkName string) types.Hash {
	var idx [8]byte
	binary.BigEndian.PutUint64(idx[:], globalInputIndex)
	chain := sha3Hash([]byte("ZENON_WASM_L2:"), []byte(networkName))
	return sha3Hash(deployer[:], idx[:], chain[:])
}

// contractPath is the state path of a contract's local key:
// SHA3-256(contractID ‖ localKey).
func contractPath(contractID types.Hash, localKey []byte) types.Hash {
	return sha3Hash(contractID[:], localKey)
}

// proofView is one entry of zeno_getProof or of zeno_read's proofs.
type proofView struct {
	Path    string  `json:"path"`
	Present bool    `json:"present"`
	Value   *string `json:"value"`
	Proof   string  `json:"proof"`
}

// checkProof verifies p against root.
func checkProof(root types.Hash, p proofView) error {
	raw, err := hex.DecodeString(p.Path)
	if err != nil || len(raw) != len(types.Hash{}) {
		return fmt.Errorf("proof path %q is not 32 bytes of hex", p.Path)
	}
	path := trie.Path(types.BytesToHashPanic(raw))
	proof, err := hex.DecodeString(p.Proof)
	if err != nil {
		return fmt.Errorf("proof of path %s is not hex: %w", p.Path, err)
	}
	var ok bool
	if p.Present {
		if p.Value == nil {
			return fmt.Errorf("path %s is present without a value", p.Path)
		}
		value, err := hex.DecodeString(*p.Value)
		if err != nil {
			return fmt.Errorf("value of path %s is not hex: %w", p.Path, err)
		}
		ok, err = trie.VerifyProofByPath(root, path, value, proof)
		if err != nil {
			return fmt.Errorf("inclusion proof of path %s: %w", p.Path, err)
		}
	} else {
		if p.Value != nil {
			return fmt.Errorf("path %s is absent with value %q", p.Path, *p.Value)
		}
		ok, err = trie.VerifyAbsenceByPath(root, path, proof)
		if err != nil {
			return fmt.Errorf("absence proof of path %s: %w", p.Path, err)
		}
	}
	if !ok {
		return fmt.Errorf("the proof of path %s (present %v) does not verify against root %s", p.Path, p.Present, root)
	}
	return nil
}

// wantProof is a path a view's result depends on and the value the test
// derived for it (nil: the path is absent).
type wantProof struct {
	path  types.Hash
	value []byte
}

// checkReadProofs verifies every proof of a zeno_read answer against
// root and requires the answer to prove each wanted path with its
// wanted presence and value. With exact it also requires no other
// proof. An answer without proofs fails whenever wants is not empty.
func checkReadProofs(root types.Hash, proofs []proofView, wants []wantProof, exact bool) error {
	if exact && len(proofs) != len(wants) {
		return fmt.Errorf("the answer carries %d proofs, want exactly %d", len(proofs), len(wants))
	}
	for i, p := range proofs {
		if err := checkProof(root, p); err != nil {
			return fmt.Errorf("proof %d: %w", i, err)
		}
	}
	for _, w := range wants {
		var found bool
		for _, p := range proofs {
			if p.Path != w.path.String() {
				continue
			}
			found = true
			if p.Present != (w.value != nil) || (w.value != nil && (p.Value == nil || *p.Value != hex.EncodeToString(w.value))) {
				return fmt.Errorf("the proof of path %s is %+v, want value %x (present %v)", w.path, p, w.value, w.value != nil)
			}
		}
		if !found {
			return fmt.Errorf("the answer carries no proof of path %s", w.path)
		}
	}
	return nil
}

// receiptProofView is zeno_getReceiptProof's result, as far as the
// receipt check reads it.
type receiptProofView struct {
	BatchID          uint64 `json:"batchId,string"`
	GlobalInputIndex uint64 `json:"globalInputIndex,string"`
	ReceiptRoot      string `json:"receiptRoot"`
	Receipt          string `json:"receipt"`
	InclusionProof   string `json:"inclusionProof"`
}

// checkReceiptProof verifies that the receipt rp serves is under
// receiptRoot, the root Settlement committed for the batch, and that it
// is the receipt rv reports: the check does not use the root rp names.
func checkReceiptProof(receiptRoot types.Hash, rp receiptProofView, rv receiptView) error {
	if rp.ReceiptRoot != receiptRoot.String() {
		return fmt.Errorf("the receipt proof names root %s, want Settlement's %s", rp.ReceiptRoot, receiptRoot)
	}
	enc, err := hex.DecodeString(rp.Receipt)
	if err != nil {
		return fmt.Errorf("receipt is not hex: %w", err)
	}
	proof, err := hex.DecodeString(rp.InclusionProof)
	if err != nil {
		return fmt.Errorf("inclusion proof is not hex: %w", err)
	}
	if err := codec.VerifyMerkleProof(receiptRoot, enc, proof); err != nil {
		return fmt.Errorf("the receipt is not under receiptRoot %s: %w", receiptRoot, err)
	}
	rc, err := codec.DecodeReceipt(enc)
	if err != nil {
		return fmt.Errorf("decode the receipt: %w", err)
	}
	r := rv.Receipt
	if rc.InputIndex != rv.GlobalInputIndex || rc.BatchID != rv.BatchID || rc.ContractID.String() != r.ContractID ||
		rc.CodeHash.String() != r.CodeHash || rc.Status.String() != r.Status || rc.GasUsed != r.GasUsed ||
		rc.AbortCode != r.AbortCode || rc.StateDiffHash.String() != r.StateDiffHash {
		return fmt.Errorf("the committed receipt %+v differs from the served receipt %+v of global input %d in batch %d", rc, r, rv.GlobalInputIndex, rv.BatchID)
	}
	return nil
}

// simView is zeno_simulate's result.
type simView struct {
	BatchID       uint64          `json:"batchId,string"`
	PostStateRoot string          `json:"postStateRoot"`
	Verified      bool            `json:"verified"`
	Simulated     bool            `json:"simulated"`
	InputIndex    uint64          `json:"inputIndex,string"`
	Status        string          `json:"status"`
	GasUsed       uint64          `json:"gasUsed,string"`
	AbortCode     int32           `json:"abortCode"`
	ContractID    string          `json:"contractId"`
	CodeHash      string          `json:"codeHash"`
	ReturnData    string          `json:"returnData"`
	Events        json.RawMessage `json:"events"`
	Outbox        json.RawMessage `json:"outbox"`
	StateDiff     []struct {
		Path  string  `json:"path"`
		Value *string `json:"value"`
	} `json:"stateDiff"`
}

// proofResult is zeno_getProof's result.
type proofResult struct {
	BatchID       uint64      `json:"batchId,string"`
	Verified      bool        `json:"verified"`
	PostStateRoot string      `json:"postStateRoot"`
	Proofs        []proofView `json:"proofs"`
}

// readResult is zeno_read's result.
type readResult struct {
	BatchID       uint64          `json:"batchId,string"`
	Verified      bool            `json:"verified"`
	PostStateRoot string          `json:"postStateRoot"`
	View          string          `json:"view"`
	Result        json.RawMessage `json:"result"`
	Proofs        []proofView     `json:"proofs"`
}

// buyStorage sends BuyStorage of bytes for contractID into domain 1
// with its fee, waits until the input counter is count and returns the
// send hash.
func (d *devnet) buyStorage(count uint64, contractID types.Hash, bytes uint64) types.Hash {
	d.t.Helper()
	data, err := definition.ABISettlement.PackMethod(definition.SettlementBuyStorageMethodName, domainID, contractID, bytes)
	if err != nil {
		d.t.Fatalf("pack %s: %v", definition.SettlementBuyStorageMethodName, err)
	}
	fee := new(big.Int).Mul(new(big.Int).SetUint64(bytes), big.NewInt(statePrice))
	send := d.send(d.admin, types.SettlementContract, types.ZnnTokenStandard, fee, data)
	h := d.received(send)
	d.view(h, fmt.Sprintf("input counter %d", count), func(v *settlement.View) (bool, string, error) {
		n, err := v.DomainInputCounter(domainID)
		return err == nil && n == count, fmt.Sprintf("input counter %d", n), err
	})
	return send
}

// both sends one request to both gateways, requires equal response
// bytes and a result, and decodes the result into out.
func both(t *testing.T, local, remote *gatewayProc, method, params string, out any) {
	t.Helper()
	body := rpcRequest(method, params)
	lb, rb := local.post(body), remote.post(body)
	if !bytes.Equal(lb, rb) {
		t.Fatalf("%s\nlocal:  %s\nremote: %s", body, cut(lb), cut(rb))
	}
	rerr, err := decodeRPC(lb, out)
	if rerr != nil || err != nil {
		t.Fatalf("%s\nno result (error member %+v, decode error %v): %s", body, rerr, err, cut(lb))
	}
}

// stateDiffEntries converts a simulation's state diff to the entries a
// receipt's stateDiffHash commits.
func stateDiffEntries(sim simView) ([]codec.StateDiffEntry, error) {
	var out []codec.StateDiffEntry
	for _, e := range sim.StateDiff {
		raw, err := hex.DecodeString(e.Path)
		if err != nil || len(raw) != len(types.Hash{}) {
			return nil, fmt.Errorf("state diff path %q is not 32 bytes of hex", e.Path)
		}
		entry := codec.StateDiffEntry{Key: trie.Path(types.BytesToHashPanic(raw))}
		if e.Value != nil {
			v, err := hex.DecodeString(*e.Value)
			if err != nil {
				return nil, fmt.Errorf("state diff value %q is not hex: %w", *e.Value, err)
			}
			if v == nil {
				v = []byte{}
			}
			entry.Value = v
		}
		out = append(out, entry)
	}
	return out, nil
}

// contractPhase deploys a contract as a chunked input, buys it storage
// and calls it, and checks the state both gateways prove, the
// simulation of the call and the fees the inputs paid. prevBatch is the
// last batch of the phase before.
func (d *devnet) contractPhase(local, remote *gatewayProc, prevBatch uint64) {
	t := d.t
	t.Helper()
	pack := func(method string, args ...any) []byte {
		data, err := definition.ABISettlement.PackMethod(method, args...)
		if err != nil {
			t.Fatalf("pack %s: %v", method, err)
		}
		return data
	}
	zero := big.NewInt(0)
	sendTo := func(amount *big.Int, data []byte) l1Send {
		zts := types.ZeroTokenStandard
		if amount.Sign() > 0 {
			zts = types.ZnnTokenStandard
		}
		return l1Send{types.SettlementContract, zts, amount, data}
	}

	// Deploy until Settlement receives the last chunk in
	// the finalize's momentum.
	var (
		k        int
		module   []byte
		check    wasm.ModuleCheck
		payload  []byte
		finalize types.Hash
		cid      types.Hash
		g        uint64
		missed   []string
	)
	for k = 1; k <= deployAttempts; k++ {
		module = counterModule(uint64(k))
		var err error
		if check, err = wasm.CheckModule(module, deployMetadata); err != nil {
			t.Fatalf("check the module of attempt %d: %v", k, err)
		}
		payload = deployPayload(module)
		if len(payload) <= constants.MaxChunkData || len(payload) > 2*constants.MaxChunkData {
			t.Fatalf("the deploy payload is %d bytes, want %d to %d", len(payload), constants.MaxChunkData+1, 2*constants.MaxChunkData)
		}
		var chunks [][]byte
		for rest := payload; len(rest) > 0; {
			n := min(len(rest), constants.MaxChunkData)
			chunks = append(chunks, rest[:n])
			rest = rest[n:]
		}
		payloadHash := types.NewHash(payload)
		sends := []l1Send{sendTo(zero, pack(definition.SettlementChunkedInputStartMethodName,
			domainID, codec.WasmDeployer, contractGas, payloadHash, uint64(len(payload)), uint32(len(chunks))))}
		for i, c := range chunks {
			sends = append(sends, sendTo(zero, pack(definition.SettlementChunkedInputChunkMethodName,
				domainID, payloadHash, uint32(i), types.NewHash(c), c)))
		}
		fee := new(big.Int).Mul(big.NewInt(int64(len(payload))), big.NewInt(payloadPrice))
		sends = append(sends, sendTo(fee, pack(definition.SettlementChunkedInputFinalizeMethodName, domainID, payloadHash)))
		hashes := d.publishChain(d.admin, sends)
		heights := make([]uint64, len(hashes))
		for i, h := range hashes {
			heights[i] = d.received(h)
		}
		finalize = hashes[len(hashes)-1]
		lastChunk, finalizeHeight := heights[len(heights)-2], heights[len(heights)-1]
		t.Logf("phase 6: deploy attempt %d: start, chunks and finalize received at momenta %v", k, heights)

		v := d.view(finalizeHeight, fmt.Sprintf("input counter %d", 5+k), func(v *settlement.View) (bool, string, error) {
			n, err := v.DomainInputCounter(domainID)
			return err == nil && n == uint64(5+k), fmt.Sprintf("input counter %d", n), err
		})
		ord, ok, err := v.DomainInputOrdinal(domainID, uint64(4+k))
		if err != nil || !ok {
			t.Fatalf("attempt %d: input ordinal %d of domain %d at height %d: present %v, error %v (an accepted batch deletes its inputs' ordinals)", k, 4+k, domainID, v.Height, ok, err)
		}
		if ord.SourceAccountBlockHash != finalize {
			t.Fatalf("attempt %d: input ordinal %d names send %s, want the finalize %s", k, 4+k, ord.SourceAccountBlockHash, finalize)
		}
		if lastChunk == finalizeHeight {
			g = ord.GlobalInputIndex
			t.Logf("phase 6: deploy attempt %d kept: finalize %s is global input %d", k, finalize, g)
			break
		}
		missed = append(missed, fmt.Sprintf("attempt %d: %v", k, heights))
		t.Logf("phase 6: deploy attempt %d missed: last chunk received at momentum %d, finalize at %d", k, lastChunk, finalizeHeight)
	}
	if k > deployAttempts {
		t.Fatalf("no deploy attempt had Settlement receive its last chunk in its finalize's momentum; receive heights of start, chunks and finalize: %s", strings.Join(missed, "; "))
	}
	cid = contractIDOf(adminAddress, g, "devnet")

	// The deploy receipt at pending, before any other send.
	pending := d.waitReceipt(local, finalize, "pending", "SUCCESS", momenta(20))
	wantReturn := hex.EncodeToString(append(append([]byte{}, check.CodeHash[:]...), check.InstrumentedCodeHash[:]...))
	if pending.GlobalInputIndex != g || pending.SendHash != finalize.String() || pending.Receipt.ContractID != cid.String() ||
		pending.Receipt.CodeHash != check.InstrumentedCodeHash.String() || pending.ReturnData != wantReturn {
		t.Fatalf("pending deploy receipt is %+v, want global input %d, send %s, contract %s, code hash %s, return data %s",
			pending, g, finalize, cid, check.InstrumentedCodeHash, wantReturn)
	}
	t.Logf("phase 6: the deploy of contract %s is pending on LOCAL in batch %d", cid, pending.BatchID)

	// Storage, then the deploy and the purchase at latest.
	buy := d.buyStorage(uint64(6+k), cid, quotaBytes)
	var deployBatch uint64
	for _, gw := range []*gatewayProc{local, remote} {
		rv := d.waitReceipt(gw, finalize, "latest", "SUCCESS", momenta(confirmationDepth+10))
		if rv.Receipt.ContractID != cid.String() {
			t.Fatalf("%s serves the deploy for contract %s, want %s", gw.name, rv.Receipt.ContractID, cid)
		}
		deployBatch = rv.BatchID
	}
	t.Logf("phase 6: the deploy is latest on both gateways, in batch %d on REMOTE", deployBatch)
	var buyBatch, buyIndex uint64
	for _, gw := range []*gatewayProc{local, remote} {
		rv := d.waitReceipt(gw, buy, "latest", "SUCCESS", momenta(confirmationDepth+10))
		buyBatch, buyIndex = rv.BatchID, rv.GlobalInputIndex
	}
	t.Logf("phase 6: BuyStorage is latest on both gateways, in batch %d as global input %d on REMOTE", buyBatch, buyIndex)

	// The roots leave zero.
	_, e := d.acceptedEntry(buyBatch)
	_, pe := d.acceptedEntry(prevBatch)
	_, de := d.acceptedEntry(deployBatch)
	if pe.PostStateRoot != types.ZeroHash || de.PostStateRoot == types.ZeroHash {
		t.Fatalf("batch %d post-state root %s, want zero; deploy batch %d post-state root %s, want non-zero", prevBatch, pe.PostStateRoot, deployBatch, de.PostStateRoot)
	}
	t.Logf("phase 6: post-state root %s at batch %d, %s at the deploy batch %d", pe.PostStateRoot, prevBatch, de.PostStateRoot, deployBatch)

	// Simulate the call on LOCAL.
	d.waitFor("LOCAL pending and latest at the BuyStorage batch", momenta(confirmationDepth+10), func() (bool, string, error) {
		var hv headView
		if rerr := local.call("zeno_getHead", `[1]`, &hv); rerr != nil {
			return false, fmt.Sprintf("rpc error %d: %s", rerr.Code, rerr.Message), nil
		}
		ok := hv.Pending != nil && hv.Latest != nil && hv.Pending.BatchID == buyBatch && hv.Latest.BatchID == buyBatch
		return ok, fmt.Sprintf("pending %s, latest %s", batchOf(hv.Pending), batchOf(hv.Latest)), nil
	})
	var sim simView
	simParams := fmt.Sprintf(`[1,{"kind":"CallL2","sender":"%s","targetContract":"%s","plasmaLimit":"%d"},"latest"]`, adminAddress, cid, contractGas)
	if rerr := local.call("zeno_simulate", simParams, &sim); rerr != nil {
		t.Fatalf("zeno_simulate: rpc error %d: %s", rerr.Code, rerr.Message)
	}
	counterPath := contractPath(cid, counterKey)
	var diffHasCounter bool
	for _, s := range sim.StateDiff {
		if s.Path == counterPath.String() && s.Value != nil && *s.Value == hex.EncodeToString(counterValue) {
			diffHasCounter = true
		}
	}
	if sim.BatchID != buyBatch || sim.PostStateRoot != e.PostStateRoot.String() || sim.Verified || !sim.Simulated ||
		sim.InputIndex != buyIndex+1 || sim.Status != "SUCCESS" || sim.ContractID != cid.String() || !diffHasCounter {
		t.Fatalf("simulation is %+v, want batch %d at root %s, simulated and unverified, input index %d, SUCCESS, contract %s and a state diff writing %s", sim, buyBatch, e.PostStateRoot, buyIndex+1, cid, counterPath)
	}
	t.Logf("phase 6: the simulated call is input %d, status %s, gas %d", sim.InputIndex, sim.Status, sim.GasUsed)

	// The call.
	call := d.callL2(uint64(7+k), cid, contractGas)
	rc := d.waitReceipt(local, call, "latest", "SUCCESS", momenta(confirmationDepth+10))
	d.waitReceipt(remote, call, "latest", "SUCCESS", momenta(confirmationDepth+10))
	callBatch := rc.BatchID
	t.Logf("phase 6: the call is latest on both gateways in batch %d as global input %d", callBatch, rc.GlobalInputIndex)

	// The simulation equals the receipt.
	entries, err := stateDiffEntries(sim)
	if err != nil {
		t.Fatal(err)
	}
	diffHash, err := codec.StateDiffHash(entries, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("state diff hash of the simulation: %v", err)
	}
	r := rc.Receipt
	if rc.GlobalInputIndex != sim.InputIndex || r.InputIndex != sim.InputIndex || r.GasUsed != sim.GasUsed || r.AbortCode != sim.AbortCode ||
		r.ContractID != sim.ContractID || r.CodeHash != sim.CodeHash || rc.ReturnData != sim.ReturnData ||
		string(rc.Events) != "[]" || string(sim.Events) != "[]" || string(rc.Outbox) != "[]" || string(sim.Outbox) != "[]" ||
		r.StateDiffHash != diffHash.String() {
		t.Fatalf("the call's receipt %+v (return data %q, events %s, outbox %s) differs from its simulation %+v (state diff hash %s)",
			rc, rc.ReturnData, rc.Events, rc.Outbox, sim, diffHash)
	}
	t.Logf("phase 6: the receipt equals the simulation: gas %d, state diff hash %s", r.GasUsed, r.StateDiffHash)

	// The receipt is under the receiptRoot Settlement committed.
	_, ce := d.acceptedEntry(callBatch)
	var rp receiptProofView
	both(t, local, remote, "zeno_getReceiptProof", fmt.Sprintf(`["%s"]`, call), &rp)
	if rp.BatchID != callBatch || rp.GlobalInputIndex != rc.GlobalInputIndex {
		t.Fatalf("receipt proof is for input %d of batch %d, want input %d of batch %d", rp.GlobalInputIndex, rp.BatchID, rc.GlobalInputIndex, callBatch)
	}
	if err := checkReceiptProof(ce.ReceiptRoot, rp, rc); err != nil {
		t.Fatalf("receipt of the call: %v", err)
	}
	t.Logf("phase 6: the call's receipt is under receiptRoot %s of batch %d", ce.ReceiptRoot, callBatch)

	// Proofs from both gateways.
	if ce.PostStateRoot == ce.PreStateRoot {
		t.Fatalf("batch %d leaves the state root at %s", callBatch, ce.PostStateRoot)
	}
	quota := make([]byte, 16)
	binary.BigEndian.PutUint64(quota[:8], quotaBytes)
	binary.BigEndian.PutUint64(quota[8:], uint64(wasm.StateLeafOverhead+len(counterValue)))
	leaves := []struct {
		key   []byte
		value []byte // nil: absent
	}{
		{counterKey, counterValue},
		{quotaKey, quota},
		{codeHashKey, check.InstrumentedCodeHash[:]},
		{sourceCodeHashKey, check.CodeHash[:]},
		{upgradePolicyKey, []byte{codec.PolicyImmutable}},
		{ownerKey, nil},
	}
	var quoted []string
	for _, l := range leaves {
		quoted = append(quoted, fmt.Sprintf(`"%s"`, contractPath(cid, l.key)))
	}
	var pr proofResult
	both(t, local, remote, "zeno_getProof", fmt.Sprintf(`[1,[%s],"%d"]`, strings.Join(quoted, ","), callBatch), &pr)
	if pr.BatchID != callBatch || !pr.Verified || pr.PostStateRoot != ce.PostStateRoot.String() || len(pr.Proofs) != len(leaves) {
		t.Fatalf("zeno_getProof result is %+v, want batch %d, verified, root %s and %d proofs", pr, callBatch, ce.PostStateRoot, len(leaves))
	}
	for i, l := range leaves {
		p := pr.Proofs[i]
		if p.Path != contractPath(cid, l.key).String() || p.Present != (l.value != nil) ||
			(l.value != nil && (p.Value == nil || *p.Value != hex.EncodeToString(l.value))) {
			t.Fatalf("proof %d is %+v, want path %s with value %x (present %v)", i, p, contractPath(cid, l.key), l.value, l.value != nil)
		}
		if err := checkProof(ce.PostStateRoot, p); err != nil {
			t.Fatalf("proof %d: %v", i, err)
		}
	}
	t.Logf("phase 6: %d proofs from both gateways verify against root %s of batch %d", len(leaves), ce.PostStateRoot, callBatch)

	// Views.
	read := func(view, params string, wants []wantProof, exact bool) readResult {
		var rr readResult
		both(t, local, remote, "zeno_read", fmt.Sprintf(`[1,%q,%s,"%d"]`, view, params, callBatch), &rr)
		if rr.BatchID != callBatch || !rr.Verified || rr.PostStateRoot != ce.PostStateRoot.String() || rr.View != view {
			t.Fatalf("zeno_read %s result is %+v, want batch %d, verified, root %s", view, rr, callBatch, ce.PostStateRoot)
		}
		if err := checkReadProofs(ce.PostStateRoot, rr.Proofs, wants, exact); err != nil {
			t.Fatalf("zeno_read %s: %v", view, err)
		}
		return rr
	}
	var contract struct {
		CodeHash       string  `json:"codeHash"`
		SourceCodeHash string  `json:"sourceCodeHash"`
		UpgradePolicy  string  `json:"upgradePolicy"`
		OwnerCaller    *string `json:"ownerCaller"`
		Quota          struct {
			Purchased uint64 `json:"purchased,string"`
			Used      uint64 `json:"used,string"`
		} `json:"quota"`
	}
	var contractWants []wantProof
	for _, l := range leaves {
		if l.key != nil && !bytes.Equal(l.key, counterKey) {
			contractWants = append(contractWants, wantProof{contractPath(cid, l.key), l.value})
		}
	}
	rr := read("contract", fmt.Sprintf(`{"contractId":"%s"}`, cid), contractWants, false)
	if err := json.Unmarshal(rr.Result, &contract); err != nil {
		t.Fatalf("decode the contract view %s: %v", rr.Result, err)
	}
	if contract.CodeHash != check.InstrumentedCodeHash.String() || contract.SourceCodeHash != check.CodeHash.String() ||
		contract.UpgradePolicy != "IMMUTABLE" || contract.OwnerCaller != nil ||
		contract.Quota.Purchased != quotaBytes || contract.Quota.Used != uint64(wasm.StateLeafOverhead+len(counterValue)) {
		t.Fatalf("contract view is %s, want code hash %s, source code hash %s, IMMUTABLE, no owner and quota %d used %d",
			rr.Result, check.InstrumentedCodeHash, check.CodeHash, quotaBytes, wasm.StateLeafOverhead+len(counterValue))
	}
	var storage struct {
		Present bool    `json:"present"`
		Value   *string `json:"value"`
	}
	rr = read("storage", fmt.Sprintf(`{"contractId":"%s","key":"%s"}`, cid, hex.EncodeToString(counterKey)),
		[]wantProof{{counterPath, counterValue}}, true)
	if err := json.Unmarshal(rr.Result, &storage); err != nil {
		t.Fatalf("decode the storage view %s: %v", rr.Result, err)
	}
	if !storage.Present || storage.Value == nil || *storage.Value != hex.EncodeToString(counterValue) {
		t.Fatalf("storage view is %s, want present with value %x", rr.Result, counterValue)
	}
	var served struct {
		Module string `json:"module"`
	}
	rr = read("module", fmt.Sprintf(`{"sourceCodeHash":"%s"}`, check.CodeHash), nil, false)
	if err := json.Unmarshal(rr.Result, &served); err != nil {
		t.Fatalf("decode the module view: %v", err)
	}
	if served.Module != hex.EncodeToString(module) {
		t.Fatalf("module view serves %d hex characters that differ from the %d-byte module the test built", len(served.Module), len(module))
	}
	t.Logf("phase 6: the contract, storage and module views match from both gateways")

	// Files and fees.
	for _, id := range []uint64{deployBatch, callBatch} {
		var bv batchView
		if rerr := local.call("zeno_getBatch", fmt.Sprintf(`[1,"%d"]`, id), &bv); rerr != nil {
			t.Fatalf("local zeno_getBatch %d: rpc error %d: %s", id, rerr.Code, rerr.Message)
		}
		for _, prefix := range []string{"/bundles/", "/receipts/"} {
			ls, lb := local.get(prefix + bv.DAHash)
			rs, rb := remote.get(prefix + bv.DAHash)
			if ls != http.StatusOK || rs != http.StatusOK || !bytes.Equal(lb, rb) {
				t.Fatalf("GET %s%s: local status %d, remote status %d, equal %v", prefix, bv.DAHash, ls, rs, bytes.Equal(lb, rb))
			}
		}
	}
	claimed := new(big.Int)
	for id := prevBatch + 1; id <= callBatch; id++ {
		_, entry := d.acceptedEntry(id)
		claimed.Add(claimed, entry.FeeTotal)
	}
	paid := new(big.Int).Mul(big.NewInt(int64(k*len(payload))), big.NewInt(payloadPrice))
	paid.Add(paid, new(big.Int).Mul(new(big.Int).SetUint64(quotaBytes), big.NewInt(statePrice)))
	if claimed.Cmp(paid) != 0 {
		t.Fatalf("the entries of batches %d to %d claim a fee total of %s, the inputs paid %s", prevBatch+1, callBatch, claimed, paid)
	}
	t.Logf("phase 6: both gateways serve equal files for batches %d and %d; batches %d to %d claim the %s ZNN base units of fees paid", deployBatch, callBatch, prevBatch+1, callBatch, paid)
}

// TestCounterContract checks the counter module, the contract id and
// path formulas and the proof checker without a devnet.
func TestCounterContract(t *testing.T) {
	check, err := wasm.CheckModule(counterModule(1), deployMetadata)
	if err != nil {
		t.Fatalf("CheckModule: %v", err)
	}
	if check.InitialPages != 1 {
		t.Fatalf("the module has %d initial pages, want 1", check.InitialPages)
	}
	if want := sha3Hash(counterModule(1)); check.CodeHash != want {
		t.Fatalf("code hash %s, want SHA3-256 of the module %s", check.CodeHash, want)
	}
	if n := len(deployPayload(counterModule(1))); n <= constants.MaxChunkData || n > 2*constants.MaxChunkData {
		t.Fatalf("the deploy payload is %d bytes, want %d to %d", n, constants.MaxChunkData+1, 2*constants.MaxChunkData)
	}
	m1, m2 := counterModule(1), counterModule(2)
	if bytes.Equal(m1, m2) || len(m1) != len(m2) {
		t.Fatalf("modules of nonces 1 and 2 must differ and have equal lengths: equal %v, lengths %d and %d", bytes.Equal(m1, m2), len(m1), len(m2))
	}

	s, err := zenoexec.NewSession("devnet")
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	exec := func(cmd string, out any) {
		t.Helper()
		raw, err := json.Marshal(s.Exec([]byte(cmd)))
		if err != nil {
			t.Fatalf("marshal the result of %s: %v", cmd, err)
		}
		var head struct {
			OK    bool `json:"ok"`
			Error struct {
				Kind    string `json:"kind"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			t.Fatalf("decode the result of %s: %v", raw, err)
		}
		if !head.OK {
			t.Fatalf("%.80s failed: %s: %s", cmd, head.Error.Kind, head.Error.Message)
		}
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("decode the result of %.80s: %v", cmd, err)
		}
	}
	type result struct {
		ContractID string `json:"contractId"`
		CodeHash   string `json:"codeHash"`
		Receipt    struct {
			Status     string `json:"status"`
			ContractID string `json:"contractId"`
			CodeHash   string `json:"codeHash"`
			ReturnData string `json:"returnData"`
			StateDiff  []struct {
				Path  string  `json:"path"`
				Value *string `json:"value"`
			} `json:"stateDiff"`
		} `json:"receipt"`
	}

	// A session's first input has index 1.
	cid := contractIDOf(adminAddress, 1, "devnet")
	var dep result
	exec(fmt.Sprintf(`{"op":"deploy","sender":"%s","module":"%s","metadata":"immutable"}`, adminAddress, hex.EncodeToString(counterModule(1))), &dep)
	if dep.Receipt.Status != "SUCCESS" || dep.Receipt.ContractID != cid.String() || dep.ContractID != cid.String() ||
		dep.Receipt.CodeHash != check.InstrumentedCodeHash.String() || dep.CodeHash != check.CodeHash.String() ||
		dep.Receipt.ReturnData != hex.EncodeToString(append(append([]byte{}, check.CodeHash[:]...), check.InstrumentedCodeHash[:]...)) {
		t.Fatalf("deploy result is %+v, want SUCCESS, contract %s, code hash %s and source code hash %s", dep, cid, check.InstrumentedCodeHash, check.CodeHash)
	}
	var buy result
	exec(fmt.Sprintf(`{"op":"buyStorage","sender":"%s","contractId":"%s","bytes":%d}`, adminAddress, cid, quotaBytes), &buy)
	if buy.Receipt.Status != "SUCCESS" {
		t.Fatalf("buyStorage status %s, want SUCCESS", buy.Receipt.Status)
	}
	var call result
	exec(fmt.Sprintf(`{"op":"call","sender":"%s","contractId":"%s","payload":"","plasmaLimit":%d}`, adminAddress, cid, contractGas), &call)
	if call.Receipt.Status != "SUCCESS" {
		t.Fatalf("call status %s, want SUCCESS", call.Receipt.Status)
	}
	quota := make([]byte, 16)
	binary.BigEndian.PutUint64(quota[:8], quotaBytes)
	binary.BigEndian.PutUint64(quota[8:], uint64(wasm.StateLeafOverhead+len(counterValue)))
	diff := map[string]string{}
	var entries []codec.StateDiffEntry
	for _, e := range call.Receipt.StateDiff {
		if e.Value == nil {
			t.Fatalf("the call's state diff deletes %s", e.Path)
		}
		diff[e.Path] = *e.Value
		raw, err := hex.DecodeString(e.Path)
		if err != nil || len(raw) != len(types.Hash{}) {
			t.Fatalf("state diff path %q is not 32 bytes of hex", e.Path)
		}
		v, err := hex.DecodeString(*e.Value)
		if err != nil {
			t.Fatalf("state diff value %q is not hex: %v", *e.Value, err)
		}
		entries = append(entries, codec.StateDiffEntry{Key: trie.Path(types.BytesToHashPanic(raw)), Value: v})
	}
	if diff[contractPath(cid, counterKey).String()] != hex.EncodeToString(counterValue) || diff[contractPath(cid, quotaKey).String()] != hex.EncodeToString(quota) {
		t.Fatalf("the call's state diff is %v, want %s at the counter path and %x at the quota path", diff, hex.EncodeToString(counterValue), quota)
	}
	if _, err := codec.StateDiffHash(entries, codec.Phase1RuntimeConfig()); err != nil {
		t.Fatalf("StateDiffHash of the call's state diff: %v", err)
	}

	t.Run("proof checker", func(t *testing.T) {
		store := state.OpenEmpty()
		t.Cleanup(func() { _ = store.Close() })
		p1, p2 := contractPath(cid, []byte("a")), contractPath(cid, []byte("b"))
		absent := contractPath(cid, []byte("c"))
		v1, v2 := []byte("one"), []byte("two")
		root, err := store.Apply([]domain.StateDiffEntry{{Path: trie.Path(p1), Value: v1}, {Path: trie.Path(p2), Value: v2}})
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		view := func(p types.Hash) proofView {
			present, value, proof, err := store.Prove(trie.Path(p))
			if err != nil {
				t.Fatalf("Prove: %v", err)
			}
			pv := proofView{Path: p.String(), Present: present, Proof: hex.EncodeToString(proof)}
			if present {
				h := hex.EncodeToString(value)
				pv.Value = &h
			}
			return pv
		}
		in, out := view(p1), view(absent)
		if !in.Present || out.Present {
			t.Fatalf("Prove reports present %v for a leaf and %v for an absent path", in.Present, out.Present)
		}
		for name, pv := range map[string]proofView{"present": in, "absent": out} {
			if err := checkProof(root, pv); err != nil {
				t.Errorf("%s entry: %v", name, err)
			}
		}

		flip := func(h string) *string {
			raw, _ := hex.DecodeString(h)
			raw[len(raw)-1] ^= 0x01
			s := hex.EncodeToString(raw)
			return &s
		}
		otherRoot := root
		otherRoot[0] ^= 0x01
		badValue, badProof, markedAbsent, markedPresent, absentValue := in, in, in, out, out
		badValue.Value = flip(*in.Value)
		badProof.Proof = *flip(in.Proof)
		markedAbsent.Present, markedAbsent.Value = false, nil
		markedPresent.Present, markedPresent.Value = true, in.Value
		absentValue.Value = in.Value
		presentNoValue, wrongKey, shortPath, badHex := in, in, in, in
		presentNoValue.Value = nil
		wrongKey.Path = contractPath(cid, []byte("b")).String()
		shortPath.Path = in.Path[2:]
		badHex.Proof = "zz"
		for _, c := range []struct {
			name string
			root types.Hash
			pv   proofView
		}{
			{"changed value", root, badValue},
			{"changed proof", root, badProof},
			{"another root", otherRoot, in},
			{"present marked absent", root, markedAbsent},
			{"absent marked present", root, markedPresent},
			{"absent with a value", root, absentValue},
			{"present without a value", root, presentNoValue},
			{"proof of another key", root, wrongKey},
			{"path of 31 bytes", root, shortPath},
			{"proof that is not hex", root, badHex},
		} {
			if err := checkProof(c.root, c.pv); err == nil {
				t.Errorf("%s: checkProof returned nil", c.name)
			}
		}
	})
}

// TestReadAndReceiptChecks checks checkReadProofs and checkReceiptProof
// without a devnet.
func TestReadAndReceiptChecks(t *testing.T) {
	store := state.OpenEmpty()
	t.Cleanup(func() { _ = store.Close() })
	cid := contractIDOf(adminAddress, 1, "devnet")
	p1, p2 := contractPath(cid, []byte("a")), contractPath(cid, []byte("b"))
	absent := contractPath(cid, []byte("c"))
	v1, v2 := []byte("one"), []byte("two")
	root, err := store.Apply([]domain.StateDiffEntry{{Path: trie.Path(p1), Value: v1}, {Path: trie.Path(p2), Value: v2}})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	view := func(p types.Hash) proofView {
		present, value, proof, err := store.Prove(trie.Path(p))
		if err != nil {
			t.Fatalf("Prove: %v", err)
		}
		pv := proofView{Path: p.String(), Present: present, Proof: hex.EncodeToString(proof)}
		if present {
			h := hex.EncodeToString(value)
			pv.Value = &h
		}
		return pv
	}
	in1, in2, out := view(p1), view(p2), view(absent)
	wants := []wantProof{{p1, v1}, {absent, nil}}

	t.Run("read proofs", func(t *testing.T) {
		if err := checkReadProofs(root, []proofView{in1, out}, wants, true); err != nil {
			t.Fatalf("matching proofs: %v", err)
		}
		if err := checkReadProofs(root, []proofView{in1, out, in2}, wants, false); err != nil {
			t.Fatalf("extra proof without exact: %v", err)
		}
		if err := checkReadProofs(root, nil, nil, false); err != nil {
			t.Fatalf("no wants and no proofs: %v", err)
		}
		otherValue := in1
		bad := hex.EncodeToString([]byte("uno"))
		otherValue.Value = &bad
		for _, c := range []struct {
			name   string
			proofs []proofView
			wants  []wantProof
			exact  bool
		}{
			{"empty proofs", []proofView{}, wants, false},
			{"nil proofs", nil, wants, true},
			{"proof of another key", []proofView{in2, out}, wants, false},
			{"missing absence proof", []proofView{in1}, wants, false},
			{"extra proof with exact", []proofView{in1, out, in2}, wants, true},
			{"value other than wanted", []proofView{in1, out}, []wantProof{{p1, v2}, {absent, nil}}, false},
			{"present where absence is wanted", []proofView{in1, out}, []wantProof{{p1, nil}, {absent, nil}}, false},
			{"value that does not verify", []proofView{otherValue, out}, wants, false},
		} {
			if err := checkReadProofs(root, c.proofs, c.wants, c.exact); err == nil {
				t.Errorf("%s: checkReadProofs returned nil", c.name)
			}
		}
	})

	t.Run("receipt proof", func(t *testing.T) {
		rec := codec.Receipt{
			Version: codec.ReceiptVersion, InputIndex: 7, BatchID: 3, ContractID: cid,
			Status: codec.StatusSuccess, GasUsed: 99, StateDiffHash: types.Hash{5},
		}
		enc := func(r codec.Receipt) []byte {
			b, err := r.Encode()
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			return b
		}
		other := rec
		other.InputIndex = 8
		leaves := [][]byte{enc(other), enc(rec), enc(other)}
		receiptRoot := codec.MerkleRoot(leaves)
		proofs := codec.MerkleProofs(leaves)
		rp := receiptProofView{
			BatchID: 3, GlobalInputIndex: 7, ReceiptRoot: receiptRoot.String(),
			Receipt: hex.EncodeToString(leaves[1]), InclusionProof: hex.EncodeToString(proofs[1]),
		}
		var rv receiptView
		rv.BatchID, rv.GlobalInputIndex = 3, 7
		rv.Receipt.ContractID, rv.Receipt.Status = cid.String(), "SUCCESS"
		rv.Receipt.GasUsed, rv.Receipt.StateDiffHash = 99, types.Hash{5}.String()
		rv.Receipt.CodeHash = types.ZeroHash.String()
		rv.Receipt.InputIndex = 7
		if err := checkReceiptProof(receiptRoot, rp, rv); err != nil {
			t.Fatalf("matching receipt: %v", err)
		}

		otherRoot := receiptRoot
		otherRoot[0] ^= 1
		notUnder := rp
		notUnder.Receipt = hex.EncodeToString(enc(codec.Receipt{Version: codec.ReceiptVersion, InputIndex: 7, BatchID: 3, Status: codec.StatusSuccess, GasUsed: 1}))
		wrongProof := rp
		wrongProof.InclusionProof = hex.EncodeToString(proofs[0])
		namedRoot := rp
		namedRoot.ReceiptRoot = otherRoot.String()
		badGas := rv
		badGas.Receipt.GasUsed = 100
		badStatus := rv
		badStatus.Receipt.Status = "REVERT"
		badDiff := rv
		badDiff.Receipt.StateDiffHash = types.Hash{6}.String()
		for _, c := range []struct {
			name string
			root types.Hash
			rp   receiptProofView
			rv   receiptView
		}{
			{"receipt not under the root", receiptRoot, notUnder, rv},
			{"another receipt's proof", receiptRoot, wrongProof, rv},
			{"another settled root", otherRoot, rp, rv},
			{"served root is not settled", receiptRoot, namedRoot, rv},
			{"served gas differs", receiptRoot, rp, badGas},
			{"served status differs", receiptRoot, rp, badStatus},
			{"served state diff hash differs", receiptRoot, rp, badDiff},
		} {
			if err := checkReceiptProof(c.root, c.rp, c.rv); err == nil {
				t.Errorf("%s: checkReceiptProof returned nil", c.name)
			}
		}
	})
}

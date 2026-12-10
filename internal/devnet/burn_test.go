//go:build devnet

package devnet

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/supervisor"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/zenoexec"
)

const (
	burnDeposit = 300 // ZNN base units the payable call attaches and the module claims
	burnAmount  = 200 // ZNN base units the module burns

	// frameContractIDOffset is where the input frame holds contract_id.
	frameContractIDOffset = 66
)

// custodyKey is the local key of a contract's custody balance of asset.
func custodyKey(asset codec.AssetID) []byte {
	return append([]byte{0x00, 0x06}, asset[:]...)
}

// burnModule returns a one-page WASM module with no imports whose run
// claims burnDeposit and emits one L1_BURN of burnAmount ZNN. It copies
// the input frame's contract_id into the message's source_contract and
// the frame's input_index into the blob and the message.
func burnModule() []byte {
	blob, err := codec.ContractEffects{
		Version: codec.ExecutionResultVersion,
		Outbox: []codec.OutboxMessage{{
			Target: codec.L1Burn{Asset: codec.AssetIDFromZTS(types.ZnnTokenStandard), Amount: bigU256(burnAmount)},
		}},
		ClaimedDeposit: bigU256(burnDeposit),
	}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		panic(fmt.Sprintf("encode the burn effects: %v", err))
	}

	// Each copy is i32.const dst; i32.const src; i64.load; i64.store.
	// The blob holds globalInputIndex at bytes 2 to 9, the message's
	// source_contract at 22 to 53 and its input_index at 54 to 61.
	body := []byte{0x00}
	copyWord := func(dst, src int64) {
		body = append(body, 0x41)
		body = appendS64(body, blobOffset+dst)
		body = append(body, 0x41)
		body = appendS64(body, src)
		body = append(body, 0x29, 0x00, 0x00, 0x37, 0x00, 0x00)
	}
	copyWord(2, frameInputIndexOffset)
	for i := int64(0); i < 4; i++ {
		copyWord(22+8*i, frameContractIDOffset+8*i)
	}
	copyWord(54, frameInputIndexOffset)
	body = append(body, 0x42)
	body = appendS64(body, int64(blobOffset)<<32|int64(len(blob)))
	body = append(body, 0x0B)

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
	data := []byte{0x01, 0x00, 0x41}
	data = appendS64(data, blobOffset)
	data = append(data, 0x0B)
	data = appendU32(data, uint32(len(blob)))
	data = append(data, blob...)
	return append(out, wasmSection(11, data)...)
}

// bigU256 is v as a codec.U256.
func bigU256(v uint64) codec.U256 {
	var out codec.U256
	binary.BigEndian.PutUint64(out[24:], v)
	return out
}

// burnOutboxView is one message of a receipt's outbox, as the gateway
// serves it.
type burnOutboxView struct {
	OutboxID       string      `json:"outboxId"`
	SourceContract string      `json:"sourceContract"`
	InputIndex     json.Number `json:"inputIndex"` // a string from the gateway, a number from zeno-exec
	OutboxIndex    uint32      `json:"outboxIndex"`
	Kind           string      `json:"kind"`
	AssetID        string      `json:"assetId"`
	Amount         string      `json:"amount"`
}

// burnPhase deploys burnModule as a one-chunk chunked input, calls it
// with a payable CallL2 of burnDeposit ZNN, and checks the burn through
// both gateways, the relay and the burn on L1. storage is the
// executor's storage directory.
func (d *devnet) burnPhase(local, remote *gatewayProc, storage string) {
	t := d.t
	t.Helper()
	pack := func(method string, args ...any) []byte {
		data, err := definition.ABISettlement.PackMethod(method, args...)
		if err != nil {
			t.Fatalf("pack %s: %v", method, err)
		}
		return data
	}
	znn := codec.AssetIDFromZTS(types.ZnnTokenStandard)

	// The input counter and the two account chains the phase reads.
	var n0 uint64
	d.view(0, "the input counter", func(v *settlement.View) (bool, string, error) {
		var err error
		n0, err = v.DomainInputCounter(domainID)
		return err == nil, fmt.Sprintf("input counter %d", n0), err
	})
	settlementFrom, tokenFrom := d.accountHeight(types.SettlementContract), d.accountHeight(types.TokenContract)

	// The deploy: start, the one chunk and the finalize.
	module := burnModule()
	if _, err := wasm.CheckModule(module, deployMetadata); err != nil {
		t.Fatalf("check the burn module: %v", err)
	}
	payload := deployPayload(module)
	if len(payload) > constants.MaxChunkData {
		t.Fatalf("the burn module's deploy payload is %d bytes, want at most %d", len(payload), constants.MaxChunkData)
	}
	payloadHash := types.NewHash(payload)
	zero := big.NewInt(0)
	fee := new(big.Int).Mul(big.NewInt(int64(len(payload))), big.NewInt(payloadPrice))
	hashes := d.publishChain(d.admin, []l1Send{
		{types.SettlementContract, types.ZeroTokenStandard, zero, pack(definition.SettlementChunkedInputStartMethodName,
			domainID, codec.WasmDeployer, contractGas, payloadHash, uint64(len(payload)), uint32(1))},
		{types.SettlementContract, types.ZeroTokenStandard, zero, pack(definition.SettlementChunkedInputChunkMethodName,
			domainID, payloadHash, uint32(0), types.NewHash(payload), payload)},
		{types.SettlementContract, types.ZnnTokenStandard, fee, pack(definition.SettlementChunkedInputFinalizeMethodName, domainID, payloadHash)},
	})
	var heights []uint64
	for _, h := range hashes {
		heights = append(heights, d.received(h))
	}
	finalize := hashes[len(hashes)-1]
	lastChunk, finalizeHeight := heights[len(heights)-2], heights[len(heights)-1]
	t.Logf("phase 6: burn: Settlement received the chunk at momentum %d and the finalize at momentum %d (one momentum: %v)", lastChunk, finalizeHeight, lastChunk == finalizeHeight)
	d.view(finalizeHeight, fmt.Sprintf("input counter %d", n0+1), func(v *settlement.View) (bool, string, error) {
		n, err := v.DomainInputCounter(domainID)
		return err == nil && n == n0+1, fmt.Sprintf("input counter %d", n), err
	})
	deploy := d.waitReceipt(local, finalize, "latest", "SUCCESS", momenta(confirmationDepth+10))
	cid := contractIDOf(adminAddress, deploy.GlobalInputIndex, "devnet")
	if deploy.Receipt.ContractID != cid.String() {
		t.Fatalf("the burn deploy (chunk received at momentum %d, finalize at %d) is contract %s, want %s", lastChunk, finalizeHeight, deploy.Receipt.ContractID, cid)
	}
	t.Logf("phase 6: burn: contract %s is deployed as global input %d in batch %d", cid, deploy.GlobalInputIndex, deploy.BatchID)

	// The payable call.
	send := d.send(d.admin, types.SettlementContract, types.ZnnTokenStandard, big.NewInt(burnDeposit),
		pack(definition.SettlementCallL2MethodName, domainID, cid, contractGas, []byte{}))
	h := d.received(send)
	d.view(h, fmt.Sprintf("input counter %d", n0+2), func(v *settlement.View) (bool, string, error) {
		n, err := v.DomainInputCounter(domainID)
		return err == nil && n == n0+2, fmt.Sprintf("input counter %d", n), err
	})
	var rv receiptView
	for _, gw := range []*gatewayProc{local, remote} {
		rv = d.waitReceipt(gw, send, "latest", "SUCCESS", momenta(confirmationDepth+10))
	}
	var outbox []burnOutboxView
	if err := json.Unmarshal(rv.Outbox, &outbox); err != nil {
		t.Fatalf("decode the burn call's outbox %s: %v", rv.Outbox, err)
	}
	outboxID := codec.OutboxID(domainID, rv.BatchID, rv.GlobalInputIndex, 0)
	want := burnOutboxView{
		OutboxID: outboxID.String(), SourceContract: cid.String(), InputIndex: json.Number(fmt.Sprint(rv.GlobalInputIndex)), OutboxIndex: 0,
		Kind: "L1_BURN", AssetID: hex.EncodeToString(znn[:]), Amount: fmt.Sprint(burnAmount),
	}
	if len(outbox) != 1 || outbox[0] != want {
		t.Fatalf("the burn call's outbox is %+v, want exactly %+v", outbox, want)
	}
	t.Logf("phase 6: burn: the call is latest on both gateways in batch %d as global input %d, with outbox id %s", rv.BatchID, rv.GlobalInputIndex, outboxID)

	// The custody leaf: 300 claimed less the 200 burned.
	_, entry := d.acceptedEntry(rv.BatchID)
	path := contractPath(cid, custodyKey(znn))
	var pr proofResult
	both(t, local, remote, "zeno_getProof", fmt.Sprintf(`[1,["%s"],"%d"]`, path, rv.BatchID), &pr)
	custody := bigU256(burnDeposit - burnAmount)
	if pr.BatchID != rv.BatchID || !pr.Verified || pr.PostStateRoot != entry.PostStateRoot.String() || len(pr.Proofs) != 1 {
		t.Fatalf("zeno_getProof result is %+v, want batch %d, verified, root %s and one proof", pr, rv.BatchID, entry.PostStateRoot)
	}
	if p := pr.Proofs[0]; p.Path != path.String() || !p.Present || p.Value == nil || *p.Value != hex.EncodeToString(custody[:]) {
		t.Fatalf("the custody proof is %+v, want path %s present with the 32-byte value %d", p, path, burnDeposit-burnAmount)
	}
	if err := checkProof(entry.PostStateRoot, pr.Proofs[0]); err != nil {
		t.Fatalf("custody proof: %v", err)
	}
	t.Logf("phase 6: burn: the custody leaf %s holds %d and verifies against root %s of batch %d", path, burnDeposit-burnAmount, entry.PostStateRoot, rv.BatchID)

	// The relay: registered by the executor and recorded as processed.
	var relay supervisor.SendRecord
	d.waitFor("the burn's relay registered and processed", momenta(withdrawalDelay+4*(confirmationDepth+2)), func() (bool, string, error) {
		relay = supervisor.SendRecord{}
		for _, r := range sendLog(t, storage) {
			if r.Method == definition.SettlementRelayMessageMethodName && r.OutboxID == outboxID && r.Outcome == supervisor.OutcomeAccepted {
				relay = r
			}
		}
		if relay.Hash == (types.Hash{}) {
			return false, "no accepted relay of the burn in the submission log", nil
		}
		ch, err := d.r.ConfirmedHeight(confirmationDepth)
		if err != nil {
			return false, "", err
		}
		v, err := d.r.At(ch)
		if err != nil {
			return false, "", err
		}
		processed, err := v.OutboxProcessed(outboxID)
		return processed, fmt.Sprintf("height %d: relay %s accepted, outbox processed %v", ch, relay.Hash, processed), err
	})
	t.Logf("phase 6: burn: relay %s of outbox %s is accepted and processed", relay.Hash, outboxID)

	// Settlement's receive of the relay sends Burn to the Token contract.
	var receive *nom.AccountBlock
	top := d.accountHeight(types.SettlementContract)
	for height := settlementFrom; height <= top; height++ {
		b, err := d.c.AccountBlockAtHeight(types.SettlementContract, height)
		if err != nil || b == nil {
			t.Fatalf("account block of %s at height %d: %v, error %v", types.SettlementContract, height, b, err)
		}
		if b.FromBlockHash != relay.Hash {
			continue
		}
		if receive != nil {
			t.Fatalf("Settlement blocks at heights %d and %d both receive the relay %s", receive.Height, height, relay.Hash)
		}
		receive = b
	}
	if receive == nil {
		t.Fatalf("no Settlement block at heights %d to %d receives the relay %s", settlementFrom, top, relay.Hash)
	}
	if len(receive.DescendantBlocks) != 1 {
		t.Fatalf("Settlement's receive of the relay has %d descendant blocks, want exactly the Burn send", len(receive.DescendantBlocks))
	}
	burn := receive.DescendantBlocks[0]
	if burn.BlockType != nom.BlockTypeContractSend || burn.ToAddress != types.TokenContract || burn.TokenStandard != types.ZnnTokenStandard ||
		burn.Amount.Cmp(big.NewInt(burnAmount)) != 0 || !bytes.Equal(burn.Data, definition.ABIToken.PackMethodPanic(definition.BurnMethodName)) {
		t.Fatalf("Settlement's descendant block is %+v, want a send of %d ZNN to %s with the Burn call", burn, burnAmount, types.TokenContract)
	}

	// The Token contract burns it: its receive has no refund descendant.
	var tokenReceive *nom.AccountBlock
	tokenTop := d.accountHeight(types.TokenContract)
	for height := tokenFrom; height <= tokenTop; height++ {
		b, err := d.c.AccountBlockAtHeight(types.TokenContract, height)
		if err != nil || b == nil {
			t.Fatalf("account block of %s at height %d: %v, error %v", types.TokenContract, height, b, err)
		}
		if b.FromBlockHash != burn.Hash {
			continue
		}
		if tokenReceive != nil {
			t.Fatalf("Token blocks at heights %d and %d both receive the Burn send %s", tokenReceive.Height, height, burn.Hash)
		}
		tokenReceive = b
	}
	if tokenReceive == nil {
		t.Fatalf("no Token block at heights %d to %d receives the Burn send %s", tokenFrom, tokenTop, burn.Hash)
	}
	if _, ok, err := d.c.ConfirmationHeight(tokenReceive.Hash); err != nil || !ok {
		t.Fatalf("the Token contract's receive %s is not in a momentum: ok %v, error %v", tokenReceive.Hash, ok, err)
	}
	if len(tokenReceive.DescendantBlocks) != 0 {
		t.Fatalf("the Token contract's receive of the Burn has %d descendant blocks, want none: a refused burn refunds Settlement", len(tokenReceive.DescendantBlocks))
	}
	t.Logf("phase 6: burn: Settlement sent %d ZNN to the Token contract in block %s, and the Token contract's receive %s burned it with no refund", burnAmount, burn.Hash, tokenReceive.Hash)
}

// TestBurnContract checks burnModule through a zeno-exec session
// without a devnet.
func TestBurnContract(t *testing.T) {
	module := burnModule()
	if _, err := wasm.CheckModule(module, deployMetadata); err != nil {
		t.Fatalf("CheckModule: %v", err)
	}
	if n := len(deployPayload(module)); n > constants.MaxChunkData {
		t.Fatalf("the deploy payload is %d bytes, want at most %d", n, constants.MaxChunkData)
	}

	s, err := zenoexec.NewSession("devnet")
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	type result struct {
		OK      bool `json:"ok"`
		Receipt struct {
			Status         string           `json:"status"`
			ClaimedDeposit string           `json:"claimedDeposit"`
			Outbox         []burnOutboxView `json:"outbox"`
			StateDiff      []struct {
				Path  string  `json:"path"`
				Value *string `json:"value"`
			} `json:"stateDiff"`
		} `json:"receipt"`
	}
	exec := func(cmd string) result {
		t.Helper()
		raw, err := json.Marshal(s.Exec([]byte(cmd)))
		if err != nil {
			t.Fatalf("marshal the result of %.80s: %v", cmd, err)
		}
		var out result
		if err := json.Unmarshal(raw, &out); err != nil || !out.OK {
			t.Fatalf("%.80s failed: %s (decode error %v)", cmd, raw, err)
		}
		return out
	}

	// A session's first input has index 1.
	cid := contractIDOf(adminAddress, 1, "devnet")
	if dep := exec(fmt.Sprintf(`{"op":"deploy","sender":"%s","module":"%s","metadata":"immutable"}`, adminAddress, hex.EncodeToString(module))); dep.Receipt.Status != "SUCCESS" {
		t.Fatalf("deploy status %s, want SUCCESS", dep.Receipt.Status)
	}
	znn := codec.AssetIDFromZTS(types.ZnnTokenStandard)
	call := exec(fmt.Sprintf(`{"op":"call","sender":"%s","contractId":"%s","payload":"","plasmaLimit":%d,"deposit":{"asset":"%s","amount":"%d"}}`,
		adminAddress, cid, contractGas, hex.EncodeToString(znn[:]), burnDeposit)).Receipt
	if call.Status != "SUCCESS" || call.ClaimedDeposit != fmt.Sprint(burnDeposit) {
		t.Fatalf("call status %s with claimed deposit %s, want SUCCESS and %d", call.Status, call.ClaimedDeposit, burnDeposit)
	}
	wantBurn := burnOutboxView{
		OutboxID: "", SourceContract: cid.String(), InputIndex: "2", OutboxIndex: 0,
		Kind: "L1_BURN", AssetID: hex.EncodeToString(znn[:]), Amount: fmt.Sprint(burnAmount),
	}
	if len(call.Outbox) != 1 || call.Outbox[0] != wantBurn {
		t.Fatalf("outbox is %+v, want exactly %+v", call.Outbox, wantBurn)
	}
	custody := bigU256(burnDeposit - burnAmount)
	path := contractPath(cid, custodyKey(znn)).String()
	if len(call.StateDiff) != 1 || call.StateDiff[0].Path != path || call.StateDiff[0].Value == nil || *call.StateDiff[0].Value != hex.EncodeToString(custody[:]) {
		t.Fatalf("stateDiff is %+v, want only the custody path %s with the 32-byte value %d", call.StateDiff, path, burnDeposit-burnAmount)
	}
}

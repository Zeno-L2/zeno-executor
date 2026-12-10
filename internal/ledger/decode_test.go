package ledger

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

type decodeVectorFile struct {
	Vectors []struct {
		ID     string `json:"id"`
		Inputs []struct {
			Kind       string `json:"kind"`
			EncodedHex string `json:"encoded_hex"`
		} `json:"inputs"`
	} `json:"vectors"`
}

func loadInputRootVector(t *testing.T) (leaves [][]byte) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "codec", "testdata", "serialization-conformance-v1.json"))
	if err != nil {
		t.Fatalf("read vectors: %v", err)
	}
	var vf decodeVectorFile
	if err := json.Unmarshal(data, &vf); err != nil {
		t.Fatalf("parse vectors: %v", err)
	}
	for _, v := range vf.Vectors {
		if v.ID != "CV-INPUTROOT-1" {
			continue
		}
		for _, in := range v.Inputs {
			// DecodeInput rejects the retired kind, so Settlement never
			// admits it as a leaf.
			if in.Kind == "Retired" {
				continue
			}
			b, err := hex.DecodeString(in.EncodedHex)
			if err != nil {
				t.Fatalf("bad leaf hex: %v", err)
			}
			leaves = append(leaves, b)
		}
		return leaves
	}
	t.Fatalf("vector CV-INPUTROOT-1 not found")
	return nil
}

func pack(t *testing.T, method string, args ...any) []byte {
	t.Helper()
	data, err := definition.ABISettlement.PackMethod(method, args...)
	if err != nil {
		t.Fatalf("pack %s: %v", method, err)
	}
	return data
}

// sendFor builds the user send that carries in to domain 1, with the value fields the
// method needs.
func sendFor(t *testing.T, i int, in codec.Input) *nom.AccountBlock {
	t.Helper()
	b := &nom.AccountBlock{
		Address:       testAddr(byte(0x40 + i)),
		Height:        uint64(i + 1),
		Hash:          in.SourceAccountBlockHash,
		ToAddress:     types.SettlementContract,
		BlockType:     nom.BlockTypeUserSend,
		Amount:        big.NewInt(0),
		TokenStandard: types.ZnnTokenStandard,
	}
	switch a := in.Args.(type) {
	case codec.CallL2Args:
		zts, err := a.DepositAsset.ZTS()
		if err != nil {
			t.Fatalf("deposit asset: %v", err)
		}
		b.TokenStandard = zts
		b.Amount = new(big.Int).SetBytes(a.DepositAmount[:])
		b.Data = pack(t, definition.SettlementCallL2MethodName, uint32(1), a.TargetContract, a.PlasmaLimit, a.Payload)
	case codec.DepositArgs:
		zts, err := a.DepositAsset.ZTS()
		if err != nil {
			t.Fatalf("deposit asset: %v", err)
		}
		b.TokenStandard = zts
		b.Amount = new(big.Int).SetBytes(a.DepositAmount[:])
		b.Data = pack(t, definition.SettlementDepositMethodName, uint32(1), a.TargetContract, a.PlasmaLimit)
	case codec.BuyStorageArgs:
		b.Amount = big.NewInt(5)
		b.Data = pack(t, definition.SettlementBuyStorageMethodName, uint32(1), a.ContractID, a.Bytes)
	default:
		t.Fatalf("unexpected args %T", in.Args)
	}
	return b
}

func TestDecodeAssignedInputVectors(t *testing.T) {
	leaves := loadInputRootVector(t)
	if len(leaves) < 4 {
		t.Fatalf("vector has %d leaves, want at least 4", len(leaves))
	}

	// The momentum holds only the kinds Settlement admits as inputs:
	// CallL2, Deposit and BuyStorage.
	served := func(in codec.Input) bool {
		switch in.Args.(type) {
		case codec.CallL2Args, codec.DepositArgs, codec.BuyStorageArgs:
			return true
		}
		return false
	}

	// First pass: build every served send and the momentum that holds
	// them all.
	inputs := make([]codec.Input, len(leaves))
	var sends []*nom.AccountBlock
	for i, leaf := range leaves {
		in, err := codec.DecodeInput(leaf, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("leaf %d: decode: %v", i, err)
		}
		inputs[i] = in
		if served(in) {
			sends = append(sends, sendFor(t, i, in))
		}
	}
	if len(sends) != 3 {
		t.Fatalf("vector has %d served leaves, want 3", len(sends))
	}
	dm := newMomentum(7, types.Hash{}, sends)

	// Second pass: decode each served leaf from that momentum.
	for i, in := range inputs {
		if !served(in) {
			continue
		}
		got, err := DecodeAssignedInput(1, dm, 100+uint64(i), in.SourceAccountBlockHash, codec.Phase1RuntimeConfig(), nil)
		if err != nil {
			t.Fatalf("leaf %d: %v", i, err)
		}
		if !reflect.DeepEqual(got.Payload, leaves[i]) {
			t.Fatalf("leaf %d: payload %x, want %x", i, got.Payload, leaves[i])
		}
		want := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(),
			GlobalInputIndex: 100 + uint64(i),
			MomentumHeight:   7,
			MomentumTime:     dm.Momentum.TimestampUnix,
			MomentumHash:     momHash(7),
			L1Sender:         testAddr(byte(0x40 + i)),
			InputKind:        in.Args.Kind(),
		}
		if !reflect.DeepEqual(got.Ctx, want) {
			t.Fatalf("leaf %d: ctx %+v, want %+v", i, got.Ctx, want)
		}
	}
}

func TestDecodeAssignedInputContext(t *testing.T) {
	cfg := codec.Phase1RuntimeConfig()
	cfg.MaxCallPayload = 8193
	znn := codec.AssetIDFromZTS(types.ZnnTokenStandard)
	seven := codec.U256{}
	seven[31] = 7
	ins := []codec.Input{
		{SourceAccountBlockHash: testHash(0x71), Args: codec.CallL2Args{TargetContract: testHash(0x33), PlasmaLimit: 9, DepositAsset: znn, DepositAmount: seven, Payload: []byte("p")}},
		{SourceAccountBlockHash: testHash(0x72), Args: codec.DepositArgs{TargetContract: testHash(0x33), PlasmaLimit: 9, DepositAsset: znn, DepositAmount: seven}},
		{SourceAccountBlockHash: testHash(0x73), Args: codec.BuyStorageArgs{ContractID: testHash(0x34), Bytes: 64}},
	}
	wantKind := []codec.InputKind{codec.CallL2, codec.Deposit, codec.BuyStorage}
	wantFee := []uint8{0, 0, 5}
	sends := make([]*nom.AccountBlock, len(ins))
	for i, in := range ins {
		sends[i] = sendFor(t, i, in)
		sends[i].TotalPlasma = uint64(21000 + i)
	}
	dm := newMomentum(7, types.Hash{}, sends)
	for i, in := range ins {
		got, err := DecodeAssignedInput(1, dm, uint64(i), in.SourceAccountBlockHash, cfg, nil)
		if err != nil {
			t.Fatalf("input %d: %v", i, err)
		}
		if got.Ctx.InputKind != wantKind[i] {
			t.Fatalf("input %d: kind %d, want %d", i, got.Ctx.InputKind, wantKind[i])
		}
		if got.Ctx.RuntimeConfig != cfg {
			t.Fatalf("input %d: RuntimeConfig %+v, want %+v", i, got.Ctx.RuntimeConfig, cfg)
		}
		if got.Ctx.UsedPlasma != uint64(21000+i) {
			t.Fatalf("input %d: UsedPlasma %d, want %d", i, got.Ctx.UsedPlasma, 21000+i)
		}
		var fee codec.U256
		fee[31] = wantFee[i]
		if got.Fee != fee {
			t.Fatalf("input %d: Fee %x, want %x", i, got.Fee, fee)
		}
		if got.Ctx.MomentumInputOrdinal != 0 {
			t.Fatalf("input %d: MomentumInputOrdinal %d, want 0", i, got.Ctx.MomentumInputOrdinal)
		}
	}
}

func TestDecodeAssignedInputZeroValueCallL2(t *testing.T) {
	target := testHash(0x33)
	b := &nom.AccountBlock{
		Address:       testAddr(0x41),
		Height:        1,
		Hash:          testHash(0x77),
		ToAddress:     types.SettlementContract,
		BlockType:     nom.BlockTypeUserSend,
		Amount:        big.NewInt(0),
		TokenStandard: types.ZnnTokenStandard,
		Data:          pack(t, definition.SettlementCallL2MethodName, uint32(1), target, uint64(9), []byte("p")),
	}
	dm := newMomentum(3, types.Hash{}, []*nom.AccountBlock{b})
	got, err := DecodeAssignedInput(1, dm, 0, b.Hash, codec.Phase1RuntimeConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	want, err := codec.Input{SourceAccountBlockHash: b.Hash, Args: codec.CallL2Args{
		TargetContract: target, PlasmaLimit: 9, DepositAsset: codec.AssetID{}, DepositAmount: codec.U256{}, Payload: []byte("p"),
	}}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Payload, want) {
		t.Fatalf("payload %x, want %x", got.Payload, want)
	}
}

func TestDecodeAssignedInputFaults(t *testing.T) {
	target := testHash(0x33)
	callL2 := pack(t, definition.SettlementCallL2MethodName, uint32(1), target, uint64(9), []byte("p"))
	submit := pack(t, definition.SettlementSubmitBatchMethodName, []byte("c"))

	mk := func(data []byte) *nom.AccountBlock {
		return &nom.AccountBlock{
			Address: testAddr(0x41), Height: 1, Hash: testHash(0x77),
			ToAddress: types.SettlementContract, BlockType: nom.BlockTypeUserSend,
			Amount: big.NewInt(0), Data: data,
		}
	}
	withData := func(data []byte) func(*nom.AccountBlock) *nom.DetailedMomentum {
		return func(b *nom.AccountBlock) *nom.DetailedMomentum {
			b.Data = data
			return newMomentum(3, types.Hash{}, []*nom.AccountBlock{b})
		}
	}

	cases := []struct {
		name  string
		build func(b *nom.AccountBlock) *nom.DetailedMomentum
	}{
		{"hash in neither content nor blocks", func(b *nom.AccountBlock) *nom.DetailedMomentum {
			return newMomentum(3, types.Hash{}, nil)
		}},
		{"header removed from content", func(b *nom.AccountBlock) *nom.DetailedMomentum {
			b.Data = callL2
			dm := newMomentum(3, types.Hash{}, []*nom.AccountBlock{b})
			dm.Momentum.Content = nil
			return dm
		}},
		{"block removed from account blocks", func(b *nom.AccountBlock) *nom.DetailedMomentum {
			b.Data = callL2
			dm := newMomentum(3, types.Hash{}, []*nom.AccountBlock{b})
			dm.AccountBlocks = nil
			return dm
		}},
		{"nil data", withData(nil)},
		{"unknown selector", withData(append([]byte{0xde, 0xad, 0xbe, 0xef}, make([]byte, 32)...))},
		{"non-input method", withData(submit)},
		{"selector only", withData(callL2[:4])},
		{"truncated arguments", withData(callL2[:len(callL2)-32])},
		{"chunked input finalize without chunk sends", withData(pack(t, definition.SettlementChunkedInputFinalizeMethodName, uint32(1), testHash(0x08)))},
		{"other domain", withData(pack(t, definition.SettlementDepositMethodName, uint32(2), target, uint64(9)))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := mk(nil)
			b.Amount = big.NewInt(1)
			dm := tc.build(b)
			got, err := DecodeAssignedInput(1, dm, 5, b.Hash, codec.Phase1RuntimeConfig(), nil)
			if !errors.Is(err, ErrAssignmentFault) {
				t.Fatalf("err = %v, want ErrAssignmentFault", err)
			}
			if tc.name == "chunked input finalize without chunk sends" && !strings.Contains(err.Error(), "the finalize names no chunk sends") {
				t.Fatalf("err = %q, want it to contain %q", err, "the finalize names no chunk sends")
			}
			if errors.Is(err, ErrSourceRead) {
				t.Fatalf("err = %v, must not be ErrSourceRead", err)
			}
			if !reflect.DeepEqual(got, Input{}) {
				t.Fatalf("input = %+v, want zero", got)
			}
		})
	}
}

// chunkedFix is one finalize F with its Start S and chunk sends, all from one caller to domain 1.
type chunkedFix struct {
	payload     []byte
	payloadHash types.Hash
	target      types.Hash
	plasma      uint64
	s           *nom.AccountBlock
	chunks      []*nom.AccountBlock
	f           *nom.AccountBlock
}

const chunkedCaller = 0x50

func chunkedUserSend(hash byte, data []byte, amount int64) *nom.AccountBlock {
	return &nom.AccountBlock{
		Address: testAddr(chunkedCaller), Height: 1, Hash: testHash(hash),
		ToAddress: types.SettlementContract, BlockType: nom.BlockTypeUserSend,
		Amount: big.NewInt(amount), TokenStandard: types.ZnnTokenStandard, Data: data,
	}
}

func startSend(t *testing.T, domainID uint32, target types.Hash, plasma uint64, payloadHash types.Hash, total uint64, count uint32) *nom.AccountBlock {
	return chunkedUserSend(0xA0, pack(t, definition.SettlementChunkedInputStartMethodName, domainID, target, plasma, payloadHash, total, count), 0)
}

func chunkSend(t *testing.T, i uint32, domainID uint32, payloadHash types.Hash, index uint32, data []byte) *nom.AccountBlock {
	return chunkedUserSend(0xB0+byte(i), pack(t, definition.SettlementChunkedInputChunkMethodName, domainID, payloadHash, index, types.NewHash(data), data), 0)
}

func newChunkedFix(t *testing.T, payload []byte) chunkedFix {
	t.Helper()
	fx := chunkedFix{payload: payload, payloadHash: types.NewHash(payload), target: testHash(0x33), plasma: 4242}
	count := uint32((len(payload) + constants.MaxChunkData - 1) / constants.MaxChunkData)
	fx.s = startSend(t, 1, fx.target, fx.plasma, fx.payloadHash, uint64(len(payload)), count)
	for i := uint32(0); i < count; i++ {
		lo := int(i) * constants.MaxChunkData
		hi := min(lo+constants.MaxChunkData, len(payload))
		fx.chunks = append(fx.chunks, chunkSend(t, i, 1, fx.payloadHash, i, payload[lo:hi]))
	}
	fx.f = chunkedUserSend(0xC0, pack(t, definition.SettlementChunkedInputFinalizeMethodName, uint32(1), fx.payloadHash), 300)
	fx.f.TotalPlasma = 77
	return fx
}

// sources is S followed by the chunk sends, copied so a row may edit them.
func (fx chunkedFix) sources() []*nom.AccountBlock {
	out := []*nom.AccountBlock{cloneBlock(fx.s)}
	for _, c := range fx.chunks {
		out = append(out, cloneBlock(c))
	}
	return out
}

func cloneBlock(b *nom.AccountBlock) *nom.AccountBlock {
	c := *b
	return &c
}

func (fx chunkedFix) decode(cfg codec.RuntimeConfig, f *nom.AccountBlock, src []*nom.AccountBlock) (Input, error) {
	dm := newMomentum(9, momHash(8), []*nom.AccountBlock{f})
	return DecodeAssignedInput(1, dm, 6, f.Hash, cfg, src)
}

func TestDecodeAssignedInputChunked(t *testing.T) {
	payload := make([]byte, 2*constants.MaxChunkData+100)
	for i := range payload {
		payload[i] = byte(i*31 + i>>8)
	}
	fx := newChunkedFix(t, payload)
	if len(fx.chunks) != 3 {
		t.Fatalf("fixture has %d chunks, want 3", len(fx.chunks))
	}
	in, err := fx.decode(codec.Phase1RuntimeConfig(), fx.f, fx.sources())
	if err != nil {
		t.Fatalf("DecodeAssignedInput: %v", err)
	}
	rec := &definition.ChunkedInputRecord{
		ChunkedInputRecordKey: definition.ChunkedInputRecordKey{PayloadHash: fx.payloadHash},
		TargetContract:        fx.target, PlasmaLimit: fx.plasma, TotalSize: uint64(len(payload)),
	}
	var chunkHashes []byte
	for lo := 0; lo < len(payload); lo += constants.MaxChunkData {
		h := types.NewHash(payload[lo:min(lo+constants.MaxChunkData, len(payload))])
		chunkHashes = append(chunkHashes, h[:]...)
	}
	if want := rec.InputEncoding(fx.f.Hash, types.NewHash(chunkHashes)); !reflect.DeepEqual(in.Payload, want) {
		t.Fatalf("Payload = %x, want %x", in.Payload, want)
	}
	if !reflect.DeepEqual(in.Ctx.SourceData, payload) {
		t.Fatalf("SourceData differs from the payload (len %d, want %d)", len(in.Ctx.SourceData), len(payload))
	}
	if types.BytesToHashPanic(crypto.Hash(in.Ctx.SourceData)) != fx.payloadHash {
		t.Fatalf("SourceData does not hash to payload_hash")
	}
	if in.Ctx.InputKind != codec.ChunkedInputFinalize {
		t.Fatalf("InputKind = %d, want 8", in.Ctx.InputKind)
	}
	if want := (codec.U256{31: 0x2C, 30: 0x01}); in.Fee != want {
		t.Fatalf("Fee = %x, want 300", in.Fee)
	}
	if in.Ctx.UsedPlasma != 77 {
		t.Fatalf("UsedPlasma = %d, want 77", in.Ctx.UsedPlasma)
	}
	if in.Ctx.L1Sender != testAddr(chunkedCaller) || in.Ctx.GlobalInputIndex != 6 || in.Ctx.MomentumHeight != 9 {
		t.Fatalf("Ctx = %+v", in.Ctx)
	}
}

func TestDecodeAssignedInputChunkedOneChunk(t *testing.T) {
	fx := newChunkedFix(t, []byte("short payload"))
	if len(fx.chunks) != 1 {
		t.Fatalf("fixture has %d chunks, want 1", len(fx.chunks))
	}
	in, err := fx.decode(codec.Phase1RuntimeConfig(), fx.f, fx.sources())
	if err != nil {
		t.Fatalf("DecodeAssignedInput: %v", err)
	}
	if string(in.Ctx.SourceData) != "short payload" {
		t.Fatalf("SourceData = %q", in.Ctx.SourceData)
	}
}

func TestDecodeAssignedInputChunkedFaults(t *testing.T) {
	payload := make([]byte, 2*constants.MaxChunkData+100)
	for i := range payload {
		payload[i] = byte(i)
	}
	fx := newChunkedFix(t, payload)
	other := types.NewHash([]byte("another payload"))
	total := uint64(len(payload))

	rows := []struct {
		name string
		want string // a substring of the error text
		cfg  *codec.RuntimeConfig
		edit func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock
	}{
		{"no sources", "the finalize names no chunk sends", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock { return nil }},
		{"start from another address", "is from", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[0].Address = testAddr(0x66)
			return src
		}},
		{"chunk from another address", "is from", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[2].Address = testAddr(0x66)
			return src
		}},
		{"finalize from another address", "is from", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			f.Address = testAddr(0x66)
			return src
		}},
		{"start that is a contract send", "is not a user send", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[0].BlockType = nom.BlockTypeContractSend
			return src
		}},
		{"chunk that is a contract send", "is not a user send", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[1].BlockType = nom.BlockTypeContractSend
			return src
		}},
		{"chunk that is a receive block", "is not a user send", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[3].BlockType = nom.BlockTypeUserReceive
			return src
		}},
		{"start sent to another address", "is not sent to Settlement", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[0].ToAddress = testAddr(0x77)
			return src
		}},
		{"chunk sent to another address", "is not sent to Settlement", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[1].ToAddress = testAddr(0x77)
			return src
		}},
		{"first source is a chunk", "not a ChunkedInputStart", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			return src[1:]
		}},
		{"start with another domain", "another domain or payload hash", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[0] = startSend(t, 2, fx.target, fx.plasma, fx.payloadHash, total, 3)
			return src
		}},
		{"start with another payload hash", "another domain or payload hash", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[0] = startSend(t, 1, fx.target, fx.plasma, other, total, 3)
			return src
		}},
		{"chunk with another payload hash", "another domain or payload hash", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[2] = chunkSend(t, 1, 1, other, 1, payload[constants.MaxChunkData:2*constants.MaxChunkData])
			return src
		}},
		{"chunk with another domain", "another domain or payload hash", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[2] = chunkSend(t, 1, 2, fx.payloadHash, 1, payload[constants.MaxChunkData:2*constants.MaxChunkData])
			return src
		}},
		{"start declares three chunks, two chunk sends", "declares 3 chunks", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			return src[:3]
		}},
		{"start declares two chunks, three chunk sends", "declares 2 chunks", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[0] = startSend(t, 1, fx.target, fx.plasma, fx.payloadHash, total, 2)
			return src
		}},
		{"start declares zero chunks", "declares 0 chunks", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[0] = startSend(t, 1, fx.target, fx.plasma, fx.payloadHash, total, 0)
			return src[:1]
		}},
		{"total size leaves the last chunk empty", "leaves the last", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[0] = startSend(t, 1, fx.target, fx.plasma, fx.payloadHash, 2*constants.MaxChunkData, 3)
			return src
		}},
		{"chunks in the order 1, 0", "carries chunk_index", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[1], src[2] = src[2], src[1]
			return src
		}},
		{"a repeated chunk index", "carries chunk_index", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[3] = chunkSend(t, 2, 1, fx.payloadHash, 1, payload[2*constants.MaxChunkData:])
			return src
		}},
		{"last chunk one byte short", "holds", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[3] = chunkSend(t, 2, 1, fx.payloadHash, 2, payload[2*constants.MaxChunkData:len(payload)-1])
			return src
		}},
		{"last chunk one byte long", "holds", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[3] = chunkSend(t, 2, 1, fx.payloadHash, 2, append(append([]byte(nil), payload[2*constants.MaxChunkData:]...), 0))
			return src
		}},
		{"a full-size chunk one byte short", "holds", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[1] = chunkSend(t, 0, 1, fx.payloadHash, 0, payload[:constants.MaxChunkData-1])
			return src
		}},
		{"a chunk send with the start's method", "is not a ChunkedInputChunk", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[2] = cloneBlock(src[0])
			return src
		}},
		{"a chunk send with unpackable data", "is not a ChunkedInputChunk", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			src[2].Data = []byte{1, 2}
			return src
		}},
		{"a call that names chunk sends", "names chunk sends", nil, func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock {
			f.Data = pack(t, definition.SettlementCallL2MethodName, uint32(1), fx.target, uint64(9), []byte("p"))
			return src
		}},
		{"total size above max_chunked_payload", "exceeds max_chunked_payload", func() *codec.RuntimeConfig {
			c := codec.Phase1RuntimeConfig()
			c.MaxChunkedPayload = uint32(len(payload) - 1)
			return &c
		}(), func(src []*nom.AccountBlock, f *nom.AccountBlock) []*nom.AccountBlock { return src }},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := cloneBlock(fx.f)
			src := row.edit(fx.sources(), f)
			cfg := codec.Phase1RuntimeConfig()
			if row.cfg != nil {
				cfg = *row.cfg
			}
			got, err := fx.decode(cfg, f, src)
			if !errors.Is(err, ErrAssignmentFault) {
				t.Fatalf("err = %v, want ErrAssignmentFault", err)
			}
			if errors.Is(err, ErrSourceRead) {
				t.Fatalf("err = %v, must not be ErrSourceRead", err)
			}
			if !strings.Contains(err.Error(), row.want) {
				t.Fatalf("err = %q, want it to contain %q", err, row.want)
			}
			if !reflect.DeepEqual(got, Input{}) {
				t.Fatalf("input = %+v, want zero", got)
			}
		})
	}
}

// A chain-supplied total_size sizes no allocation: a Start claiming gigabytes faults on the
// first chunk's length without the decoder reserving anything near that size.
func TestDecodeAssignedInputChunkedTotalSizeSizesNoAllocation(t *testing.T) {
	data := []byte("one small chunk")
	for _, total := range []uint64{3 << 30, 1 << 62, ^uint64(0)} {
		t.Run(fmt.Sprintf("total_size %d", total), func(t *testing.T) {
			hash := types.NewHash(data)
			s := startSend(t, 1, testHash(0x33), 1, hash, total, 1)
			c := chunkSend(t, 0, 1, hash, 0, data)
			f := chunkedUserSend(0xC0, pack(t, definition.SettlementChunkedInputFinalizeMethodName, uint32(1), hash), 0)
			cfg := codec.Phase1RuntimeConfig()
			cfg.MaxChunkedPayload = ^uint32(0)
			dm := newMomentum(9, momHash(8), []*nom.AccountBlock{f})

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := DecodeAssignedInput(1, dm, 0, f.Hash, cfg, []*nom.AccountBlock{s, c})
			runtime.ReadMemStats(&after)

			if !errors.Is(err, ErrAssignmentFault) {
				t.Fatalf("err = %v, want ErrAssignmentFault", err)
			}
			if grown := after.TotalAlloc - before.TotalAlloc; grown > 8<<20 {
				t.Fatalf("decode allocated %d bytes for total_size %d, want under 8 MiB", grown, total)
			}
		})
	}
}

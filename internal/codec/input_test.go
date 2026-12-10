package codec

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
)

func sampleInputs() []Input {
	return []Input{
		{
			SourceAccountBlockHash: fillHash(0x01),
			Args: CallL2Args{
				TargetContract: fillHash(0x02),
				PlasmaLimit:    1000,
				DepositAsset:   AssetIDFromZTS(types.ZnnTokenStandard),
				DepositAmount:  U256{31: 5},
				Payload:        []byte("call"),
			},
		},
		{
			SourceAccountBlockHash: fillHash(0x03),
			Args: DepositArgs{
				TargetContract: fillHash(0x04),
				PlasmaLimit:    2000,
				DepositAsset:   AssetIDFromZTS(types.QsrTokenStandard),
				DepositAmount:  U256{31: 6},
			},
		},
		{
			SourceAccountBlockHash: fillHash(0x13),
			Args: BuyStorageArgs{
				ContractID: fillHash(0x14),
				Bytes:      4096,
			},
		},
	}
}

func fillAddress(b byte) types.Address {
	var out types.Address
	for i := range out {
		out[i] = b
	}
	return out
}

func TestInputRoundTripAllKinds(t *testing.T) {
	for _, in := range sampleInputs() {
		in := in
		t.Run(argsTypeName(in.Args), func(t *testing.T) {
			b, err := in.Encode(Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			got, err := DecodeInput(b, Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			gotB, err := got.Encode(Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("re-encode: %v", err)
			}
			if !bytes.Equal(gotB, b) {
				t.Errorf("round trip mismatch: got %x, want %x", gotB, b)
			}
		})
	}
}

func argsTypeName(a InputArgs) string {
	switch a.(type) {
	case CallL2Args:
		return "CallL2"
	case DepositArgs:
		return "Deposit"
	case BuyStorageArgs:
		return "BuyStorage"
	default:
		return "unknown"
	}
}

func TestInputUnknownKind(t *testing.T) {
	b := []byte{0x09} // kind 9 is outside the defined kinds
	b = append(b, make([]byte, 32)...)
	if _, err := DecodeInput(b, Phase1RuntimeConfig()); !errors.Is(err, ErrInvalidKind) {
		t.Fatalf("got %v, want ErrInvalidKind", err)
	}
}

func TestInputRetiredKinds(t *testing.T) {
	for kind := byte(2); kind <= 6; kind++ {
		prefix := append([]byte{kind}, make([]byte, 32)...)
		longer := append(append([]byte{}, prefix...), make([]byte, 32)...)
		for _, payload := range [][]byte{prefix, longer} {
			if _, err := DecodeInput(payload, Phase1RuntimeConfig()); !errors.Is(err, ErrInvalidKind) {
				t.Fatalf("kind %d, %d bytes: got %v, want ErrInvalidKind", kind, len(payload), err)
			}
			got, err := CanonicalInput(payload, Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("kind %d, %d bytes: CanonicalInput: %v", kind, len(payload), err)
			}
			if !bytes.Equal(got, prefix) {
				t.Errorf("kind %d, %d bytes: CanonicalInput %x, want the 33-byte prefix %x", kind, len(payload), got, prefix)
			}
		}
	}
}

func TestInputBuyStorageZeroBytes(t *testing.T) {
	in := Input{
		SourceAccountBlockHash: fillHash(0x13),
		Args:                   BuyStorageArgs{ContractID: fillHash(0x14), Bytes: 0},
	}
	if _, err := in.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrZeroStorageBytes) {
		t.Fatalf("Encode: got %v, want ErrZeroStorageBytes", err)
	}

	valid := in
	valid.Args = BuyStorageArgs{ContractID: fillHash(0x14), Bytes: 1}
	b, err := valid.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode valid: %v", err)
	}
	for i := len(b) - 8; i < len(b); i++ {
		b[i] = 0
	}
	if _, err := DecodeInput(b, Phase1RuntimeConfig()); !errors.Is(err, ErrZeroStorageBytes) {
		t.Fatalf("DecodeInput: got %v, want ErrZeroStorageBytes", err)
	}
}

func TestInputTruncatedTail(t *testing.T) {
	// BuyStorageArgs' tail is fixed-width, so truncating its last byte hits the
	// fixed-width check (ErrTruncated) rather than a length-prefix overflow check.
	var in Input
	for _, c := range sampleInputs() {
		if _, ok := c.Args.(BuyStorageArgs); ok {
			in = c
		}
	}
	b, err := in.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	truncated := b[:len(b)-1]
	if _, err := DecodeInput(truncated, Phase1RuntimeConfig()); !errors.Is(err, ErrTruncated) {
		t.Fatalf("got %v, want ErrTruncated", err)
	}
}

func TestInputTrailingBytes(t *testing.T) {
	in := sampleInputs()[0]
	b, err := in.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b = append(b, 0x00)
	if _, err := DecodeInput(b, Phase1RuntimeConfig()); !errors.Is(err, ErrTrailingBytes) {
		t.Fatalf("got %v, want ErrTrailingBytes", err)
	}
}

func TestInputCallL2PayloadCap(t *testing.T) {
	in := sampleInputs()[0]
	args := in.Args.(CallL2Args)
	args.Payload = make([]byte, MaxCallPayload+1)
	in.Args = args
	if _, err := in.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("got %v, want ErrLimitExceeded", err)
	}
}

func TestInputNonCanonicalAssetID(t *testing.T) {
	t.Run("CallL2", func(t *testing.T) {
		in := sampleInputs()[0]
		args := in.Args.(CallL2Args)
		args.DepositAsset[0] = 0x01
		in.Args = args
		if _, err := in.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrInvalidAssetID) {
			t.Fatalf("got %v, want ErrInvalidAssetID", err)
		}
	})

	t.Run("Deposit", func(t *testing.T) {
		in := sampleInputs()[1]
		args := in.Args.(DepositArgs)
		args.DepositAsset[0] = 0x01
		in.Args = args
		if _, err := in.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrInvalidAssetID) {
			t.Fatalf("got %v, want ErrInvalidAssetID", err)
		}
	})
}

// refMerkleRoot recomputes the Merkle construction directly from sha3
// calls, never via codec.MerkleRoot, so the test does not check the
// library against itself.
func refMerkleRoot(elements [][]byte) types.Hash {
	if len(elements) == 0 {
		return types.Hash{}
	}
	level := make([]types.Hash, len(elements))
	for i, e := range elements {
		level[i] = refLeafHash(e)
	}
	for len(level) > 1 {
		next := make([]types.Hash, 0, (len(level)+1)/2)
		i := 0
		for ; i+1 < len(level); i += 2 {
			next = append(next, refNodeHash(level[i], level[i+1]))
		}
		if i < len(level) {
			next = append(next, level[i])
		}
		level = next
	}
	return level[0]
}

func TestChunkedInputFinalizeMatchesSettlement(t *testing.T) {
	rows := []struct {
		name   string
		cfg    RuntimeConfig
		src    types.Hash
		args   ChunkedInputFinalizeArgs
		wanted string
	}{
		{
			name: "fixed",
			cfg:  Phase1RuntimeConfig(),
			src:  fillHash(0x24),
			args: ChunkedInputFinalizeArgs{TargetContract: fillHash(0x25), PlasmaLimit: 100, PayloadHash: fillHash(0x26), TotalSize: 4096, ChunksHash: fillHash(0x27)},
			wanted: "08" + hex.EncodeToString(bytes.Repeat([]byte{0x24}, 32)) +
				hex.EncodeToString(bytes.Repeat([]byte{0x25}, 32)) + "0000000000000064" +
				hex.EncodeToString(bytes.Repeat([]byte{0x26}, 32)) + "0000000000001000" +
				hex.EncodeToString(bytes.Repeat([]byte{0x27}, 32)),
		},
		{
			name: "maximum",
			cfg:  func() RuntimeConfig { c := Phase1RuntimeConfig(); c.MaxChunkedPayload = math.MaxUint32; return c }(),
			src:  fillHash(0xFF),
			args: ChunkedInputFinalizeArgs{TargetContract: fillHash(0xFF), PlasmaLimit: math.MaxUint64, PayloadHash: fillHash(0xFF), TotalSize: math.MaxUint32, ChunksHash: fillHash(0xFF)},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			got, err := Input{SourceAccountBlockHash: row.src, Args: row.args}.Encode(row.cfg)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if len(got) != 145 {
				t.Fatalf("len = %d, want 145", len(got))
			}
			if row.wanted != "" && hex.EncodeToString(got) != row.wanted {
				t.Fatalf("encoding = %x, want %s", got, row.wanted)
			}
			rec := &definition.ChunkedInputRecord{
				ChunkedInputRecordKey: definition.ChunkedInputRecordKey{PayloadHash: row.args.PayloadHash},
				TargetContract:        row.args.TargetContract,
				PlasmaLimit:           row.args.PlasmaLimit,
				TotalSize:             row.args.TotalSize,
			}
			if want := rec.InputEncoding(row.src, row.args.ChunksHash); !bytes.Equal(got, want) {
				t.Fatalf("encoding = %x, go-zenon InputEncoding = %x", got, want)
			}
			in, err := DecodeInput(got, row.cfg)
			if err != nil {
				t.Fatalf("DecodeInput: %v", err)
			}
			if in.SourceAccountBlockHash != row.src || in.Args != row.args {
				t.Fatalf("DecodeInput = %+v, want %+v", in, row.args)
			}
			canon, err := CanonicalInput(got, row.cfg)
			if err != nil {
				t.Fatalf("CanonicalInput: %v", err)
			}
			if !bytes.Equal(canon, got) {
				t.Fatalf("CanonicalInput = %x, want %x", canon, got)
			}
		})
	}
}

func TestChunkedInputFinalizeBounds(t *testing.T) {
	over := ChunkedInputFinalizeArgs{TargetContract: fillHash(1), PayloadHash: fillHash(2), TotalSize: uint64(Phase1RuntimeConfig().MaxChunkedPayload) + 1}
	src := fillHash(3)
	if _, err := (Input{SourceAccountBlockHash: src, Args: over}).Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("Encode over bound: got %v, want ErrLimitExceeded", err)
	}
	raised := Phase1RuntimeConfig()
	raised.MaxChunkedPayload++
	raw, err := Input{SourceAccountBlockHash: src, Args: over}.Encode(raised)
	if err != nil {
		t.Fatalf("Encode under raised bound: %v", err)
	}
	if _, err := DecodeInput(raw, Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("DecodeInput over bound: got %v, want ErrLimitExceeded", err)
	}
	if _, err := DecodeInput(raw, raised); err != nil {
		t.Fatalf("DecodeInput under raised bound: %v", err)
	}
	if _, err := DecodeInput(raw[:144], raised); !errors.Is(err, ErrTruncated) {
		t.Fatalf("144 bytes: got %v, want ErrTruncated", err)
	}
	if _, err := DecodeInput(append(append([]byte{}, raw...), 0), raised); !errors.Is(err, ErrTrailingBytes) {
		t.Fatalf("146 bytes: got %v, want ErrTrailingBytes", err)
	}
}

func TestPayloadChunksHash(t *testing.T) {
	piece := int(constants.MaxChunkData)
	for _, n := range []int{1, piece, piece + 1, 2*piece + 100} {
		payload := make([]byte, n)
		for i := range payload {
			payload[i] = byte(i*7 + n)
		}
		var hashes []byte
		for off := 0; off < n; off += piece {
			hashes = append(hashes, crypto.Hash(payload[off:min(off+piece, n)])...)
		}
		want := types.NewHash(hashes)
		if got := PayloadChunksHash(payload); got != want {
			t.Fatalf("%d bytes: PayloadChunksHash = %x, want %x", n, got, want)
		}
		if n == piece+1 && PayloadChunksHash(payload) == types.NewHash(crypto.Hash(payload)) {
			t.Fatalf("%d bytes: PayloadChunksHash ignores the piece boundary", n)
		}
	}
}

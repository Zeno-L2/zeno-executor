package codec

import (
	"bytes"
	"encoding/hex"
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
)

func repHash(b byte) types.Hash {
	var h types.Hash
	for i := range h {
		h[i] = b
	}
	return h
}

func repAddr(b byte) types.Address {
	var a types.Address
	for i := range a {
		a[i] = b
	}
	return a
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func vectorRecords(t *testing.T) (a, b InputRecord, wantA, wantB []byte) {
	t.Helper()
	kind8Hex := "08" + strings.Repeat("24", 32) + strings.Repeat("25", 32) + "0000000000000064" + strings.Repeat("26", 32) + "0000000000001000" + strings.Repeat("27", 32)
	var fee U256
	fee[30], fee[31] = 0x01, 0x2c
	a = InputRecord{
		InputEncoding:        mustHex(t, kind8Hex),
		GlobalInputIndex:     5,
		MomentumInputOrdinal: 2,
		MomentumHeight:       100,
		MomentumTime:         1700000000,
		MomentumHash:         repHash(0x31),
		L1Sender:             repAddr(0x32),
		UsedPlasma:           21000,
		Fee:                  fee,
		RuntimeConfigHash:    repHash(0x35),
	}
	wantA = mustHex(t, "00000091"+kind8Hex+"0000000000000005"+"00000002"+"0000000000000064"+"000000006553f100"+strings.Repeat("31", 32)+strings.Repeat("32", 20)+"0000000000005208"+strings.Repeat("00", 30)+"012c"+strings.Repeat("35", 32))
	b = InputRecord{
		InputEncoding:        mustHex(t, "01"+strings.Repeat("41", 32)),
		GlobalInputIndex:     9,
		MomentumInputOrdinal: 0,
		MomentumHeight:       101,
		MomentumTime:         1700000010,
		MomentumHash:         repHash(0x33),
		L1Sender:             repAddr(0x34),
		RuntimeConfigHash:    repHash(0x36),
	}
	wantB = mustHex(t, "00000021"+"01"+strings.Repeat("41", 32)+"0000000000000009"+"00000000"+"0000000000000065"+"000000006553f10a"+strings.Repeat("33", 32)+strings.Repeat("34", 20)+strings.Repeat("00", 8)+strings.Repeat("00", 32)+strings.Repeat("36", 32))
	return
}

func TestInputRecordVectors(t *testing.T) {
	a, b, wantA, wantB := vectorRecords(t)
	if len(wantA) != 301 || len(wantB) != 189 {
		t.Fatalf("vector lengths %d, %d; want 301, 189", len(wantA), len(wantB))
	}
	if got := a.Encode(); !bytes.Equal(got, wantA) {
		t.Fatalf("A.Encode = %x, want %x", got, wantA)
	}
	if got := b.Encode(); !bytes.Equal(got, wantB) {
		t.Fatalf("B.Encode = %x, want %x", got, wantB)
	}
	v1 := NextInputChainValue(types.Hash{}, a)
	if want := crypto.Hash(make([]byte, 32), wantA); !bytes.Equal(v1[:], want) {
		t.Fatalf("v1 = %x, want %x", v1, want)
	}
	v2 := NextInputChainValue(v1, b)
	if want := crypto.Hash(v1[:], wantB); !bytes.Equal(v2[:], want) {
		t.Fatalf("v2 = %x, want %x", v2, want)
	}
}

func TestInputRecordMatchesSettlement(t *testing.T) {
	a, b, _, _ := vectorRecords(t)
	callL2, err := Input{SourceAccountBlockHash: repHash(0x61), Args: CallL2Args{
		TargetContract: repHash(0x62),
		PlasmaLimit:    5,
		DepositAsset:   AssetIDFromZTS(types.ZnnTokenStandard),
		DepositAmount:  U256{31: 7},
		Payload:        []byte("call"),
	}}.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatal(err)
	}
	var maxFee U256
	for i := range maxFee {
		maxFee[i] = 0xff
	}
	edge := InputRecord{
		InputEncoding:        callL2,
		GlobalInputIndex:     math.MaxUint64,
		MomentumInputOrdinal: math.MaxUint32,
		MomentumHeight:       math.MaxUint64,
		MomentumTime:         math.MaxUint64,
		MomentumHash:         repHash(0x63),
		L1Sender:             repAddr(0x64),
		UsedPlasma:           math.MaxUint64,
		Fee:                  maxFee,
		RuntimeConfigHash:    repHash(0x65),
	}
	rows := map[string]InputRecord{"A": a, "B": b, "zero": {}, "call l2 edge": edge}
	for name, r := range rows {
		t.Run(name, func(t *testing.T) {
			d := definition.InputRecord{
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
			if got, want := r.Encode(), d.Encode(); !bytes.Equal(got, want) {
				t.Fatalf("Encode = %x, Settlement's %x", got, want)
			}
			for _, prev := range []types.Hash{{}, repHash(0x77)} {
				if got, want := NextInputChainValue(prev, r), definition.NextInputChainValue(prev, &d); got != want {
					t.Fatalf("NextInputChainValue(%x) = %x, Settlement's %x", prev, got, want)
				}
			}
		})
	}
}

package codec

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
)

func TestWasmDeployer(t *testing.T) {
	const want = "b5dc1ed5135bea201d009ababeab2a1c516a27bf5fa4fb06639e35c2f41493c9"
	if got := WasmDeployer.String(); got != want {
		t.Fatalf("WasmDeployer = %s, want %s", got, want)
	}
}

func deployerImmutableMetadata() []byte {
	return ContractMetadata{Version: ContractMetadataVersion, UpgradePolicy: PolicyImmutable}.Encode()
}

func TestDeployerCallEncoding(t *testing.T) {
	meta := deployerImmutableMetadata()
	if len(meta) != 23 {
		t.Fatalf("metadata length = %d, want 23", len(meta))
	}
	deploy := DeployerCall{Op: DeployerDeploy, Metadata: meta, Bytecode: []byte{1, 2, 3, 4}}
	want := "00" + strings.Repeat("0", 64) + "00000017" + hex.EncodeToString(meta) + "00000004" + "01020304"
	enc := deploy.Encode()
	if len(enc) != 68 {
		t.Fatalf("encoded length = %d, want 68", len(enc))
	}
	if got := hex.EncodeToString(enc); got != want {
		t.Fatalf("encoding = %s, want %s", got, want)
	}

	id := types.Hash{0xAB}
	calls := []DeployerCall{
		deploy,
		{Op: DeployerUpgrade, ContractID: id, Bytecode: []byte{9, 9}},
		{Op: DeployerTransferOwnership, ContractID: id, Metadata: bytes.Repeat([]byte{7}, 20)},
	}
	for _, c := range calls {
		got, err := DecodeDeployerCall(c.Encode())
		if err != nil {
			t.Fatalf("op %d: decode: %v", c.Op, err)
		}
		if got.Op != c.Op || got.ContractID != c.ContractID || !bytes.Equal(got.Metadata, c.Metadata) || !bytes.Equal(got.Bytecode, c.Bytecode) {
			t.Fatalf("op %d: round trip = %+v, want %+v", c.Op, got, c)
		}
	}
}

func TestDecodeDeployerCallRejects(t *testing.T) {
	valid := DeployerCall{Op: DeployerDeploy, Metadata: deployerImmutableMetadata(), Bytecode: []byte{1, 2, 3, 4}}.Encode()
	withTrailing := append(append([]byte{}, valid...), 0)

	// metadata length one above the remaining bytes
	over := []byte{byte(DeployerDeploy)}
	over = append(over, make([]byte, 32)...)
	over = append(over, 0, 0, 0, 5, 1, 2, 3, 4)

	tests := []struct {
		name string
		in   []byte
		want error
	}{
		{"unknown op", append([]byte{3}, valid[1:]...), ErrInvalidKind},
		{"trailing byte", withTrailing, ErrTrailingBytes},
		{"empty input", nil, ErrTruncated},
		{"contract id one byte short", append([]byte{0}, make([]byte, 31)...), ErrTruncated},
		{"no metadata length", append([]byte{0}, make([]byte, 32)...), ErrTruncated},
		{"metadata length above remaining bytes", over, ErrOverflow},
		{"deploy with non-zero contract id", DeployerCall{Op: DeployerDeploy, ContractID: types.Hash{1}, Metadata: deployerImmutableMetadata(), Bytecode: []byte{1}}.Encode(), ErrDeployerRow},
		{"upgrade with metadata", DeployerCall{Op: DeployerUpgrade, ContractID: types.Hash{1}, Metadata: []byte{1}, Bytecode: []byte{1}}.Encode(), ErrDeployerRow},
		{"transfer with 19 bytes of metadata", DeployerCall{Op: DeployerTransferOwnership, ContractID: types.Hash{1}, Metadata: make([]byte, 19)}.Encode(), ErrDeployerRow},
		{"transfer with 21 bytes of metadata", DeployerCall{Op: DeployerTransferOwnership, ContractID: types.Hash{1}, Metadata: make([]byte, 21)}.Encode(), ErrDeployerRow},
		{"transfer with bytecode", DeployerCall{Op: DeployerTransferOwnership, ContractID: types.Hash{1}, Metadata: make([]byte, 20), Bytecode: []byte{1}}.Encode(), ErrDeployerRow},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeDeployerCall(tc.in)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestDecodeDeployerCallEmptyFields(t *testing.T) {
	up, err := DecodeDeployerCall(DeployerCall{Op: DeployerUpgrade, ContractID: types.Hash{1}}.Encode())
	if err != nil {
		t.Fatalf("upgrade with empty bytecode: %v", err)
	}
	if len(up.Bytecode) != 0 || len(up.Metadata) != 0 {
		t.Fatalf("fields = %+v, want empty", up)
	}
	dep, err := DecodeDeployerCall(DeployerCall{Op: DeployerDeploy, Metadata: deployerImmutableMetadata()}.Encode())
	if err != nil {
		t.Fatalf("deploy with empty bytecode: %v", err)
	}
	if len(dep.Bytecode) != 0 {
		t.Fatalf("bytecode = %x, want empty", dep.Bytecode)
	}
}

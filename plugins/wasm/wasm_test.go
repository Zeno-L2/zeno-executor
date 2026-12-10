package wasm

import (
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

func newTestPlugin(t *testing.T) *Plugin {
	t.Helper()
	p, err := New(Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func TestGenesisRootIsZero(t *testing.T) {
	root, err := recovery.GenesisRoot(newTestPlugin(t))
	if err != nil || root != (types.Hash{}) {
		t.Fatalf("GenesisRoot = %v, %v, want the zero hash", root, err)
	}
}

func TestNewRejectsEmptyNetworkName(t *testing.T) {
	if _, err := New(Config{NetworkName: "", CodeStorePath: t.TempDir()}); err == nil {
		t.Fatal("New: got nil error for empty NetworkName, want an error")
	}
}

func TestNewRejectsUnusableStorePath(t *testing.T) {
	_, err := New(Config{NetworkName: "testnet", CodeStorePath: ""})
	if err == nil || !strings.Contains(err.Error(), "code store: path is required") {
		t.Fatalf("New error = %v, want one containing %q", err, "code store: path is required")
	}
}

func TestDecodeInputChecksMaxStateValueSize(t *testing.T) {
	p := newTestPlugin(t)
	payload := encodeInput(t, codec.CallL2Args{Payload: []byte{1}})
	cfg := codec.Phase1RuntimeConfig()

	_, err := p.DecodeInput(domain.InputContext{}, payload)
	if err == nil || !strings.Contains(err.Error(), "max_state_value_size 0 is below 32") {
		t.Fatalf("DecodeInput with a zero config = %v, want one containing %q", err, "max_state_value_size 0 is below 32")
	}

	cfg.MaxStateValueSize = 31
	_, err = p.DecodeInput(domain.InputContext{RuntimeConfig: cfg}, payload)
	if err == nil || !strings.Contains(err.Error(), "max_state_value_size 31 is below 32") {
		t.Fatalf("DecodeInput with 31 = %v, want one containing %q", err, "max_state_value_size 31 is below 32")
	}

	cfg.MaxStateValueSize = 32
	if _, err := p.DecodeInput(domain.InputContext{RuntimeConfig: cfg}, payload); err != nil {
		t.Fatalf("DecodeInput with 32: %v", err)
	}
}

func TestDecodeInputFollowsRuntimeConfig(t *testing.T) {
	cfg := codec.Phase1RuntimeConfig()
	cfg.MaxCallPayload = 8193
	payload, err := codec.Input{Args: codec.CallL2Args{Payload: make([]byte, 8193)}}.Encode(cfg)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}

	p := newTestPlugin(t)
	if _, err := p.DecodeInput(domain.InputContext{RuntimeConfig: cfg}, payload); err != nil {
		t.Fatalf("DecodeInput under the raised bound: %v", err)
	}
	if _, err := p.DecodeInput(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, payload); err == nil {
		t.Fatal("DecodeInput under the Phase 1 bound: got nil error, want one")
	}
}

// encodeInput is a small test helper that builds a canonical payload
// for args.
func encodeInput(t *testing.T, args codec.InputArgs) []byte {
	t.Helper()
	b, err := codec.Input{SourceAccountBlockHash: types.Hash{}, Args: args}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode input: %v", err)
	}
	return b
}

func TestDecodeInputAcceptsDefinedKinds(t *testing.T) {
	p := newTestPlugin(t)

	payloadData := []byte("chunked payload")
	payloadHash := hashOf(crypto.Hash(payloadData))

	cases := []struct {
		name string
		args codec.InputArgs
		ctx  domain.InputContext
	}{
		{"CallL2", codec.CallL2Args{TargetContract: types.Hash{1}, PlasmaLimit: 1000}, domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}},
		{"Deposit", codec.DepositArgs{TargetContract: types.Hash{1}, PlasmaLimit: 1000}, domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}},
		{"BuyStorage", codec.BuyStorageArgs{ContractID: types.Hash{8}, Bytes: 4096}, domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}},
		{"ChunkedInputFinalize", codec.ChunkedInputFinalizeArgs{TargetContract: types.Hash{1}, PlasmaLimit: 1000, PayloadHash: payloadHash, TotalSize: uint64(len(payloadData))}, domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), SourceData: payloadData}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload := encodeInput(t, tc.args)
			got, err := p.DecodeInput(tc.ctx, payload)
			if err != nil {
				t.Fatalf("DecodeInput: %v", err)
			}
			in, ok := got.(Input)
			if !ok {
				t.Fatalf("DecodeInput: got %T, want wasm.Input", got)
			}
			if in.Unsupported {
				t.Fatal("DecodeInput: Unsupported = true for an implemented kind")
			}
			if in.Args.Kind() != tc.args.Kind() {
				t.Fatalf("DecodeInput: kind = %d, want %d", in.Args.Kind(), tc.args.Kind())
			}
		})
	}
}

func TestDecodeInputUnsupportedKindNoError(t *testing.T) {
	p := newTestPlugin(t)

	// input_kind 2 to 6 (retired) and 9 are outside the implemented set
	// {0, 1, 7, 8}; the tail is irrelevant since codec.DecodeInput
	// rejects on the kind byte before reading it.
	for _, kind := range []byte{2, 3, 4, 5, 6, 9} {
		prefix := append([]byte{kind}, make([]byte, 32)...)
		for _, payload := range [][]byte{prefix, append(append([]byte{}, prefix...), make([]byte, 52)...)} {
			got, err := p.DecodeInput(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, payload)
			if err != nil {
				t.Fatalf("kind %d, %d bytes: DecodeInput: got error %v, want nil (unsupported kind is a value, not a halt)", kind, len(payload), err)
			}
			in, ok := got.(Input)
			if !ok {
				t.Fatalf("kind %d, %d bytes: DecodeInput: got %T, want wasm.Input", kind, len(payload), got)
			}
			if !in.Unsupported {
				t.Fatalf("kind %d, %d bytes: DecodeInput: Unsupported = false, want true", kind, len(payload))
			}
		}
	}
}

func TestApplyRetiredKindsUnsupported(t *testing.T) {
	p := newTestPlugin(t)

	for kind := byte(2); kind <= 6; kind++ {
		prefix := append([]byte{kind}, make([]byte, 32)...)
		for _, payload := range [][]byte{prefix, append(append([]byte{}, prefix...), make([]byte, 52)...)} {
			state := &mapState{}
			in, err := p.DecodeInput(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: 3, L1Sender: types.Address{1}}, payload)
			if err != nil {
				t.Fatalf("kind %d, %d bytes: DecodeInput: %v", kind, len(payload), err)
			}
			eff, err := p.Apply(state, in)
			if err != nil {
				t.Fatalf("kind %d, %d bytes: Apply: %v", kind, len(payload), err)
			}
			if eff.Status != codec.StatusUnsupportedOperation {
				t.Fatalf("kind %d, %d bytes: Status = %v, want StatusUnsupportedOperation", kind, len(payload), eff.Status)
			}
			if eff.GasUsed != 0 || eff.ContractID != (types.Hash{}) || eff.CodeHash != (types.Hash{}) {
				t.Fatalf("kind %d, %d bytes: GasUsed/ContractID/CodeHash = %d/%x/%x, want 0/zero/zero", kind, len(payload), eff.GasUsed, eff.ContractID, eff.CodeHash)
			}
			if len(eff.OutboxMessages) != 0 {
				t.Fatalf("kind %d, %d bytes: OutboxMessages = %+v, want none", kind, len(payload), eff.OutboxMessages)
			}
			if len(state.reads) != 0 {
				t.Fatalf("kind %d, %d bytes: reads = %v, want none", kind, len(payload), state.reads)
			}
		}
	}
}

// A kind-8 input decodes as a defined kind only with SourceData.
func TestDecodeInputChunkedFinalizeRequiresSourceData(t *testing.T) {
	p := newTestPlugin(t)
	payload := encodeInput(t, codec.ChunkedInputFinalizeArgs{TargetContract: types.Hash{1}, PlasmaLimit: 1000, PayloadHash: types.Hash{2}, TotalSize: 4096})
	if _, err := p.DecodeInput(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, payload); err == nil || !strings.Contains(err.Error(), "requires non-empty SourceData") {
		t.Fatalf("DecodeInput without SourceData: got %v, want a requires non-empty SourceData error", err)
	}
	got, err := p.DecodeInput(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), SourceData: make([]byte, 4096)}, payload)
	if err != nil {
		t.Fatalf("DecodeInput: %v", err)
	}
	in, ok := got.(Input)
	if !ok || in.Unsupported {
		t.Fatalf("DecodeInput: got %T, Unsupported = %v, want a supported wasm.Input", got, ok && in.Unsupported)
	}
	if _, ok := in.Args.(codec.ChunkedInputFinalizeArgs); !ok {
		t.Fatalf("DecodeInput: Args = %T, want codec.ChunkedInputFinalizeArgs", in.Args)
	}
}

func TestDecodeInputHaltsOnMalformedEncoding(t *testing.T) {
	p := newTestPlugin(t)

	if _, err := p.DecodeInput(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, []byte{}); err == nil {
		t.Fatal("DecodeInput: got nil error for a truncated payload, want a halt error")
	}

	// A kind-7 input whose bytes is zero is not a canonical encoding.
	zeroBytes := append([]byte{7}, make([]byte, 32+32+8)...)
	if _, err := p.DecodeInput(domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig()}, zeroBytes); err == nil {
		t.Fatal("DecodeInput: got nil error for a BuyStorage input with bytes = 0, want a halt error")
	}
}

func TestDecodeInputHaltsOnUnexpectedSourceData(t *testing.T) {
	p := newTestPlugin(t)

	args := codec.CallL2Args{TargetContract: types.Hash{1}, PlasmaLimit: 1000}
	payload := encodeInput(t, args)
	ctx := domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), SourceData: []byte("not allowed on kind 0")}

	if _, err := p.DecodeInput(ctx, payload); err == nil {
		t.Fatal("DecodeInput: got nil error for SourceData on a non-kind-8 input, want a halt error")
	}
}

func TestChainIDMatchesFormulaAndIsPerNetwork(t *testing.T) {
	p1, err := New(Config{NetworkName: "mainnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p1.Close() })
	want := hashOf(crypto.Hash([]byte("ZENON_WASM_L2:"), []byte("mainnet")))
	if p1.chainID != want {
		t.Fatalf("chainID = %x, want %x", p1.chainID, want)
	}

	p2, err := New(Config{NetworkName: "mainnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p2.Close() })
	if p1.chainID != p2.chainID {
		t.Fatalf("chainID is not deterministic across constructions for the same network: %x != %x", p1.chainID, p2.chainID)
	}

	p3, err := New(Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p3.Close() })
	if p1.chainID == p3.chainID {
		t.Fatal("chainID is the same for two different network names, want distinct")
	}
}

func TestApplyUnsupportedKind(t *testing.T) {
	p := newTestPlugin(t)

	eff, err := p.Apply(nil, Input{Unsupported: true})
	if err != nil {
		t.Fatalf("Apply: got error %v, want nil", err)
	}
	if eff.Status != codec.StatusUnsupportedOperation {
		t.Fatalf("Status = %v, want StatusUnsupportedOperation", eff.Status)
	}
	if eff.GasUsed != 0 {
		t.Fatalf("GasUsed = %d, want 0", eff.GasUsed)
	}
	if eff.ContractID != (types.Hash{}) {
		t.Fatalf("ContractID = %x, want zero", eff.ContractID)
	}
	if eff.CodeHash != (types.Hash{}) {
		t.Fatalf("CodeHash = %x, want zero", eff.CodeHash)
	}
	if len(eff.OutboxMessages) != 0 {
		t.Fatalf("OutboxMessages = %v, want none", eff.OutboxMessages)
	}
}

func TestApplyRejectsForeignInputType(t *testing.T) {
	p := newTestPlugin(t)
	if _, err := p.Apply(nil, "not a wasm.Input"); err == nil {
		t.Fatal("Apply: got nil error for a foreign Input type, want an error")
	}
}

func TestPluginClose(t *testing.T) {
	p, err := New(Config{NetworkName: "testnet", CodeStorePath: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: got error %v, want nil", err)
	}
}

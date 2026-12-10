package reader

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/keys"
)

// fakeContext is a domain.ReadContext over inputs in ascending global
// index order, a leaf map and a map of chunked payloads. Its index
// reads follow the gateway's rules: only a successful call to
// WASM_DEPLOYER whose payload decodes is a deploy, upgrade or ownership
// transfer.
type fakeContext struct {
	inputs []domain.IndexedInput
	leaves map[domain.Path][]byte
	chunks map[uint64][]byte
	reads  []domain.Path
	// ownerErr is returned by LastOwnerInput when set.
	ownerErr error
	// codeAt and ownerAt name the input FirstCodeInput and
	// LastOwnerInput return for a key, in place of the index rules.
	codeAt  map[types.Hash]uint64
	ownerAt map[types.Hash]uint64
}

func newFake() *fakeContext {
	return &fakeContext{leaves: map[domain.Path][]byte{}, chunks: map[uint64][]byte{}}
}

func h32(b ...[]byte) types.Hash {
	var h types.Hash
	copy(h[:], crypto.Hash(b...))
	return h
}

func (f *fakeContext) RuntimeConfig() codec.RuntimeConfig { return codec.Phase1RuntimeConfig() }

func (f *fakeContext) Read(p domain.Path) ([]byte, bool, error) {
	f.reads = append(f.reads, p)
	v, ok := f.leaves[p]
	return v, ok, nil
}

func (f *fakeContext) visit(match func(domain.IndexedInput) bool, before uint64, fn func(domain.IndexedInput) (bool, error)) error {
	for i := len(f.inputs) - 1; i >= 0; i-- {
		in := f.inputs[i]
		if in.GlobalInputIndex >= before || !match(in) {
			continue
		}
		if more, err := fn(in); err != nil || !more {
			return err
		}
	}
	return nil
}

func (f *fakeContext) InputsBySender(sender types.Address, before uint64, fn func(domain.IndexedInput) (bool, error)) error {
	return f.visit(func(in domain.IndexedInput) bool { return in.Sender == sender }, before, fn)
}

// deployerCall returns the call of a successful input to
// WASM_DEPLOYER, from a CallL2's payload or a chunked payload.
func (f *fakeContext) deployerCall(in domain.IndexedInput) (codec.DeployerCall, bool) {
	if in.Receipt.Status != codec.StatusSuccess {
		return codec.DeployerCall{}, false
	}
	dec, err := codec.DecodeInput(in.InputData, codec.Phase1RuntimeConfig())
	if err != nil {
		return codec.DeployerCall{}, false
	}
	var payload []byte
	switch a := dec.Args.(type) {
	case codec.CallL2Args:
		if a.TargetContract != codec.WasmDeployer {
			return codec.DeployerCall{}, false
		}
		payload = a.Payload
	case codec.ChunkedInputFinalizeArgs:
		if a.TargetContract != codec.WasmDeployer {
			return codec.DeployerCall{}, false
		}
		var ok bool
		if payload, ok = f.chunks[in.GlobalInputIndex]; !ok {
			return codec.DeployerCall{}, false
		}
	default:
		return codec.DeployerCall{}, false
	}
	call, err := codec.DecodeDeployerCall(payload)
	return call, err == nil
}

func (f *fakeContext) Deploys(deployer types.Address, before uint64, fn func(domain.IndexedInput) (bool, error)) error {
	return f.visit(func(in domain.IndexedInput) bool {
		call, ok := f.deployerCall(in)
		return ok && in.Sender == deployer && call.Op == codec.DeployerDeploy
	}, before, fn)
}

func (f *fakeContext) LastOwnerInput(contract types.Hash) (domain.IndexedInput, bool, error) {
	if f.ownerErr != nil {
		return domain.IndexedInput{}, false, f.ownerErr
	}
	if g, ok := f.ownerAt[contract]; ok {
		return f.inputs[g-1], true, nil
	}
	var out domain.IndexedInput
	found := false
	_ = f.visit(func(in domain.IndexedInput) bool {
		call, ok := f.deployerCall(in)
		return ok && (call.Op == codec.DeployerDeploy || call.Op == codec.DeployerTransferOwnership) && in.Receipt.ContractID == contract
	}, math.MaxUint64, func(in domain.IndexedInput) (bool, error) {
		out, found = in, true
		return false, nil
	})
	return out, found, nil
}

func (f *fakeContext) FirstCodeInput(h types.Hash) (domain.IndexedInput, bool, error) {
	if g, ok := f.codeAt[h]; ok {
		return f.inputs[g-1], true, nil
	}
	for _, in := range f.inputs {
		call, ok := f.deployerCall(in)
		if ok && (call.Op == codec.DeployerDeploy || call.Op == codec.DeployerUpgrade) && types.NewHash(call.Bytecode) == h {
			return in, true, nil
		}
	}
	return domain.IndexedInput{}, false, nil
}

func (f *fakeContext) ChunkData(g uint64) ([]byte, error) {
	d, ok := f.chunks[g]
	if !ok {
		return nil, fmt.Errorf("no chunk for input %d", g)
	}
	return d, nil
}

// add appends an input and returns its global index.
func (f *fakeContext) add(sender types.Address, args codec.InputArgs, status codec.Status, contract types.Hash) uint64 {
	g := uint64(len(f.inputs)) + 1
	data, err := codec.Input{SourceAccountBlockHash: h32([]byte{byte(g)}), Args: args}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		panic(err)
	}
	f.inputs = append(f.inputs, domain.IndexedInput{
		GlobalInputIndex: g,
		BatchID:          g / 4,
		SendHash:         h32([]byte{byte(g), 1}),
		Sender:           sender,
		InputData:        data,
		Receipt:          codec.Receipt{Status: status, ContractID: contract},
	})
	return g
}

// send appends an input to WASM_DEPLOYER that carries call, as a
// chunked input or a CallL2, and returns its global index.
func (f *fakeContext) send(sender types.Address, call codec.DeployerCall, chunked bool, status codec.Status, contract types.Hash) uint64 {
	payload := call.Encode()
	if !chunked {
		return f.add(sender, codec.CallL2Args{TargetContract: codec.WasmDeployer, Payload: payload}, status, contract)
	}
	g := f.add(sender, codec.ChunkedInputFinalizeArgs{TargetContract: codec.WasmDeployer, PayloadHash: types.NewHash(payload), TotalSize: uint64(len(payload))}, status, contract)
	f.chunks[g] = payload
	return g
}

// deploy appends a successful DEPLOY of bytecode whose metadata names
// owner.
func (f *fakeContext) deploy(sender, owner types.Address, bytecode []byte, contract types.Hash, chunked bool) uint64 {
	meta := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable, Owner: owner}.Encode()
	return f.send(sender, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: meta, Bytecode: bytecode}, chunked, codec.StatusSuccess, contract)
}

// upgrade appends a successful UPGRADE of contract to bytecode.
func (f *fakeContext) upgrade(sender types.Address, contract types.Hash, bytecode []byte, chunked bool) uint64 {
	return f.send(sender, codec.DeployerCall{Op: codec.DeployerUpgrade, ContractID: contract, Bytecode: bytecode}, chunked, codec.StatusSuccess, contract)
}

// transfer appends a successful TRANSFER_OWNERSHIP of contract to to.
func (f *fakeContext) transfer(sender types.Address, contract types.Hash, to types.Address, chunked bool) uint64 {
	return f.send(sender, codec.DeployerCall{Op: codec.DeployerTransferOwnership, ContractID: contract, Metadata: to[:]}, chunked, codec.StatusSuccess, contract)
}

func (f *fakeContext) setLeaf(contract types.Hash, key, v []byte) {
	f.leaves[keys.Derive(contract, key)] = v
}

func view(t *testing.T, name string) domain.View {
	t.Helper()
	for _, v := range New("test").Views() {
		if v.Name == name {
			return v
		}
	}
	t.Fatalf("no view %s", name)
	return domain.View{}
}

func addr(b byte) types.Address { return types.Address{0xA0, b} }

func contractOf(t *testing.T, f *fakeContext, id types.Hash) (contractJSON, error) {
	t.Helper()
	res, err := view(t, "contract").Read(f, map[string]any{"contractId": id})
	if err != nil {
		return contractJSON{}, err
	}
	return res.(contractJSON), nil
}

func TestDescribeInput(t *testing.T) {
	src := types.Hash{0x51}
	target := types.Hash{0xC0}
	asset := codec.AssetID{31: 7}
	head := func(name string, kind int) string {
		return fmt.Sprintf(`{"kind":%q,"inputKind":%d,"sourceAccountBlockHash":%q`, name, kind, src)
	}
	assetHex := hex.EncodeToString(asset[:])
	cases := []struct {
		args codec.InputArgs
		want string
	}{
		{codec.CallL2Args{TargetContract: target, PlasmaLimit: 5000, DepositAsset: asset, DepositAmount: codec.U256{31: 5}, Payload: []byte{0xAB, 0xCD}},
			head("CallL2", 0) + fmt.Sprintf(`,"targetContract":%q,"plasmaLimit":"5000","depositAsset":%q,"depositAmount":"5","payload":"abcd"}`, target, assetHex)},
		{codec.DepositArgs{TargetContract: target, PlasmaLimit: 7, DepositAsset: asset, DepositAmount: codec.U256{30: 1}},
			head("Deposit", 1) + fmt.Sprintf(`,"targetContract":%q,"plasmaLimit":"7","depositAsset":%q,"depositAmount":"256"}`, target, assetHex)},
		{codec.BuyStorageArgs{ContractID: types.Hash{4}, Bytes: 1 << 40},
			head("BuyStorage", 7) + fmt.Sprintf(`,"contractId":%q,"bytes":"1099511627776"}`, types.Hash{4})},
		{codec.ChunkedInputFinalizeArgs{TargetContract: target, PlasmaLimit: 9, PayloadHash: types.Hash{6}, TotalSize: 4096},
			head("ChunkedInputFinalize", 8) + fmt.Sprintf(`,"targetContract":%q,"plasmaLimit":"9","payloadHash":%q,"totalSize":"4096"}`, target, types.Hash{6})},
	}
	r := New("test")
	for _, c := range cases {
		data, err := codec.Input{SourceAccountBlockHash: src, Args: c.args}.Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.DescribeInput(data, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("kind %d: %v", c.args.Kind(), err)
		}
		enc, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		if string(enc) != c.want {
			t.Errorf("kind %d:\n got %s\nwant %s", c.args.Kind(), enc, c.want)
		}
	}
	// Kind 6 has no description, whether the codec decodes it or not.
	retired := append([]byte{6}, make([]byte, 84)...)
	if _, err := r.DescribeInput(retired, codec.Phase1RuntimeConfig()); err == nil {
		t.Fatal("a kind 6 encoding was described")
	}
	bad := append([]byte{9}, src[:]...)
	if _, err := r.DescribeInput(bad, codec.Phase1RuntimeConfig()); !errors.Is(err, codec.ErrInvalidKind) {
		t.Fatalf("kind 9: err = %v, want ErrInvalidKind", err)
	}
	if _, err := r.DescribeInput([]byte{0}, codec.Phase1RuntimeConfig()); err == nil {
		t.Fatal("a truncated input decoded")
	}
}

// An input encoded under a raised max_call_payload describes under that
// config and fails under the Phase 1 one.
func TestDescribeInputUsesGivenConfig(t *testing.T) {
	raised := codec.Phase1RuntimeConfig()
	raised.MaxCallPayload = 8193
	data, err := codec.Input{SourceAccountBlockHash: types.Hash{0x51}, Args: codec.CallL2Args{Payload: make([]byte, 8193)}}.Encode(raised)
	if err != nil {
		t.Fatal(err)
	}
	r := New("test")
	if _, err := r.DescribeInput(data, raised); err != nil {
		t.Fatalf("DescribeInput under the raised config: %v", err)
	}
	if _, err := r.DescribeInput(data, codec.Phase1RuntimeConfig()); !errors.Is(err, codec.ErrLimitExceeded) {
		t.Fatalf("DescribeInput under the Phase 1 config = %v, want ErrLimitExceeded", err)
	}
}

func TestChainIDAndProfiles(t *testing.T) {
	r := New("test")
	want := h32([]byte("ZENON_WASM_L2:"), []byte("test"))
	if r.ChainID() != any(want) {
		t.Fatalf("chain id = %v, want %v", r.ChainID(), want)
	}
	if p := r.Profiles(); len(p) != 1 || p[0].Name != "contracts/1" || p[0].Features["nativeAddresses"] || !p[0].Features["deposits"] {
		t.Fatalf("profiles = %+v", p)
	}
	var names []string
	for _, v := range r.Views() {
		names = append(names, v.Name)
	}
	if strings.Join(names, ",") != "contract,storage,contractsByDeployer,module" {
		t.Fatalf("views = %v", names)
	}
}

func TestContractView(t *testing.T) {
	id := types.Hash{0xC1}
	t.Run("read order", func(t *testing.T) {
		f := newFake()
		if _, err := contractOf(t, f, id); err != nil {
			t.Fatal(err)
		}
		var want []domain.Path
		for _, k := range [][]byte{keys.CodeHash, keys.PreCodeHash, keys.UpgradePolicy, keys.Owner, keys.Quota} {
			want = append(want, keys.Derive(id, k))
		}
		if !slices.Equal(f.reads, want) {
			t.Fatalf("reads = %x, want %x", f.reads, want)
		}
	})
	t.Run("undeployed", func(t *testing.T) {
		res, err := contractOf(t, newFake(), id)
		if err != nil {
			t.Fatal(err)
		}
		enc, _ := json.Marshal(res)
		const want = `{"codeHash":null,"sourceCodeHash":null,"upgradePolicy":null,"owner":null,"ownerCaller":null,"quota":null,"nativeAddress":null}`
		if string(enc) != want {
			t.Fatalf("got %s", enc)
		}
	})
	t.Run("quota", func(t *testing.T) {
		f := newFake()
		code, pre := types.Hash{1}, types.Hash{2}
		f.setLeaf(id, keys.CodeHash, code[:])
		f.setLeaf(id, keys.PreCodeHash, pre[:])
		f.setLeaf(id, keys.UpgradePolicy, []byte{0})
		res, err := contractOf(t, f, id)
		if err != nil {
			t.Fatal(err)
		}
		if res.Quota == nil || *res.Quota != (quotaJSON{}) {
			t.Fatalf("absent quota leaf: %+v", res.Quota)
		}
		q := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, 1<<40), 77)
		f.setLeaf(id, keys.Quota, q)
		res, err = contractOf(t, f, id)
		if err != nil {
			t.Fatal(err)
		}
		enc, _ := json.Marshal(res)
		want := fmt.Sprintf(`{"codeHash":%q,"sourceCodeHash":%q,"upgradePolicy":"IMMUTABLE","owner":null,"ownerCaller":null,"quota":{"purchased":"1099511627776","used":"77"},"nativeAddress":null}`, code, pre)
		if string(enc) != want {
			t.Fatalf("got %s\nwant %s", enc, want)
		}
	})
	t.Run("wrong width", func(t *testing.T) {
		for _, c := range []struct {
			name string
			key  []byte
			v    []byte
		}{
			{"CodeHash", keys.CodeHash, make([]byte, 31)},
			{"PreCodeHash", keys.PreCodeHash, make([]byte, 33)},
			{"UpgradePolicy", keys.UpgradePolicy, []byte{0, 0}},
			{"UpgradePolicy value", keys.UpgradePolicy, []byte{2}},
			{"Owner", keys.Owner, make([]byte, 20)},
			{"Quota", keys.Quota, make([]byte, 15)},
		} {
			f := newFake()
			f.setLeaf(id, c.key, c.v)
			if _, err := contractOf(t, f, id); err == nil || !strings.Contains(err.Error(), id.String()) {
				t.Errorf("%s: err = %v, want an error naming the contract", c.name, err)
			}
		}
	})
}

func TestOwner(t *testing.T) {
	bytecode := []byte("module")
	d, o1, o2, n := addr(1), addr(2), addr(3), addr(4)
	c1, c2 := types.Hash{0xC1}, types.Hash{0xC2}

	t.Run("deploy metadata", func(t *testing.T) {
		for _, chunked := range []bool{true, false} {
			f := newFake()
			f.deploy(d, o1, bytecode, c1, chunked)
			got, err := ownerOf(f, c1, keys.Caller(o1))
			if err != nil || got != o1 {
				t.Fatalf("chunked %v: owner = %v, %v; want %v", chunked, got, err, o1)
			}
		}
	})
	t.Run("transfer is newest", func(t *testing.T) {
		for _, chunked := range []bool{true, false} {
			f := newFake()
			f.deploy(d, o1, bytecode, c1, true)
			f.transfer(o1, c1, n, chunked)
			got, err := ownerOf(f, c1, keys.Caller(n))
			if err != nil || got != n {
				t.Fatalf("chunked %v: owner = %v, %v; want %v", chunked, got, err, n)
			}
		}
	})
	t.Run("redeploy of one bytecode", func(t *testing.T) {
		f := newFake()
		f.deploy(d, o1, bytecode, c1, true)
		f.deploy(d, o2, bytecode, c2, true)
		if got, err := ownerOf(f, c1, keys.Caller(o1)); err != nil || got != o1 {
			t.Fatalf("first contract: owner = %v, %v; want %v", got, err, o1)
		}
		if got, err := ownerOf(f, c2, keys.Caller(o2)); err != nil || got != o2 {
			t.Fatalf("second contract: owner = %v, %v; want %v", got, err, o2)
		}
	})
	t.Run("failed caller check", func(t *testing.T) {
		f := newFake()
		f.deploy(d, o1, bytecode, c1, true)
		_, err := ownerOf(f, c1, keys.Caller(o2))
		if err == nil || !strings.Contains(err.Error(), c1.String()) {
			t.Fatalf("err = %v, want an error naming the contract", err)
		}
		if errors.Is(err, domain.ErrInvalidParams) || errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("err wraps a sentinel: %v", err)
		}
	})
	t.Run("missing payload", func(t *testing.T) {
		f := newFake()
		g := f.deploy(d, o1, bytecode, c1, true)
		delete(f.chunks, g)
		f.ownerAt = map[types.Hash]uint64{c1: g}
		if _, err := ownerOf(f, c1, keys.Caller(o1)); err == nil || !strings.Contains(err.Error(), c1.String()) {
			t.Fatalf("err = %v, want an error naming the contract", err)
		}
	})
	t.Run("an upgrade is not an owner input", func(t *testing.T) {
		f := newFake()
		f.deploy(d, o1, bytecode, c1, true)
		f.ownerAt = map[types.Hash]uint64{c1: f.upgrade(o1, c1, []byte("module-two"), true)}
		if _, err := ownerOf(f, c1, keys.Caller(o1)); err == nil || !strings.Contains(err.Error(), "is an upgrade") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("no owner input", func(t *testing.T) {
		f := newFake()
		if _, err := ownerOf(f, c1, keys.Caller(o1)); err == nil || !strings.Contains(err.Error(), c1.String()) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("undecodable metadata", func(t *testing.T) {
		f := newFake()
		f.send(d, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: []byte{9}, Bytecode: bytecode}, true, codec.StatusSuccess, c1)
		if _, err := ownerOf(f, c1, keys.Caller(o1)); err == nil {
			t.Fatal("undecodable metadata gave an owner")
		}
	})
	t.Run("context error passes through", func(t *testing.T) {
		f := newFake()
		f.ownerErr = &ctxErr{"budget"}
		_, err := ownerOf(f, c1, keys.Caller(o1))
		var ce *ctxErr
		if !errors.As(err, &ce) {
			t.Fatalf("err = %v, want the context error", err)
		}
	})
}

type ctxErr struct{ msg string }

func (e *ctxErr) Error() string { return e.msg }

// moduleOf reads the module view for h.
func moduleOf(t *testing.T, f *fakeContext, h types.Hash) ([]byte, error) {
	t.Helper()
	res, err := view(t, "module").Read(f, map[string]any{"sourceCodeHash": h})
	if err != nil {
		return nil, err
	}
	m := res.(moduleJSON)
	if m.SourceCodeHash != h {
		t.Fatalf("sourceCodeHash = %v, want %v", m.SourceCodeHash, h)
	}
	return m.Module, nil
}

func TestModuleView(t *testing.T) {
	d := addr(1)
	full := []byte("alpha-beta-gamma")
	code := types.NewHash(full)
	c1 := types.Hash{0xC1}

	t.Run("deploy", func(t *testing.T) {
		f := newFake()
		f.deploy(d, d, full, c1, true)
		got, err := moduleOf(t, f, code)
		if err != nil || string(got) != string(full) {
			t.Fatalf("module = %q, %v", got, err)
		}
	})
	t.Run("upgrade", func(t *testing.T) {
		f := newFake()
		f.deploy(d, d, []byte("first"), c1, true)
		f.upgrade(d, c1, full, true)
		got, err := moduleOf(t, f, code)
		if err != nil || string(got) != string(full) {
			t.Fatalf("module = %q, %v", got, err)
		}
	})
	t.Run("the older of two deploys", func(t *testing.T) {
		f := newFake()
		f.deploy(d, d, full, c1, true)
		f.deploy(addr(2), addr(2), full, types.Hash{0xC2}, true)
		if got, err := moduleOf(t, f, code); err != nil || string(got) != string(full) {
			t.Fatalf("module = %q, %v", got, err)
		}
		if first, _, _ := f.FirstCodeInput(code); first.GlobalInputIndex != 1 {
			t.Fatalf("first code input = %d, want 1", first.GlobalInputIndex)
		}
	})
	t.Run("a failed deploy is not a deploy", func(t *testing.T) {
		f := newFake()
		f.send(d, codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: []byte{}, Bytecode: full}, true, codec.StatusValidationFailed, c1)
		if _, err := moduleOf(t, f, code); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})
	t.Run("failures", func(t *testing.T) {
		missing := newFake()
		missing.codeAt = map[types.Hash]uint64{code: missing.deploy(d, d, full, c1, true)}
		delete(missing.chunks, 1)

		notCall := newFake()
		g := notCall.deploy(d, d, full, c1, true)
		notCall.chunks[g] = []byte{0xFF}
		notCall.codeAt = map[types.Hash]uint64{code: g}

		transfer := newFake()
		transfer.codeAt = map[types.Hash]uint64{code: transfer.transfer(d, c1, d, true)}

		mismatch := newFake()
		mismatch.codeAt = map[types.Hash]uint64{code: mismatch.deploy(d, d, []byte("other"), c1, true)}

		for name, f := range map[string]*fakeContext{"missing payload": missing, "not a deployer call": notCall, "transfer": transfer, "hash mismatch": mismatch} {
			_, err := moduleOf(t, f, code)
			if err == nil || !strings.Contains(err.Error(), code.String()) && name != "missing payload" {
				t.Errorf("%s: err = %v, want an error naming the code hash", name, err)
			}
			if errors.Is(err, domain.ErrNotFound) || errors.Is(err, domain.ErrInvalidParams) {
				t.Errorf("%s: err wraps a sentinel: %v", name, err)
			}
		}
		_, err := moduleOf(t, newFake(), code)
		if !errors.Is(err, domain.ErrNotFound) || !strings.Contains(err.Error(), code.String()) {
			t.Fatalf("not found: err = %v", err)
		}
	})
}

func TestStorageView(t *testing.T) {
	f := newFake()
	id := types.Hash{0xC1}
	f.setLeaf(id, []byte("k"), []byte{})
	f.setLeaf(id, []byte("v"), []byte{0xAB})
	read := func(key string) string {
		res, err := view(t, "storage").Read(f, map[string]any{"contractId": id, "key": []byte(key)})
		if err != nil {
			t.Fatal(err)
		}
		enc, _ := json.Marshal(res)
		return string(enc)
	}
	if got := read("k"); got != `{"present":true,"value":""}` {
		t.Fatalf("present-empty: %s", got)
	}
	if got := read("v"); got != `{"present":true,"value":"ab"}` {
		t.Fatalf("present: %s", got)
	}
	if got := read("zz"); got != `{"present":false,"value":null}` {
		t.Fatalf("absent: %s", got)
	}
}

func TestContractsByDeployer(t *testing.T) {
	d := addr(1)
	f := newFake()
	var gs []uint64
	for i := 0; i < 101; i++ {
		gs = append(gs, f.deploy(d, d, []byte{byte(i)}, types.Hash{0xC0, byte(i)}, true))
	}
	f.deploy(addr(2), addr(2), []byte{0xFF}, types.Hash{0xCF}, true)
	read := func(args map[string]any) (deployerJSON, error) {
		res, err := view(t, "contractsByDeployer").Read(f, args)
		if err != nil {
			return deployerJSON{}, err
		}
		return res.(deployerJSON), nil
	}
	p1, err := read(map[string]any{"address": d})
	if err != nil {
		t.Fatal(err)
	}
	if len(p1.Contracts) != 100 || p1.Contracts[0].GlobalInputIndex != domain.U64(gs[100]) || p1.Contracts[99].GlobalInputIndex != domain.U64(gs[1]) {
		t.Fatalf("page 1: %d contracts, first %d, last %d", len(p1.Contracts), p1.Contracts[0].GlobalInputIndex, p1.Contracts[99].GlobalInputIndex)
	}
	if p1.Contracts[0].ContractID != (types.Hash{0xC0, 100}) {
		t.Fatalf("contractId = %v", p1.Contracts[0].ContractID)
	}
	if p1.NextCursor == nil || binary.BigEndian.Uint64(*p1.NextCursor) != gs[1] {
		t.Fatalf("nextCursor = %v", p1.NextCursor)
	}
	p2, err := read(map[string]any{"address": d, "cursor": []byte(*p1.NextCursor)})
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Contracts) != 1 || p2.Contracts[0].GlobalInputIndex != domain.U64(gs[0]) || p2.NextCursor != nil {
		t.Fatalf("page 2 = %+v", p2)
	}
	if _, err := read(map[string]any{"address": d, "cursor": make([]byte, 7)}); !errors.Is(err, domain.ErrInvalidParams) {
		t.Fatalf("7-byte cursor: err = %v, want ErrInvalidParams", err)
	}
	none, err := read(map[string]any{"address": addr(3)})
	if err != nil {
		t.Fatal(err)
	}
	if enc, _ := json.Marshal(none); string(enc) != `{"contracts":[],"nextCursor":null}` {
		t.Fatalf("no deploys: %s", enc)
	}
}

func TestCode(t *testing.T) {
	d := addr(1)
	full := []byte("alpha-beta-gamma")
	code := types.NewHash(full)
	f := newFake()
	f.deploy(d, d, full, types.Hash{0xC1}, true)

	var src domain.CodeSource = New("testnet")
	got, err := src.Code(f, code)
	if err != nil || string(got) != string(full) {
		t.Fatalf("Code = %q, %v", got, err)
	}
	want, err := moduleOf(t, f, code)
	if err != nil || string(got) != string(want) {
		t.Fatalf("Code differs from the module view: %q vs %q, %v", got, want, err)
	}
	if _, err := src.Code(f, types.Hash{0xFF}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("unknown hash: err = %v, want ErrNotFound", err)
	}
}

// TestDeployerCallTarget checks that a payload that decodes as a
// DeployerCall is read only from an input addressed to WASM_DEPLOYER.
func TestDeployerCallTarget(t *testing.T) {
	d := addr(1)
	bytecode := []byte("module")
	code := types.NewHash(bytecode)
	c1, other := types.Hash{0xC1}, types.Hash{0xC0}
	meta := codec.ContractMetadata{Version: codec.ContractMetadataVersion, UpgradePolicy: codec.PolicyOwnerUpgradeable, Owner: d}.Encode()
	payload := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: meta, Bytecode: bytecode}.Encode()

	for _, chunked := range []bool{true, false} {
		f := newFake()
		var g uint64
		if chunked {
			g = f.add(d, codec.ChunkedInputFinalizeArgs{TargetContract: other, PayloadHash: types.NewHash(payload), TotalSize: uint64(len(payload))}, codec.StatusSuccess, c1)
			f.chunks[g] = payload
		} else {
			g = f.add(d, codec.CallL2Args{TargetContract: other, Payload: payload}, codec.StatusSuccess, c1)
		}
		f.codeAt = map[types.Hash]uint64{code: g}
		f.ownerAt = map[types.Hash]uint64{c1: g}

		_, err := moduleOf(t, f, code)
		if err == nil || errors.Is(err, domain.ErrNotFound) || !strings.Contains(err.Error(), "is not a call to WASM_DEPLOYER") {
			t.Fatalf("chunked %v: module err = %v, want an internal error", chunked, err)
		}
		if _, err := ownerOf(f, c1, keys.Caller(d)); err == nil || !strings.Contains(err.Error(), "is not a call to WASM_DEPLOYER") {
			t.Fatalf("chunked %v: owner err = %v", chunked, err)
		}
	}
}

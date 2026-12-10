package supervisor

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/wallet"

	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

type fakeBlockNode struct {
	frontier    *nom.AccountBlock
	momentum    *nom.Momentum
	req         znnd.PlasmaRequirement
	frontierErr error
	momentumErr error
	reqErr      error
	blocks      map[uint64]*nom.AccountBlock
	calls       []string
	gotFrom     types.Address
	gotTo       types.Address
	gotData     []byte
}

func (f *fakeBlockNode) FrontierAccountBlock(types.Address) (*nom.AccountBlock, error) {
	f.calls = append(f.calls, "account")
	return f.frontier, f.frontierErr
}

func (f *fakeBlockNode) AccountBlockAtHeight(_ types.Address, h uint64) (*nom.AccountBlock, error) {
	f.calls = append(f.calls, "block")
	return f.blocks[h], nil
}

func (f *fakeBlockNode) FrontierMomentum() (*nom.Momentum, error) {
	f.calls = append(f.calls, "momentum")
	return f.momentum, f.momentumErr
}

func (f *fakeBlockNode) RequiredPlasma(from, to types.Address, data []byte) (znnd.PlasmaRequirement, error) {
	f.calls = append(f.calls, "plasma")
	f.gotFrom, f.gotTo, f.gotData = from, to, data
	return f.req, f.reqErr
}

func testKeyPair(t *testing.T) *wallet.KeyPair {
	t.Helper()
	priv := ed25519.NewKeyFromSeed([]byte(strings.Repeat("k", ed25519.SeedSize)))
	pub := priv.Public().(ed25519.PublicKey)
	return &wallet.KeyPair{Public: pub, Private: priv, Address: types.PubKeyToAddress(pub)}
}

func testMomentum(version, price uint64) *nom.Momentum {
	return &nom.Momentum{
		Version:         version,
		ChainIdentifier: 3,
		Height:          42,
		Hash:            types.Hash{0x42},
		NextFusionPrice: price,
	}
}

func TestBuildSendFields(t *testing.T) {
	kp := testKeyPair(t)
	data := []byte{0x01, 0x02, 0x03}
	prevBlock := &nom.AccountBlock{Height: 7, Hash: types.Hash{0x07}}

	for name, prev := range map[string]*nom.AccountBlock{"no frontier": nil, "frontier": prevBlock} {
		t.Run(name, func(t *testing.T) {
			m := testMomentum(1, 0)
			node := &fakeBlockNode{frontier: prev, momentum: m, req: znnd.PlasmaRequirement{AvailablePlasma: 100000, BasePlasma: 21000}}
			b, err := buildSend(node, kp, "test", data)
			if err != nil {
				t.Fatalf("buildSend: %v", err)
			}

			wantHeight, wantPrev := uint64(1), types.ZeroHash
			if prev != nil {
				wantHeight, wantPrev = prev.Height+1, prev.Hash
			}
			if b.Version != 1 || b.ChainIdentifier != 3 || b.BlockType != nom.BlockTypeUserSend {
				t.Errorf("version/chain/type = %d/%d/%d", b.Version, b.ChainIdentifier, b.BlockType)
			}
			if b.Height != wantHeight || b.PreviousHash != wantPrev {
				t.Errorf("height/previous = %d/%s, want %d/%s", b.Height, b.PreviousHash, wantHeight, wantPrev)
			}
			if b.MomentumAcknowledged != m.Identifier() {
				t.Errorf("MomentumAcknowledged = %v, want %v", b.MomentumAcknowledged, m.Identifier())
			}
			if b.Address != kp.Address || b.ToAddress != types.SettlementContract {
				t.Errorf("address/to = %s/%s", b.Address, b.ToAddress)
			}
			if b.Amount == nil || b.Amount.Sign() != 0 {
				t.Errorf("Amount = %v, want non-nil zero", b.Amount)
			}
			if string(b.Data) != string(data) || b.FusedPlasma != 21000 {
				t.Errorf("data/fused = %x/%d", b.Data, b.FusedPlasma)
			}
			if b.TokenStandard != types.ZeroTokenStandard || b.Difficulty != 0 || b.Nonce != (nom.Nonce{}) {
				t.Errorf("token/difficulty/nonce are not zero")
			}
			if b.ComputeHash() != b.Hash {
				t.Errorf("Hash does not match ComputeHash")
			}
			if ok, err := wallet.VerifySignature(b.PublicKey, b.Hash.Bytes(), b.Signature); !ok || err != nil {
				t.Errorf("VerifySignature = %v, %v", ok, err)
			}
			if types.PubKeyToAddress(b.PublicKey) != kp.Address {
				t.Errorf("PublicKey does not hash to the signer address")
			}

			raw, err := json.Marshal(b)
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var back nom.AccountBlock
			if err := json.Unmarshal(raw, &back); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if back.ComputeHash() != b.Hash {
				t.Errorf("JSON round trip changes the hash")
			}

			if got := strings.Join(node.calls, ","); got != "account,momentum,plasma" {
				t.Errorf("read order = %s", got)
			}
			if node.gotFrom != kp.Address || node.gotTo != types.SettlementContract || !bytes.Equal(node.gotData, data) {
				t.Errorf("RequiredPlasma query = %s/%s/%x, want %s/%s/%x", node.gotFrom, node.gotTo, node.gotData, kp.Address, types.SettlementContract, data)
			}
		})
	}
}

func TestBuildSendFollowsFrontier(t *testing.T) {
	kp := testKeyPair(t)
	node := &fakeBlockNode{momentum: testMomentum(1, 0), req: znnd.PlasmaRequirement{AvailablePlasma: 100000, BasePlasma: 21000}}

	first, err := buildSend(node, kp, "test", nil)
	if err != nil {
		t.Fatalf("buildSend: %v", err)
	}
	node.frontier = first
	second, err := buildSend(node, kp, "test", nil)
	if err != nil {
		t.Fatalf("buildSend: %v", err)
	}
	if second.Height != first.Height+1 || second.PreviousHash != first.Hash {
		t.Errorf("second = %d/%s, want %d/%s", second.Height, second.PreviousHash, first.Height+1, first.Hash)
	}
}

func TestBuildSendFusedPlasma(t *testing.T) {
	kp := testKeyPair(t)
	cases := []struct {
		name           string
		version, price uint64
		base           uint64
		want           uint64
		wantErr        bool
	}{
		{name: "version 1 uses base", version: 1, price: 5000, base: 21000, want: 21000},
		{name: "version 2 is dynamic", version: 2, price: 1500, base: 21000, want: 31500},
		{name: "version 3 at the scale factor", version: 3, price: 1000, base: 21000, want: 21000},
		{name: "exact multiple", version: 3, price: 1500, base: 21000, want: 31500},
		{name: "rounds up", version: 3, price: 1001, base: 21001, want: 21023},
		{name: "overflow", version: 3, price: 2000, base: math.MaxUint64, wantErr: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			node := &fakeBlockNode{momentum: testMomentum(c.version, c.price), req: znnd.PlasmaRequirement{AvailablePlasma: math.MaxUint64, BasePlasma: c.base}}
			b, err := buildSend(node, kp, "test", nil)
			if c.wantErr {
				if err == nil || errors.Is(err, errInsufficientPlasma) {
					t.Fatalf("buildSend = %v, want a plain error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("buildSend: %v", err)
			}
			if b.FusedPlasma != c.want {
				t.Errorf("FusedPlasma = %d, want %d", b.FusedPlasma, c.want)
			}
		})
	}
}

func TestBuildSendPlasmaAndErrors(t *testing.T) {
	kp := testKeyPair(t)
	newNode := func(available uint64) *fakeBlockNode {
		return &fakeBlockNode{momentum: testMomentum(1, 0), req: znnd.PlasmaRequirement{AvailablePlasma: available, BasePlasma: 21000}}
	}

	t.Run("one below", func(t *testing.T) {
		_, err := buildSend(newNode(20999), kp, "test", nil)
		if !errors.Is(err, errInsufficientPlasma) {
			t.Fatalf("buildSend = %v, want errInsufficientPlasma", err)
		}
		for _, want := range []string{kp.Address.String(), "20999", "21000"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q lacks %q", err, want)
			}
		}
		if errors.Is(err, recovery.ErrHalted) {
			t.Errorf("error wraps ErrHalted")
		}
	})

	t.Run("equal", func(t *testing.T) {
		if _, err := buildSend(newNode(21000), kp, "test", nil); err != nil {
			t.Fatalf("buildSend: %v", err)
		}
	})

	boom := errors.New("boom")
	for name, mutate := range map[string]func(*fakeBlockNode){
		"account frontier": func(f *fakeBlockNode) { f.frontierErr = boom },
		"momentum":         func(f *fakeBlockNode) { f.momentumErr = boom },
		"plasma":           func(f *fakeBlockNode) { f.reqErr = boom },
	} {
		t.Run(name+" error", func(t *testing.T) {
			node := newNode(100000)
			mutate(node)
			b, err := buildSend(node, kp, "test", nil)
			if b != nil || !errors.Is(err, boom) {
				t.Fatalf("buildSend = %v, %v; want nil, boom", b, err)
			}
			if errors.Is(err, recovery.ErrHalted) {
				t.Errorf("error wraps ErrHalted")
			}
		})
	}
}

// recordOf returns the log record of old, a block the executor signed.
func recordOf(old *nom.AccountBlock) SendRecord {
	return SendRecord{Height: old.Height, Hash: old.Hash, DataHash: types.NewHash(old.Data), DataHex: hex.EncodeToString(old.Data), PreviousHex: old.PreviousHash.String()}
}

func TestRepriceSend(t *testing.T) {
	kp := testKeyPair(t)
	data := []byte{0x01, 0x02, 0x03}
	base := znnd.PlasmaRequirement{AvailablePlasma: 100000, BasePlasma: 21000}

	// fixture returns old, built at price 1000 on top of a frontier at
	// height 6, a node whose frontier is old, and a momentum at price
	// 1500 and height 43.
	fixture := func(t *testing.T) (*nom.AccountBlock, *fakeBlockNode, *nom.Momentum) {
		t.Helper()
		node := &fakeBlockNode{frontier: &nom.AccountBlock{Height: 6, Hash: types.Hash{0x06}}, momentum: testMomentum(3, 1000), req: base}
		old, err := buildSend(node, kp, "test", data)
		if err != nil {
			t.Fatalf("buildSend: %v", err)
		}
		node.frontier, node.calls = old, nil
		m := testMomentum(3, 1500)
		m.Height = 43
		return old, node, m
	}

	t.Run("the rebuilt send keeps the height and pays the new price", func(t *testing.T) {
		old, node, m := fixture(t)
		b, err := repriceSend(node, kp, "test", recordOf(old), old, m)
		if err != nil || b == nil {
			t.Fatalf("repriceSend = %v, %v; want a block", b, err)
		}
		if b.Height != 7 || b.PreviousHash != (types.Hash{0x06}) || !bytes.Equal(b.Data, old.Data) {
			t.Errorf("height/previous/data = %d/%s/%x", b.Height, b.PreviousHash, b.Data)
		}
		if b.MomentumAcknowledged != m.Identifier() || b.FusedPlasma != 31500 {
			t.Errorf("acknowledged/fused = %v/%d, want %v/31500", b.MomentumAcknowledged, b.FusedPlasma, m.Identifier())
		}
		if b.Hash == old.Hash || b.ComputeHash() != b.Hash {
			t.Errorf("Hash = %s, old %s, ComputeHash %s", b.Hash, old.Hash, b.ComputeHash())
		}
		if ok, err := wallet.VerifySignature(b.PublicKey, b.Hash.Bytes(), b.Signature); !ok || err != nil {
			t.Errorf("VerifySignature = %v, %v", ok, err)
		}
		if got := strings.Join(node.calls, ","); got != "account,plasma" {
			t.Errorf("read order = %s", got)
		}
	})

	t.Run("an unchanged price builds nothing", func(t *testing.T) {
		old, node, m := fixture(t)
		m.NextFusionPrice = 1000
		if b, err := repriceSend(node, kp, "test", recordOf(old), old, m); b != nil || err != nil {
			t.Fatalf("repriceSend = %v, %v; want nil, nil", b, err)
		}
	})

	t.Run("the plasma available is counted with the plasma the send frees", func(t *testing.T) {
		old, node, m := fixture(t)
		node.req.AvailablePlasma = 10500
		if b, err := repriceSend(node, kp, "test", recordOf(old), old, m); b == nil || err != nil {
			t.Fatalf("repriceSend at 10500 = %v, %v; want a block", b, err)
		}
		node.req.AvailablePlasma = 10499
		_, err := repriceSend(node, kp, "test", recordOf(old), old, m)
		if !errors.Is(err, errInsufficientPlasma) {
			t.Fatalf("repriceSend at 10499 = %v, want errInsufficientPlasma", err)
		}
		for _, want := range []string{"10499", "21000", "31500"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("error %q lacks %q", err, want)
			}
		}
	})

	t.Run("a block above counts toward the plasma", func(t *testing.T) {
		old, node, m := fixture(t)
		above := &nom.AccountBlock{Height: 8, Hash: types.Hash{0x08}, FusedPlasma: 21000}
		node.frontier = above
		node.blocks = map[uint64]*nom.AccountBlock{8: above}
		node.req.AvailablePlasma = 0
		b, err := repriceSend(node, kp, "test", recordOf(old), old, m)
		if err != nil || b == nil {
			t.Fatalf("repriceSend = %v, %v; want a block", b, err)
		}
		if got := strings.Join(node.calls, ","); got != "account,block,plasma" {
			t.Errorf("read order = %s", got)
		}

		node.frontier = old
		if _, err := repriceSend(node, kp, "test", recordOf(old), old, m); !errors.Is(err, errInsufficientPlasma) {
			t.Fatalf("repriceSend without the block above = %v, want errInsufficientPlasma", err)
		}
	})

	t.Run("a frontier below the send builds nothing and reads no plasma", func(t *testing.T) {
		old, node, m := fixture(t)
		node.frontier = &nom.AccountBlock{Height: 6}
		if b, err := repriceSend(node, kp, "test", recordOf(old), old, m); b != nil || err != nil {
			t.Fatalf("repriceSend = %v, %v; want nil, nil", b, err)
		}
		if got := strings.Join(node.calls, ","); got != "account" {
			t.Errorf("read order = %s, want account only", got)
		}
	})

	t.Run("a missing block below the frontier is an error", func(t *testing.T) {
		old, node, m := fixture(t)
		node.frontier = &nom.AccountBlock{Height: 8}
		if b, err := repriceSend(node, kp, "test", recordOf(old), old, m); b != nil || err == nil {
			t.Fatalf("repriceSend = %v, %v; want an error", b, err)
		}
	})

	t.Run("read errors are returned", func(t *testing.T) {
		boom := errors.New("boom")
		for name, mutate := range map[string]func(*fakeBlockNode){
			"account frontier": func(f *fakeBlockNode) { f.frontierErr = boom },
			"plasma":           func(f *fakeBlockNode) { f.reqErr = boom },
		} {
			old, node, m := fixture(t)
			mutate(node)
			if b, err := repriceSend(node, kp, "test", recordOf(old), old, m); b != nil || !errors.Is(err, boom) {
				t.Fatalf("%s: repriceSend = %v, %v; want nil, boom", name, b, err)
			}
		}
	})
}

func TestSendsSignOnlyOnTheConfiguredNetwork(t *testing.T) {
	kp := testKeyPair(t)
	data := []byte{0x01, 0x02, 0x03}
	base := znnd.PlasmaRequirement{AvailablePlasma: 100000, BasePlasma: 21000}
	rows := []struct {
		network string
		chain   uint64
		signs   bool
	}{
		{"mainnet", 1, true},
		{"mainnet", 3, false},
		{"devnet", 1, false},
		{"devnet", 69, true},
		{"Mainnet", 1, false},
	}
	for _, row := range rows {
		name := fmt.Sprintf("%s/chain%d", row.network, row.chain)
		t.Run(name+"/build", func(t *testing.T) {
			m := testMomentum(1, 0)
			m.ChainIdentifier = row.chain
			node := &fakeBlockNode{momentum: m, req: base}
			b, err := buildSend(node, kp, row.network, data)
			if row.signs {
				if err != nil || b == nil || b.ChainIdentifier != row.chain {
					t.Fatalf("buildSend = %v, %v; want a block on chain %d", b, err, row.chain)
				}
				return
			}
			if b != nil || !errors.Is(err, errWrongChain) {
				t.Fatalf("buildSend = %v, %v; want nil and errWrongChain", b, err)
			}
			if !strings.Contains(err.Error(), row.network) || !strings.Contains(err.Error(), fmt.Sprintf("chain %d", row.chain)) {
				t.Errorf("error %q names neither the network nor the chain", err)
			}
			if got := strings.Join(node.calls, ","); got != "account,momentum" {
				t.Errorf("node calls = %q, want account,momentum", got)
			}
		})
		t.Run(name+"/reprice", func(t *testing.T) {
			node := &fakeBlockNode{frontier: &nom.AccountBlock{Height: 6, Hash: types.Hash{0x06}}, momentum: testMomentum(3, 1000), req: base}
			old, err := buildSend(node, kp, "devnet", data)
			if err != nil {
				t.Fatalf("buildSend: %v", err)
			}
			node.frontier = old
			m := testMomentum(3, 1500)
			m.Height = 43
			m.ChainIdentifier = row.chain
			node.calls = nil
			b, err := repriceSend(node, kp, row.network, recordOf(old), old, m)
			if row.signs {
				if err != nil || b == nil {
					t.Fatalf("repriceSend = %v, %v; want a block", b, err)
				}
				return
			}
			if b != nil || !errors.Is(err, errWrongChain) {
				t.Fatalf("repriceSend = %v, %v; want nil and errWrongChain", b, err)
			}
			if len(node.calls) != 0 {
				t.Errorf("node calls = %v, want none", node.calls)
			}
		})
	}
}

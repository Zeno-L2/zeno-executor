package gateway

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

func encode(t *testing.T, sendHash types.Hash, args codec.InputArgs) []byte {
	t.Helper()
	data, err := codec.Input{SourceAccountBlockHash: sendHash, Args: args}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return data
}

// userArgs are the input arguments userSend makes.
var userArgs = codec.CallL2Args{TargetContract: types.Hash{0xC0}, Payload: []byte("p")}

func packSettlement(t *testing.T, method string, args ...any) []byte {
	t.Helper()
	data, err := definition.ABISettlement.PackMethod(method, args...)
	if err != nil {
		t.Fatalf("pack %s: %v", method, err)
	}
	return data
}

// userSend is a user send to the Settlement contract that calls CallL2
// for domain 1.
func userSend(t *testing.T) *nom.AccountBlock {
	t.Helper()
	return &nom.AccountBlock{
		Address:       types.Address{7},
		Height:        1,
		ToAddress:     types.SettlementContract,
		BlockType:     nom.BlockTypeUserSend,
		Amount:        big.NewInt(0),
		TokenStandard: types.ZnnTokenStandard,
		Data:          packSettlement(t, definition.SettlementCallL2MethodName, uint32(1), types.Hash{0xC0}, uint64(0), []byte("p")),
	}
}

func TestZnndSenders(t *testing.T) {
	serve := func(b *nom.AccountBlock) ZnndSenders {
		return ZnndSenders{status: func(types.Hash) (znnd.SendStatus, error) {
			return znnd.SendStatus{Block: b}, nil
		}}
	}
	refused := func(t *testing.T, b *nom.AccountBlock, domainID uint32, want string) {
		t.Helper()
		h := b.ComputeHash()
		_, err := serve(b).Sender(context.Background(), domainID, h, encode(t, h, userArgs), codec.Phase1RuntimeConfig(), 100)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v, want %q", err, want)
		}
		if !errors.Is(err, errNotDomainInput) {
			t.Fatalf("err = %v, want errNotDomainInput", err)
		}
	}

	t.Run("accepted", func(t *testing.T) {
		b := userSend(t)
		h := b.ComputeHash()
		got, err := serve(b).Sender(context.Background(), 1, h, encode(t, h, userArgs), codec.Phase1RuntimeConfig(), 100)
		if err != nil || got != (types.Address{7}) {
			t.Fatalf("Sender = %v, %v; want %v", got, err, types.Address{7})
		}
	})
	t.Run("hash mismatch", func(t *testing.T) {
		_, err := serve(userSend(t)).Sender(context.Background(), 1, types.Hash{1}, nil, codec.Phase1RuntimeConfig(), 100)
		if err == nil || !strings.Contains(err.Error(), "hashing to") || errors.Is(err, errNotDomainInput) {
			t.Fatalf("err = %v, want a transient hashing to error", err)
		}
	})
	t.Run("no block", func(t *testing.T) {
		_, err := serve(nil).Sender(context.Background(), 1, types.Hash{1}, nil, codec.Phase1RuntimeConfig(), 100)
		if err == nil || !strings.Contains(err.Error(), "no confirmed send block") || errors.Is(err, errNotDomainInput) {
			t.Fatalf("err = %v, want a transient no confirmed send block error", err)
		}
	})
	t.Run("node error", func(t *testing.T) {
		boom := errors.New("boom")
		z := ZnndSenders{status: func(types.Hash) (znnd.SendStatus, error) { return znnd.SendStatus{}, boom }}
		if _, err := z.Sender(context.Background(), 1, types.Hash{1}, nil, codec.Phase1RuntimeConfig(), 100); !errors.Is(err, boom) || errors.Is(err, errNotDomainInput) {
			t.Fatalf("err = %v, want the node error", err)
		}
	})
	t.Run("nil descendant", func(t *testing.T) {
		b := userSend(t)
		b.DescendantBlocks = []*nom.AccountBlock{nil}
		_, err := serve(b).Sender(context.Background(), 1, types.Hash{1}, nil, codec.Phase1RuntimeConfig(), 100)
		if err == nil || !strings.Contains(err.Error(), "nil descendant") {
			t.Fatalf("err = %v, want nil descendant", err)
		}
	})
	t.Run("another domain", func(t *testing.T) {
		refused(t, userSend(t), 2, "names domain 1, not 2")
	})
	t.Run("another destination", func(t *testing.T) {
		b := userSend(t)
		b.ToAddress = types.Address{9}
		refused(t, b, 1, "not a user send to the Settlement contract")
	})
	t.Run("not a user send", func(t *testing.T) {
		b := userSend(t)
		b.BlockType = nom.BlockTypeContractSend
		refused(t, b, 1, "not a user send to the Settlement contract")
	})
	t.Run("not an input method", func(t *testing.T) {
		b := userSend(t)
		b.Data = packSettlement(t, definition.SettlementSubmitBatchMethodName, []byte("c"))
		refused(t, b, 1, "does not call a Settlement input method")
	})
	t.Run("CallL2 input data that is not the send's", func(t *testing.T) {
		mismatch := func(t *testing.T, b *nom.AccountBlock, data []byte) {
			t.Helper()
			_, err := serve(b).Sender(context.Background(), 1, b.ComputeHash(), data, codec.Phase1RuntimeConfig(), 100)
			if !errors.Is(err, errNotDomainInput) || !strings.Contains(err.Error(), "is not the input send") {
				t.Fatalf("err = %v, want errNotDomainInput naming the input send", err)
			}
		}
		b := userSend(t)
		h := b.ComputeHash()
		t.Run("payload", func(t *testing.T) {
			mismatch(t, b, encode(t, h, codec.CallL2Args{TargetContract: types.Hash{0xC0}, Payload: []byte("q")}))
		})
		t.Run("deposit", func(t *testing.T) {
			d := userSend(t)
			d.Amount = big.NewInt(7)
			mismatch(t, d, encode(t, d.ComputeHash(), userArgs))
		})
		t.Run("truncated", func(t *testing.T) {
			good := encode(t, h, userArgs)
			mismatch(t, b, good[:len(good)-1])
		})
	})
	t.Run("Deposit and BuyStorage", func(t *testing.T) {
		five, err := codec.U256FromBig(big.NewInt(5))
		if err != nil {
			t.Fatal(err)
		}
		deposit := userSend(t)
		deposit.Data = packSettlement(t, definition.SettlementDepositMethodName, uint32(1), types.Hash{0xC0}, uint64(5))
		deposit.Amount = big.NewInt(5)
		buy := userSend(t)
		buy.Data = packSettlement(t, definition.SettlementBuyStorageMethodName, uint32(1), types.Hash{0xC3}, uint64(64))
		buy.Amount = big.NewInt(1)
		for name, tc := range map[string]struct {
			b    *nom.AccountBlock
			args codec.InputArgs
		}{
			"deposit": {deposit, codec.DepositArgs{TargetContract: types.Hash{0xC0}, PlasmaLimit: 5, DepositAsset: codec.AssetIDFromZTS(types.ZnnTokenStandard), DepositAmount: five}},
			"buy":     {buy, codec.BuyStorageArgs{ContractID: types.Hash{0xC3}, Bytes: 64}},
		} {
			t.Run(name, func(t *testing.T) {
				h := tc.b.ComputeHash()
				good := encode(t, h, tc.args)
				got, err := serve(tc.b).Sender(context.Background(), 1, h, good, codec.Phase1RuntimeConfig(), 100)
				if err != nil || got != (types.Address{7}) {
					t.Fatalf("Sender = %v, %v; want %v", got, err, types.Address{7})
				}
				bad := append([]byte(nil), good...)
				bad[len(bad)-1] ^= 1
				if _, err := serve(tc.b).Sender(context.Background(), 1, h, bad, codec.Phase1RuntimeConfig(), 100); !errors.Is(err, errNotDomainInput) {
					t.Fatalf("err = %v, want errNotDomainInput", err)
				}
			})
		}
	})

	finalizeArgs := codec.ChunkedInputFinalizeArgs{TargetContract: types.Hash{0xC1}, PlasmaLimit: 900, PayloadHash: types.Hash{0x08}, TotalSize: 3000, ChunksHash: types.Hash{0xC2}}
	finalizeBlock := func(t *testing.T) *nom.AccountBlock {
		b := userSend(t)
		b.Data = packSettlement(t, definition.SettlementChunkedInputFinalizeMethodName, uint32(1), types.Hash{0x08})
		return b
	}
	type finalizeCall struct {
		domainID uint32
		hash     types.Hash
		height   uint64
	}
	finalizing := func(b *nom.AccountBlock, received bool, fn func(*finalizeCall) (codec.ChunkedInputFinalizeArgs, bool, error)) (ZnndSenders, *finalizeCall) {
		call := &finalizeCall{}
		return ZnndSenders{
			status: func(types.Hash) (znnd.SendStatus, error) {
				return znnd.SendStatus{Block: b, Received: received, ReceiveHeight: 77}, nil
			},
			finalize: func(_ context.Context, domainID uint32, f *nom.AccountBlock, height uint64) (codec.ChunkedInputFinalizeArgs, bool, error) {
				*call = finalizeCall{domainID, f.ComputeHash(), height}
				return fn(call)
			},
		}, call
	}
	okFinalize := func(*finalizeCall) (codec.ChunkedInputFinalizeArgs, bool, error) {
		return finalizeArgs, true, nil
	}
	t.Run("chunked input finalize", func(t *testing.T) {
		b := finalizeBlock(t)
		h := b.ComputeHash()
		z, call := finalizing(b, true, okFinalize)
		got, err := z.Sender(context.Background(), 1, h, encode(t, h, finalizeArgs), codec.Phase1RuntimeConfig(), 100)
		if err != nil || got != (types.Address{7}) {
			t.Fatalf("Sender = %v, %v; want %v", got, err, types.Address{7})
		}
		if *call != (finalizeCall{1, h, 77}) {
			t.Fatalf("finalize read = %+v, want domain 1, send %s, height 77", *call, h)
		}
		for name, edit := range map[string]func(*codec.ChunkedInputFinalizeArgs){
			"payload hash": func(a *codec.ChunkedInputFinalizeArgs) { a.PayloadHash = types.Hash{0x09} },
			"total size":   func(a *codec.ChunkedInputFinalizeArgs) { a.TotalSize++ },
			"chunks hash":  func(a *codec.ChunkedInputFinalizeArgs) { a.ChunksHash = types.Hash{0xC4} },
		} {
			t.Run(name, func(t *testing.T) {
				a := finalizeArgs
				edit(&a)
				_, err := z.Sender(context.Background(), 1, h, encode(t, h, a), codec.Phase1RuntimeConfig(), 100)
				if !errors.Is(err, errNotDomainInput) {
					t.Fatalf("err = %v, want errNotDomainInput", err)
				}
			})
		}
	})
	t.Run("finalize whose receive failed", func(t *testing.T) {
		b := finalizeBlock(t)
		h := b.ComputeHash()
		z, _ := finalizing(b, true, func(*finalizeCall) (codec.ChunkedInputFinalizeArgs, bool, error) {
			return codec.ChunkedInputFinalizeArgs{}, false, nil
		})
		_, err := z.Sender(context.Background(), 1, h, encode(t, h, finalizeArgs), codec.Phase1RuntimeConfig(), 100)
		if !errors.Is(err, errNotDomainInput) || !strings.Contains(err.Error(), "receive of it at height 77 failed") {
			t.Fatalf("err = %v, want errNotDomainInput naming the failed receive", err)
		}
	})
	t.Run("finalize attempt read fails", func(t *testing.T) {
		b := finalizeBlock(t)
		h := b.ComputeHash()
		boom := errors.New("boom")
		z, _ := finalizing(b, true, func(*finalizeCall) (codec.ChunkedInputFinalizeArgs, bool, error) {
			return codec.ChunkedInputFinalizeArgs{}, false, boom
		})
		_, err := z.Sender(context.Background(), 1, h, encode(t, h, finalizeArgs), codec.Phase1RuntimeConfig(), 100)
		if !errors.Is(err, boom) || errors.Is(err, errNotDomainInput) {
			t.Fatalf("err = %v, want the read error and not errNotDomainInput", err)
		}
	})
	t.Run("finalize received above the confirmed height", func(t *testing.T) {
		b := finalizeBlock(t)
		h := b.ComputeHash()
		called := false
		z, _ := finalizing(b, true, func(*finalizeCall) (codec.ChunkedInputFinalizeArgs, bool, error) {
			called = true
			return finalizeArgs, true, nil
		})
		_, err := z.Sender(context.Background(), 1, h, encode(t, h, finalizeArgs), codec.Phase1RuntimeConfig(), 76)
		if err == nil || !strings.Contains(err.Error(), "above the confirmed height 76") || errors.Is(err, errNotDomainInput) {
			t.Fatalf("err = %v, want a transient above the confirmed height error", err)
		}
		if called {
			t.Fatal("the finalize read ran for a receive above the confirmed height")
		}
		if _, err := z.Sender(context.Background(), 1, h, encode(t, h, finalizeArgs), codec.Phase1RuntimeConfig(), 77); err != nil {
			t.Fatalf("Sender at the receive height: %v", err)
		}
	})
	t.Run("finalize not yet received", func(t *testing.T) {
		b := finalizeBlock(t)
		h := b.ComputeHash()
		called := false
		z, _ := finalizing(b, false, func(*finalizeCall) (codec.ChunkedInputFinalizeArgs, bool, error) {
			called = true
			return finalizeArgs, true, nil
		})
		_, err := z.Sender(context.Background(), 1, h, encode(t, h, finalizeArgs), codec.Phase1RuntimeConfig(), 100)
		if err == nil || !strings.Contains(err.Error(), "no momentum holds") || errors.Is(err, errNotDomainInput) {
			t.Fatalf("err = %v, want a transient no momentum holds error", err)
		}
		if called {
			t.Fatal("the finalize read ran for a send no momentum received")
		}
	})
	t.Run("input outside the domain's bounds", func(t *testing.T) {
		b := userSend(t)
		cfg := codec.Phase1RuntimeConfig()
		cfg.MaxCallPayload = 0
		_, err := serve(b).Sender(context.Background(), 1, b.ComputeHash(), encode(t, b.ComputeHash(), userArgs), cfg, 100)
		if !errors.Is(err, errNotDomainInput) || !strings.Contains(err.Error(), "outside the domain's bounds") {
			t.Fatalf("err = %v, want errNotDomainInput naming the bounds", err)
		}
	})
	t.Run("undecodable arguments", func(t *testing.T) {
		b := userSend(t)
		b.Data = append(append([]byte(nil), b.Data[:4]...), 1, 2, 3)
		refused(t, b, 1, "arguments do not decode")
	})
}

// Every byte of the canonical input is bound: changing any one byte of
// the input data of any input kind refuses the record.
func TestZnndSendersBindEveryByte(t *testing.T) {
	five, err := codec.U256FromBig(big.NewInt(5))
	if err != nil {
		t.Fatal(err)
	}
	callL2 := userSend(t)
	deposit := userSend(t)
	deposit.Data = packSettlement(t, definition.SettlementDepositMethodName, uint32(1), types.Hash{0xC0}, uint64(5))
	deposit.Amount = big.NewInt(5)
	buy := userSend(t)
	buy.Data = packSettlement(t, definition.SettlementBuyStorageMethodName, uint32(1), types.Hash{0xC3}, uint64(64))
	buy.Amount = big.NewInt(1)
	fin := userSend(t)
	fin.Data = packSettlement(t, definition.SettlementChunkedInputFinalizeMethodName, uint32(1), types.Hash{0x08})
	finArgs := codec.ChunkedInputFinalizeArgs{TargetContract: types.Hash{0xC1}, PlasmaLimit: 900, PayloadHash: types.Hash{0x08}, TotalSize: 3000, ChunksHash: types.Hash{0xC2}}
	cases := []struct {
		name string
		b    *nom.AccountBlock
		args codec.InputArgs
	}{
		{"CallL2", callL2, userArgs},
		{"Deposit", deposit, codec.DepositArgs{TargetContract: types.Hash{0xC0}, PlasmaLimit: 5, DepositAsset: codec.AssetIDFromZTS(types.ZnnTokenStandard), DepositAmount: five}},
		{"BuyStorage", buy, codec.BuyStorageArgs{ContractID: types.Hash{0xC3}, Bytes: 64}},
		{"ChunkedInputFinalize", fin, finArgs},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.b.ComputeHash()
			good := encode(t, h, tc.args)
			z := ZnndSenders{
				status: func(types.Hash) (znnd.SendStatus, error) {
					return znnd.SendStatus{Block: tc.b, Received: true, ReceiveHeight: 77}, nil
				},
				finalize: func(context.Context, uint32, *nom.AccountBlock, uint64) (codec.ChunkedInputFinalizeArgs, bool, error) {
					return finArgs, true, nil
				},
			}
			if _, err := z.Sender(context.Background(), 1, h, good, codec.Phase1RuntimeConfig(), 100); err != nil {
				t.Fatalf("the canonical input: %v", err)
			}
			for i := range good {
				bad := append([]byte(nil), good...)
				bad[i] ^= 1
				if _, err := z.Sender(context.Background(), 1, h, bad, codec.Phase1RuntimeConfig(), 100); !errors.Is(err, errNotDomainInput) {
					t.Fatalf("byte %d changed: err = %v, want errNotDomainInput", i, err)
				}
			}
			if _, err := z.Sender(context.Background(), 1, h, append(append([]byte(nil), good...), 0), codec.Phase1RuntimeConfig(), 100); !errors.Is(err, errNotDomainInput) {
				t.Fatalf("a trailing byte: err = %v, want errNotDomainInput", err)
			}
		})
	}
}

type senderCtxKey struct{}

// The finalize read runs under the caller's context, so the bind
// deadline that the index sets on ctx reaches the Settlement reads.
func TestZnndSendersFinalizeReadUsesCallerContext(t *testing.T) {
	finArgs := codec.ChunkedInputFinalizeArgs{TargetContract: types.Hash{0xC1}, PlasmaLimit: 900, PayloadHash: types.Hash{0x08}, TotalSize: 3000, ChunksHash: types.Hash{0xC2}}
	b := userSend(t)
	b.Data = packSettlement(t, definition.SettlementChunkedInputFinalizeMethodName, uint32(1), types.Hash{0x08})
	h := b.ComputeHash()
	var seen context.Context
	z := ZnndSenders{
		status: func(types.Hash) (znnd.SendStatus, error) {
			return znnd.SendStatus{Block: b, Received: true, ReceiveHeight: 77}, nil
		},
		finalize: func(ctx context.Context, _ uint32, _ *nom.AccountBlock, _ uint64) (codec.ChunkedInputFinalizeArgs, bool, error) {
			seen = ctx
			if err := ctx.Err(); err != nil {
				return codec.ChunkedInputFinalizeArgs{}, false, err
			}
			return finArgs, true, nil
		},
	}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), senderCtxKey{}, "caller"))
	if _, err := z.Sender(ctx, 1, h, encode(t, h, finArgs), codec.Phase1RuntimeConfig(), 100); err != nil {
		t.Fatalf("Sender: %v", err)
	}
	if seen == nil || seen.Value(senderCtxKey{}) != "caller" {
		t.Fatal("the finalize read did not receive the caller's context")
	}
	cancel()
	_, err := z.Sender(ctx, 1, h, encode(t, h, finArgs), codec.Phase1RuntimeConfig(), 100)
	if !errors.Is(err, context.Canceled) || errors.Is(err, errNotDomainInput) {
		t.Fatalf("cancelled ctx: err = %v, want context.Canceled and not errNotDomainInput", err)
	}
}

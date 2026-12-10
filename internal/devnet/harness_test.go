//go:build devnet

// Package devnet holds integration tests that run the executor against a live go-zenon devnet.
// scripts/devnet-test.sh runs them.
package devnet

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/dp"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
	"github.com/zenon-network/go-zenon/wallet"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/supervisor"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

const (
	endpoint           = "http://127.0.0.1:35997" // the devnet's public RPC node
	chainIdentifier    = 69
	confirmationDepth  = 3
	domainID           = uint32(1)
	pillarName         = "dev1"
	pillar2Name        = "dev2"
	libp2pHeight       = uint64(10) // go-zenon's docker/devnet/genesis.json enforces offchain-execution at height 0 and switches to libp2p here; a block published before the switch can be lost
	momentum           = 10 * time.Second
	poll               = 500 * time.Millisecond
	depositAmount      = 100  // ZNN base units per deposit
	maxBatchWithdrawal = 1000 // ZNN base units
	inputGas           = uint64(5000)
	payloadPrice       = 1                   // ZNN base units per payload byte of a chunked input, the Core floor
	statePrice         = 1                   // ZNN base units per byte of purchased contract state, the Core floor
	contractGas        = uint64(1_000_000)   // the L2 gas of the contract's deploy and call
	raisedGas          = uint64(150_000_000) // a plasma limit above the Phase 1 max_input_gas (100,000,000) and below the widened one (200,000,000)
	quotaBytes         = uint64(1024)        // the state bytes bought for the contract
	withdrawalDelay    = uint64(30)          // go-zenon's devnet WithdrawalDelayMin (vm/constants/embedded_devnet.go); domain 1 registers with it

	// Seeds of dev address indexes 0, 1, 3, 4 and 8 (paths
	// m/44'/73404'/<i>' of the devnet mnemonic in go-zenon's
	// docker/devnet/README.md). All are public and for the devnet
	// only. Index 0 is pillar dev1's block-producing address; the
	// dev1 node also sends its embedded-contract Update blocks from
	// it. Index 4 is pillar dev2's block-producing address, and the
	// dev2 node sends its Update blocks from it once it has plasma.
	producerSeed  = "f58cb2e1add0382c2004fa8e04895a65a3c755553e60187d697c2e5ab9df67ea"
	adminSeed     = "de28dac8ecd697dfbc195076f6d4d7a4ec49adf8936f6444b44d446c2d725d81"
	executorSeed  = "bd2b1f4b42334f923064f466ed5590379498585b2dd4e42152db0e5ddbe2023e"
	producer2Seed = "d76eace343fc76eb0d925675a30746aafaf37a03cb61a6634af6535d7596997c"
	executor2Seed = "b0bb62956fc33531f4e7feba271c3836de9dc4e77c8a9446eb20370d2634101b"
)

var (
	producerAddress  = types.ParseAddressPanic("z1qq9n7fpaqd8lpcljandzmx4xtku9w4ftwyg0mq")
	adminAddress     = types.ParseAddressPanic("z1qq6eg8n43g032hanpsfp02qcdmv7zfj3y2lt5d")
	executorAddress  = types.ParseAddressPanic("z1qp3yph55qgresyytz83anynr2f4z39x2z3ej3e")
	producer2Address = types.ParseAddressPanic("z1qz9zr5c7a0p8qljvrwt2cy5j99w98c5myrn2un")
	executor2Address = types.ParseAddressPanic("z1qpeet8dcjg0m6x6m3tg437wnc42aa2nez2fzth")
	stfSpecHash      = types.HexToHashPanic("0000000000000000000000000000000000000000000000000000000000000001")
	depositTarget    = types.Hash{0x07}                                              // no contract lives there, so the domain refunds every deposit
	callTarget       = types.Hash{0x08}                                              // a hash with no contract, the target of the CallL2
	fuseAmount       = new(big.Int).Mul(big.NewInt(10_000), big.NewInt(100_000_000)) // 10,000 QSR
)

// devnet drives the live devnet from the test goroutine only.
type devnet struct {
	t     *testing.T
	c     *znnd.Client
	r     *settlement.Reader
	admin *wallet.KeyPair
	dir   string         // the artifact directory; removed when the test passes
	execs []*executor    // the running executors, checked on every poll
	gws   []*gatewayProc // the running gateways, checked on every poll
}

// newDevnet checks the environment and returns a driver for the devnet at endpoint.
func newDevnet(t *testing.T) *devnet {
	t.Helper()
	if runtime.GOOS == "linux" && os.Geteuid() == 0 {
		t.Fatal("run the devnet test as a non-root user: as root on Linux the supervisor separates worker uids, which cannot reach the test's 0700 directories")
	}
	admin := keyPair(t, adminSeed, adminAddress)
	keyPair(t, executorSeed, executorAddress)
	keyPair(t, executor2Seed, executor2Address)
	if types.NetworkAdmin != adminAddress {
		t.Fatalf("types.NetworkAdmin is %s, not the devnet admin %s: the go-zenon checkout lacks the devnet build (common/types/address_devnet.go)", types.NetworkAdmin, adminAddress)
	}
	if constants.WithdrawalDelayMin != withdrawalDelay {
		t.Fatalf("constants.WithdrawalDelayMin is %d, not the devnet's %d: the go-zenon checkout lacks the devnet withdrawal delay (vm/constants/embedded_devnet.go)", constants.WithdrawalDelayMin, withdrawalDelay)
	}
	if constants.FeeEpochMomentums != 60 || constants.FallbackDelayMax != 15 {
		t.Fatalf("the go-zenon checkout lacks the devnet fee epoch and fallback bounds (vm/constants/embedded_devnet.go): fee epoch %d momenta, maximum fallback delay %d", constants.FeeEpochMomentums, constants.FallbackDelayMax)
	}

	c := znnd.NewClient(endpoint)
	d := &devnet{t: t, c: c, r: settlement.NewReader(c), admin: admin}
	var m *nom.Momentum
	deadline := time.Now().Add(2 * time.Minute)
	for {
		var err error
		if m, err = c.FrontierMomentum(); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no znnd node answers at %s; scripts/devnet-test.sh starts the devnet", endpoint)
		}
		time.Sleep(poll)
	}
	if m.ChainIdentifier != chainIdentifier {
		t.Fatalf("the node at %s has chain identifier %d, not the devnet's %d", endpoint, m.ChainIdentifier, chainIdentifier)
	}

	dir, err := os.MkdirTemp("", "zeno-executor-devnet-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	d.dir = dir
	t.Logf("artifacts: %s", dir)
	t.Cleanup(func() {
		if !t.Failed() {
			os.RemoveAll(dir)
		}
	})
	return d
}

// keyPair returns the key pair of the hex seed and fails unless it derives want.
func keyPair(t *testing.T, seedHex string, want types.Address) *wallet.KeyPair {
	t.Helper()
	seed, err := hex.DecodeString(seedHex)
	if err != nil || len(seed) != ed25519.SeedSize {
		t.Fatalf("seed for %s is not %d hex characters", want, 2*ed25519.SeedSize)
	}
	priv := ed25519.NewKeyFromSeed(seed)
	pub := priv.Public().(ed25519.PublicKey)
	addr := types.PubKeyToAddress(pub)
	if addr != want {
		t.Fatalf("seed for %s derives %s", want, addr)
	}
	return &wallet.KeyPair{Public: pub, Private: priv, Address: addr}
}

// momenta is the time allowed for n momenta: twice the nominal time plus 20 momenta.
func momenta(n uint64) time.Duration {
	return time.Duration(n+10) * 2 * momentum
}

// waitFor calls cond until it reports done. A halt error fails at once; any other error is kept
// and retried until timeout.
func (d *devnet) waitFor(what string, timeout time.Duration, cond func() (done bool, last string, err error)) {
	d.t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	var lastErr error
	for {
		for _, e := range d.execs {
			e.alive()
		}
		for _, g := range d.gws {
			g.alive()
		}
		done, l, err := cond()
		if err != nil && errors.Is(err, recovery.ErrHalted) {
			d.t.Fatalf("halted while waiting for %s: %v", what, err)
		}
		if err == nil && done {
			return
		}
		if l != "" {
			last = l
		}
		if err != nil {
			lastErr = err
		}
		if time.Now().After(deadline) {
			d.t.Fatalf("timed out after %s waiting for %s; last observed: %s; last error: %v", timeout, what, last, lastErr)
		}
		time.Sleep(poll)
	}
}

// height returns the frontier height and fails the test on a read error.
func (d *devnet) height() uint64 {
	d.t.Helper()
	h, err := d.c.FrontierHeight()
	if err != nil {
		d.t.Fatalf("frontier height: %v", err)
	}
	return h
}

// waitHeight waits for the frontier to reach h.
func (d *devnet) waitHeight(h uint64) {
	d.t.Helper()
	var n uint64
	if f := d.height(); h > f {
		n = h - f
	}
	d.waitFor(fmt.Sprintf("frontier height %d", h), momenta(n), func() (bool, string, error) {
		f, err := d.c.FrontierHeight()
		return err == nil && f >= h, fmt.Sprintf("frontier %d", f), err
	})
}

// l1Send is one user send of publishChain.
type l1Send struct {
	to     types.Address
	zts    types.ZenonTokenStandard
	amount *big.Int
	data   []byte
}

// send signs and publishes a user send from kp, built as the supervisor builds its sends, and
// returns once a momentum holds it.
func (d *devnet) send(kp *wallet.KeyPair, to types.Address, zts types.ZenonTokenStandard, amount *big.Int, data []byte) types.Hash {
	d.t.Helper()
	return d.publishChain(kp, []l1Send{{to, zts, amount, data}})[0]
}

// publishChain signs sends as consecutive blocks of kp's account chain
// from one frontier read, publishes them in order, and returns their
// hashes once a momentum holds each.
func (d *devnet) publishChain(kp *wallet.KeyPair, sends []l1Send) []types.Hash {
	d.t.Helper()
	prev, err := d.c.FrontierAccountBlock(kp.Address)
	if err != nil {
		d.t.Fatalf("frontier account block of %s: %v", kp.Address, err)
	}
	m, err := d.c.FrontierMomentum()
	if err != nil {
		d.t.Fatalf("frontier momentum: %v", err)
	}
	var hashes []types.Hash
	for _, s := range sends {
		b := d.signSend(kp, prev, m, s)
		if err := d.c.PublishRawTransaction(b); err != nil {
			d.t.Fatalf("publish send %s from %s: %v", b.Hash, kp.Address, err)
		}
		prev = b
		hashes = append(hashes, b.Hash)
	}
	for _, h := range hashes {
		d.waitFor(fmt.Sprintf("send %s in a momentum", h), momenta(3), func() (bool, string, error) {
			s, err := d.c.SendStatus(h)
			return err == nil && s.Block != nil, "send not in a momentum", err
		})
	}
	return hashes
}

// signSend returns the signed block of send s from kp's account chain
// after prev (nil for an empty chain), acknowledging momentum m. It
// fails the test when kp lacks the plasma.
func (d *devnet) signSend(kp *wallet.KeyPair, prev *nom.AccountBlock, m *nom.Momentum, s l1Send) *nom.AccountBlock {
	d.t.Helper()
	req, err := d.c.RequiredPlasma(kp.Address, s.to, s.data)
	if err != nil {
		d.t.Fatalf("required plasma for %s: %v", kp.Address, err)
	}
	fused := req.BasePlasma
	if m.Version >= nom.DynamicPlasmaMomentumVersion {
		v := new(big.Int).Mul(new(big.Int).SetUint64(req.BasePlasma), new(big.Int).SetUint64(m.NextFusionPrice))
		v.Add(v, new(big.Int).SetUint64(dp.PriceScaleFactor-1))
		v.Div(v, new(big.Int).SetUint64(dp.PriceScaleFactor))
		if !v.IsUint64() {
			d.t.Fatalf("fused plasma for base plasma %d at fusion price %d exceeds %d", req.BasePlasma, m.NextFusionPrice, uint64(math.MaxUint64))
		}
		fused = v.Uint64()
	}
	if req.AvailablePlasma < fused {
		d.t.Fatalf("%s has %d plasma available, the send needs %d", kp.Address, req.AvailablePlasma, fused)
	}

	b := &nom.AccountBlock{
		Version:              1,
		ChainIdentifier:      m.ChainIdentifier,
		BlockType:            nom.BlockTypeUserSend,
		Height:               1,
		PreviousHash:         types.ZeroHash,
		MomentumAcknowledged: m.Identifier(),
		Address:              kp.Address,
		ToAddress:            s.to,
		TokenStandard:        s.zts,
		Amount:               s.amount,
		Data:                 s.data,
		FusedPlasma:          fused,
	}
	if prev != nil {
		b.Height = prev.Height + 1
		b.PreviousHash = prev.Hash
	}
	b.Hash = b.ComputeHash()
	b.PublicKey = kp.Public
	b.Signature = kp.Sign(b.Hash.Bytes())
	return b
}

// producerSend publishes one zero-value send from a pillar's
// block-producing address and returns its hash once a momentum
// holds it. The pillar's node also publishes Update blocks from
// that address, so a send whose account height an Update takes is
// signed again on the new frontier, at most three times. A failed
// attempt waits for the next momentum before the next one.
func (d *devnet) producerSend(kp *wallet.KeyPair, to types.Address, data []byte) types.Hash {
	d.t.Helper()
	const attempts = 3
	var causes []string
	for i := 0; i < attempts; i++ {
		if i > 0 {
			d.waitHeight(d.height() + 1)
		}
		prev, err := d.c.FrontierAccountBlock(kp.Address)
		if err != nil {
			d.t.Fatalf("frontier account block of %s: %v", kp.Address, err)
		}
		m, err := d.c.FrontierMomentum()
		if err != nil {
			d.t.Fatalf("frontier momentum: %v", err)
		}
		b := d.signSend(kp, prev, m, l1Send{to, types.ZeroTokenStandard, big.NewInt(0), data})
		if err := d.c.PublishRawTransaction(b); err != nil {
			causes = append(causes, fmt.Sprintf("publish: %v", err))
			continue
		}
		var lost types.Hash
		d.waitFor(fmt.Sprintf("send %s in a momentum or its height taken", b.Hash), momenta(3), func() (bool, string, error) {
			s, err := d.c.SendStatus(b.Hash)
			if err != nil {
				return false, "", err
			}
			if s.Block != nil {
				return true, "", nil
			}
			at, err := d.c.AccountBlockAtHeight(kp.Address, b.Height)
			if err != nil {
				return false, "", err
			}
			if at != nil && at.Hash != b.Hash {
				lost = at.Hash
				return true, "", nil
			}
			return false, "send not in a momentum", nil
		})
		if lost == (types.Hash{}) {
			return b.Hash
		}
		causes = append(causes, fmt.Sprintf("height %d taken by %s", b.Height, lost))
	}
	d.t.Fatalf("send from %s failed %d attempts: %s", kp.Address, attempts, strings.Join(causes, "; "))
	return types.Hash{}
}

// received waits for the receive of the send hash and returns the receiving momentum's height.
func (d *devnet) received(hash types.Hash) uint64 {
	d.t.Helper()
	var height uint64
	d.waitFor(fmt.Sprintf("receive of %s", hash), momenta(3), func() (bool, string, error) {
		s, err := d.c.SendStatus(hash)
		if err == nil && s.Received {
			height = s.ReceiveHeight
		}
		return err == nil && s.Received, "send not received", err
	})
	return height
}

// settlementCall sends the admin's call of a Settlement method and returns its receive height.
func (d *devnet) settlementCall(method string, args ...any) uint64 {
	d.t.Helper()
	data, err := definition.ABISettlement.PackMethod(method, args...)
	if err != nil {
		d.t.Fatalf("pack %s: %v", method, err)
	}
	h := d.received(d.send(d.admin, types.SettlementContract, types.ZeroTokenStandard, big.NewInt(0), data))
	d.t.Logf("%s received at momentum %d", method, h)
	return h
}

// view waits for a confirmed view at least at height min in which cond is done, and returns it.
func (d *devnet) view(minHeight uint64, what string, cond func(v *settlement.View) (done bool, last string, err error)) *settlement.View {
	d.t.Helper()
	n := uint64(3)
	if f := d.height(); minHeight+confirmationDepth > f {
		n = minHeight + confirmationDepth - f + 3
	}
	return d.viewWithin(momenta(n), minHeight, what, cond)
}

// viewWithin is view with an explicit timeout, for conditions that
// wait on the executor as well as on the chain.
func (d *devnet) viewWithin(timeout time.Duration, minHeight uint64, what string, cond func(v *settlement.View) (done bool, last string, err error)) *settlement.View {
	d.t.Helper()
	var out *settlement.View
	d.waitFor(what, timeout, func() (bool, string, error) {
		h, err := d.r.ConfirmedHeight(confirmationDepth)
		if err != nil {
			return false, "", err
		}
		if h < minHeight {
			return false, fmt.Sprintf("confirmed height %d below %d", h, minHeight), nil
		}
		v, err := d.r.At(h)
		if err != nil {
			return false, "", err
		}
		done, last, err := cond(v)
		if err == nil && done {
			out = v
		}
		return done, fmt.Sprintf("height %d: %s", h, last), err
	})
	return out
}

// domainParams returns the RegisterDomain arguments of the domain with
// the given status and runtimeConfig.
func domainParams(status uint8, cfg codec.RuntimeConfig) []any {
	return []any{
		domainID,
		definition.DomainClassExecution,
		definition.RuntimeKindWASM,
		types.ZeroHash, // genesisStateRoot: the WASM plugin's empty-state root
		cfg.Encode(),
		definition.InputSourceL1Native,
		definition.ExecProfileAttestation,
		definition.ForeignProfileNone,
		[]byte{},
		[]byte{},
		definition.ProposerPolicySingle,
		definition.FinalityModelDelay,
		status,
		constants.WithdrawalDelayMin,
		max(constants.MinRuntimeUpgradeDelay, constants.WithdrawalDelayMin),
	}
}

// setup waits for the libp2p switch, registers domain 1 and its asset as the network admin,
// registers the executor from pillar dev1's block-producing address, and fuses plasma to the
// executor address.
func (d *devnet) setup() {
	d.t.Helper()
	d.t.Logf("waiting for momentum %d, after the libp2p switch", libp2pHeight+1)
	d.waitHeight(libp2pHeight + 1)

	d.view(libp2pHeight+1, "fresh devnet", func(v *settlement.View) (bool, string, error) {
		_, ok, err := v.DomainRecord(domainID)
		return err == nil && !ok, fmt.Sprintf("domain %d registered: %v", domainID, ok), err
	})
	b, err := d.c.FrontierAccountBlock(executorAddress)
	if err != nil {
		d.t.Fatalf("frontier account block of %s: %v", executorAddress, err)
	}
	if b == nil || b.Height != 1 || b.BlockType != nom.BlockTypeGenesisReceive {
		d.t.Fatal("the devnet is not fresh (domain 1 is registered or the executor address has sent since genesis); scripts/devnet-test.sh wipes it")
	}

	d.settlementCall(definition.SettlementRegisterDomainMethodName, domainParams(definition.DomainStatusActive, codec.Phase1RuntimeConfig())...)

	producer := keyPair(d.t, producerSeed, producerAddress)
	reg, err := definition.ABISettlement.PackMethod(definition.SettlementRegisterExecutorMethodName, executorAddress)
	if err != nil {
		d.t.Fatalf("pack %s: %v", definition.SettlementRegisterExecutorMethodName, err)
	}
	d.received(d.send(producer, types.SettlementContract, types.ZeroTokenStandard, big.NewInt(0), reg))

	assetID := definition.AssetIdFromZTS(types.ZnnTokenStandard)
	setDAModes := func() uint64 {
		return d.settlementCall(definition.SettlementSetApprovedDAModesMethodName, domainID, []byte{definition.DAModeBestEffort})
	}
	setAsset := func() uint64 {
		return d.settlementCall(definition.SettlementSetAssetConfigMethodName, domainID, assetID, big.NewInt(maxBatchWithdrawal))
	}
	setPeriphery := func() uint64 {
		return d.settlementCall(definition.SettlementSetPeripheryConfigMethodName, big.NewInt(payloadPrice), big.NewInt(statePrice), constants.FallbackDelayMax)
	}
	rDA := setDAModes()
	rAsset := setAsset()
	rPeriphery := setPeriphery()

	d.fuse(executorAddress)

	d.waitHeight(rDA + constants.MinSoftDelay + 1)
	setDAModes()
	d.waitHeight(rAsset + constants.MinSoftDelay + 1)
	setAsset()
	d.waitHeight(rPeriphery + constants.MinSoftDelay + 1)
	rLast := setPeriphery()

	d.view(rLast, "setup state", func(v *settlement.View) (bool, string, error) {
		rec, domainOK, err := v.DomainRecord(domainID)
		if err != nil {
			return false, "", err
		}
		asset, assetOK, err := v.AssetConfig(domainID, assetID)
		if err != nil {
			return false, "", err
		}
		periphery, peripheryOK, err := v.PeripheryConfig()
		if err != nil {
			return false, "", err
		}
		member, memberOK, err := v.ExecutorSetMember(pillarName)
		if err != nil {
			return false, "", err
		}
		active, err := v.PillarActive(pillarName)
		if err != nil {
			return false, "", err
		}
		req, err := d.c.RequiredPlasma(executorAddress, adminAddress, nil)
		if err != nil {
			return false, "", err
		}
		last := fmt.Sprintf("domain present %v; asset config present %v; periphery present %v; executor-set member present %v; pillar active %v; executor plasma %d; fallback delay %d",
			domainOK, assetOK, peripheryOK, memberOK, active, req.AvailablePlasma, periphery.FallbackDelay)
		done := domainOK && rec.Status == definition.DomainStatusActive &&
			assetOK && asset.MaxBatchWithdrawal != nil && asset.MaxBatchWithdrawal.Cmp(big.NewInt(maxBatchWithdrawal)) == 0 &&
			peripheryOK && periphery.ZnnPerByteOfPayload != nil && periphery.ZnnPerByteOfPayload.Cmp(big.NewInt(payloadPrice)) == 0 &&
			periphery.ZnnPerByteOfState != nil && periphery.ZnnPerByteOfState.Cmp(big.NewInt(statePrice)) == 0 &&
			periphery.FallbackDelay == constants.FallbackDelayMax &&
			memberOK && member.ExecutorAddress == executorAddress && member.Status == definition.ExecutorStatusActive &&
			active && req.AvailablePlasma > 0
		return done, last, nil
	})
}

// fuse sends the admin's Fuse of fuseAmount QSR to the address and
// waits for its receive.
func (d *devnet) fuse(to types.Address) {
	d.t.Helper()
	data, err := definition.ABIPlasma.PackMethod(definition.FuseMethodName, to)
	if err != nil {
		d.t.Fatalf("pack %s: %v", definition.FuseMethodName, err)
	}
	d.received(d.send(d.admin, types.PlasmaContract, types.QsrTokenStandard, fuseAmount, data))
}

// sendDeposit sends one deposit into domain 1 and returns the send
// hash without waiting.
func (d *devnet) sendDeposit() types.Hash {
	d.t.Helper()
	data, err := definition.ABISettlement.PackMethod(definition.SettlementDepositMethodName, domainID, depositTarget, inputGas)
	if err != nil {
		d.t.Fatalf("pack %s: %v", definition.SettlementDepositMethodName, err)
	}
	return d.send(d.admin, types.SettlementContract, types.ZnnTokenStandard, big.NewInt(depositAmount), data)
}

// deposit sends one deposit into domain 1 and waits until its input
// counter is count.
func (d *devnet) deposit(count uint64) uint64 {
	d.t.Helper()
	h := d.received(d.sendDeposit())
	d.view(h, fmt.Sprintf("input counter %d", count), func(v *settlement.View) (bool, string, error) {
		n, err := v.DomainInputCounter(domainID)
		return err == nil && n == count, fmt.Sprintf("input counter %d", n), err
	})
	return h
}

// callL2 sends a zero-deposit CallL2 of gas to target into domain 1,
// waits until its input counter is count and returns the send hash.
func (d *devnet) callL2(count uint64, target types.Hash, gas uint64) types.Hash {
	d.t.Helper()
	data, err := definition.ABISettlement.PackMethod(definition.SettlementCallL2MethodName, domainID, target, gas, []byte{})
	if err != nil {
		d.t.Fatalf("pack %s: %v", definition.SettlementCallL2MethodName, err)
	}
	send := d.send(d.admin, types.SettlementContract, types.ZeroTokenStandard, big.NewInt(0), data)
	h := d.received(send)
	d.view(h, fmt.Sprintf("input counter %d", count), func(v *settlement.View) (bool, string, error) {
		n, err := v.DomainInputCounter(domainID)
		return err == nil && n == count, fmt.Sprintf("input counter %d", n), err
	})
	return send
}

// setDomainPause sets or clears domain 1's submit pause. A set waits until the pause is in
// force at the confirmed height; a lift waits until the flag is clear, which Settlement does
// only for a pause still in force.
func (d *devnet) setDomainPause(active bool) uint64 {
	d.t.Helper()
	h := d.settlementCall(definition.SettlementPauseMethodName, domainID, false, definition.PauseScopeSubmit, active)
	d.view(h, fmt.Sprintf("submit pause %v", active), func(v *settlement.View) (bool, string, error) {
		p, err := v.DomainPauseState(domainID)
		if active {
			return err == nil && p.InForce(definition.PauseScopeSubmit, v.Height), fmt.Sprintf("submit pause in force: %v", p.InForce(definition.PauseScopeSubmit, v.Height)), err
		}
		return err == nil && !p.SubmitPaused, fmt.Sprintf("submit paused flag %v", p.SubmitPaused), err
	})
	return h
}

// setGlobalPause sets or clears the global submit pause, waiting as
// setDomainPause does, and returns the receive height.
func (d *devnet) setGlobalPause(active bool) uint64 {
	d.t.Helper()
	h := d.settlementCall(definition.SettlementPauseMethodName, domainID, true, definition.PauseScopeSubmit, active)
	d.view(h, fmt.Sprintf("global submit pause %v", active), func(v *settlement.View) (bool, string, error) {
		p, err := v.GlobalPauseState()
		if active {
			return err == nil && p.InForce(definition.PauseScopeSubmit, v.Height), fmt.Sprintf("global submit pause in force: %v", p.InForce(definition.PauseScopeSubmit, v.Height)), err
		}
		return err == nil && !p.SubmitPaused, fmt.Sprintf("global submit paused flag %v", p.SubmitPaused), err
	})
	return h
}

// setRelayPause sets or clears domain 1's relay pause, waiting as setDomainPause does.
func (d *devnet) setRelayPause(active bool) {
	d.t.Helper()
	h := d.settlementCall(definition.SettlementPauseMethodName, domainID, false, definition.PauseScopeRelay, active)
	d.view(h, fmt.Sprintf("relay pause %v", active), func(v *settlement.View) (bool, string, error) {
		p, err := v.DomainPauseState(domainID)
		if active {
			return err == nil && p.InForce(definition.PauseScopeRelay, v.Height), fmt.Sprintf("relay pause in force: %v", p.InForce(definition.PauseScopeRelay, v.Height)), err
		}
		return err == nil && !p.RelayPaused, fmt.Sprintf("relay paused flag %v", p.RelayPaused), err
	})
}

// setDomainStatus re-registers domain 1 with the given status.
func (d *devnet) setDomainStatus(status uint8) uint64 {
	d.t.Helper()
	h := d.settlementCall(definition.SettlementRegisterDomainMethodName, domainParams(status, codec.Phase1RuntimeConfig())...)
	d.view(h, fmt.Sprintf("domain status %d", status), func(v *settlement.View) (bool, string, error) {
		rec, ok, err := v.DomainRecord(domainID)
		if err != nil || !ok {
			return false, "domain record absent", err
		}
		return rec.Status == status, fmt.Sprintf("domain status %d", rec.Status), nil
	})
	return h
}

// checkAccepted waits until Settlement has accepted batch b, then checks that its entry equals
// the commitment in the account block of r. It returns the view that holds the entry.
func (d *devnet) checkAccepted(batchID uint64, r supervisor.SendRecord) *settlement.View {
	d.t.Helper()
	v, entry := d.acceptedEntry(batchID)
	b, err := d.c.AccountBlockAtHeight(executorAddress, r.Height)
	if err != nil || b == nil {
		d.t.Fatalf("account block of %s at height %d: %v, error %v", executorAddress, r.Height, b, err)
	}
	if b.Hash != r.Hash {
		d.t.Fatalf("account block at height %d has hash %s, the send record has %s", r.Height, b.Hash, r.Hash)
	}
	var call struct{ Commitment []byte }
	if err := definition.ABISettlement.UnpackMethod(&call, definition.SettlementSubmitBatchMethodName, b.Data); err != nil {
		d.t.Fatalf("unpack the send at height %d: %v", r.Height, err)
	}
	commitment, err := codec.DecodeBatchCommitment(call.Commitment)
	if err != nil {
		d.t.Fatalf("decode the commitment of the send at height %d: %v", r.Height, err)
	}
	if err := settlement.EntryMatches(entry, commitment); err != nil {
		d.t.Fatalf("batch %d entry differs from the signed commitment: %v", batchID, err)
	}
	if entry.ExecutorPillar != pillarName {
		d.t.Fatalf("batch %d entry names pillar %q, want %q", batchID, entry.ExecutorPillar, pillarName)
	}
	return v
}

// acceptedEntry waits until Settlement has accepted batch batchID and
// returns the view that holds its entry, and the entry.
func (d *devnet) acceptedEntry(batchID uint64) (*settlement.View, *definition.BatchEntry) {
	d.t.Helper()
	v := d.view(0, fmt.Sprintf("batch %d accepted", batchID), func(v *settlement.View) (bool, string, error) {
		cur, err := v.InputSequenceCursor(domainID)
		if err != nil {
			return false, "", err
		}
		return cur.NextBatchId > batchID, fmt.Sprintf("next batch id %d", cur.NextBatchId), nil
	})
	entry, ok, err := v.BatchEntry(domainID, batchID)
	if err != nil || !ok {
		d.t.Fatalf("batch entry %d of domain %d: present %v, error %v", batchID, domainID, ok, err)
	}
	return v, entry
}

// executorHeight returns the height of the executor address's frontier account block: 1, its
// genesis block, before any send.
func (d *devnet) executorHeight() uint64 {
	d.t.Helper()
	return d.accountHeight(executorAddress)
}

// accountHeight returns the height of the address's frontier account
// block.
func (d *devnet) accountHeight(address types.Address) uint64 {
	d.t.Helper()
	b, err := d.c.FrontierAccountBlock(address)
	if err != nil || b == nil {
		d.t.Fatalf("frontier account block of %s: %v, error %v", address, b, err)
	}
	return b.Height
}

// executor is one supervisor process.
type executor struct {
	t      *testing.T
	d      *devnet
	name   string
	cmd    *exec.Cmd
	log    string        // its combined stdout and stderr
	exited chan struct{} // closed when cmd.Wait returns
	err    error         // cmd.Wait's result; read only after exited is closed
}

// buildBinaries builds the executor, the wasm worker and the gateway
// with the devnet tag, as a devnet deployment does, so that they read
// the devnet node's constants.
func buildBinaries(t *testing.T, dir string) (executorBin, workerBin, gatewayBin string) {
	t.Helper()
	bin := filepath.Join(dir, "bin") + string(filepath.Separator)
	cmd := exec.Command("go", "build", "-tags", "devnet", "-o", bin, "github.com/Zeno-L2/zeno-executor/cmd/executor", "github.com/Zeno-L2/zeno-executor/cmd/worker-wasm", "github.com/Zeno-L2/zeno-executor/cmd/gateway")
	cmd.Env = append(os.Environ(), "GOFLAGS=")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the executor, worker and gateway: %v\n%s", err, out)
	}
	return filepath.Join(bin, "executor"), filepath.Join(bin, "worker-wasm"), filepath.Join(bin, "gateway")
}

// writeConfig writes the key and configuration of the executor at
// address, a member of pillar, under dir.
func writeConfig(t *testing.T, dir, workerBin, seed string, address types.Address, pillar string) (configPath, storagePath string) {
	t.Helper()
	keyPath := filepath.Join(dir, "executor.key")
	if err := os.WriteFile(keyPath, []byte(seed+"\n"), 0o600); err != nil {
		t.Fatalf("write the key: %v", err)
	}
	storagePath = filepath.Join(dir, "storage")
	cfg := map[string]any{
		"executorAddress":     address.String(),
		"networkName":         "devnet",
		"pillarName":          pillar,
		"znndEndpoint":        endpoint,
		"confirmationDepth":   confirmationDepth,
		"storagePath":         storagePath,
		"submissionKeySource": map[string]any{"kind": "FILE", "path": keyPath},
		"workerBinaries":      map[string]any{"0": workerBin},

		"allowUnisolatedWorkers": true,
		"workers": []any{
			map[string]any{
				"domainId":    domainID,
				"stfSpecHash": stfSpecHash.String(),
				"memoryLimit": 1073741824,
				"cpuLimit":    1.0,
			},
		},
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal the configuration: %v", err)
	}
	configPath = filepath.Join(dir, "executor.json")
	if err := os.WriteFile(configPath, b, 0o600); err != nil {
		t.Fatalf("write the configuration: %v", err)
	}
	return configPath, storagePath
}

// startExecutor starts the supervisor binary and adds it to the
// running executors.
func (d *devnet) startExecutor(name, bin, configPath string) *executor {
	d.t.Helper()
	logPath := filepath.Join(d.dir, name+".log")
	f, err := os.Create(logPath)
	if err != nil {
		d.t.Fatalf("create %s: %v", logPath, err)
	}
	cmd := exec.Command(bin, "-config", configPath)
	cmd.Stdout = f
	cmd.Stderr = f
	if err := cmd.Start(); err != nil {
		f.Close()
		d.t.Fatalf("start executor %s: %v", name, err)
	}
	e := &executor{t: d.t, d: d, name: name, cmd: cmd, log: logPath, exited: make(chan struct{})}
	go func() {
		e.err = cmd.Wait()
		f.Close()
		close(e.exited)
	}()
	d.t.Cleanup(func() {
		select {
		case <-e.exited:
			return
		default:
		}
		cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-e.exited:
		case <-time.After(60 * time.Second):
			cmd.Process.Kill()
			<-e.exited
		}
	})
	d.execs = append(d.execs, e)
	return e
}

// alive fails the test when the executor exited, halted, logged an error or was rejected.
func (e *executor) alive() {
	e.t.Helper()
	select {
	case <-e.exited:
		e.t.Fatalf("executor %s exited: %v\n%s", e.name, e.err, e.tail(50))
	default:
	}
	for _, s := range []string{"HALTED", "ERROR:", "rejected by Settlement"} {
		if e.logHas(s) {
			e.t.Fatalf("executor %s logged %q\n%s", e.name, s, e.tail(50))
		}
	}
}

// stop sends SIGTERM and requires a clean exit.
func (e *executor) stop() {
	e.t.Helper()
	if err := e.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		e.t.Fatalf("signal executor %s: %v", e.name, err)
	}
	select {
	case <-e.exited:
	case <-time.After(60 * time.Second):
		e.t.Fatalf("executor %s did not exit within 60s of SIGTERM\n%s", e.name, e.tail(50))
	}
	if e.err != nil {
		e.t.Fatalf("executor %s exited with an error after SIGTERM: %v\n%s", e.name, e.err, e.tail(50))
	}
	for i, o := range e.d.execs {
		if o == e {
			e.d.execs = append(e.d.execs[:i], e.d.execs[i+1:]...)
			break
		}
	}
}

// logHas reports whether the executor's log contains s.
func (e *executor) logHas(s string) bool {
	return logHas(e.log, s)
}

// logHas reports whether the file at path contains s.
func logHas(path, s string) bool {
	b, err := os.ReadFile(path)
	return err == nil && bytes.Contains(b, []byte(s))
}

// logCount returns how many times s occurs in the file at path, 0
// when it cannot be read.
func logCount(path, s string) int {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	return bytes.Count(b, []byte(s))
}

// tail returns the last n lines of the executor's log.
func (e *executor) tail(n int) string {
	return logTail(e.log, n)
}

// logTail returns the last n lines of the file at path.
func logTail(path string, n int) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Sprintf("(log unreadable: %v)", err)
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// sendLog reads the executor address's submission log under
// storagePath.
func sendLog(t *testing.T, storagePath string) []supervisor.SendRecord {
	t.Helper()
	return sendLogOf(t, storagePath, executorAddress)
}

// sendLogOf reads the submission log of the executor at address under
// storagePath. It ignores the bytes after the last newline, a line
// still being written, and returns no records for a missing file.
func sendLogOf(t *testing.T, storagePath string, address types.Address) []supervisor.SendRecord {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(storagePath, "supervisor", address.String()+".submissions.jsonl"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read the submission log: %v", err)
	}
	i := bytes.LastIndexByte(b, '\n')
	if i < 0 {
		return nil
	}
	b = b[:i]
	var out []supervisor.SendRecord
	for _, line := range bytes.Split(b, []byte("\n")) {
		var r supervisor.SendRecord
		if err := json.Unmarshal(line, &r); err != nil {
			t.Fatalf("decode submission log line %q: %v", line, err)
		}
		out = append(out, r)
	}
	return out
}

// withdrawalFiles returns how many batch files the executor's
// withdrawal store for domain 1 holds under storagePath.
func withdrawalFiles(t *testing.T, storagePath string) int {
	t.Helper()
	return withdrawalFilesOf(t, storagePath, executorAddress)
}

// withdrawalFilesOf returns how many batch files the withdrawal store
// of the executor at address holds for domain 1 under storagePath.
func withdrawalFilesOf(t *testing.T, storagePath string, address types.Address) int {
	t.Helper()
	dir := filepath.Join(storagePath, "supervisor", address.String()+".withdrawals", "1")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the withdrawals store: %v", err)
	}
	n := 0
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".json" {
			n++
		}
	}
	return n
}

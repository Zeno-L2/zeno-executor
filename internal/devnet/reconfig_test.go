//go:build devnet

package devnet

import (
	"bytes"
	"fmt"
	"math/big"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
)

// reconfigPhase is phase 7: the admin raises domain 1's max_input_gas
// through RegisterDomain's time challenge while the executor and both
// gateways run, and a CallL2 that only the new config admits is
// executed, served and verified with no halt.
func (d *devnet) reconfigPhase(local, remote *gatewayProc, e *executor) {
	t := d.t
	t.Helper()

	var n0 uint64
	d.view(d.height(), "input counter", func(v *settlement.View) (bool, string, error) {
		n, err := v.DomainInputCounter(domainID)
		n0 = n
		return err == nil, fmt.Sprintf("input counter %d", n), err
	})
	started := logCount(e.log, fmt.Sprintf("supervisor: domain %d worker started:", domainID))
	ended := logCount(e.log, fmt.Sprintf("supervisor: domain %d attempt ended", domainID))

	// Settlement refuses a plasma limit above max_input_gas, so the
	// input counter does not move.
	data, err := definition.ABISettlement.PackMethod(definition.SettlementCallL2MethodName, domainID, callTarget, raisedGas, []byte{})
	if err != nil {
		t.Fatalf("pack %s: %v", definition.SettlementCallL2MethodName, err)
	}
	h0 := d.received(d.send(d.admin, types.SettlementContract, types.ZeroTokenStandard, big.NewInt(0), data))
	d.view(h0, "refused CallL2 leaves the input counter", func(v *settlement.View) (bool, string, error) {
		n, err := v.DomainInputCounter(domainID)
		if err == nil && n != n0 {
			err = fmt.Errorf("input counter %d, want %d: Settlement admitted a plasma limit of %d above max_input_gas", n, n0, raisedGas)
		}
		return err == nil, fmt.Sprintf("input counter %d", n), err
	})

	old := codec.Phase1RuntimeConfig()
	wide := old
	wide.MaxInputGas = 200_000_000
	var oldSpec types.Hash
	h1 := d.settlementCall(definition.SettlementRegisterDomainMethodName, domainParams(definition.DomainStatusActive, wide)...)
	d.view(h1, "time challenge opened, runtimeConfig unchanged", func(v *settlement.View) (bool, string, error) {
		rec, ok, err := v.DomainRecord(domainID)
		if err != nil || !ok {
			return false, "domain record absent", err
		}
		if !bytes.Equal(rec.RuntimeConfig, old.Encode()) || rec.Status != definition.DomainStatusActive {
			return false, fmt.Sprintf("status %d, runtimeConfig %x", rec.Status, rec.RuntimeConfig), fmt.Errorf("the first call changed the runtimeConfig or left the status %d", rec.Status)
		}
		oldSpec = rec.StfSpecHash
		return true, "runtimeConfig unchanged", nil
	})

	d.waitHeight(h1 + max(constants.MinRuntimeUpgradeDelay, constants.WithdrawalDelayMin) + 1)
	h2 := d.settlementCall(definition.SettlementRegisterDomainMethodName, domainParams(definition.DomainStatusActive, wide)...)
	d.view(h2, "runtimeConfig applied", func(v *settlement.View) (bool, string, error) {
		rec, ok, err := v.DomainRecord(domainID)
		if err != nil || !ok {
			return false, "domain record absent", err
		}
		applied := bytes.Equal(rec.RuntimeConfig, wide.Encode()) && rec.StfSpecHash != oldSpec
		return applied, fmt.Sprintf("runtimeConfig %x, stfSpecHash %s", rec.RuntimeConfig, rec.StfSpecHash), nil
	})

	call := d.callL2(n0+1, callTarget, raisedGas)
	rc := d.waitReceipt(local, call, "latest", "VALIDATION_FAILED", momenta(confirmationDepth+10))
	d.waitReceipt(remote, call, "latest", "VALIDATION_FAILED", momenta(confirmationDepth+10))
	d.waitHeadOK(local, momenta(5))
	d.waitHeadOK(remote, momenta(5))
	t.Logf("the CallL2 of %d gas is in batch %d at global input index %d", raisedGas, rc.BatchID, rc.GlobalInputIndex)

	if got := logCount(e.log, fmt.Sprintf("supervisor: domain %d worker started:", domainID)); got != started {
		t.Fatalf("the executor started %d workers during the runtimeConfig change, want %d", got, started)
	}
	if got := logCount(e.log, fmt.Sprintf("supervisor: domain %d attempt ended", domainID)); got != ended {
		t.Fatalf("%d attempts ended during the runtimeConfig change, want %d", got, ended)
	}
	for _, g := range []*gatewayProc{local, remote} {
		if logHas(g.log, "INCONSISTENT") {
			t.Fatalf("gateway %s reports INCONSISTENT after the runtimeConfig change", g.name)
		}
	}
	if e.logHas("HALTED") {
		t.Fatal("the executor halted after the runtimeConfig change")
	}
}

//go:build devnet

package znnd

import (
	"strings"
	"testing"
)

// TestDevnetBuildRefusesMainnet checks that a devnet build refuses
// networkName "mainnet" and mainnet's chain under every name.
func TestDevnetBuildRefusesMainnet(t *testing.T) {
	if !DevnetBuild {
		t.Fatal("DevnetBuild is false in a build with the devnet tag")
	}
	err := CheckBuildNetwork("mainnet")
	if err == nil {
		t.Fatal(`CheckBuildNetwork("mainnet") = nil, want an error`)
	}
	if !strings.Contains(err.Error(), `networkName "mainnet"`) || !strings.Contains(err.Error(), "devnet build tag") {
		t.Errorf(`CheckBuildNetwork("mainnet") = %q, want it to name networkName "mainnet" and the devnet build tag`, err)
	}
	for _, n := range []string{"devnet", "Mainnet"} {
		if err := CheckBuildNetwork(n); err != nil {
			t.Errorf("CheckBuildNetwork(%q) = %v, want nil", n, err)
		}
	}
	for _, n := range []string{"mainnet", "devnet", "test"} {
		if OnNetwork(n, MainnetChainIdentifier) {
			t.Errorf("OnNetwork(%q, %d) = true, want false", n, MainnetChainIdentifier)
		}
	}
	if !OnNetwork("devnet", 3) {
		t.Error(`OnNetwork("devnet", 3) = false, want true`)
	}
	if OnNetwork("mainnet", 3) {
		t.Error(`OnNetwork("mainnet", 3) = true, want false`)
	}
}

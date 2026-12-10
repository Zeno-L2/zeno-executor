//go:build !devnet

package znnd

import "testing"

// TestPlainBuildAcceptsMainnet checks that a build without the devnet
// tag accepts networkName "mainnet" and mainnet's chain.
func TestPlainBuildAcceptsMainnet(t *testing.T) {
	if DevnetBuild {
		t.Fatal("DevnetBuild is true in a build without the devnet tag")
	}
	if err := CheckBuildNetwork("mainnet"); err != nil {
		t.Errorf(`CheckBuildNetwork("mainnet") = %v, want nil`, err)
	}
	if !OnNetwork("mainnet", MainnetChainIdentifier) {
		t.Errorf(`OnNetwork("mainnet", %d) = false, want true`, MainnetChainIdentifier)
	}
}

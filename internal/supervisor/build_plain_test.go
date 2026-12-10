//go:build !devnet

package supervisor

import (
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"

	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// TestPlainBuildAcceptsMainnet checks that a build without the devnet
// tag loads networkName "mainnet" and accepts a node on chain 1.
func TestPlainBuildAcceptsMainnet(t *testing.T) {
	if znnd.DevnetBuild {
		t.Fatal("DevnetBuild is true in a build without the devnet tag")
	}
	m := baseConfig(t.TempDir(), validBinary(t))
	m["networkName"] = "mainnet"
	if _, err := LoadConfig(writeConfig(t, m)); err != nil {
		t.Errorf("LoadConfig with networkName mainnet: %v", err)
	}
	if err := checkChain("mainnet", &nom.Momentum{ChainIdentifier: 1, Height: 42}); err != nil {
		t.Errorf(`checkChain("mainnet", chain 1) = %v, want nil`, err)
	}
}

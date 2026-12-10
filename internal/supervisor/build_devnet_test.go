//go:build devnet

package supervisor

import (
	"errors"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
)

// TestDevnetBuildRefusesMainnet checks that a devnet build refuses
// networkName "mainnet" at configuration load and a node on chain 1
// under any networkName.
func TestDevnetBuildRefusesMainnet(t *testing.T) {
	m := baseConfig(t.TempDir(), validBinary(t))
	m["networkName"] = "mainnet"
	_, err := LoadConfig(writeConfig(t, m))
	if !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), `networkName "mainnet"`) || !strings.Contains(err.Error(), "devnet build tag") {
		t.Errorf("LoadConfig with networkName mainnet: err = %v, want an ErrConfig naming the devnet build tag", err)
	}
	for _, n := range []string{"mainnet", "devnet"} {
		err := checkChain(n, &nom.Momentum{ChainIdentifier: 1, Height: 42})
		if !errors.Is(err, errWrongChain) {
			t.Errorf("checkChain(%q, chain 1) = %v, want errWrongChain", n, err)
		}
	}
	if err := checkChain("devnet", &nom.Momentum{ChainIdentifier: 3, Height: 42}); err != nil {
		t.Errorf(`checkChain("devnet", chain 3) = %v, want nil`, err)
	}
}

//go:build devnet

package gateway

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestDevnetBuildRefusesMainnet checks that a devnet build refuses
// networkName "mainnet" at configuration load and a node on chain 1
// under any networkName.
func TestDevnetBuildRefusesMainnet(t *testing.T) {
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gw, exec := filepath.Join(tmp, "gw"), filepath.Join(tmp, "exec")
	if err := os.MkdirAll(exec, 0o700); err != nil {
		t.Fatal(err)
	}
	domains := `[{"domainId":1,"source":"LOCAL","executorStoragePath":"` + exec + `"}]`
	_, err = LoadConfig(writeCfg(t, cfgJSON("http://127.0.0.1:35997", "mainnet", 2, gw, domains)))
	if !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), `networkName "mainnet"`) || !strings.Contains(err.Error(), "devnet build tag") {
		t.Errorf("LoadConfig with networkName mainnet: err = %v, want an ErrConfig naming the devnet build tag", err)
	}
	for _, n := range []string{"mainnet", "devnet"} {
		if err := (Config{NetworkName: n}).CheckNodeChain(1); !errors.Is(err, ErrConfig) {
			t.Errorf("CheckNodeChain(1) on %q = %v, want ErrConfig", n, err)
		}
	}
	if err := (Config{NetworkName: "devnet"}).CheckNodeChain(3); err != nil {
		t.Errorf(`CheckNodeChain(3) on "devnet" = %v, want nil`, err)
	}
}

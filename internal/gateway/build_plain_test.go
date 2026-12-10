//go:build !devnet

package gateway

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// TestPlainBuildAcceptsMainnet checks that a build without the devnet
// tag loads networkName "mainnet" and accepts a node on chain 1.
func TestPlainBuildAcceptsMainnet(t *testing.T) {
	if znnd.DevnetBuild {
		t.Fatal("DevnetBuild is true in a build without the devnet tag")
	}
	tmp, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gw, exec := filepath.Join(tmp, "gw"), filepath.Join(tmp, "exec")
	if err := os.MkdirAll(exec, 0o700); err != nil {
		t.Fatal(err)
	}
	domains := `[{"domainId":1,"source":"LOCAL","executorStoragePath":"` + exec + `"}]`
	if _, err := LoadConfig(writeCfg(t, cfgJSON("http://127.0.0.1:35997", "mainnet", 2, gw, domains))); err != nil {
		t.Errorf("LoadConfig with networkName mainnet: %v", err)
	}
	if err := (Config{NetworkName: "mainnet"}).CheckNodeChain(1); err != nil {
		t.Errorf(`CheckNodeChain(1) on "mainnet" = %v, want nil`, err)
	}
}

//go:build !devnet

package worker

import (
	"net"
	"testing"

	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/simipc"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// TestPlainBuildAcceptsMainnet checks that a build without the devnet
// tag passes a configuration that names "mainnet" on to the plugin or
// simulator constructor. The stub constructors fail, so the exit code
// is still ExitConfig.
func TestPlainBuildAcceptsMainnet(t *testing.T) {
	if znnd.DevnetBuild {
		t.Fatal("DevnetBuild is true in a build without the devnet tag")
	}
	t.Run("executor config", func(t *testing.T) {
		code, plugins, sims := dispatchWith(t, func(c net.Conn) {
			cfg := validWorkerConfig(t.TempDir())
			cfg.NetworkName = "mainnet"
			if err := ipc.WriteMessage(c, cfg); err != nil {
				t.Error(err)
			}
		})
		if code != ipc.ExitConfig || plugins != 1 || sims != 0 {
			t.Fatalf("exit %d, newPlugin %d, newSim %d; want exit %d and one plugin", code, plugins, sims, ipc.ExitConfig)
		}
	})
	t.Run("simulator config", func(t *testing.T) {
		code, plugins, sims := dispatchWith(t, func(c net.Conn) {
			cfg := defaultConfig()
			cfg.NetworkName = "mainnet"
			if err := simipc.WriteMessage(c, cfg); err != nil {
				t.Error(err)
			}
		})
		if code != ipc.ExitConfig || plugins != 0 || sims != 1 {
			t.Fatalf("exit %d, newPlugin %d, newSim %d; want exit %d and one simulator", code, plugins, sims, ipc.ExitConfig)
		}
	})
}

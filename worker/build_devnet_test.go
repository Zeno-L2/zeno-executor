//go:build devnet

package worker

import (
	"net"
	"testing"

	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/simipc"
)

// TestDevnetBuildRefusesMainnet checks that a devnet build exits with
// ExitConfig on an executor or simulator configuration that names
// "mainnet", before it constructs a plugin or a simulator.
func TestDevnetBuildRefusesMainnet(t *testing.T) {
	t.Run("executor config", func(t *testing.T) {
		code, plugins, sims := dispatchWith(t, func(c net.Conn) {
			cfg := validWorkerConfig(t.TempDir())
			cfg.NetworkName = "mainnet"
			if err := ipc.WriteMessage(c, cfg); err != nil {
				t.Error(err)
			}
		})
		if code != ipc.ExitConfig || plugins != 0 || sims != 0 {
			t.Fatalf("exit %d, newPlugin %d, newSim %d; want exit %d and no constructor call", code, plugins, sims, ipc.ExitConfig)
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
		if code != ipc.ExitConfig || plugins != 0 || sims != 0 {
			t.Fatalf("exit %d, newPlugin %d, newSim %d; want exit %d and no constructor call", code, plugins, sims, ipc.ExitConfig)
		}
	})
}

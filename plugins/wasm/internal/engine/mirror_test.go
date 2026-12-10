package engine_test

import (
	"testing"

	"github.com/Zeno-L2/zeno-executor/plugins/wasm"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/engine"
)

// TestMaxMemoryPagesMirrorsThePlugin fails when the engine's memory
// limit drifts from plugins/wasm.MaxMemoryPages.
func TestMaxMemoryPagesMirrorsThePlugin(t *testing.T) {
	if engine.MaxMemoryPages != wasm.MaxMemoryPages {
		t.Fatalf("engine.MaxMemoryPages = %d, plugins/wasm.MaxMemoryPages = %d", engine.MaxMemoryPages, wasm.MaxMemoryPages)
	}
}

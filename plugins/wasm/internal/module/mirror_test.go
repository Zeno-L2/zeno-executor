package module_test

import (
	"testing"

	"github.com/Zeno-L2/zeno-executor/plugins/wasm"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// TestLimitsMirrorThePlugin fails when the instrumenter's stack-depth
// or code-size limit drifts from the plugins/wasm constant.
func TestLimitsMirrorThePlugin(t *testing.T) {
	if module.MaxStackDepth != wasm.MaxStackDepth {
		t.Errorf("module.MaxStackDepth = %d, plugins/wasm.MaxStackDepth = %d", module.MaxStackDepth, wasm.MaxStackDepth)
	}
	if module.MaxInstrumentedCodeSize != wasm.MaxInstrumentedCodeSize {
		t.Errorf("module.MaxInstrumentedCodeSize = %d, plugins/wasm.MaxInstrumentedCodeSize = %d", module.MaxInstrumentedCodeSize, wasm.MaxInstrumentedCodeSize)
	}
}

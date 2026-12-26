package wasm

import (
	"testing"

	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

func TestModuleLimitsMapping(t *testing.T) {
	want := module.Limits{
		MaxCodeSize:            MaxCodeSize,
		MaxMemoryPages:         MaxMemoryPages,
		MaxLocalsPerFunction:   MaxLocalsPerFunction,
		MaxTotalLocals:         MaxTotalLocals,
		MaxTableEntries:        MaxTableEntries,
		MaxTotalParams:         MaxTotalParams,
		MaxGlobals:             MaxGlobals,
		MaxDataSegments:        MaxDataSegments,
		MaxFunctions:           MaxFunctions,
		MaxTotalElementEntries: MaxTotalElementEntries,
		MaxTypeCount:           MaxTypeCount,
		MaxTypeParams:          MaxTypeParams,
		MaxExportNameLength:    MaxExportNameLength,
		MaxExports:             MaxExports,
		MaxBrTableTargets:      MaxBrTableTargets,
	}
	got := moduleLimits()
	if got != want {
		t.Fatalf("moduleLimits() = %+v, want %+v", got, want)
	}
}

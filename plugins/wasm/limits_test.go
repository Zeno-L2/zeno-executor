package wasm

import (
	"testing"

	"github.com/zenon-network/go-zenon/vm/constants"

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
	}
	got := moduleLimits()
	if got != want {
		t.Fatalf("moduleLimits() = %+v, want %+v", got, want)
	}
}

func TestMaxInputGasMatchesSettlement(t *testing.T) {
	if MaxInputGas != constants.MaxInputGas {
		t.Fatalf("MaxInputGas = %d, Settlement's constants.MaxInputGas = %d", uint64(MaxInputGas), constants.MaxInputGas)
	}
}

func TestMaxExecutionResultMatchesSettlement(t *testing.T) {
	if MaxExecutionResult != constants.MaxExecutionResult {
		t.Fatalf("MaxExecutionResult = %d, Settlement's constants.MaxExecutionResult = %d", MaxExecutionResult, constants.MaxExecutionResult)
	}
}

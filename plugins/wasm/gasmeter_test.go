package wasm

import (
	"encoding/json"
	"os"
	"strconv"
	"testing"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// gasTableArtifactPath is the gas table artifact the meter reads.
const gasTableArtifactPath = "internal/module/testdata/wasm-gas-table-v1.json"

// tableMeter prices a call's gas from the published gas table
// artifact alone. loadTableMeter reads
// internal/module/testdata/wasm-gas-table-v1.json with its own JSON
// decoding and shares no code with internal/module, so a vector whose
// gas it reproduces is checked against the table, not against the
// code that produced the vector.
type tableMeter struct {
	opcodes          map[byte]uint64 // opcodes[].cost by opcode byte
	brTablePerTarget uint64          // surcharges.br_table.per_target_entry
	gasPerLocal      uint64          // function_entry.gas_per_local
	pagePrice        uint64          // memory_model.memory_grow_per_page
	minCall          uint64          // per_input_charges.min_call
	perGlobal        uint64          // per_input_charges.instantiate.per_global
	perFunction      uint64          // .per_function
	perDataSegment   uint64          // .per_data_segment
	perElementEntry  uint64          // .per_element_entry
	perTableEntry    uint64          // .per_table_entry
	codePer32        uint64          // per_input_charges.code.per_32_bytes
	runtimeKeys      uint64          // per_input_charges.runtime_witness_keys
	blobPer32        uint64          // result_blob.per_32_bytes
	witnessKey       uint64          // witness_key.cost
	// effects is post_execution_effect_charges' base and per_32_bytes
	// for state_diff_entry, event, outbox_message and return_data.
	effects [4][2]uint64
}

// meterStep is one step of an executed trace: an original
// instruction, or entry into a function.
type meterStep struct {
	op     byte   // the opcode, when enter is false
	labels int    // a br_table's label count, the default excluded
	enter  bool   // entry into a function
	locals uint64 // the declared locals of the function entered
}

// gasTableFile is the part of the artifact the meter reads.
type gasTableFile struct {
	Opcodes []struct {
		Opcode string `json:"opcode"`
		Cost   uint64 `json:"cost"`
	} `json:"opcodes"`
	Surcharges struct {
		BrTable struct {
			PerTargetEntry uint64 `json:"per_target_entry"`
		} `json:"br_table"`
	} `json:"surcharges"`
	FunctionEntry struct {
		GasPerLocal uint64 `json:"gas_per_local"`
	} `json:"function_entry"`
	MemoryModel struct {
		MemoryGrowPerPage uint64 `json:"memory_grow_per_page"`
	} `json:"memory_model"`
	PerInputCharges struct {
		MinCall     uint64 `json:"min_call"`
		Instantiate struct {
			PerGlobal       uint64 `json:"per_global"`
			PerFunction     uint64 `json:"per_function"`
			PerDataSegment  uint64 `json:"per_data_segment"`
			PerElementEntry uint64 `json:"per_element_entry"`
			PerTableEntry   uint64 `json:"per_table_entry"`
		} `json:"instantiate"`
		Code struct {
			Per32Bytes uint64 `json:"per_32_bytes"`
		} `json:"code"`
		RuntimeWitnessKeys uint64 `json:"runtime_witness_keys"`
	} `json:"per_input_charges"`
	PostExecutionEffectCharges map[string]struct {
		Base       uint64 `json:"base"`
		Per32Bytes uint64 `json:"per_32_bytes"`
	} `json:"post_execution_effect_charges"`
	ResultBlob struct {
		Per32Bytes uint64 `json:"per_32_bytes"`
	} `json:"result_blob"`
	WitnessKey struct {
		Cost uint64 `json:"cost"`
	} `json:"witness_key"`
}

// loadTableMeter reads the gas table artifact into a tableMeter.
func loadTableMeter(t *testing.T) tableMeter {
	t.Helper()
	raw, err := os.ReadFile(gasTableArtifactPath)
	if err != nil {
		t.Fatalf("loadTableMeter: %v", err)
	}
	var f gasTableFile
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatalf("loadTableMeter: decode %s: %v", gasTableArtifactPath, err)
	}
	m := tableMeter{
		opcodes:          make(map[byte]uint64, len(f.Opcodes)),
		brTablePerTarget: f.Surcharges.BrTable.PerTargetEntry,
		gasPerLocal:      f.FunctionEntry.GasPerLocal,
		pagePrice:        f.MemoryModel.MemoryGrowPerPage,
		minCall:          f.PerInputCharges.MinCall,
		perGlobal:        f.PerInputCharges.Instantiate.PerGlobal,
		perFunction:      f.PerInputCharges.Instantiate.PerFunction,
		perDataSegment:   f.PerInputCharges.Instantiate.PerDataSegment,
		perElementEntry:  f.PerInputCharges.Instantiate.PerElementEntry,
		perTableEntry:    f.PerInputCharges.Instantiate.PerTableEntry,
		codePer32:        f.PerInputCharges.Code.Per32Bytes,
		runtimeKeys:      f.PerInputCharges.RuntimeWitnessKeys,
		blobPer32:        f.ResultBlob.Per32Bytes,
		witnessKey:       f.WitnessKey.Cost,
	}
	for _, o := range f.Opcodes {
		n, err := strconv.ParseUint(o.Opcode, 0, 8)
		if err != nil {
			t.Fatalf("loadTableMeter: opcode %q: %v", o.Opcode, err)
		}
		m.opcodes[byte(n)] = o.Cost
	}
	for i, name := range []string{"state_diff_entry", "event", "outbox_message", "return_data"} {
		e, ok := f.PostExecutionEffectCharges[name]
		if !ok {
			t.Fatalf("loadTableMeter: post_execution_effect_charges has no %s", name)
		}
		m.effects[i] = [2]uint64{e.Base, e.Per32Bytes}
	}
	return m
}

// ops returns one meterStep for each opcode in b. A br_table is built
// with brTable, never here.
func ops(b ...byte) []meterStep {
	steps := make([]meterStep, len(b))
	for i, op := range b {
		steps[i] = meterStep{op: op}
	}
	return steps
}

// brTable is a br_table step with labels labels and a default.
func brTable(labels int) meterStep { return meterStep{op: 0x0E, labels: labels} }

// enter is entry into a function declaring locals locals.
func enter(locals uint64) meterStep { return meterStep{enter: true, locals: locals} }

// cost sums trace: an opcode's table cost; for a br_table, its table
// cost plus brTablePerTarget for each label and the default; for a
// function entry, gasPerLocal for each declared local. An opcode
// absent from the table fails the test.
func (m tableMeter) cost(t *testing.T, trace []meterStep) uint64 {
	t.Helper()
	var total uint64
	for _, s := range trace {
		if s.enter {
			total += m.gasPerLocal * s.locals
			continue
		}
		c, ok := m.opcodes[s.op]
		if !ok {
			t.Fatalf("gas table has no cost for opcode 0x%02X", s.op)
		}
		total += c
		if s.op == 0x0E {
			total += m.brTablePerTarget * uint64(s.labels+1)
		}
	}
	return total
}

// started32 is the count of started 32-byte units in n bytes.
func started32(n uint64) uint64 { return (n + 31) / 32 }

// loadCost is the per-input load charge of a module of shape s:
// min_call, the instantiate terms over s's counts, code.per_32_bytes
// for each started 32 bytes of s.InstrumentedBytes, and
// runtime_witness_keys witness charges.
func (m tableMeter) loadCost(s module.Shape) uint64 {
	return m.minCall +
		m.perGlobal*uint64(s.Globals) +
		m.perFunction*uint64(s.Functions) +
		m.perDataSegment*uint64(s.DataSegments) +
		m.perElementEntry*uint64(s.ElementEntries) +
		m.perTableEntry*uint64(s.TableEntries) +
		m.codePer32*started32(uint64(s.InstrumentedBytes)) +
		m.runtimeKeys*m.witnessKey
}

// blobCost is result_blob.per_32_bytes for each started 32 bytes of
// an n-byte blob.
func (m tableMeter) blobCost(n int) uint64 {
	return m.blobPer32 * started32(uint64(n))
}

// effectCost is the post-execution effect charge of eff: base plus
// per_32_bytes for each started 32 bytes of each StateDiff value,
// event data and outbox payload, and once for ReturnData.
func (m tableMeter) effectCost(eff codec.ContractEffects) uint64 {
	price := func(kind, n int) uint64 {
		return m.effects[kind][0] + m.effects[kind][1]*started32(uint64(n))
	}
	var total uint64
	for _, e := range eff.StateDiff {
		total += price(0, len(e.Value))
	}
	for _, e := range eff.Events {
		total += price(1, len(e.Data))
	}
	for _, o := range eff.Outbox {
		total += price(2, len(o.Payload))
	}
	return total + price(3, len(eff.ReturnData))
}

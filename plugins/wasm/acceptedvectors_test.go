package wasm

import (
	"math"
	"testing"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// acceptedVectors returns deploys at the edge of what a module may
// declare, one integer past it, and the first BuyStorage of a contract.
func acceptedVectors(t *testing.T) []vectorSpec {
	t.Helper()

	n := 0
	// The index block is (3000, 4000), append-only. Index 3000 is
	// EXEC-UNSUP-1's, which is in batch 3 as well.
	nextIndex := func() uint64 {
		idx := uint64(3001 + n)
		n++
		return idx
	}
	var specs []vectorSpec
	succeed := func(id, purpose string, change func(*wasmModuleSpec)) {
		spec := runModuleSpec(nil, 1, []byte{0x00}, []byte{0x42, 0x00, 0x0B}, nil)
		change(&spec)
		call := codec.DeployerCall{Op: codec.DeployerDeploy, Metadata: immutableMetadata, Bytecode: buildWasmModule(spec)}
		ctx, args := chunkedDeployerCall(stdCtx(nextIndex()), call)
		specs = append(specs, vectorSpec{
			ID:         id,
			Purpose:    purpose,
			Shape:      "deploy",
			BatchID:    3,
			Ctx:        ctx,
			Args:       args,
			Call:       &call,
			WantStatus: codec.StatusSuccess,
		})
	}
	succeed("CV-MEM-MAX-2", "a deploy of a module declaring exactly `MaxMemory` (64) initial pages and the same maximum succeeds",
		func(s *wasmModuleSpec) { s.MemoryPages, s.MemoryMax = MaxMemoryPages, MaxMemoryPages })
	succeed("CV-EXPORT-OTHER-1", "a deploy of a module whose table declares a maximum equal to its minimum, and that also exports the table, an immutable `i32` global and `run` under another name, succeeds",
		func(s *wasmModuleSpec) {
			s.TableMin, s.TableMax, s.Globals, s.ConstGlobal = 1, 1, 1, true
			s.Exports = append(s.Exports, wasmExport{Name: "table", Kind: 0x01}, wasmExport{Name: "__heap_base", Kind: 0x03}, wasmExport{Name: "again", Kind: 0x00})
		})
	specs = append(specs, vectorSpec{
		ID:            "CV-QUOTA-10",
		Purpose:       "the first BuyStorage of a contract, which has no quota leaf: purchased is the bytes bought and used is 0",
		Shape:         "buy_storage",
		BatchID:       3,
		Ctx:           stdCtx(nextIndex()),
		ContractID:    quotaCid,
		Args:          codec.BuyStorageArgs{ContractID: quotaCid, Bytes: 4096},
		ExtraPreState: map[domain.Path][]byte{derive(quotaCid, keyCodeHash): quotaCodeHash[:]},
		WantStatus:    codec.StatusSuccess,
	})

	run := func(body ...byte) wasmModuleSpec { return runModuleSpec(nil, 1, []byte{0x00}, body, nil) }
	padded := rejectionVector(t, stdCtx(nextIndex()), "CV-LEB-PADDED-2", "a deploy of a module whose only defect is `run`'s `i64.const 63` written in two bytes (`BF 00`) is `VALIDATION_FAILED`: one byte (`3F`) holds it with its sign bit, and the rule of `CV-LEB-PADDED-1` is the same for signed integers",
		run(0x42, 0xBF, 0x00, 0x0B), run(0x42, 0x3F, 0x0B))
	padded.BatchID = 3
	specs = append(specs, padded)
	succeed("CV-LEB-WIDE-1", "a deploy of a module with two `i64` globals that start at `-2^63` and `2^63 - 1`, integers of ten bytes, succeeds",
		func(s *wasmModuleSpec) {
			s.RawGlobals = cat([]byte{0x02, 0x7E, 0x01}, constI64(math.MinInt64), []byte{0x0B, 0x7E, 0x00}, constI64(math.MaxInt64), []byte{0x0B})
		})

	return specs
}

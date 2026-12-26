package wasm

import "github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"

// Size and structural limits the codec package deliberately omits (the
// codec enforces only its own encoding bounds). These are the plugin's
// own bounds, enforced by the validator, the instrumentation ceiling,
// and the effects pipeline.
const (
	// MaxResultBlob bounds the ContractEffects blob a contract returns, checked before the
	// blob is decoded. It keeps the decode, and the per-entry SMT key derivation that follows
	// it, proportional to a consensus constant rather than to the contract's declared memory.
	MaxResultBlob = 64 << 10
	// MaxCodeSize bounds a pre-instrumentation assembled module.
	MaxCodeSize = 256 << 10
	// MaxMemoryPages bounds a module's declared and instrumented-limit memory, one WASM page
	// being 65536 bytes (64 pages = 4 MiB).
	MaxMemoryPages = 64
	// MaxStackDepth is the injected call-stack depth ceiling, fixed and
	// identical across implementations.
	MaxStackDepth = 512
	// MaxFrameSlots bounds one function's frame: its parameters,
	// declared locals and maximum operand height. A wider frame is
	// VALIDATION_FAILED at deploy, so every admitted function fits
	// the 16-bit frame slot index of the engines that run it.
	MaxFrameSlots = 32768
	// MaxOperandStackValues bounds the slots of every live frame
	// together. The injected entry sequence adds a function's frame
	// to a slot count and faults above this bound before the entry
	// charge; the exit sequence subtracts it. 2^20 slots of 8 bytes
	// is an 8 MiB value stack.
	MaxOperandStackValues = 1 << 20
	// MaxInstrumentedCodeSize is the post-instrumentation size ceiling.
	MaxInstrumentedCodeSize = 1 << 20
	// MaxLocalsPerFunction bounds params + declared locals per
	// function.
	MaxLocalsPerFunction = 8192
	// MaxTotalLocals bounds the sum of params + declared locals across
	// every function in a module. A function can be declared in as few
	// as ~7 bytes regardless of its local count (a one-entry locals
	// vector with a single run-length count), so MaxCodeSize alone does
	// not bound functions x locals: a 256 KiB module could otherwise
	// pack tens of thousands of functions each sitting at
	// MaxLocalsPerFunction. Measured compile cost is roughly 55 bytes
	// of engine heap per local (453 MB for 1,000 functions x 8,192
	// locals), so this cap keeps worst-case deploy-time compile heap
	// under ~55 MB regardless of how the module's functions and locals
	// are shaped, while still comfortably admitting realistic modules
	// (thousands of functions with everyday local counts, or a much
	// smaller number of functions each at MaxLocalsPerFunction).
	MaxTotalLocals = 1 << 20
	// MaxTableEntries bounds a declared table minimum.
	MaxTableEntries = 10000
	// MaxTypeParams bounds the parameter count of each declared
	// function type, whether or not a function uses it. wasmparser
	// rejects a type above 1,000 parameters, so the cap keeps every
	// admitted module inside the engines that run it.
	MaxTypeParams = 1000
	// MaxTotalParams bounds the sum of every declared function type's
	// parameter count across a module's type section. wazero's
	// decode-time cache key for a function type is built with O(n^2)
	// string concatenation over its params, for every declared type
	// whether or not any function references it, so MaxTypeParams
	// alone, which caps each type, does not bound the section. Measured
	// worst case with 8 types of 8,192 params is roughly 125ms and
	// 808 MB of compile-time allocation churn, so this cap keeps that
	// worst case bounded regardless of how the type section's params
	// are shaped, while still comfortably admitting realistic modules.
	MaxTotalParams = 1 << 16
	// MaxGlobals bounds a module's declared global count. ~36ns of
	// instantiation work each (one heap-allocated GlobalInstance per
	// global), forcing that cost on every instantiation, i.e. every
	// call, forever.
	MaxGlobals = 1024
	// MaxDataSegments bounds the data section's segment count. ~16ns
	// each (one copy per active data segment applied at every
	// instantiation).
	MaxDataSegments = 1024
	// MaxFunctions bounds the function section's count, i.e. locally
	// defined functions. ~11ns each (one []function entry built at
	// every instantiation).
	MaxFunctions = 8192
	// MaxTotalElementEntries bounds the sum of every element segment's
	// function-index count. MaxTableEntries caps one table's declared
	// minimum, not how many segments write into it, so it does not
	// bound this dimension. ~2.5ns per entry (one table write at every
	// instantiation).
	MaxTotalElementEntries = 16384
	// MaxTypeCount bounds the type section's declared function-type
	// count. The engine interns every declared type into its Store for
	// the runtime's lifetime and never evicts one, at ~117 bytes per
	// distinct type, so this is what bounds a module's permanent
	// contribution to node heap: ~240 KiB at this cap (the interning
	// key is ~3 bytes per parameter and MaxTotalParams already caps the
	// section's parameters), against ~800 KiB for the worst uncapped
	// shape.
	MaxTypeCount = 1024
	// MaxExportNameLength bounds one export name in bytes.
	MaxExportNameLength = 256
	// MaxExports bounds the export section's count. wasmparser adds
	// up 2 + parameters + results over every imported and exported
	// function and rejects a module that reaches 999,999. With
	// MaxTypeParams per function, 512 exports, the three imports and
	// the two exports the instrumentation adds stay near 513,600.
	MaxExports = 512
	// MaxBrTableTargets bounds the targets of one br_table, its
	// default not counted. wasmparser rejects a br_table above
	// 131,072 targets, so the cap keeps every admitted module inside
	// the engines that run it.
	MaxBrTableTargets = 1 << 16
	// StateLeafOverhead is the per-leaf byte cost added to a leaf's
	// value length when counting it against the storage quota.
	StateLeafOverhead = 64
)

// moduleLimits is the plugin's structural caps in the shape internal/module consumes.
func moduleLimits() module.Limits {
	return module.Limits{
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
}

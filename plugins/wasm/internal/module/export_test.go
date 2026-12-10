package module

// MaxStackDepth and MaxInstrumentedCodeSize export the instrumenter's
// limits to the mirror test.
const (
	MaxStackDepth           = maxStackDepth
	MaxFrameSlots           = maxFrameSlots
	MaxOperandStackValues   = maxOperandStackValues
	MaxInstrumentedCodeSize = maxInstrumentedCodeSize
)

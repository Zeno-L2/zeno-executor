package domain

import (
	"errors"
	"strconv"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// Reader is a domain's gateway read adapter. It decodes and reads
// gateway state; it never executes.
type Reader interface {
	ChainID() any // JSON-encodable chain_id
	// DescribeInput decodes inputData. cfg is the runtimeConfig of the
	// domain that holds the input.
	DescribeInput(inputData []byte, cfg codec.RuntimeConfig) (any, error)
	Profiles() []Profile
	Views() []View
}

// U64 is a u64 in gateway JSON: a decimal string with no sign, no
// leading zero and no exponent. Marshal writes the string; Unmarshal
// refuses a JSON number and a non-canonical string.
type U64 uint64

// MarshalText writes the decimal digits.
func (u U64) MarshalText() ([]byte, error) {
	return strconv.AppendUint(nil, uint64(u), 10), nil
}

// UnmarshalText parses the canonical decimal form.
func (u *U64) UnmarshalText(b []byte) error {
	v, err := ParseU64(string(b))
	if err != nil {
		return err
	}
	*u = U64(v)
	return nil
}

// ParseU64 parses the canonical decimal form of a u64: "0" or a
// non-zero digit followed by digits, at most 18446744073709551615.
func ParseU64(s string) (uint64, error) {
	if len(s) > 1 && s[0] == '0' {
		return 0, errors.New("u64 has a leading zero")
	}
	return strconv.ParseUint(s, 10, 64)
}

// Profile is one runtime profile a domain serves.
type Profile struct {
	Name               string          `json:"name"`
	Features           map[string]bool `json:"features"`
	InterfaceEncodings []string        `json:"interfaceEncodings,omitempty"`
}

// ParamType is the type of a view parameter.
type ParamType string

const (
	ParamHash    ParamType = "bytes32" // args value: types.Hash
	ParamAddress ParamType = "address" // args value: types.Address
	ParamBytes   ParamType = "bytes"   // args value: []byte
)

// Param is one parameter of a view.
type Param struct {
	Name     string    `json:"name"`
	Type     ParamType `json:"type"`
	MaxLen   int       `json:"maxLength,omitempty"` // ParamBytes only
	Optional bool      `json:"optional"`
}

// View is one named read. args holds each given param under its
// name; a left-out optional param has no entry.
type View struct {
	Name    string                                                 `json:"name"`
	Profile string                                                 `json:"profile,omitempty"`
	Params  []Param                                                `json:"params"`
	Result  []string                                               `json:"result"`
	Read    func(rc ReadContext, args map[string]any) (any, error) `json:"-"`
}

// IndexedInput is one input the gateway indexed.
type IndexedInput struct {
	GlobalInputIndex uint64
	BatchID          uint64
	SendHash         types.Hash
	Sender           types.Address
	InputData        []byte
	Receipt          codec.Receipt
}

// ReadContext reads gateway state at one batch: the state version
// the response names, and indexed inputs at or below that batch.
// Visitors run newest first, over inputs whose global index is
// below before, and stop when fn returns false.
type ReadContext interface {
	// RuntimeConfig is the runtimeConfig of the domain read.
	RuntimeConfig() codec.RuntimeConfig
	Read(path Path) (value []byte, present bool, err error)
	InputsBySender(sender types.Address, before uint64, fn func(IndexedInput) (bool, error)) error
	Deploys(deployer types.Address, before uint64, fn func(IndexedInput) (bool, error)) error
	LastOwnerInput(contract types.Hash) (IndexedInput, bool, error)
	FirstCodeInput(codeHash types.Hash) (IndexedInput, bool, error)
	ChunkData(globalInputIndex uint64) ([]byte, error)
}

// CodeSource is implemented by a Reader that can serve a contract's
// as-deployed module to the domain's simulators.
type CodeSource interface {
	// Code returns the as-deployed module whose hash is sourceCodeHash
	// at rc's batch, or an error wrapping ErrNotFound when no
	// successful deploy or upgrade at or below that batch has it.
	Code(rc ReadContext, sourceCodeHash types.Hash) ([]byte, error)
}

var (
	// ErrInvalidParams marks a view's rejection of its arguments.
	ErrInvalidParams = errors.New("invalid params")
	// ErrNotFound marks a view whose subject the batch does not hold.
	ErrNotFound = errors.New("not found")
)

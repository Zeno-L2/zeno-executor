package simipc

import (
	"bytes"
	"errors"
	"testing"

	"github.com/zenon-network/go-zenon/vm/constants"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

func TestConfigFrameOutboxCeiling(t *testing.T) {
	cfg := func(outbox uint16) []byte {
		c := codec.Phase1RuntimeConfig()
		c.MaxOutboxPerExecution = outbox
		return frame(TypeConfig, cat(be32(1), be64(0), be16(1), []byte("a"), c.Encode()))
	}
	if _, err := ReadFromGateway(bytes.NewReader(cfg(constants.MaxOutboxPerExecutionCeiling))); err != nil {
		t.Errorf("at the ceiling: %v", err)
	}
	if _, err := ReadFromGateway(bytes.NewReader(cfg(constants.MaxOutboxPerExecutionCeiling + 1))); !errors.Is(err, ErrMalformed) {
		t.Errorf("above the ceiling: err = %v, want ErrMalformed", err)
	}
}

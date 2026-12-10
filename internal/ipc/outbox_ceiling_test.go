package ipc

import (
	"bytes"
	"errors"
	"testing"

	"github.com/zenon-network/go-zenon/vm/constants"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

func TestRuntimeConfigFramesRefuseOutboxAboveCeiling(t *testing.T) {
	good := codec.Phase1RuntimeConfig()
	good.MaxOutboxPerExecution = constants.MaxOutboxPerExecutionCeiling
	above := good
	above.MaxOutboxPerExecution = constants.MaxOutboxPerExecutionCeiling + 1

	if _, err := Encode(RuntimeConfigs{After: good}); err != nil {
		t.Fatalf("Encode at the ceiling: %v", err)
	}
	for name, m := range map[string]Message{
		"after":  RuntimeConfigs{After: above},
		"before": RuntimeConfigs{Before: above, After: good},
	} {
		if _, err := Encode(m); err == nil {
			t.Errorf("%s: Encode above the ceiling succeeded, want an error", name)
		}
	}

	frames := map[string][]byte{
		"after":  append([]byte{0}, above.Encode()...),
		"before": append(append([]byte{1}, above.Encode()...), good.Encode()...),
	}
	for name, p := range frames {
		f, err := assembleFrame(TypeRuntimeConfigs, p, MaxFrame)
		if err != nil {
			t.Fatalf("%s: assembleFrame: %v", name, err)
		}
		if _, err := ReadMessage(bytes.NewReader(f), Supervisor); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: err = %v, want ErrMalformed", name, err)
		}
	}
	f, err := assembleFrame(TypeRuntimeConfigs, append([]byte{0}, good.Encode()...), MaxFrame)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadMessage(bytes.NewReader(f), Supervisor); err != nil {
		t.Errorf("at the ceiling: %v", err)
	}
}

package codec

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
)

func TestDecodeRuntimeConfigReadsBigEndianLayoutInFieldOrder(t *testing.T) {
	want := RuntimeConfig{
		MaxCallPayload:        0x01020304,
		MaxInputGas:           0x1112131415161718,
		MaxReturnData:         0x21222324,
		MaxExecutionResult:    0x31323334,
		MaxStateValueSize:     0x41424344,
		MaxEventsPerExecution: 0x5152,
		MaxEventDataSize:      0x61626364,
		MaxTopicsPerEvent:     0x71,
		MaxOutboxPerExecution: 0x8182,
		MaxChunkedPayload:     0x91929394,
		StorageFees:           StorageFeesRuntime,
	}
	// Hand-built layout: version u16, then each field big-endian.
	b := []byte{0, 1}
	b = binary.BigEndian.AppendUint32(b, want.MaxCallPayload)
	b = binary.BigEndian.AppendUint64(b, want.MaxInputGas)
	b = binary.BigEndian.AppendUint32(b, want.MaxReturnData)
	b = binary.BigEndian.AppendUint32(b, want.MaxExecutionResult)
	b = binary.BigEndian.AppendUint32(b, want.MaxStateValueSize)
	b = binary.BigEndian.AppendUint16(b, want.MaxEventsPerExecution)
	b = binary.BigEndian.AppendUint32(b, want.MaxEventDataSize)
	b = append(b, want.MaxTopicsPerEvent)
	b = binary.BigEndian.AppendUint16(b, want.MaxOutboxPerExecution)
	b = binary.BigEndian.AppendUint32(b, want.MaxChunkedPayload)
	b = append(b, want.StorageFees)

	if got := encodeRuntimeConfig(want); string(got) != string(b) {
		t.Fatalf("Settlement encoding differs from the hand-built layout:\n got %x\nwant %x", got, b)
	}
	in := RuntimeConfig{
		MaxCallPayload: 0x0102, MaxInputGas: 0x1112131415161718, MaxReturnData: 0x2122,
		MaxExecutionResult: 0x3132, MaxStateValueSize: 0x4142, MaxEventsPerExecution: 0x5152,
		MaxEventDataSize: 0x6162, MaxTopicsPerEvent: 0x71, MaxOutboxPerExecution: 0x0082,
		MaxChunkedPayload: 0x9192, StorageFees: StorageFeesRuntime,
	}
	got, err := DecodeRuntimeConfig(encodeRuntimeConfig(in))
	if err != nil {
		t.Fatalf("DecodeRuntimeConfig: %v", err)
	}
	if got != in {
		t.Fatalf("got %+v, want %+v", got, in)
	}
}

// settlementAccepts restates Settlement's bound check from go-zenon's
// exported predicates and Core's max_outbox_per_execution ceiling.
func settlementAccepts(c RuntimeConfig) bool {
	if c.MaxCallPayload == 0 || c.MaxInputGas == 0 || c.MaxReturnData == 0 ||
		c.MaxEventsPerExecution == 0 || c.MaxTopicsPerEvent == 0 ||
		c.MaxOutboxPerExecution == 0 || c.MaxChunkedPayload == 0 ||
		c.MaxOutboxPerExecution > constants.MaxOutboxPerExecutionCeiling {
		return false
	}
	if c.MaxCallPayload > constants.MaxOnChainCommitmentSize ||
		!constants.IsInputGasInBounds(c.MaxInputGas) ||
		c.MaxReturnData > c.MaxExecutionResult ||
		!constants.IsRuntimeValueInBounds(c.MaxExecutionResult) ||
		!constants.IsRuntimeValueInBounds(c.MaxStateValueSize) ||
		!constants.IsRuntimeValueInBounds(c.MaxEventDataSize) ||
		!constants.IsRuntimeValueInBounds(c.MaxChunkedPayload) {
		return false
	}
	return c.StorageFees == StorageFeesSettlementQuota || c.StorageFees == StorageFeesRuntime
}

func TestDecodeRuntimeConfigBoundsMatchSettlementAtEveryEdge(t *testing.T) {
	ceiling := constants.MaxRuntimeValueCeiling
	mutations := map[string][]func(*RuntimeConfig){
		"max_call_payload": {
			func(c *RuntimeConfig) { c.MaxCallPayload = 0 },
			func(c *RuntimeConfig) { c.MaxCallPayload = 1 },
			func(c *RuntimeConfig) { c.MaxCallPayload = constants.MaxOnChainCommitmentSize },
			func(c *RuntimeConfig) { c.MaxCallPayload = constants.MaxOnChainCommitmentSize + 1 },
			func(c *RuntimeConfig) { c.MaxCallPayload = math.MaxUint32 },
		},
		"max_input_gas": {
			func(c *RuntimeConfig) { c.MaxInputGas = 0 },
			func(c *RuntimeConfig) { c.MaxInputGas = 1 },
			func(c *RuntimeConfig) { c.MaxInputGas = math.MaxInt64 - 1 },
			func(c *RuntimeConfig) { c.MaxInputGas = math.MaxInt64 },
			func(c *RuntimeConfig) { c.MaxInputGas = math.MaxUint64 },
		},
		"max_return_data": {
			func(c *RuntimeConfig) { c.MaxReturnData = 0 },
			func(c *RuntimeConfig) { c.MaxReturnData = c.MaxExecutionResult },
			func(c *RuntimeConfig) { c.MaxReturnData = c.MaxExecutionResult + 1 },
			func(c *RuntimeConfig) { c.MaxReturnData = math.MaxUint32 },
		},
		"max_execution_result": {
			func(c *RuntimeConfig) { c.MaxExecutionResult = 0 },
			func(c *RuntimeConfig) { c.MaxExecutionResult = c.MaxReturnData },
			func(c *RuntimeConfig) { c.MaxExecutionResult = c.MaxReturnData - 1 },
			func(c *RuntimeConfig) { c.MaxExecutionResult = ceiling },
			func(c *RuntimeConfig) { c.MaxExecutionResult = ceiling + 1 },
		},
		"max_state_value_size": {
			func(c *RuntimeConfig) { c.MaxStateValueSize = 0 },
			func(c *RuntimeConfig) { c.MaxStateValueSize = 1 },
			func(c *RuntimeConfig) { c.MaxStateValueSize = ceiling },
			func(c *RuntimeConfig) { c.MaxStateValueSize = ceiling + 1 },
			func(c *RuntimeConfig) { c.MaxStateValueSize = math.MaxUint32 },
		},
		"max_event_data_size": {
			func(c *RuntimeConfig) { c.MaxEventDataSize = 0 },
			func(c *RuntimeConfig) { c.MaxEventDataSize = 1 },
			func(c *RuntimeConfig) { c.MaxEventDataSize = ceiling },
			func(c *RuntimeConfig) { c.MaxEventDataSize = ceiling + 1 },
		},
		"max_events_per_execution": {
			func(c *RuntimeConfig) { c.MaxEventsPerExecution = 0 },
			func(c *RuntimeConfig) { c.MaxEventsPerExecution = 1 },
			func(c *RuntimeConfig) { c.MaxEventsPerExecution = math.MaxUint16 },
		},
		"max_topics_per_event": {
			func(c *RuntimeConfig) { c.MaxTopicsPerEvent = 0 },
			func(c *RuntimeConfig) { c.MaxTopicsPerEvent = 1 },
			func(c *RuntimeConfig) { c.MaxTopicsPerEvent = math.MaxUint8 },
		},
		"max_outbox_per_execution": {
			func(c *RuntimeConfig) { c.MaxOutboxPerExecution = 0 },
			func(c *RuntimeConfig) { c.MaxOutboxPerExecution = 1 },
			func(c *RuntimeConfig) { c.MaxOutboxPerExecution = 255 },
			func(c *RuntimeConfig) { c.MaxOutboxPerExecution = 256 },
			func(c *RuntimeConfig) { c.MaxOutboxPerExecution = math.MaxUint16 },
		},
		"max_chunked_payload": {
			func(c *RuntimeConfig) { c.MaxChunkedPayload = 0 },
			func(c *RuntimeConfig) { c.MaxChunkedPayload = 1 },
			func(c *RuntimeConfig) { c.MaxChunkedPayload = ceiling },
			func(c *RuntimeConfig) { c.MaxChunkedPayload = ceiling + 1 },
			func(c *RuntimeConfig) { c.MaxChunkedPayload = math.MaxUint32 },
		},
		"storage_fees": {
			func(c *RuntimeConfig) { c.StorageFees = StorageFeesSettlementQuota },
			func(c *RuntimeConfig) { c.StorageFees = StorageFeesRuntime },
			func(c *RuntimeConfig) { c.StorageFees = 2 },
			func(c *RuntimeConfig) { c.StorageFees = math.MaxUint8 },
		},
	}
	for field, muts := range mutations {
		for i, mutate := range muts {
			c := Phase1RuntimeConfig()
			mutate(&c)
			got, err := DecodeRuntimeConfig(encodeRuntimeConfig(c))
			if want := settlementAccepts(c); want != (err == nil) {
				t.Errorf("%s case %d (%+v): accepted=%v, Settlement accepts=%v (err %v)",
					field, i, c, err == nil, want, err)
				continue
			}
			if err == nil && got != c {
				t.Errorf("%s case %d: decoded %+v, want %+v", field, i, got, c)
			}
			if err != nil && !errors.Is(err, ErrRuntimeConfigOutOfBounds) {
				t.Errorf("%s case %d: got %v, want %v", field, i, err, ErrRuntimeConfigOutOfBounds)
			}
		}
	}
}

func TestDecodeRuntimeConfigReportsVersionBeforeLength(t *testing.T) {
	good := encodeRuntimeConfig(Phase1RuntimeConfig())
	rows := []struct {
		name string
		b    []byte
		want error
	}{
		{"version 2 alone", []byte{0, 2}, ErrUnknownVersion},
		{"version 2 with a short body", append([]byte{0, 2}, good[2:10]...), ErrUnknownVersion},
		{"version 2 with a long body", append(append([]byte{0, 2}, good[2:]...), 0, 0), ErrUnknownVersion},
		{"version 1 alone", []byte{0, 1}, ErrTruncated},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if _, err := DecodeRuntimeConfig(row.b); !errors.Is(err, row.want) {
				t.Fatalf("got %v, want %v", err, row.want)
			}
		})
	}
}

func TestDecodersApplyAConfigLowerThanPhase1(t *testing.T) {
	lowered := Phase1RuntimeConfig()
	lowered.MaxCallPayload = 3
	lowered.MaxTopicsPerEvent = 0
	lowered.MaxEventDataSize = 0
	lowered.MaxEventsPerExecution = 0
	lowered.MaxOutboxPerExecution = 0
	lowered.MaxStateValueSize = 0
	lowered.MaxReturnData = 0

	callL2 := sampleInputs()[0]
	inBytes, err := callL2.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Input.Encode: %v", err)
	}
	evBytes, err := sampleEvent(0, 0).Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Event.Encode: %v", err)
	}
	ceBytes, err := sampleContractEffects(0).Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("ContractEffects.Encode: %v", err)
	}
	erBytes, err := sampleExecutionResult(0).Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("ExecutionResult.Encode: %v", err)
	}
	bundleBytes, err := EncodeBundle(sampleBundleRecords(t), Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}

	rows := []struct {
		name string
		fn   func(cfg RuntimeConfig) error
	}{
		{"DecodeInput", func(c RuntimeConfig) error { _, err := DecodeInput(inBytes, c); return err }},
		{"CanonicalInput", func(c RuntimeConfig) error { _, err := CanonicalInput(inBytes, c); return err }},
		{"DecodeEvent", func(c RuntimeConfig) error { _, err := DecodeEvent(evBytes, c); return err }},
		{"DecodeContractEffects", func(c RuntimeConfig) error { _, err := DecodeContractEffects(ceBytes, c); return err }},
		{"DecodeExecutionResult", func(c RuntimeConfig) error { _, err := DecodeExecutionResult(erBytes, c); return err }},
		{"DecodeBundle", func(c RuntimeConfig) error { _, err := DecodeBundle(bundleBytes, c); return err }},
		{"Input.Encode", func(c RuntimeConfig) error { _, err := callL2.Encode(c); return err }},
		{"Event.Encode", func(c RuntimeConfig) error { _, err := sampleEvent(0, 0).Encode(c); return err }},
		{"ContractEffects.Encode", func(c RuntimeConfig) error { _, err := sampleContractEffects(0).Encode(c); return err }},
		{"ExecutionResult.Encode", func(c RuntimeConfig) error { _, err := sampleExecutionResult(0).Encode(c); return err }},
		{"EncodeBundle", func(c RuntimeConfig) error { _, err := EncodeBundle(sampleBundleRecords(t), c); return err }},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if err := row.fn(Phase1RuntimeConfig()); err != nil {
				t.Fatalf("under Phase1RuntimeConfig: %v", err)
			}
			err := row.fn(lowered)
			if !errors.Is(err, ErrLimitExceeded) && !errors.Is(err, ErrReservedLength) {
				t.Fatalf("under a lowered config: got %v, want ErrLimitExceeded or ErrReservedLength", err)
			}
		})
	}
}

func TestStateDiffHashAppliesTheConfig(t *testing.T) {
	entries := []StateDiffEntry{{Key: fillPath(0x01), Value: []byte("abc")}}
	cfg := Phase1RuntimeConfig()
	cfg.MaxStateValueSize = 2
	if _, err := StateDiffHash(entries, cfg); !errors.Is(err, ErrReservedLength) {
		t.Fatalf("got %v, want %v", err, ErrReservedLength)
	}
	cfg.MaxStateValueSize = 3
	if _, err := StateDiffHash(entries, cfg); err != nil {
		t.Fatalf("value at the bound: %v", err)
	}
}

func TestCanonicalInputOverConfigPayloadReturnsDecodeError(t *testing.T) {
	in := sampleInputs()[0]
	args := in.Args.(CallL2Args)
	args.Payload = make([]byte, 9)
	in.Args = args
	cfg := Phase1RuntimeConfig()
	cfg.MaxCallPayload = 9
	b, err := in.Encode(cfg)
	if err != nil {
		t.Fatalf("Encode at the bound: %v", err)
	}
	if got, err := CanonicalInput(b, cfg); err != nil || string(got) != string(b) {
		t.Fatalf("at the bound: got %x, %v", got, err)
	}
	cfg.MaxCallPayload = 8
	got, err := CanonicalInput(b, cfg)
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("over the bound: got %v, want %v", err, ErrLimitExceeded)
	}
	if got != nil {
		t.Fatalf("over the bound: got %x, want no bytes", got)
	}
}

func TestContractEffectsAndExecutionResultBoundsFollowTheConfig(t *testing.T) {
	events := func(n int) []Event {
		out := make([]Event, n)
		for i := range out {
			out[i] = sampleEvent(0, uint32(i))
		}
		return out
	}
	rows := []struct {
		name  string
		raise func(*RuntimeConfig)
		want  error
		build func() ContractEffects
	}{
		{
			name:  "events",
			raise: func(c *RuntimeConfig) { c.MaxEventsPerExecution++ },
			want:  ErrLimitExceeded,
			build: func() ContractEffects {
				c := sampleContractEffects(0)
				c.Events = events(MaxEventsPerExecution + 1)
				return c
			},
		},
		{
			name:  "state value",
			raise: func(c *RuntimeConfig) { c.MaxStateValueSize++ },
			want:  ErrReservedLength,
			build: func() ContractEffects {
				c := sampleContractEffects(0)
				c.StateDiff = []LocalStateDiffEntry{{LocalKey: []byte("k"), Value: make([]byte, MaxStateValueSize+1)}}
				return c
			},
		},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			raised := Phase1RuntimeConfig()
			r.raise(&raised)
			c := r.build()
			if _, err := c.Encode(Phase1RuntimeConfig()); !errors.Is(err, r.want) {
				t.Fatalf("encode under Phase1RuntimeConfig: got %v, want %v", err, r.want)
			}
			b, err := c.Encode(raised)
			if err != nil {
				t.Fatalf("encode under raised config: %v", err)
			}
			if _, err := DecodeContractEffects(b, Phase1RuntimeConfig()); !errors.Is(err, r.want) {
				t.Fatalf("decode under Phase1RuntimeConfig: got %v, want %v", err, r.want)
			}
			if _, err := DecodeContractEffects(b, raised); err != nil {
				t.Fatalf("decode under raised config: %v", err)
			}
		})
	}
}

func TestContractEffectsReturnDataIsNotBoundedByMaxReturnData(t *testing.T) {
	c := sampleContractEffects(0)
	c.ReturnData = make([]byte, Phase1RuntimeConfig().MaxReturnData+1)
	b, err := c.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeContractEffects(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(got.ReturnData) != len(c.ReturnData) {
		t.Fatalf("ReturnData length %d, want %d", len(got.ReturnData), len(c.ReturnData))
	}
}

func TestZeroRuntimeConfigRejectsEveryNonEmptyBoundedValue(t *testing.T) {
	var zero RuntimeConfig

	callL2 := sampleInputs()[0]
	args := callL2.Args.(CallL2Args)
	args.Payload = []byte{1}
	callL2.Args = args

	withTopic := sampleEvent(0, 0)
	withTopic.Data = nil
	withTopic.Topics = make([]types.Hash, 1)
	withData := sampleEvent(0, 0)
	withData.Topics = nil
	withData.Data = []byte{1}

	effects := func(mutate func(*ContractEffects)) ContractEffects {
		c := ContractEffects{Version: ExecutionResultVersion}
		mutate(&c)
		return c
	}
	result := func(mutate func(*ExecutionResult)) ExecutionResult {
		e := ExecutionResult{Version: ExecutionResultVersion}
		mutate(&e)
		return e
	}

	rows := []struct {
		name string
		err  func() error
		want error
	}{
		{"CallL2 payload", func() error { _, err := callL2.Encode(zero); return err }, ErrLimitExceeded},
		{"event topic", func() error { _, err := withTopic.Encode(zero); return err }, ErrLimitExceeded},
		{"event data", func() error { _, err := withData.Encode(zero); return err }, ErrLimitExceeded},
		{"ExecutionResult event", func() error {
			_, err := result(func(e *ExecutionResult) { e.Events = []Event{sampleEvent(0, 0)} }).Encode(zero)
			return err
		}, ErrLimitExceeded},
		{"ContractEffects event", func() error {
			_, err := effects(func(c *ContractEffects) { c.Events = []Event{sampleEvent(0, 0)} }).Encode(zero)
			return err
		}, ErrLimitExceeded},
		{"ContractEffects outbox message", func() error {
			_, err := effects(func(c *ContractEffects) { c.Outbox = []OutboxMessage{sampleL2Delivery(0, 0)} }).Encode(zero)
			return err
		}, ErrLimitExceeded},
		{"ExecutionResult second outbox message", func() error {
			_, err := result(func(e *ExecutionResult) {
				e.Outbox = []OutboxMessage{sampleL2Delivery(0, 0), sampleL2Delivery(0, 1)}
			}).Encode(zero)
			return err
		}, ErrLimitExceeded},
		{"ExecutionResult ReturnData", func() error {
			_, err := result(func(e *ExecutionResult) { e.ReturnData = []byte{1} }).Encode(zero)
			return err
		}, ErrLimitExceeded},
		{"ExecutionResult state value", func() error {
			_, err := result(func(e *ExecutionResult) {
				e.StateDiff = []StateDiffEntry{{Key: fillPath(1), Value: []byte{1}}}
			}).Encode(zero)
			return err
		}, ErrReservedLength},
		{"ContractEffects state value", func() error {
			_, err := effects(func(c *ContractEffects) {
				c.StateDiff = []LocalStateDiffEntry{{LocalKey: []byte("k"), Value: []byte{1}}}
			}).Encode(zero)
			return err
		}, ErrReservedLength},
		{"StateDiffHash value", func() error {
			_, err := StateDiffHash([]StateDiffEntry{{Key: fillPath(1), Value: []byte{1}}}, zero)
			return err
		}, ErrReservedLength},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if err := row.err(); !errors.Is(err, row.want) {
				t.Fatalf("got %v, want %v", err, row.want)
			}
		})
	}
}

func TestZeroRuntimeConfigAcceptsEmptyValuesAndOneResultOutboxMessage(t *testing.T) {
	var zero RuntimeConfig

	e := ExecutionResult{
		Version: ExecutionResultVersion,
		Outbox:  []OutboxMessage{sampleL2Delivery(0, 0)},
		StateDiff: []StateDiffEntry{
			{Key: fillPath(1), Value: nil},
			{Key: fillPath(2), Value: []byte{}},
		},
	}
	b, err := e.Encode(zero)
	if err != nil {
		t.Fatalf("ExecutionResult.Encode: %v", err)
	}
	got, err := DecodeExecutionResult(b, zero)
	if err != nil {
		t.Fatalf("DecodeExecutionResult: %v", err)
	}
	if len(got.Outbox) != 1 {
		t.Fatalf("outbox length %d, want 1", len(got.Outbox))
	}

	c := ContractEffects{Version: ExecutionResultVersion}
	cb, err := c.Encode(zero)
	if err != nil {
		t.Fatalf("ContractEffects.Encode: %v", err)
	}
	if _, err := DecodeContractEffects(cb, zero); err != nil {
		t.Fatalf("DecodeContractEffects: %v", err)
	}

	in := sampleInputs()[0]
	args := in.Args.(CallL2Args)
	args.Payload = nil
	in.Args = args
	ib, err := in.Encode(zero)
	if err != nil {
		t.Fatalf("Input.Encode: %v", err)
	}
	if _, err := DecodeInput(ib, zero); err != nil {
		t.Fatalf("DecodeInput: %v", err)
	}
}

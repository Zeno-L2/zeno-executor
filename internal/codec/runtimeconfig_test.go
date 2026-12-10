package codec

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
)

func encodeRuntimeConfig(c RuntimeConfig) []byte {
	d := definition.RuntimeConfig(c)
	return d.Encode()
}

func TestRuntimeConfigEncode(t *testing.T) {
	got := Phase1RuntimeConfig().Encode()
	if len(got) != 40 {
		t.Fatalf("len(Encode) = %d, want 40", len(got))
	}
	if want := encodeRuntimeConfig(Phase1RuntimeConfig()); !bytes.Equal(got, want) {
		t.Fatalf("Encode = %x, want Settlement's %x", got, want)
	}
	dec, err := DecodeRuntimeConfig(got)
	if err != nil || dec != Phase1RuntimeConfig() {
		t.Fatalf("DecodeRuntimeConfig(Encode) = %+v, %v; want %+v", dec, err, Phase1RuntimeConfig())
	}
}

func TestDecodeRuntimeConfigMatchesSettlement(t *testing.T) {
	edge := RuntimeConfig{
		MaxCallPayload:        15360,
		MaxInputGas:           math.MaxInt64 - 1,
		MaxReturnData:         constants.MaxRuntimeValueCeiling,
		MaxExecutionResult:    constants.MaxRuntimeValueCeiling,
		MaxStateValueSize:     1,
		MaxEventsPerExecution: math.MaxUint16,
		MaxEventDataSize:      constants.MaxRuntimeValueCeiling,
		MaxTopicsPerEvent:     math.MaxUint8,
		MaxOutboxPerExecution: constants.MaxOutboxPerExecutionCeiling,
		MaxChunkedPayload:     constants.MaxRuntimeValueCeiling,
		StorageFees:           StorageFeesRuntime,
	}
	for name, want := range map[string]RuntimeConfig{
		"phase 1": Phase1RuntimeConfig(),
		"edge":    edge,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := DecodeRuntimeConfig(encodeRuntimeConfig(want))
			if err != nil {
				t.Fatalf("DecodeRuntimeConfig: %v", err)
			}
			if got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestPhase1RuntimeConfigMatchesSettlementDefaults(t *testing.T) {
	if Phase1RuntimeConfig().MaxCallPayload != constants.MaxCallPayload {
		t.Errorf("MaxCallPayload %d, want %d", Phase1RuntimeConfig().MaxCallPayload, constants.MaxCallPayload)
	}
	if Phase1RuntimeConfig().MaxInputGas != constants.MaxInputGas {
		t.Errorf("MaxInputGas %d, want %d", Phase1RuntimeConfig().MaxInputGas, constants.MaxInputGas)
	}
	if Phase1RuntimeConfig().MaxExecutionResult != constants.MaxExecutionResult {
		t.Errorf("MaxExecutionResult %d, want %d", Phase1RuntimeConfig().MaxExecutionResult, constants.MaxExecutionResult)
	}
}

func TestDecodeRuntimeConfigRejects(t *testing.T) {
	good := encodeRuntimeConfig(Phase1RuntimeConfig())
	withVersion := func(v byte) []byte {
		b := append([]byte{}, good...)
		b[0], b[1] = 0, v
		return b
	}
	with := func(mutate func(*RuntimeConfig)) []byte {
		c := Phase1RuntimeConfig()
		mutate(&c)
		return encodeRuntimeConfig(c)
	}
	ceiling := constants.MaxRuntimeValueCeiling

	rows := []struct {
		name string
		b    []byte
		want error
	}{
		{"empty", nil, ErrTruncated},
		{"one byte", good[:1], ErrTruncated},
		{"39 bytes", good[:39], ErrTruncated},
		{"trailing byte", append(append([]byte{}, good...), 0), ErrTrailingBytes},
		{"version 0", withVersion(0), ErrUnknownVersion},
		{"version 2", withVersion(2), ErrUnknownVersion},
		{"max_call_payload 0", with(func(c *RuntimeConfig) { c.MaxCallPayload = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_input_gas 0", with(func(c *RuntimeConfig) { c.MaxInputGas = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_return_data 0", with(func(c *RuntimeConfig) { c.MaxReturnData = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_events_per_execution 0", with(func(c *RuntimeConfig) { c.MaxEventsPerExecution = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_topics_per_event 0", with(func(c *RuntimeConfig) { c.MaxTopicsPerEvent = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_outbox_per_execution 0", with(func(c *RuntimeConfig) { c.MaxOutboxPerExecution = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_outbox_per_execution 256", with(func(c *RuntimeConfig) { c.MaxOutboxPerExecution = constants.MaxOutboxPerExecutionCeiling + 1 }), ErrRuntimeConfigOutOfBounds},
		{"max_chunked_payload 0", with(func(c *RuntimeConfig) { c.MaxChunkedPayload = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_execution_result 0", with(func(c *RuntimeConfig) { c.MaxExecutionResult = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_state_value_size 0", with(func(c *RuntimeConfig) { c.MaxStateValueSize = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_event_data_size 0", with(func(c *RuntimeConfig) { c.MaxEventDataSize = 0 }), ErrRuntimeConfigOutOfBounds},
		{"max_execution_result over ceiling", with(func(c *RuntimeConfig) { c.MaxExecutionResult = ceiling + 1 }), ErrRuntimeConfigOutOfBounds},
		{"max_state_value_size over ceiling", with(func(c *RuntimeConfig) { c.MaxStateValueSize = ceiling + 1 }), ErrRuntimeConfigOutOfBounds},
		{"max_event_data_size over ceiling", with(func(c *RuntimeConfig) { c.MaxEventDataSize = ceiling + 1 }), ErrRuntimeConfigOutOfBounds},
		{"max_chunked_payload over ceiling", with(func(c *RuntimeConfig) { c.MaxChunkedPayload = ceiling + 1 }), ErrRuntimeConfigOutOfBounds},
		{"max_call_payload over commitment size", with(func(c *RuntimeConfig) { c.MaxCallPayload = constants.MaxOnChainCommitmentSize + 1 }), ErrRuntimeConfigOutOfBounds},
		{"max_input_gas MaxInt64", with(func(c *RuntimeConfig) { c.MaxInputGas = math.MaxInt64 }), ErrRuntimeConfigOutOfBounds},
		{"max_return_data over max_execution_result", with(func(c *RuntimeConfig) { c.MaxReturnData = c.MaxExecutionResult + 1 }), ErrRuntimeConfigOutOfBounds},
		{"storage_fees 2", with(func(c *RuntimeConfig) { c.StorageFees = 2 }), ErrRuntimeConfigOutOfBounds},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if _, err := DecodeRuntimeConfig(row.b); !errors.Is(err, row.want) {
				t.Fatalf("got %v, want %v", err, row.want)
			}
		})
	}
}

func TestEncodersAndDecodersFollowRuntimeConfig(t *testing.T) {
	type row struct {
		name   string
		raise  func(*RuntimeConfig)
		want   error
		encode func(cfg RuntimeConfig) ([]byte, error)
		decode func(b []byte, cfg RuntimeConfig) error
	}

	events := func(n int) []Event {
		out := make([]Event, n)
		for i := range out {
			out[i] = sampleEvent(0, uint32(i))
		}
		return out
	}
	outbox := func(n int) []OutboxMessage {
		out := make([]OutboxMessage, n)
		for i := range out {
			out[i] = sampleL2Delivery(0, uint32(i))
		}
		return out
	}
	callL2 := func() Input {
		in := sampleInputs()[0]
		args := in.Args.(CallL2Args)
		args.Payload = make([]byte, MaxCallPayload+1)
		in.Args = args
		return in
	}
	bundle := func(t *testing.T) []BundleInputRecord {
		recs := sampleBundleRecords(t)
		recs[0].Witnesses[0].Value = make([]byte, MaxStateValueSize+1)
		return recs
	}

	rows := []row{
		{
			name:  "max_call_payload",
			raise: func(c *RuntimeConfig) { c.MaxCallPayload++ },
			want:  ErrLimitExceeded,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				return callL2().Encode(cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeInput(b, cfg); return err },
		},
		{
			name:  "max_topics_per_event",
			raise: func(c *RuntimeConfig) { c.MaxTopicsPerEvent++ },
			want:  ErrLimitExceeded,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				e := sampleEvent(0, 0)
				e.Topics = make([]types.Hash, MaxTopicsPerEvent+1)
				return e.Encode(cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeEvent(b, cfg); return err },
		},
		{
			name:  "max_event_data_size",
			raise: func(c *RuntimeConfig) { c.MaxEventDataSize++ },
			want:  ErrLimitExceeded,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				e := sampleEvent(0, 0)
				e.Data = make([]byte, MaxEventDataSize+1)
				return e.Encode(cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeEvent(b, cfg); return err },
		},
		{
			name:  "max_events_per_execution",
			raise: func(c *RuntimeConfig) { c.MaxEventsPerExecution++ },
			want:  ErrLimitExceeded,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				e := sampleExecutionResult(0)
				e.Events = events(MaxEventsPerExecution + 1)
				return e.Encode(cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeExecutionResult(b, cfg); return err },
		},
		{
			name:  "max_outbox_per_execution, ContractEffects",
			raise: func(c *RuntimeConfig) { c.MaxOutboxPerExecution++ },
			want:  ErrLimitExceeded,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				c := sampleContractEffects(0)
				c.Outbox = outbox(MaxOutboxPerExecution + 1)
				return c.Encode(cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeContractEffects(b, cfg); return err },
		},
		{
			name:  "max_outbox_per_execution, ExecutionResult",
			raise: func(c *RuntimeConfig) { c.MaxOutboxPerExecution++ },
			want:  ErrLimitExceeded,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				e := sampleExecutionResult(0)
				e.Outbox = outbox(MaxOutboxPerResult + 1)
				return e.Encode(cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeExecutionResult(b, cfg); return err },
		},
		{
			name:  "max_state_value_size, ExecutionResult",
			raise: func(c *RuntimeConfig) { c.MaxStateValueSize++ },
			want:  ErrReservedLength,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				e := sampleExecutionResult(0)
				e.StateDiff = []StateDiffEntry{{Key: fillPath(0x01), Value: make([]byte, MaxStateValueSize+1)}}
				return e.Encode(cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeExecutionResult(b, cfg); return err },
		},
		{
			name:  "max_return_data",
			raise: func(c *RuntimeConfig) { c.MaxReturnData++ },
			want:  ErrLimitExceeded,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				e := sampleExecutionResult(0)
				e.ReturnData = make([]byte, MaxReturnData+1)
				return e.Encode(cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeExecutionResult(b, cfg); return err },
		},
		{
			name:  "max_state_value_size, bundle",
			raise: func(c *RuntimeConfig) { c.MaxStateValueSize++ },
			want:  ErrReservedLength,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				return EncodeBundle(bundle(t), cfg)
			},
			decode: func(b []byte, cfg RuntimeConfig) error { _, err := DecodeBundle(b, cfg); return err },
		},
		{
			name:  "max_state_value_size, StateDiffHash",
			raise: func(c *RuntimeConfig) { c.MaxStateValueSize++ },
			want:  ErrReservedLength,
			encode: func(cfg RuntimeConfig) ([]byte, error) {
				_, err := StateDiffHash([]StateDiffEntry{{Key: fillPath(0x01), Value: make([]byte, MaxStateValueSize+1)}}, cfg)
				return nil, err
			},
		},
	}

	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			raised := Phase1RuntimeConfig()
			r.raise(&raised)

			if _, err := r.encode(Phase1RuntimeConfig()); !errors.Is(err, r.want) {
				t.Fatalf("encode under Phase1RuntimeConfig: got %v, want %v", err, r.want)
			}
			b, err := r.encode(raised)
			if err != nil {
				t.Fatalf("encode under raised config: %v", err)
			}
			if r.decode == nil {
				return
			}
			if err := r.decode(b, Phase1RuntimeConfig()); !errors.Is(err, r.want) {
				t.Fatalf("decode under Phase1RuntimeConfig: got %v, want %v", err, r.want)
			}
			if err := r.decode(b, raised); err != nil {
				t.Fatalf("decode under raised config: %v", err)
			}
		})
	}
}

func TestWidestRuntimeConfig(t *testing.T) {
	w := WidestRuntimeConfig()
	dec, err := DecodeRuntimeConfig(w.Encode())
	if err != nil || dec != w {
		t.Fatalf("DecodeRuntimeConfig(Encode) = %+v, %v; want %+v", dec, err, w)
	}

	p := Phase1RuntimeConfig()
	atMost := []struct {
		name     string
		got, max uint64
	}{
		{"MaxCallPayload", uint64(p.MaxCallPayload), uint64(w.MaxCallPayload)},
		{"MaxInputGas", p.MaxInputGas, w.MaxInputGas},
		{"MaxReturnData", uint64(p.MaxReturnData), uint64(w.MaxReturnData)},
		{"MaxExecutionResult", uint64(p.MaxExecutionResult), uint64(w.MaxExecutionResult)},
		{"MaxStateValueSize", uint64(p.MaxStateValueSize), uint64(w.MaxStateValueSize)},
		{"MaxEventsPerExecution", uint64(p.MaxEventsPerExecution), uint64(w.MaxEventsPerExecution)},
		{"MaxEventDataSize", uint64(p.MaxEventDataSize), uint64(w.MaxEventDataSize)},
		{"MaxTopicsPerEvent", uint64(p.MaxTopicsPerEvent), uint64(w.MaxTopicsPerEvent)},
		{"MaxOutboxPerExecution", uint64(p.MaxOutboxPerExecution), uint64(w.MaxOutboxPerExecution)},
		{"MaxChunkedPayload", uint64(p.MaxChunkedPayload), uint64(w.MaxChunkedPayload)},
	}
	for _, c := range atMost {
		if c.got > c.max {
			t.Errorf("Phase 1 %s %d is above the widest %d", c.name, c.got, c.max)
		}
	}

	raised := []struct {
		name  string
		raise func(c *RuntimeConfig)
	}{
		{"MaxCallPayload", func(c *RuntimeConfig) { c.MaxCallPayload++ }},
		{"MaxInputGas", func(c *RuntimeConfig) { c.MaxInputGas++ }},
		{"MaxReturnData", func(c *RuntimeConfig) { c.MaxReturnData++ }},
		{"MaxExecutionResult", func(c *RuntimeConfig) { c.MaxExecutionResult++ }},
		{"MaxStateValueSize", func(c *RuntimeConfig) { c.MaxStateValueSize++ }},
		{"MaxEventDataSize", func(c *RuntimeConfig) { c.MaxEventDataSize++ }},
		{"MaxChunkedPayload", func(c *RuntimeConfig) { c.MaxChunkedPayload++ }},
		{"MaxOutboxPerExecution", func(c *RuntimeConfig) { c.MaxOutboxPerExecution++ }},
	}
	for _, r := range raised {
		c := w
		r.raise(&c)
		if _, err := DecodeRuntimeConfig(c.Encode()); err == nil {
			t.Errorf("the widest config with %s raised by one decodes, want a refusal", r.name)
		}
	}
}

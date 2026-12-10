package codec

import (
	"encoding/hex"
	"errors"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
)

func samplePublicOutputs() PublicOutputs {
	return PublicOutputs{
		DomainID:             1,
		BatchID:              2,
		FirstInputSeq:        3,
		LastInputSeq:         4,
		PreStateRoot:         fillHash(0x20),
		PostStateRoot:        fillHash(0x21),
		InputChainValueAfter: fillHash(0x22),
		OutboxRoot:           fillHash(0x23),
		ReceiptRoot:          fillHash(0x24),
		Submitter:            types.Address{1, 2, 3, 4},
		FeeTotal:             U256{31: 7},
		AssetFlowSummary:     sampleAssetFlowSummary(),
	}
}

func TestPublicOutputsEncodeRejectsBadSummary(t *testing.T) {
	p := samplePublicOutputs()
	s := p.AssetFlowSummary
	p.AssetFlowSummary = AssetFlowSummary{s[1], s[0]}
	if _, err := p.Encode(); !errors.Is(err, ErrNotSorted) {
		t.Fatalf("Encode of an unsorted summary: err = %v, want ErrNotSorted", err)
	}
}

func TestCommittedValuesDigest(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", "03b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
		{"abc", "abc", "1a7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := CommittedValuesDigest([]byte(c.in))
			if got := hex.EncodeToString(d[:]); got != c.want {
				t.Fatalf("digest = %s, want %s", got, c.want)
			}
		})
	}
}

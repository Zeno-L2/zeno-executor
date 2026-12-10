package settlement

import (
	"bytes"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/znnd/znndtest"
)

func TestDomainRecordAt(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	h := fx.ReadHeight

	rec, ok, err := r.DomainRecordAt(fx.DomainID, h, hashOf(t, fx, h))
	if err != nil || !ok {
		t.Fatalf("registered domain = %v, %v; want a record", ok, err)
	}
	if !bytes.Equal(rec.RuntimeConfig, fx.Expected.DomainRecord.RuntimeConfig) {
		t.Fatalf("runtimeConfig = %x, want %x", rec.RuntimeConfig, fx.Expected.DomainRecord.RuntimeConfig)
	}

	rec, ok, err = r.DomainRecordAt(fx.EmptyDomainID, h, hashOf(t, fx, h))
	if err != nil || ok || rec != nil {
		t.Fatalf("unregistered domain = %v, %v, %v; want no record and no error", rec, ok, err)
	}
}

func TestDomainRecordAtNodeFaults(t *testing.T) {
	fx := znndtest.Load(t)
	h := fx.ReadHeight

	t.Run("hash mismatch", func(t *testing.T) {
		_, r := newAssignmentReader(t, fx)
		_, _, err := r.DomainRecordAt(fx.DomainID, h, types.Hash{0x01})
		mustPlain(t, "hash mismatch", err)
	})
	t.Run("node down", func(t *testing.T) {
		srv, r := newAssignmentReader(t, fx)
		srv.SetDown(true)
		_, _, err := r.DomainRecordAt(fx.DomainID, h, hashOf(t, fx, h))
		mustPlain(t, "node down", err)
	})
	t.Run("bad proof at an unchanged momentum", func(t *testing.T) {
		srv, r := newAssignmentReader(t, fx)
		srv.TamperProof(func(p *znndtest.Proof) { p.Root[0] ^= 0x01 })
		_, _, err := r.DomainRecordAt(fx.DomainID, h, hashOf(t, fx, h))
		mustHalt(t, "bad proof", err)
	})
}

func TestDomainRecordAtReorgMidRead(t *testing.T) {
	fx := znndtest.Load(t)
	h := fx.ReadHeight
	hash := hashOf(t, fx, h)

	alt := fx.DetailedMomentum(t, h)
	alt.Momentum.StateRoot = types.Hash{0x03}
	alt.Momentum.Hash = alt.Momentum.ComputeHash()

	srv, r := newAssignmentReader(t, fx)
	srv.TamperProof(func(p *znndtest.Proof) {
		srv.SetMomentum(alt)
		p.Root = alt.Momentum.StateRoot
	})
	_, _, err := r.DomainRecordAt(fx.DomainID, h, hash)
	mustPlain(t, "reorg mid-read", err)
	if !strings.Contains(err.Error(), "changed during the read") {
		t.Fatalf("error %q lacks %q", err, "changed during the read")
	}
}

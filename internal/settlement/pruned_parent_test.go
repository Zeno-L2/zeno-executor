package settlement

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/znnd"
	"github.com/Zeno-L2/zeno-executor/internal/znnd/znndtest"
)

// A proof read the node answers with "no such version" reports that the
// node needs to keep every state-tree version.
func TestViewReportsAPrunedHeight(t *testing.T) {
	fx := znndtest.Load(t)
	srv := znndtest.NewServer(t, fx, fx.ReadHeight+10)
	r := NewReader(znnd.NewClient(srv.URL))
	recorded := map[uint64]bool{}
	for _, p := range fx.Proofs {
		recorded[p.Height] = true
	}
	var h uint64
	for _, c := range []uint64{fx.Assignment.SendHeight, fx.Assignment.EmptyHeight, fx.Assignment.PreStateRootEmptyHeight} {
		if c != 0 && !recorded[c] {
			h = c
			break
		}
	}
	if h == 0 {
		t.Fatal("the fixture has no momentum without recorded proofs")
	}
	v, err := r.At(h)
	if err != nil {
		t.Fatalf("At(%d): %v", h, err)
	}
	_, err = v.DomainInputCounter(fx.DomainID)
	if !errors.Is(err, ErrStateNotRetained) || !strings.Contains(err.Error(), "StateTreeArchive") {
		t.Fatalf("DomainInputCounter at a pruned height = %v, want ErrStateNotRetained naming StateTreeArchive", err)
	}
	// The executor's supervisor reads through the same view.
	if strings.Contains(err.Error(), "gateway") {
		t.Fatalf("DomainInputCounter at a pruned height = %v, want no process named", err)
	}
	mustPlain(t, "pruned height", err)
}

// ParentHash returns the header's parent for the momentum it is asked
// about and refuses any other hash.
func TestParentHash(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	rh := fx.Assignment.ReceiveHeight
	m := fx.DetailedMomentum(t, rh).Momentum

	got, err := r.ParentHash(rh, m.Hash)
	if err != nil || got != m.PreviousHash {
		t.Fatalf("ParentHash = %s, %v; want %s", got, err, m.PreviousHash)
	}
	_, err = r.ParentHash(rh, types.Hash{1})
	mustPlain(t, "wrong momentum hash", err)
}

// A second AdmittedBefore for the same momentum reads no send the first
// one verified, so a call that failed part way is not paid for twice.
func TestAdmittedBeforeKeepsVerifiedSends(t *testing.T) {
	fx := znndtest.Load(t)
	srv := znndtest.NewServer(t, fx, fx.Assignment.ReceiveHeight+10)
	var sends atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		if bytes.Contains(body, []byte("ledger.getAccountBlockByHash")) {
			sends.Add(1)
		}
		resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(proxy.Close)
	r := NewReader(znnd.NewClient(proxy.URL))
	rh := fx.Assignment.ReceiveHeight
	m := fx.DetailedMomentum(t, rh).Momentum

	// Batch 1<<40 has no accepting receive, so each call ends after it
	// has fetched every send.
	_, err := r.AdmittedBefore(fx.DomainID, rh, m.Hash, m.PreviousHash, 1<<40)
	mustPlain(t, "no accepting receive", err)
	first := sends.Load()
	if first == 0 {
		t.Fatal("the first call read no send")
	}
	_, err = r.AdmittedBefore(fx.DomainID, rh, m.Hash, m.PreviousHash, 1<<40)
	mustPlain(t, "no accepting receive", err)
	if n := sends.Load() - first; n != 0 {
		t.Fatalf("the second call read %d sends, want none", n)
	}
}

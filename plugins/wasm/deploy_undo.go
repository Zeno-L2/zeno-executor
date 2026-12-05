package wasm

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"
)

type deployUndo struct {
	Input   types.Hash
	Entries []deployUndoEntry
}

type deployUndoEntry struct {
	Kind    entryKind
	Key     []byte
	Value   []byte
	Present bool
}

func undoKey(seq uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, seq)
}

func (p *Plugin) recordDeployUndo(ctx domain.InputContext, payload []byte, refs []entryRef) error {
	if !p.journalStaging {
		return nil
	}
	s := p.store.(*codeStore)
	key := undoKey(ctx.GlobalInputIndex)
	input := hashOf(crypto.Hash(ctx.MomentumHash[:], ctx.L1Sender[:], payload))
	if _, err := os.Lstat(s.path(entryDeployUndo, key)); err == nil {
		undo, err := s.readDeployUndo(key)
		if err != nil {
			return err
		}
		if undo.Input != input {
			return fmt.Errorf("deployment input %d differs from the journal and requires rewind", ctx.GlobalInputIndex)
		}
		return nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	undo := deployUndo{Input: input, Entries: make([]deployUndoEntry, 0, len(refs))}
	for _, ref := range refs {
		value, present, err := s.get(ref.kind, ref.key)
		if err != nil {
			return err
		}
		undo.Entries = append(undo.Entries, deployUndoEntry{ref.kind, ref.key, value, present})
	}
	raw, err := json.Marshal(undo)
	if err != nil {
		return err
	}
	// Persist the original values before touching any staging entry.
	return s.put(entryDeployUndo, key, raw)
}

func (s *codeStore) readDeployUndo(key []byte) (deployUndo, error) {
	var undo deployUndo
	raw, ok, err := s.get(entryDeployUndo, key)
	if err != nil {
		return undo, err
	}
	if !ok {
		return undo, fmt.Errorf("missing or corrupt deployment undo record %x", key)
	}
	if err := json.Unmarshal(raw, &undo); err != nil {
		return undo, err
	}
	if len(undo.Entries) == 0 || len(undo.Entries) > MaxChunkCount+2 {
		return undo, fmt.Errorf("invalid deployment undo record %x", key)
	}
	for _, entry := range undo.Entries {
		switch entry.Kind {
		case entryDeployChunk, entryPendingRecord, entryConsumedDeploy:
		default:
			return undo, fmt.Errorf("invalid staging kind in deployment undo record %x", key)
		}
	}
	return undo, nil
}

func (s *codeStore) deployUndoSequences() ([]uint64, error) {
	names, err := os.ReadDir(filepath.Join(s.root, entryDeployUndo.dirName()))
	if err != nil {
		return nil, err
	}
	seqs := make([]uint64, 0, len(names))
	for _, name := range names {
		if strings.HasPrefix(name.Name(), ".tmp-") {
			continue
		}
		seq, err := strconv.ParseUint(name.Name(), 16, 64)
		if err != nil || fmt.Sprintf("%016x", seq) != name.Name() {
			return nil, fmt.Errorf("invalid deployment undo filename %q", name.Name())
		}
		seqs = append(seqs, seq)
	}
	return seqs, nil // Fixed-width hex preserves numeric order in os.ReadDir's sorted result.
}

func (s *codeStore) rewindDeployUndo(lastSeq uint64, fresh bool) error {
	seqs, err := s.deployUndoSequences()
	if err != nil {
		return err
	}
	for i := len(seqs) - 1; i >= 0; i-- {
		seq := seqs[i]
		if !fresh && seq <= lastSeq {
			break
		}
		key := undoKey(seq)
		undo, err := s.readDeployUndo(key)
		if err != nil {
			return err
		}
		for _, entry := range undo.Entries {
			if entry.Present {
				err = s.put(entry.Kind, entry.Key, entry.Value)
			} else {
				err = s.delete(entry.Kind, entry.Key)
			}
			if err != nil {
				return err
			}
		}
		// The inverse is idempotent if a restart happens before this deletion.
		if err := s.delete(entryDeployUndo, key); err != nil {
			return err
		}
	}
	return nil
}

func (s *codeStore) pruneDeployUndo(throughSeq uint64) error {
	seqs, err := s.deployUndoSequences()
	if err != nil {
		return err
	}
	var refs []entryRef
	for _, seq := range seqs {
		if seq > throughSeq {
			break
		}
		refs = append(refs, entryRef{entryDeployUndo, undoKey(seq)})
	}
	return s.deleteMany(refs)
}

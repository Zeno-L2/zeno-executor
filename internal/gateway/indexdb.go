package gateway

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/syndtr/goleveldb/leveldb"
	lerrors "github.com/syndtr/goleveldb/leveldb/errors"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
)

// indexOptions turns off the transaction that LevelDB writes a batch above
// its write buffer (4 MiB) through. When such a write fails, the
// transaction can keep the write lock, and every later write waits for it
// forever.
var indexOptions = &opt.Options{DisableLargeBatchTransaction: true}

// indexStorage opens the files of an index. Tests set it to fail a write.
var indexStorage = func(dir string) (storage.Storage, error) { return storage.OpenFile(dir, false) }

// probeFile is the file that shows, before LevelDB opens an index, whether
// the disk takes writes. Two opens in a row that fail half way can cost
// LevelDB the file that names its manifest, and with it the index.
// probeSize is what the probe writes beside the size of the journals, which
// LevelDB turns into tables when it opens the index.
const (
	probeFile = "probe"
	probeSize = 5 << 20
)

// damagedFile is the file by which condemn tells the next boot that the
// index is damaged.
const damagedFile = "damaged"

// indexDB is the LevelDB database of an index. A write that failed is the
// last one it takes. After a failed write of its journal, LevelDB answers
// later writes with the same error even when the disk has recovered. After
// a failed fsync it would write the next batch under the sequence numbers
// of the one it reported as failed.
type indexDB struct {
	*leveldb.DB
	files  storage.Storage
	failed error // set once a write has failed; only Poll's goroutine uses it
}

// openIndexDB opens the index in dir. The caller probes the disk first.
func openIndexDB(dir string) (*indexDB, error) {
	s, err := indexStorage(dir)
	if err != nil {
		return nil, err
	}
	db, err := leveldb.Open(s, indexOptions)
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	return &indexDB{DB: db, files: s}, nil
}

// Close closes the database and then its files, whose lock a database
// opened on a storage does not release.
func (d *indexDB) Close() error {
	err := d.DB.Close()
	if errors.Is(err, leveldb.ErrClosed) {
		return err
	}
	return errors.Join(err, d.files.Close())
}

func (d *indexDB) Write(b *leveldb.Batch, wo *opt.WriteOptions) error {
	if d.failed == nil {
		d.failed = d.DB.Write(b, wo)
		if lerrors.IsCorrupted(d.failed) { // met by a compaction
			d.failed = fmt.Errorf("%w: %v", errIndexDamaged, d.failed)
		}
	}
	return d.failed
}

func (d *indexDB) Put(key, value []byte, wo *opt.WriteOptions) error {
	var b leveldb.Batch
	b.Put(key, value)
	return d.Write(&b, wo)
}

// repair opens the index again after a write that failed, which is what
// makes it take writes again. Until the disk takes the probe, the index
// stays open for its readers, and each write returns the error of the
// probe. When the index then cannot be opened, it is shut, repair returns
// the error, and the next call tries again. The index may hold the failed
// write afterwards, as it may after a crash: the engine writes the same
// batch again or retracts it. After a compaction met damage the index takes
// no more writes: opened again, it would only start the same compaction. Only
// Poll calls repair.
func (x *Index) repair() error {
	if x.db.failed == nil || errors.Is(x.db.failed, errIndexDamaged) {
		return nil
	}
	if err := probe(x.dir); err != nil {
		x.db.failed = fmt.Errorf("the disk takes no write: %w", err)
		if x.shut {
			return fmt.Errorf("the index is shut: %w", x.db.failed)
		}
		return nil
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.shut {
		_ = x.db.Close()
		x.shut = true
	}
	db, err := openIndexDB(x.dir)
	if lerrors.IsCorrupted(err) {
		return fmt.Errorf("the index is shut: %w: %v", errIndexDamaged, err)
	}
	if err != nil {
		return fmt.Errorf("the index is shut: it cannot be opened again: %w", err)
	}
	x.db, x.shut = db, false
	return nil
}

// condemn marks the index for the next boot, which rebuilds the domain, and
// adds that to err, the error of a poll that met damage. A boot reads little
// of the index, so it would not find the damage by itself, and the polls would
// stop there again. The mark is not synced: without it, the next poll that
// meets the damage leaves it again. What to do comes first, because the log
// cuts a long line.
func (x *Index) condemn(err error) error {
	if !x.condemned {
		if werr := os.WriteFile(filepath.Join(x.dir, damagedFile), nil, 0o600); werr != nil {
			return fmt.Errorf("stop the gateway and remove index/ and snapshots/ in %s, and the next start rebuilds the domain: %w", filepath.Dir(x.dir), err)
		}
		x.condemned = true
	}
	return fmt.Errorf("restart the gateway, which rebuilds the domain if its node keeps every state-tree version: %w", err)
}

// marked reports whether condemn has marked the index.
func (x *Index) marked() bool {
	_, err := os.Lstat(filepath.Join(x.dir, damagedFile))
	return err == nil
}

// probeBytes returns how much a probe of dir writes: at least what LevelDB
// can write when it opens the index there.
func probeBytes(dir string) (int64, error) {
	size := int64(probeSize)
	journals, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil {
		return 0, err
	}
	for _, j := range journals {
		if fi, err := os.Stat(j); err == nil {
			size += fi.Size()
		}
	}
	return size, nil
}

// probe writes and removes a file in dir. The bytes are random, so that a
// file system which compresses needs the room as well.
func probe(dir string) error {
	size, err := probeBytes(dir)
	if err != nil {
		return err
	}
	name := filepath.Join(dir, probeFile)
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = io.CopyN(f, rand.Reader, size)
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close(), os.Remove(name))
}

// diskFailed reports whether err is that of a full or failing disk, or of
// a file system the kernel made read-only after such a failure. It says
// nothing about the files.
func diskFailed(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.EIO) || errors.Is(err, syscall.EROFS)
}

// diskErr is the error of a boot that leaves the domain's cache as it is.
func diskErr(storagePath string, domainID uint32, err error) error {
	return fmt.Errorf("gateway: domain %d: %w; the cache is kept. If nothing else helps, remove index/ and snapshots/ in %s", domainID, err, filepath.Dir(cachePathsFor(storagePath, domainID).index))
}

// Package recoverytest reads a domain's recovery files for tests in
// other packages.
package recoverytest

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// BatchRecords returns every batch record in l's batches directory,
// ascending by batchId. It reads each one through
// recovery.ReadBatchRecord, so it skips a record whose content names
// another batch id, and it skips every entry whose name is not 20
// decimal digits followed by ".json". A missing directory yields no
// records and no error.
func BatchRecords(l recovery.Layout) ([]recovery.BatchRecord, error) {
	entries, err := os.ReadDir(l.Batches)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("recoverytest: list batch records: %w", err)
	}
	var out []recovery.BatchRecord
	for _, e := range entries {
		name := e.Name()
		if len(name) != 25 || !strings.HasSuffix(name, ".json") {
			continue
		}
		id, err := strconv.ParseUint(name[:20], 10, 64)
		if err != nil {
			continue
		}
		rec, ok, err := recovery.ReadBatchRecord(l, id)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, rec)
		}
	}
	return out, nil
}

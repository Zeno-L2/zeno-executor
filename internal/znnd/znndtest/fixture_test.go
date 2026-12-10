package znndtest

import "testing"

func TestFixtureBatchEntriesCarryFeeTotal(t *testing.T) {
	fx := Load(t)
	if len(fx.Expected.BatchEntries) == 0 {
		t.Fatal("fixture has no batch entries")
	}
	for i, e := range fx.Expected.BatchEntries {
		if e.FeeTotal == nil {
			t.Errorf("batch entry %d has a nil FeeTotal", i)
		}
	}
}

package yogadb

import (
	"fmt"
	"testing"
)

// memOrdHintScan reads every key with a View, and fails if one does not
// have the value want gives it.
func memOrdHintScan(t *testing.T, db *FlexDB, n int, want func(i int) string, when string) {
	t.Helper()
	got := 0
	panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			if w := want(got); key != memOrderKey(got) || string(value) != w {
				t.Fatalf("%s: row %d is %s=%q, want %s=%q", when, got, key, value, memOrderKey(got), w)
			}
			got++
			return true
		})
		return nil
	}))
	if got != n {
		t.Fatalf("%s: scan returned %d keys, want %d", when, got, n)
	}
}

// TestMemtableOrdHintStale: a View's scan reads a memtable row at the
// head its ordered entry recorded only while the sub-table has changed
// no head since (memOrdHint). After overwrites, the scan has to read the
// new values; and after 2^32 changes to a sub-table, whose count then
// has the low 32 bits it had when the entries were made, still.
func TestMemtableOrdHintStale(t *testing.T) {
	db := memOrderOpen(t)
	defer db.Close()
	const n = 3000
	for i := 0; i < n; i++ {
		mustPut(t, db, memOrderKey(i), fmt.Sprintf("v0-%d", i))
	}
	memOrdHintScan(t, db, n, func(i int) string { return fmt.Sprintf("v0-%d", i) }, "first")

	// The entries now hold hints; overwrite every key.
	ord := db.mt.ensureOrdered(false)
	hinted := 0
	for _, e := range ord {
		if e.hd > 0 {
			hinted++
		}
	}
	if hinted != n {
		t.Fatalf("%d of %d ordered entries have a hint, want all", hinted, n)
	}
	for i := 0; i < n; i++ {
		mustPut(t, db, memOrderKey(i), fmt.Sprintf("v1-%d", i))
	}
	memOrdHintScan(t, db, n, func(i int) string { return fmt.Sprintf("v1-%d", i) }, "after overwrites")

	// Every sub-table's count to its entries' hovw plus 2^32: the low bits
	// match every stale hint.
	for _, e := range db.mt.ensureOrdered(false) {
		db.mt.shards[e.sh].ks.ovw.Store(uint64(e.hovw) + 1<<32)
	}
	memOrdHintScan(t, db, n, func(i int) string { return fmt.Sprintf("v1-%d", i) }, "after 2^32 changes")
}

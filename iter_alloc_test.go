package yogadb

import (
	"fmt"
	"math/rand"
	"testing"
)

// TestIterGetAnySize_VLOGValuesBorrowedNoAlloc scans VLOG (large)
// values with GetAnySize and FetchV, as a kvstore-style adapter's
// Value() does, both from the memtable and after a flush. Like Key(),
// the value is borrowed until the iterator moves, so reading it must
// not allocate per row; FetchVAppend(nil) is the way to get a copy.
func TestIterGetAnySize_VLOGValuesBorrowedNoAlloc(t *testing.T) {
	db, _ := openTestDB(t, nil)
	const n = 2000
	rng := rand.New(rand.NewSource(1))
	want := make(map[string][]byte, n)
	b := db.sess().NewBatch()
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("k%08d", i)
		v := repeatTail64(rng, 256+i%300)
		want[k] = v
		panicOn(b.Set(k, v, 0))
	}
	_, err := b.Commit(false)
	panicOn(err)

	scan := func(label string, fetch func(it *Iter) []byte) {
		ro := must(db.sess().BeginView())
		defer ro.Close()
		it := ro.NewIter()
		defer it.Close()
		rows := 0
		allocs := testing.AllocsPerRun(1, func() {
			rows = 0
			for it.SeekFirst(); it.Valid(); it.Next() {
				v := fetch(it)
				if string(v) != string(want[it.Key()]) {
					t.Fatalf("%s: key %q: wrong value (len %d, want %d)", label, it.Key(), len(v), len(want[it.Key()]))
				}
				rows++
			}
		})
		if rows != n {
			t.Fatalf("%s: scanned %d rows, want %d", label, rows, n)
		}
		// AllocsPerRun ran the scan twice (warm-up + measured); the
		// measured pass should allocate (almost) nothing per row.
		if per := allocs / n; per > 0.01 {
			t.Fatalf("%s: %.3f allocs per row (%v for %d rows), want ~0", label, per, allocs, n)
		}
	}
	getAny := func(it *Iter) []byte {
		_, v, _, _, _, err := it.GetAnySize()
		panicOn(err)
		return v
	}
	fetchV := func(it *Iter) []byte {
		v, _, _, err := it.FetchV()
		panicOn(err)
		return v
	}
	scan("memtable GetAnySize", getAny)
	scan("memtable FetchV", fetchV)
	panicOn(db.sess().Sync())
	scan("flushed GetAnySize", getAny)
	scan("flushed FetchV", fetchV)
}

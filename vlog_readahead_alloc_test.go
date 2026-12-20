package yogadb

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
)

// TestShortScansDoNotAllocateReadahead: unified_bench's prefix_scan opens
// a View and an iterator per query and reads 100 values from the VLOG.
// The read-ahead buffer each iterator grew was allocated at its full
// 256KB, so each query allocated 256KB (2.6KB per value). Iterators now
// reuse read-ahead buffers from the value log's free list, returned on
// Close.
func TestShortScansDoNotAllocateReadahead(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	defer db.Close()
	rng := rand.New(rand.NewSource(1))
	const n = 50000
	key := func(i int) string { return fmt.Sprintf("k%08d", i) }
	for i := 0; i < n; i += 1000 {
		b := db.sess().NewBatch()
		for j := i; j < i+1000; j++ {
			panicOn(b.Set(key(j), repeatTail64(rng, 256), 0))
		}
		_, err := b.Commit(false)
		panicOn(err)
		b.Close()
	}
	panicOn(db.sess().Sync())
	query := func() int {
		start := rng.Intn(n - 100)
		tx := must(db.sess().BeginView())
		it := tx.NewIter()
		got := 0
		var buf []byte
		for it.Seek(key(start)); it.Valid() && got < 100; it.Next() {
			v, _, _, err := it.FetchVAppend(buf[:0])
			panicOn(err)
			buf = v
			got++
		}
		if it.sc != nil || it.sc2 != nil {
			t.Fatal("sequential scan allocated scatter buffers")
		}
		it.Close()
		tx.Close()
		return got
	}
	for i := 0; i < 200; i++ {
		query()
	}
	const q = 2000
	var a, b runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&a)
	for i := 0; i < q; i++ {
		if i%200 == 0 {
			runtime.GC() // the free buffers outlast a GC
		}
		if query() != 100 {
			t.Fatalf("short query")
		}
	}
	runtime.ReadMemStats(&b)
	per := float64(b.TotalAlloc-a.TotalAlloc) / q
	t.Logf("%.0f B per 100-value query", per)
	if db.vlog == nil {
		t.Fatalf("precondition: no VLOG")
	}
	if per > 32<<10 {
		t.Fatalf("a 100-value query allocated %.0f B; want under 32KB", per)
	}
}

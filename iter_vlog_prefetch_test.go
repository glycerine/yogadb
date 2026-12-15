package yogadb

import (
	"runtime/metrics"
	"sync/atomic"
	"testing"

	"github.com/glycerine/vfs"
)

// concurrentReadsFileForTest counts ReadAt calls and the most that ran at
// once.
type concurrentReadsFileForTest struct {
	vfs.File
	reads, inFlight, most atomic.Int64
}

func (f *concurrentReadsFileForTest) ReadAt(p []byte, off int64) (int, error) {
	f.reads.Add(1)
	n := f.inFlight.Add(1)
	for {
		m := f.most.Load()
		if n <= m || f.most.CompareAndSwap(m, n) {
			break
		}
	}
	defer f.inFlight.Add(-1)
	return f.File.ReadAt(p, off)
}

// TestScanReadsScatteredVLOGValuesInParallel: when a scan's values are
// scattered in the VLOG (written in random key order, as unified_bench
// batch_random leaves them), each one is a pread of its own: readahead
// cannot help. The scan then reads the values of the keys ahead of it on
// several goroutines at once, rather than one pread after another on the
// scanning goroutine (full_scan spent 70% of its time in those preads).
// Both ways a scan gets values are checked: Iter.FetchV and Ascend.
func TestScanReadsScatteredVLOGValuesInParallel(t *testing.T) {
	const n = 20_000
	db, keys := loadScanTestDB(t, n)
	defer db.Close()
	want := make(map[string][]byte, n)
	for _, k := range keys {
		want[string(k)] = scanTestValue(string(k), 0)
	}
	if c := vlogKeyOrderContiguity(db); c > 0.1 {
		t.Fatalf("precondition: random-order load is %.2f contiguous in key order; want scattered", c)
	}

	scan := func(name string, run func(ro *ReadOnlyTx) int) {
		t.Helper()
		cf := &concurrentReadsFileForTest{File: db.vlog.fd}
		db.vlog.fd = cf
		defer func() { db.vlog.fd = cf.File }()
		var cnt int
		db.sess().View(func(ro *ReadOnlyTx) error {
			cnt = run(ro)
			return nil
		})
		if cnt != n {
			t.Fatalf("%s: scanned %d, want %d", name, cnt, n)
		}
		t.Logf("%s: %d VLOG reads, at most %d at once", name, cf.reads.Load(), cf.most.Load())
		if m := cf.most.Load(); m < 2 {
			t.Fatalf("%s: scattered VLOG values were read one at a time (at most %d in flight); want them read ahead in parallel", name, m)
		}
	}

	scan("FetchV", func(ro *ReadOnlyTx) int {
		it := ro.NewIter()
		defer it.Close()
		cnt := 0
		for it.SeekFirst(); it.Valid(); it.Next() {
			v, _, _, err := it.FetchV()
			if err != nil {
				t.Fatalf("FetchV %q: %v", it.Key(), err)
			}
			if string(v) != string(want[it.Key()]) {
				t.Fatalf("FetchV %q = %q, want %q", it.Key(), v, want[it.Key()])
			}
			cnt++
		}
		return cnt
	})
	scan("Ascend", func(ro *ReadOnlyTx) int {
		cnt := 0
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			if string(value) != string(want[key]) {
				t.Fatalf("Ascend %q = %q, want %q", key, value, want[key])
			}
			cnt++
			return true
		})
		return cnt
	})
}

// goroutinesCreated is how many goroutines the process has started.
func goroutinesCreated() uint64 {
	s := []metrics.Sample{{Name: "/sched/goroutines-created:goroutines"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

// TestScanScatteredVLOGReadsStartNoGoroutines: the parallel reads of
// scattered VLOG values run on the database's long-lived readers. Starting
// goroutines for every batch (thousands in a large scan) left the next
// workload slower for a while (unified_bench prefix_scan after full_scan:
// 14M to 9M keys/s). The first scan may start the readers; the second
// starts none.
func TestScanScatteredVLOGReadsStartNoGoroutines(t *testing.T) {
	const n = 20_000
	db, _ := loadScanTestDB(t, n)
	defer db.Close()
	scan := func() {
		db.sess().View(func(ro *ReadOnlyTx) error {
			it := ro.NewIter()
			defer it.Close()
			for it.SeekFirst(); it.Valid(); it.Next() {
				if _, _, _, err := it.FetchV(); err != nil {
					t.Fatalf("FetchV %q: %v", it.Key(), err)
				}
			}
			return nil
		})
	}
	scan()
	before := goroutinesCreated()
	scan()
	started := goroutinesCreated() - before
	t.Logf("second scan of %d scattered values started %d goroutines", n, started)
	if started > 2 {
		t.Fatalf("second scan of %d scattered values started %d goroutines; want the long-lived readers to do the reads", n, started)
	}
}

// A scan of scattered VLOG values reads each batch of them ahead, while
// the scan is still on the batch before: only the first batch is started
// when the scan already wants its first value. Values are right however
// the scan goes: fetching only some rows' values, or seeking.
func TestScanReadsNextScatteredBatchAhead(t *testing.T) {
	const n = 20_000
	db, keys := loadScanTestDB(t, n)
	defer db.Close()
	if c := vlogKeyOrderContiguity(db); c > 0.1 {
		t.Fatalf("precondition: random-order load is %.2f contiguous in key order; want scattered", c)
	}
	check := func(it *Iter) {
		t.Helper()
		v, _, _, err := it.FetchV()
		if err != nil {
			t.Fatalf("FetchV %q: %v", it.Key(), err)
		}
		if want := scanTestValue(it.Key(), 0); string(v) != string(want) {
			t.Fatalf("FetchV %q = %q, want %q", it.Key(), v, want)
		}
	}
	db.sess().View(func(ro *ReadOnlyTx) error {
		it := ro.NewIter()
		defer it.Close()
		cnt := 0
		for it.SeekFirst(); it.Valid(); it.Next() {
			check(it)
			cnt++
		}
		if cnt != n {
			t.Fatalf("scanned %d, want %d", cnt, n)
		}
		if blocks := n / iterPreFetchKeyCount; it.scatterStarts > 2 {
			t.Fatalf("%d of the scan's ~%d batches were started only when the scan got to them; want the batches after the first read ahead", it.scatterStarts, blocks)
		}

		// Every third value, with a seek back and one forward.
		cnt = 0
		for it.SeekFirst(); it.Valid(); it.Next() {
			if cnt%3 == 0 {
				check(it)
			}
			cnt++
			switch cnt {
			case n / 2:
				it.Seek(string(keys[0]))
			case n/2 + 1000:
				it.Seek(it.Key() + "\x00")
			}
		}
		return nil
	})
}

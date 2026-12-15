package yogadb

import (
	"fmt"
	"sort"
	"testing"
)

// A forward scan while the memtables hold unflushed writes merges them
// with FlexSpace row by row, and still reads FlexSpace's scattered VLOG
// values ahead in parallel: one unflushed key used to send every row of
// the scan down a merged seek that read each value on the scanning
// goroutine, at half the speed. The scan must give the merged view:
// memtable entries over FlexSpace's, the active memtable's over the
// frozen one's, no deleted key, whatever the scan fetches.
func TestScanWithUnflushedWritesReadsAheadInParallel(t *testing.T) {
	const n = 20_000
	db, keys := loadScanTestDB(t, n)
	defer db.Close()
	if c := vlogKeyOrderContiguity(db); c > 0.1 {
		t.Fatalf("precondition: random-order load is %.2f contiguous in key order; want scattered", c)
	}
	model := make(map[string]string, n+200)
	for _, k := range keys {
		model[string(k)] = string(scanTestValue(string(k), 0))
	}
	put := func(k, v string) {
		mustPut(t, db, k, v)
		model[k] = v
	}
	del := func(k string) {
		if err := db.sess().Delete(k); err != nil {
			t.Fatal(err)
		}
		delete(model, k)
	}
	// Frozen layer: overwrites (one large, one inline), deletes, new keys.
	for i := 0; i < 50; i++ {
		put(string(keys[i*37]), string(scanTestValue(string(keys[i*37]), 1)))
		put(string(keys[i*37+1]), "small-frozen")
		del(string(keys[i*37+2]))
		put(fmt.Sprintf("%s-new-frozen", keys[i*41]), "nf")
	}
	frozenRotateAndInstallSome(t, db, 0)
	if db.frozen == nil {
		t.Fatal("precondition: no frozen memtable")
	}
	// Active layer, over the frozen one and FlexSpace.
	for i := 0; i < 50; i++ {
		put(string(keys[i*37]), string(scanTestValue(string(keys[i*37]), 2)))
		del(string(keys[i*37+1]))
		put(string(keys[i*37+2]), "revived")
		put(fmt.Sprintf("%s-new-active", keys[i*43]), "na")
	}
	put("\x00", "first")
	put("\xff\xff\xff", "last")
	want := make([]string, 0, len(model))
	for k := range model {
		want = append(want, k)
	}
	sort.Strings(want)

	cf := &concurrentReadsFileForTest{File: db.vlog.fd}
	db.vlog.fd = cf
	defer func() { db.vlog.fd = cf.File }()

	db.sess().View(func(ro *ReadOnlyTx) error {
		it := ro.NewIter()
		defer it.Close()
		i := 0
		for it.SeekFirst(); it.Valid(); it.Next() {
			if i >= len(want) || it.Key() != want[i] {
				t.Fatalf("row %d: key %q, want %q", i, it.Key(), want[min(i, len(want)-1)])
			}
			v, _, _, err := it.FetchV()
			if err != nil || string(v) != model[it.Key()] {
				t.Fatalf("row %d %q: value %q err=%v, want %q", i, it.Key(), v, err, model[it.Key()])
			}
			i++
		}
		if i != len(want) {
			t.Fatalf("scanned %d rows, want %d", i, len(want))
		}

		// Seeks, every other value, and a turn back and forth.
		for _, at := range []int{0, 1, len(want) / 3, len(want) - 2} {
			j := at
			for it.Seek(want[at]); it.Valid() && j < at+3000; it.Next() {
				if it.Key() != want[j] {
					t.Fatalf("after Seek(%q), row %d: key %q, want %q", want[at], j, it.Key(), want[j])
				}
				if j%2 == 0 {
					if v, _, _, err := it.FetchV(); err != nil || string(v) != model[it.Key()] {
						t.Fatalf("after Seek, %q: value %q err=%v, want %q", it.Key(), v, err, model[it.Key()])
					}
				}
				if j == at+100 {
					it.Prev()
					if it.Key() != want[j-1] {
						t.Fatalf("Prev at %q: key %q, want %q", want[j], it.Key(), want[j-1])
					}
					it.Next()
					if it.Key() != want[j] {
						t.Fatalf("Next after Prev: key %q, want %q", it.Key(), want[j])
					}
				}
				j++
			}
		}
		return nil
	})
	if m := cf.most.Load(); m < 2 {
		t.Fatalf("with unflushed writes, the scan read FlexSpace's scattered VLOG values one at a time (at most %d in flight); want them read ahead in parallel", m)
	}
}

// Unflushed large values, written in random key order, are read in the
// parallel batches along with FlexSpace's, in the order the scan merges
// them, rather than one at a time on the scanning goroutine.
func TestScanReadsUnflushedVLOGValuesInBatches(t *testing.T) {
	const n, unflushed = 20_000, 5_000
	db, keys := loadScanTestDB(t, n)
	defer db.Close()
	model := make(map[string]string, n+unflushed)
	for _, k := range keys {
		model[string(k)] = string(scanTestValue(string(k), 0))
	}
	// New keys and overwrites, in random key order, in one batch each
	// thousand: their VLOG entries are scattered in key order.
	newKeys := generateBenchKeysNseed(unflushed, 77)
	b := db.sess().NewBatch()
	for i, k := range newKeys {
		key := string(k)
		if i%4 == 0 {
			key = string(keys[i]) // an overwrite
		}
		v := scanTestValue(key, 3)
		panicOn(b.SetBytes([]byte(key), v, 0))
		model[key] = string(v)
		if (i+1)%1000 == 0 {
			if _, err := b.Commit(false); err != nil {
				t.Fatal(err)
			}
			b = db.sess().NewBatch()
		}
	}
	if db.memEmpty() {
		t.Fatal("precondition: the writes were flushed")
	}
	db.sess().View(func(ro *ReadOnlyTx) error {
		it := ro.NewIter()
		defer it.Close()
		rows := 0
		for it.SeekFirst(); it.Valid(); it.Next() {
			v, _, _, err := it.FetchV()
			if err != nil || string(v) != model[it.Key()] {
				t.Fatalf("row %d %q: value %q err=%v, want %q", rows, it.Key(), v, err, model[it.Key()])
			}
			rows++
		}
		if rows != len(model) {
			t.Fatalf("scanned %d rows, want %d", rows, len(model))
		}
		if it.singleReads > rows/50 {
			t.Fatalf("%d of %d values were read one at a time on the scanning goroutine; want the unflushed ones read in the batches too", it.singleReads, rows)
		}
		t.Logf("%d rows, %d values read one at a time, %d batches started", rows, it.singleReads, it.scatterStarts)
		if it.scatterStarts > 2 {
			t.Fatalf("%d batches were started only when the scan got to them; want the batches after the first read ahead", it.scatterStarts)
		}
		return nil
	})
}

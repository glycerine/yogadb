package yogadb

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/glycerine/vfs"
)

type countingReadBytesFileForTest struct {
	vfs.File
	reads, bytes atomic.Int64
}

func (f *countingReadBytesFileForTest) ReadAt(p []byte, off int64) (int, error) {
	f.reads.Add(1)
	f.bytes.Add(int64(len(p)))
	return f.File.ReadAt(p, off)
}

func scanTestValue(k string, gen int) []byte {
	return []byte(fmt.Sprintf(`{"k":"%s","gen":%d,"pad":"%0*d"}`, k, gen, bigLen(180), gen))
}

// loadScanTestDB bulk-loads n keys (random order) with ~220B values (VLOG).
func loadScanTestDB(t *testing.T, n int) (*FlexDB, [][]byte) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	keys := generateBenchKeysNseed(n, 21)
	b := db.sess().NewBatch()
	for i, k := range keys {
		panicOn(b.SetBytes(k, scanTestValue(string(k), 0), 0))
		if (i+1)%5000 == 0 {
			_, err := b.Commit(false)
			panicOn(err)
			b = db.sess().NewBatch()
		}
	}
	_, err = b.Commit(false)
	panicOn(err)
	db.AllowReads()
	return db, keys
}

// vlogEntryLenForTest is the on-disk length of vp's entry (header and
// stored bytes), from its header.
func vlogEntryLenForTest(db *FlexDB, vp VPtr) int64 {
	hdr := make([]byte, vlogEntryHeaderSize)
	panicOn(db.vlog.readAt(hdr, int64(vp.Offset), "test"))
	h, err := parseVLOGHeader(hdr, vp)
	panicOn(err)
	return vlogEntryHeaderSize + int64(h.stored)
}

// vlogKeyOrderContiguity returns the fraction of key-order-adjacent VLOG
// values that are physically contiguous in the VLOG.
func vlogKeyOrderContiguity(db *FlexDB) float64 {
	var prevEnd uint64
	var contig, total int
	db.sess().View(func(ro *ReadOnlyTx) error {
		it := ro.NewIter()
		defer it.Close()
		for it.SeekFirst(); it.Valid(); it.Next() {
			kv := it.pKV
			if kv == nil || !kv.HasVPtr() {
				continue
			}
			if total > 0 && kv.Vptr.Offset == prevEnd {
				contig++
			}
			total++
			prevEnd = kv.Vptr.Offset + uint64(vlogEntryLenForTest(db, kv.Vptr))
		}
		return nil
	})
	if total <= 1 {
		return 1
	}
	return float64(contig) / float64(total-1)
}

// makeVLOGGarbage overwrites every 10th key with a new large value and
// flushes, so the VLOG has garbage and VacuumVLOG must rewrite it.
func makeVLOGGarbage(db *FlexDB, keys [][]byte, want map[string][]byte) {
	for i := 0; i < len(keys); i += 10 {
		k := string(keys[i])
		v := scanTestValue(k, 9)
		_, err := db.sess().Put(k, v, 0)
		panicOn(err)
		if want != nil {
			want[k] = v
		}
	}
	panicOn(db.sess().Sync())
}

// Audit finding: a key+value scan over 256B values cost ~1.6us/key - one
// VLOG pread per value, because values sit in the VLOG in insertion order.
// When compaction (VacuumVLOG) rewrites the VLOG to reclaim garbage, it
// must leave live values in key order; a second compaction of the now
// ordered, garbage-free VLOG must be a no-op.
func TestVacuumVLOGClustersValuesInKeyOrder(t *testing.T) {
	db, keys := loadScanTestDB(t, 20_000)
	defer db.Close()
	if c := vlogKeyOrderContiguity(db); c > 0.1 {
		t.Fatalf("precondition: random-order load already %.2f contiguous", c)
	}
	makeVLOGGarbage(db, keys, nil)
	st, err := db.sess().VacuumVLOG()
	panicOn(err)
	t.Logf("first VacuumVLOG: %v", st)
	if c := vlogKeyOrderContiguity(db); c < 0.99 {
		t.Fatalf("after VacuumVLOG only %.3f of key-adjacent values are VLOG-contiguous; want >= 0.99", c)
	}
	st2, err := db.sess().VacuumVLOG()
	panicOn(err)
	if st2.EntriesCopied != 0 || st2.IntervalsRewritten != 0 {
		t.Fatalf("second VacuumVLOG of an ordered, garbage-free VLOG copied %d / rewrote %d; want 0/0",
			st2.EntriesCopied, st2.IntervalsRewritten)
	}
}

func checkScanValues(t *testing.T, db *FlexDB, want map[string][]byte, when string) {
	t.Helper()
	n := 0
	db.sess().View(func(ro *ReadOnlyTx) error {
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			if string(value) != string(want[key]) {
				t.Fatalf("%s: Ascend %q = %q, want %q", when, key, value, want[key])
			}
			n++
			return true
		})
		return nil
	})
	if n != len(want) {
		t.Fatalf("%s: Ascend saw %d keys, want %d", when, n, len(want))
	}
	n = 0
	db.sess().View(func(ro *ReadOnlyTx) error {
		ro.Descend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			if string(value) != string(want[key]) {
				t.Fatalf("%s: Descend %q = %q, want %q", when, key, value, want[key])
			}
			n++
			return true
		})
		return nil
	})
	if n != len(want) {
		t.Fatalf("%s: Descend saw %d keys, want %d", when, n, len(want))
	}
}

// A forward scan of a key-ordered VLOG must read values in large chunks,
// not one pread per value.
func TestScanReadsKeyOrderedVLOGInChunks(t *testing.T) {
	const n = 20_000
	db, keys := loadScanTestDB(t, n)
	defer db.Close()
	want := make(map[string][]byte, n)
	for _, k := range keys {
		want[string(k)] = scanTestValue(string(k), 0)
	}
	makeVLOGGarbage(db, keys, want)
	_, err := db.sess().VacuumVLOG()
	panicOn(err)

	cf := &countingReadBytesFileForTest{File: db.vlog.fd}
	db.vlog.fd = cf
	defer func() { db.vlog.fd = cf.File }()
	db.sess().View(func(ro *ReadOnlyTx) error {
		cnt := 0
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			if string(value) != string(want[key]) {
				t.Fatalf("Ascend %q = %q", key, value)
			}
			cnt++
			return true
		})
		if cnt != n {
			t.Fatalf("scanned %d, want %d", cnt, n)
		}
		return nil
	})
	if r := cf.reads.Load(); r > n/50 {
		t.Fatalf("scan of %d key-ordered VLOG values did %d VLOG reads; want chunked (<= %d)", n, r, n/50)
	}
	checkScanValues(t, db, want, "ordered")
}

// On a scattered (insertion-order) VLOG, readahead must not inflate the
// bytes read: it must fall back to per-entry reads.
func TestScanReadaheadDoesNotOverreadScatteredVLOG(t *testing.T) {
	const n = 20_000
	db, keys := loadScanTestDB(t, n)
	defer db.Close()
	var entryBytes int64
	for _, k := range keys {
		entryBytes += vlogEntryHeaderSize + int64(len(scanTestValue(string(k), 0)))
	}
	cf := &countingReadBytesFileForTest{File: db.vlog.fd}
	db.vlog.fd = cf
	defer func() { db.vlog.fd = cf.File }()
	cnt := 0
	db.sess().View(func(ro *ReadOnlyTx) error {
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			cnt++
			return true
		})
		return nil
	})
	if cnt != n {
		t.Fatalf("scanned %d, want %d", cnt, n)
	}
	if b := cf.bytes.Load(); b > 2*entryBytes {
		t.Fatalf("scattered-VLOG scan read %d bytes for %d bytes of entries; readahead over-reads", b, entryBytes)
	}
}

// Readahead must stay correct across writes after compaction: overwrites
// (some still in the unflushed VLOG append buffer, some flushed), deletes,
// and new keys, scanning forward and backward.
func TestScanReadaheadCorrectWithInterleavedWrites(t *testing.T) {
	const n = 10_000
	db, keys := loadScanTestDB(t, n)
	defer db.Close()
	want := make(map[string][]byte, n)
	for _, k := range keys {
		want[string(k)] = scanTestValue(string(k), 0)
	}
	makeVLOGGarbage(db, keys, want)
	_, err := db.sess().VacuumVLOG()
	panicOn(err)
	for i := 0; i < n; i += 7 {
		k := string(keys[i])
		v := scanTestValue(k, 1)
		_, err := db.sess().Put(k, v, 0)
		panicOn(err)
		want[k] = v
	}
	panicOn(db.sess().Sync())
	for i := 3; i < n; i += 11 {
		k := string(keys[i])
		v := scanTestValue(k, 2) // stays in the VLOG append buffer (no flush)
		_, err := db.sess().Put(k, v, 0)
		panicOn(err)
		want[k] = v
	}
	for i := 5; i < n; i += 13 {
		k := string(keys[i])
		panicOn(db.sess().Delete(k))
		delete(want, k)
	}
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("zz-new-%05d", i)
		v := scanTestValue(k, 3)
		_, err := db.sess().Put(k, v, 0)
		panicOn(err)
		want[k] = v
	}
	checkScanValues(t, db, want, "interleaved, unflushed")
	panicOn(db.sess().Sync())
	checkScanValues(t, db, want, "interleaved, flushed")
}

// FetchVAppend scans (the Iter API, not Ascend/Descend) must also read a
// key-ordered VLOG in chunks, in both directions, with correct values and
// no per-value allocation once dst is reused.
func TestFetchVAppendReadsKeyOrderedVLOGInChunks(t *testing.T) {
	const n = 20_000
	db, keys := loadScanTestDB(t, n)
	defer db.Close()
	want := make(map[string][]byte, n)
	for _, k := range keys {
		want[string(k)] = scanTestValue(string(k), 0)
	}
	makeVLOGGarbage(db, keys, want)
	_, err := db.sess().VacuumVLOG()
	panicOn(err)

	cf := &countingReadBytesFileForTest{File: db.vlog.fd}
	db.vlog.fd = cf
	defer func() { db.vlog.fd = cf.File }()

	for _, backward := range []bool{false, true} {
		cf.reads.Store(0)
		cnt := 0
		var buf []byte
		var allocs float64
		db.sess().View(func(ro *ReadOnlyTx) error {
			it := ro.NewIter()
			defer it.Close()
			step := func() {
				if backward {
					it.Prev()
				} else {
					it.Next()
				}
			}
			if backward {
				it.SeekLast()
			} else {
				it.SeekFirst()
			}
			for ; it.Valid(); step() {
				buf, _, _, err = it.FetchVAppend(buf[:0])
				if err != nil {
					t.Fatalf("FetchVAppend %q: %v", it.Key(), err)
				}
				if string(buf) != string(want[it.Key()]) {
					t.Fatalf("FetchVAppend %q = %q, want %q", it.Key(), buf, want[it.Key()])
				}
				cnt++
			}
			// Zero allocations per fetch, measured over part of a scan.
			if backward {
				it.SeekLast()
			} else {
				it.SeekFirst()
			}
			allocs = testing.AllocsPerRun(1000, func() {
				buf, _, _, _ = it.FetchVAppend(buf[:0])
				step()
			})
			return nil
		})
		if cnt != n {
			t.Fatalf("backward=%v: scanned %d, want %d", backward, cnt, n)
		}
		if r := cf.reads.Load(); r > n/50+50 {
			t.Fatalf("backward=%v: FetchVAppend scan of %d key-ordered values did %d VLOG reads; want chunked (<= %d)",
				backward, n, r, n/50+50)
		}
		if allocs != 0 {
			t.Fatalf("backward=%v: FetchVAppend with reused dst: %v allocs/op, want 0", backward, allocs)
		}
	}
}

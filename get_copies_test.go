package yogadb

import (
	"bytes"
	"github.com/klauspost/compress/s2"
	"github.com/minio/minlz"
	"runtime"
	"testing"
)

func allocDuring(fn func()) uint64 {
	runtime.GC()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	fn()
	runtime.ReadMemStats(&b)
	return b.TotalAlloc - a.TotalAlloc
}

// Get of a large value (one kept in the VLOG) allocates the value once:
// the buffer it is read into is fresh, so it is returned as is rather
// than copied again. Small values, which come from shared cache memory,
// are still copied.
func TestGet_LargeValueAllocatedOnce(t *testing.T) {
	const n = 8 << 20
	big := bytes.Repeat([]byte("v"), n)
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)
	if _, err := db.sess().Put("big", big, 0); err != nil {
		t.Fatal(err)
	}
	check := func(where string) {
		var got []byte
		alloc := allocDuring(func() {
			var err error
			if got, _, _, _, err = db.sess().Get("big"); err != nil {
				t.Fatal(err)
			}
		})
		if !bytes.Equal(got, big) {
			t.Fatalf("%s: value changed", where)
		}
		t.Logf("%s: Get of %d bytes allocated %d", where, n, alloc)
		if alloc > n+n/4 {
			t.Fatalf("%s: Get of a %d byte value allocated %d bytes: copied", where, n, alloc)
		}
	}
	check("memtable")
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db = openTestDBAt(fs, t, dir, nil)
	defer db.Close()
	check("flexspace")
}

// Committing a large value costs at most the copy Set promises (so the
// caller may reuse its buffer), and none with SetOwned; the VLOG writes
// a large value from where it is rather than gathering the batch into
// one buffer, and keeps no batch-sized buffer afterwards.
func TestBatch_LargeValueCopies(t *testing.T) {
	const n = 8 << 20
	db, _ := openTestDB(t, nil)
	// a first commit builds structures a database makes once
	warm := db.sess().NewBatch()
	warm.Set("warm", []byte("x"), 0)
	if _, err := warm.Commit(false); err != nil {
		t.Fatal(err)
	}
	for _, owned := range []bool{false, true} {
		big := bytes.Repeat([]byte{'a' + byte(len(t.Name())%7)}, n)
		key := "set"
		if owned {
			key = "owned"
		}
		alloc := allocDuring(func() {
			b := db.sess().NewBatch()
			var err error
			if owned {
				err = b.SetOwned(key, big, 0)
			} else {
				err = b.Set(key, big, 0)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := b.Commit(false); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("owned=%v: committing %d bytes allocated %d", owned, n, alloc)
		limit := uint64(n + n/4)
		if owned {
			limit = n / 4
		}
		// Compressing the value needs an output buffer of the size minlz
		// may produce; that is not a copy of the value.
		if db.vlog.codec != CompressNone {
			limit += uint64(max(minlz.MaxEncodedLen(n), s2.MaxEncodedLen(n)))
		}
		// with -tags memfs the VLOG file is heap memory, which grows (and
		// copies itself) as it is written: no bound on yogadb's copies
		if !memFiles && alloc > limit {
			t.Fatalf("owned=%v: committing a %d byte value allocated %d bytes", owned, n, alloc)
		}
		got, _, _, _, err := db.sess().Get(key)
		if err != nil || !bytes.Equal(got, big) {
			t.Fatalf("owned=%v: read back: %v", owned, err)
		}
		if c := cap(db.vlog.batchBuf); c > vlogMaxRetainedBatchBuf {
			t.Fatalf("the VLOG kept a %d byte batch buffer", c)
		}
	}
}

// A small batch allocates in proportion to what it holds, not room for
// thousands of puts: callers that commit small batches often (one per
// write) should not make a fresh large slice each time.
func TestBatch_SmallCommitAllocatesLittle(t *testing.T) {
	db, _ := openTestDB(t, nil)
	commit := func(k string) {
		b := db.sess().NewBatch()
		if err := b.Set(k, []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Commit(false); err != nil {
			t.Fatal(err)
		}
	}
	commit("warm")
	alloc := allocDuring(func() { commit("k") })
	t.Logf("a one-put batch allocated %d bytes", alloc)
	if alloc > 64<<10 {
		t.Fatalf("a one-put batch allocated %d bytes", alloc)
	}
}

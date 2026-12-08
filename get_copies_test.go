package yogadb

import (
	"bytes"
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
	if _, err := db.Put("big", big, 0); err != nil {
		t.Fatal(err)
	}
	check := func(where string) {
		var got []byte
		alloc := allocDuring(func() {
			var err error
			if got, _, _, _, err = db.Get("big"); err != nil {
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
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db = openTestDBAt(fs, t, dir, nil)
	defer db.Close()
	check("flexspace")
}

package yogadb

import (
	"fmt"
	"runtime"
	"testing"
)

// Building a batch should allocate about what it holds: a copy of each key
// and value, and one KV. A batch whose buffers start small and double, the
// way append grows them, allocates each byte about twice and copies it on
// every doubling; and that is most of the garbage of a bulk load.
func TestBatchAlloc_BytesPerSetNearWhatItHolds(t *testing.T) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true, OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()

	const n, vsz = 8000, 256
	keys := make([][]byte, 3*n)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("%016d", i))
	}
	val := make([]byte, vsz)

	var perSet float64
	for round := 0; round < 3; round++ {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		b := db.sess().NewBatch()
		for _, k := range keys[round*n : (round+1)*n] {
			panicOn(b.SetBytes(k, val, 0))
		}
		runtime.ReadMemStats(&after)
		perSet = float64(after.TotalAlloc-before.TotalAlloc) / n
		_, err := b.Commit(false)
		panicOn(err)
		b.Close()
		t.Logf("batch %d: %.0f bytes allocated per SetBytes", round, perSet)
	}
	// What a SetBytes holds: the key, the value and a 64-byte KV.
	holds := float64(len(keys[0]) + vsz + 64)
	if perSet > 1.25*holds {
		t.Fatalf("a batch of %d sets of %d-byte values allocated %.0f bytes per SetBytes; it holds %.0f, want at most %.0f",
			n, vsz, perSet, holds, 1.25*holds)
	}
}

// A small variation in key lengths should not leave the last key alone
// in a new arena twice the size of the batch.
func TestBatchKeyArenaVariableLengths(t *testing.T) {
	db := new(FlexDB)
	b := db.newBatch()
	key := make([]byte, 64)
	for i := 0; i < 128; i++ {
		panicOn(b.SetBytes(key, nil, 0))
	}
	b.rememberSize()
	b = db.newBatch()
	for i := 0; i < 129; i++ {
		panicOn(b.SetBytes(key, nil, 0))
	}
	if len(b.keyArena) != b.keyBytes {
		t.Fatalf("last arena holds %d of %d bytes", len(b.keyArena), b.keyBytes)
	}
}

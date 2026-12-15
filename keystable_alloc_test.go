package yogadb

import (
	"fmt"
	"runtime"
	"testing"
	"unsafe"
)

// A memtable sub-table holds, per key, a 64-byte KV and three 8-byte
// slots, and its hash map. Growing those by append, which past 256
// entries adds a quarter at a time, allocates about five times what it
// ends up with, and copies all of it as often. Doubling allocates at most
// twice.
func TestKeyStableAlloc_PerKeyNearWhatItHolds(t *testing.T) {
	const n = 20000 // about what one of 64 sub-tables holds after a million keys
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%016d", i)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	ks0 := makeKeyStable(newPrivateMVCC()) // as the memtable makes them
	ks := &ks0
	for _, k := range keys {
		ks.set(KV{Key: k}, true)
	}
	runtime.ReadMemStats(&after)
	total := float64(after.TotalAlloc - before.TotalAlloc)
	ix := ks.ix.Load()
	final := float64(ksChunkTotal(len(ks.slotDir))*int(unsafe.Sizeof(ksSlot{})) +
		ksChunkTotal(len(ks.verDir))*int(unsafe.Sizeof(ksVer{})+unsafe.Sizeof(KV{})) +
		cap(ks.sorted)*8 + len(ix.ents)*int(unsafe.Sizeof(ksEnt{})))
	runtime.KeepAlive(ks)
	t.Logf("%.0f bytes allocated per key, %.2f times what the sub-table ends up with", total/n, total/final)
	// Doubling allocates at most twice what it ends up with.
	if total > 2.1*final {
		t.Fatalf("a sub-table of %d keys allocated %.0f bytes, %.2f times the %.0f it ends up with; want at most 2.1",
			n, total, total/final, final)
	}
}

// ksChunkTotal is the number of entries in an arena's first n chunks.
func ksChunkTotal(n int) (t int) {
	for c := 0; c < n; c++ {
		t += ksChunkSize(c)
	}
	return t
}

// TestKsLocCoversEachIndexOnce: the arena chunks hold indexes 0, 1, 2,
// ... in order, each once.
func TestKsLocCoversEachIndexOnce(t *testing.T) {
	wantC, wantOff := 0, 0
	for i := 0; i < 1<<20; i++ {
		c, off := ksLoc(i)
		if c != wantC || off != wantOff {
			t.Fatalf("ksLoc(%d) = (%d, %d), want (%d, %d)", i, c, off, wantC, wantOff)
		}
		if wantOff++; wantOff == ksChunkSize(wantC) {
			wantC, wantOff = wantC+1, 0
		}
	}
}

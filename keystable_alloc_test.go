package yogadb

import (
	"fmt"
	"runtime"
	"testing"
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
	ks := newKeyStable(64) // as the memtable makes them
	for _, k := range keys {
		ks.set(KV{Key: k}, true)
	}
	runtime.ReadMemStats(&after)
	total := float64(after.TotalAlloc - before.TotalAlloc)
	final := float64(cap(ks.kvs)*64 + cap(ks.hashes)*8 + cap(ks.nextSameHash)*8 +
		cap(ks.sorted)*8 + len(ks.headmap)*8)
	runtime.KeepAlive(ks)
	t.Logf("%.0f bytes allocated per key, %.2f times what the sub-table ends up with", total/n, total/final)
	// Doubling allocates at most twice what it ends up with.
	if total > 2.1*final {
		t.Fatalf("a sub-table of %d keys allocated %.0f bytes, %.2f times the %.0f it ends up with; want at most 2.1",
			n, total, total/final, final)
	}
}

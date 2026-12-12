package yogadb

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// The key bloom filter never says a key it holds is absent, and at its
// capacity says a key it does not hold may be present for at most a few
// percent of keys.
func TestKeyBloom_NoFalseNegativesFewFalsePositives(t *testing.T) {
	b := newKeyBloom()
	const n = keyBloomInitialCapacity
	for i := 0; i < n; i++ {
		b.addString(fmt.Sprintf("in%012d", i))
	}
	for i := 0; i < n; i++ {
		if !b.mayContainString(fmt.Sprintf("in%012d", i)) {
			t.Fatalf("key %d was added but the filter says it is absent", i)
		}
	}
	fp := 0
	const probes = 200000
	for i := 0; i < probes; i++ {
		if b.mayContainString(fmt.Sprintf("out%012d", i)) {
			fp++
		}
	}
	rate := float64(fp) / probes
	t.Logf("false positive rate at capacity: %.2f%%", 100*rate)
	if rate > 0.03 {
		t.Fatalf("false positive rate %.2f%% at capacity, want at most 3%%", 100*rate)
	}
}

// TestKeyBloomAdder_ParallelCountsAndLevels: workers adding a batch's new
// keys at once (keyBloomAdder, as a batch commit does) count every key in
// the levels, overfill a level by at most a run per worker before the next
// one starts, and leave no key reported absent.
func TestKeyBloomAdder_ParallelCountsAndLevels(t *testing.T) {
	b := newKeyBloom()
	const workers = 8
	perWorker := keyBloomInitialCapacity*3/2/workers + 1 // fills the first level
	keys := make([]string, workers*perWorker)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%09d", i)
	}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			add := keyBloomAdder{b: b}
			for _, k := range keys[lo:hi] {
				add.add(keyBloomHashes(k))
			}
			add.done()
		}(w*perWorker, (w+1)*perWorker)
	}
	wg.Wait()
	levels := b.loadLevels()
	var total uint64
	for i, l := range levels {
		c := l.count.Load()
		total += c
		if c > l.capacity+workers*keyBloomAdderRun {
			t.Errorf("level %d holds %d keys, capacity %d: more than a run per worker over", i, c, l.capacity)
		}
	}
	if total != uint64(len(keys)) {
		t.Errorf("levels count %d keys, %d were added", total, len(keys))
	}
	if len(levels) < 2 {
		t.Errorf("%d keys made %d levels: want the first to fill and the next to start", len(keys), len(levels))
	}
	for _, k := range keys {
		if !b.mayContainString(k) {
			t.Fatalf("%q was added but is reported absent", k)
		}
	}
}

// BenchmarkKeyBloomParallelAdd: adding new keys from all CPUs at once, one
// count per key (addHashesKnownAbsent) or per run (keyBloomAdder).
func BenchmarkKeyBloomParallelAdd(b *testing.B) {
	for _, mode := range []string{"perKey", "adder"} {
		b.Run(mode, func(b *testing.B) {
			bl := newKeyBloom()
			var seq atomic.Uint64
			b.RunParallel(func(pb *testing.PB) {
				base := seq.Add(1) << 40
				add := keyBloomAdder{b: bl}
				for i := uint64(0); pb.Next(); i++ {
					h1, h2 := base+i*0x9e3779b97f4a7c15, (base^i)*0xbf58476d1ce4e5b9|1
					if mode == "adder" {
						add.add(h1, h2)
					} else {
						bl.addHashesKnownAbsent(h1, h2)
					}
				}
				add.done()
			})
		})
	}
}

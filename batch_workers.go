package yogadb

import (
	"runtime"
	"sync"
)

// batchParallelBytes is how many value bytes a batch must have before its
// per-value work (compression, checksums) is done on more than one core.
const batchParallelBytes = 256 << 10

// batchWorkers is how many cores to split per-value work on values
// among: one unless the batch has at least 2*batchParallelBytes bytes.
func batchWorkers(values [][]byte) int {
	total := 0
	for _, v := range values {
		total += len(v)
	}
	return max(1, min(runtime.GOMAXPROCS(0), total/batchParallelBytes*2, len(values)))
}

// forValueChunks calls fn(w, lo, hi) for workers contiguous ranges of
// values, at once on separate goroutines when workers > 1, and returns
// when all are done. w is the range's index, 0 <= w < workers.
func forValueChunks(values [][]byte, workers int, fn func(w, lo, hi int)) {
	if workers < 2 {
		fn(0, 0, len(values))
		return
	}
	var wg sync.WaitGroup
	per := (len(values) + workers - 1) / workers
	for w, lo := 0, 0; lo < len(values); w, lo = w+1, lo+per {
		hi := min(lo+per, len(values))
		wg.Add(1)
		go func(w, lo, hi int) {
			defer wg.Done()
			fn(w, lo, hi)
		}(w, lo, hi)
	}
	wg.Wait()
}

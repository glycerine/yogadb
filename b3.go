package yogadb

import (
	"runtime"
	"sync"

	cristalbase64 "github.com/cristalhq/base64"
	"github.com/glycerine/blake3"
)

// blake3checksum32 returns the 32-byte blake3 digest.
func blake3checksum32(by []byte) [32]byte {
	return blake3.Sum256(by)
}

// b3ParallelBytes is how many value bytes a batch must have before its
// checksums are computed on more than one core.
const b3ParallelBytes = 256 << 10

// blake3checksumsInto puts the digest of values[i] in out[i]. A large batch
// is split among the cores: hashing is most of the CPU time of committing
// a batch of values that go to the VLOG.
func blake3checksumsInto(out [][32]byte, values [][]byte) {
	forValueChunks(values, batchWorkers(values), func(_, lo, hi int) {
		for i := lo; i < hi; i++ {
			out[i] = blake3checksum32(values[i])
		}
	})
}

// batchWorkers is how many cores to split per-value work on values
// among: one unless the batch has at least 2*b3ParallelBytes bytes.
func batchWorkers(values [][]byte) int {
	total := 0
	for _, v := range values {
		total += len(v)
	}
	return max(1, min(runtime.GOMAXPROCS(0), total/b3ParallelBytes*2, len(values)))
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

func blake3OfBytes33string(by []byte) string {
	h := blake3.New(64, nil)
	h.Write(by)
	sum := h.Sum(nil)
	return "blake3.33B-" + cristalbase64.URLEncoding.EncodeToString(sum[:33])
}

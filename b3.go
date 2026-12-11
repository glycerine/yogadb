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
	total := 0
	for _, v := range values {
		total += len(v)
	}
	workers := min(runtime.GOMAXPROCS(0), total/b3ParallelBytes*2, len(values))
	if workers < 2 {
		for i, v := range values {
			out[i] = blake3checksum32(v)
		}
		return
	}
	var wg sync.WaitGroup
	per := (len(values) + workers - 1) / workers
	for lo := 0; lo < len(values); lo += per {
		hi := min(lo+per, len(values))
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				out[i] = blake3checksum32(values[i])
			}
		}(lo, hi)
	}
	wg.Wait()
}

func blake3OfBytes33string(by []byte) string {
	h := blake3.New(64, nil)
	h.Write(by)
	sum := h.Sum(nil)
	return "blake3.33B-" + cristalbase64.URLEncoding.EncodeToString(sum[:33])
}

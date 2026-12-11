package yogadb

import (
	"math/rand"
	"testing"
)

// The checksums of a batch are the same whether one core computes them or
// several.
func TestBlake3ChecksumsInto_MatchesOneAtATime(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, n := range []int{0, 1, 2, 7, 100, 1000, 8000, 8001} {
		for _, vsz := range []int{0, 65, 256, 4096} {
			values := make([][]byte, n)
			for i := range values {
				values[i] = make([]byte, rng.Intn(vsz+1))
				rng.Read(values[i])
			}
			got := make([][32]byte, n)
			blake3checksumsInto(got, values)
			for i, v := range values {
				if got[i] != blake3checksum32(v) {
					t.Fatalf("n=%d vsz=%d: checksum %d differs", n, vsz, i)
				}
			}
		}
	}
}

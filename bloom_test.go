package yogadb

import (
	"fmt"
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

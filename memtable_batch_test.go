package yogadb

import (
	"fmt"
	"math/rand"
	"testing"
)

// putBatchX puts a batch into the sub-tables in parallel. Whatever the
// batch, it must leave the memtable as putting its entries one at a time
// would, and report what each put would have: per key the last write wins,
// and an ascending load still goes into the ordered index as it arrives.
func TestMemtableBatch_ParallelSameAsOneAtATime(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	orders := map[string]func(i, n int) int{
		"ascending":  func(i, n int) int { return i },
		"descending": func(i, n int) int { return n - i },
		"random":     func(i, n int) int { return rng.Intn(4 * n) }, // with duplicates
	}
	for name, at := range orders {
		for _, n := range []int{1, 100, 3000, 20000} {
			seq := newMemtableWithKind(nil, MemtableKeyStable)
			par := newMemtableWithKind(nil, MemtableKeyStable)
			for round := 0; round < 3; round++ {
				puts := make([]KV, n)
				for i := range puts {
					k := fmt.Sprintf("key%09d", at(i, n)+round*4*n)
					if name == "random" && round == 2 {
						k = fmt.Sprintf("key%09d", at(i, n)) // overwrite earlier rounds
					}
					puts[i] = KV{Key: k, Value: []byte(fmt.Sprintf("v%d.%d", round, i)), Hlc: HLC(round + 1)}
					puts[i].Vptr.Length = uint64(len(puts[i].Value))
				}
				want := make([]memPutResult, n)
				for i, kv := range puts {
					want[i].old, want[i].replaced = seq.put(kv, true)
				}
				got := par.putBatchX(puts)
				for i := range puts {
					if got[i].replaced != want[i].replaced || got[i].old.Key != want[i].old.Key ||
						string(got[i].old.Value) != string(want[i].old.Value) {
						t.Fatalf("%s n=%d round %d: put %d (%q) returned (%q, %v), one at a time (%q, %v)",
							name, n, round, i, puts[i].Key, got[i].old.Value, got[i].replaced, want[i].old.Value, want[i].replaced)
					}
				}
				if par.size.Load() != seq.size.Load() {
					t.Fatalf("%s n=%d round %d: size %d, one at a time %d", name, n, round, par.size.Load(), seq.size.Load())
				}
				if par.ordDirty.Load() != seq.ordDirty.Load() || len(par.ord) != len(seq.ord) {
					t.Fatalf("%s n=%d round %d: ordered index dirty %v with %d entries, one at a time dirty %v with %d",
						name, n, round, par.ordDirty.Load(), len(par.ord), seq.ordDirty.Load(), len(seq.ord))
				}
				for i := range par.ord {
					if par.ordKey(par.ord[i]) != seq.ordKey(seq.ord[i]) {
						t.Fatalf("%s n=%d round %d: ordered index entry %d is %q, one at a time %q",
							name, n, round, i, par.ordKey(par.ord[i]), seq.ordKey(seq.ord[i]))
					}
				}
				for s := range par.shards {
					if par.shards[s].merged != seq.shards[s].merged {
						t.Fatalf("%s n=%d round %d: sub-table %d merged %d, one at a time %d",
							name, n, round, s, par.shards[s].merged, seq.shards[s].merged)
					}
				}
				// Every key reads back the same, in the same order.
				var sk, pk []string
				seq.ascend("", true, func(kv KV) bool { sk = append(sk, kv.Key+"="+string(kv.Value)); return true })
				par.ascend("", true, func(kv KV) bool { pk = append(pk, kv.Key+"="+string(kv.Value)); return true })
				if fmt.Sprint(sk) != fmt.Sprint(pk) {
					t.Fatalf("%s n=%d round %d: contents differ: %d entries one at a time, %d in parallel", name, n, round, len(sk), len(pk))
				}
			}
		}
	}
}

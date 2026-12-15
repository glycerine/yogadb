package yogadb

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

// BenchmarkSnapshotThroughput measures point reads from a checkpointed base
// and overwrites of those same keys while the database is live in each mode.
// MB/s counts value bytes. Each iteration is one Get or Put.
func BenchmarkSnapshotThroughput(b *testing.B) {
	benchmarkSnapshotThroughput(b, 4096)
}

// BenchmarkSnapshotThroughput1M runs the same workload on a million-key base.
func BenchmarkSnapshotThroughput1M(b *testing.B) {
	benchmarkSnapshotThroughput(b, 1_000_000)
}

func benchmarkSnapshotThroughput(b *testing.B, keyCount int) {
	keys := make([]string, keyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%08d", i)
	}
	rand.New(rand.NewSource(1)).Shuffle(len(keys), func(i, j int) {
		keys[i], keys[j] = keys[j], keys[i]
	})
	values := [2][]byte{bytes.Repeat([]byte("a"), 128), bytes.Repeat([]byte("b"), 128)}

	for _, op := range []string{"Read", "Write"} {
		for _, mode := range []string{"Normal", "Snapshot"} {
			b.Run(op+"/"+mode, func(b *testing.B) {
				db, err := OpenFlexDB(b.TempDir(), nil)
				if err != nil {
					b.Fatal(err)
				}
				defer db.Close()
				for chunk := range slices.Chunk(keys, 8192) {
					batch := db.sess().NewBatch()
					for _, key := range chunk {
						if err := batch.Set(key, values[0], 0); err != nil {
							b.Fatal(err)
						}
					}
					if _, err := batch.Commit(false); err != nil {
						b.Fatal(err)
					}
				}
				db.AllowReads()
				if mode == "Snapshot" {
					if _, err := db.sess().BeginSnapshot(); err != nil {
						b.Fatal(err)
					}
				}

				b.ReportAllocs()
				b.SetBytes(int64(len(values[0])))
				i := 0
				if op == "Read" {
					for b.Loop() {
						key := keys[i%keyCount]
						if _, found, _, _, err := db.sess().Get(key); err != nil || !found {
							b.Fatalf("Get(%q): found=%t, err=%v", key, found, err)
						}
						i++
					}
				} else {
					for b.Loop() {
						key := keys[i%keyCount]
						// Change the value on each pass over the key set.
						if _, err := db.sess().Put(key, values[1-(i/keyCount)%2], 0); err != nil {
							b.Fatal(err)
						}
						i++
					}
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			})
		}
	}
}

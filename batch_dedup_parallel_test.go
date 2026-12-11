package yogadb

import (
	"fmt"
	"math/rand"
	"testing"
)

// TestBatchCommit_DedupReadsRunInParallel: a batch that overwrites keys
// holding VLOG values of the same length reads each old entry's header
// to compare blake3 checksums (blake3 dedup). The reads go to random
// places in the VLOG, one pread each, so they are done on the workers
// that hash the batch, many at once, not one after another on the
// committing goroutine (unified_bench batch_write overwrites about one
// key in ten that batch_random wrote; 0.2s of its 1.9s was these reads).
func TestBatchCommit_DedupReadsRunInParallel(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	const n, batchN = 40_000, 8_000
	valLen := bigLen(256)
	rng := rand.New(rand.NewSource(1))
	val := func() []byte {
		v := make([]byte, valLen)
		rng.Read(v)
		return v
	}
	key := func(i int) string { return fmt.Sprintf("k%08d", i) }

	b := db.NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(key(i), val(), 0))
	}
	_, err := b.Commit(false)
	panicOn(err)
	panicOn(db.Sync())

	// Overwrite random existing keys with new values of the same length:
	// every one is a dedup candidate whose old header must be read.
	db.vlog.dedupReads.Store(0)
	db.vlog.dedupReadsMaxInFlight.Store(0)
	b = db.NewBatch()
	for _, i := range rng.Perm(n)[:batchN] {
		panicOn(b.Set(key(i), val(), 0))
	}
	_, err = b.Commit(false)
	panicOn(err)

	reads, most := db.vlog.dedupReads.Load(), db.vlog.dedupReadsMaxInFlight.Load()
	t.Logf("%d dedup header reads, at most %d at once", reads, most)
	if reads == 0 {
		t.Fatalf("no dedup header reads: the test no longer exercises blake3 dedup")
	}
	if most < 2 {
		t.Fatalf("dedup header reads ran one at a time (at most %d in flight); want them spread over the hashing workers", most)
	}
}

// TestBatchCommit_LiveCountsWithParallelBloom: a large batch checks and
// adds its keys to the bloom filter on several cores. Batches of VLOG
// values mixing new keys, keys already flushed, and keys repeated within
// the batch (which can both look new), must leave Len and LenBigSmall
// equal to the keys actually present, before and after a flush.
func TestBatchCommit_LiveCountsWithParallelBloom(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	rng := rand.New(rand.NewSource(2))
	live := map[string]bool{}
	val := func() []byte {
		v := make([]byte, bigLen(100)+rng.Intn(200))
		rng.Read(v)
		return v
	}
	key := func(i int) string { return fmt.Sprintf("k%08d", i) }
	check := func(when string) {
		t.Helper()
		n := int64(len(live))
		if got := db.Len(); got != n {
			t.Fatalf("%s: Len() = %d, want %d", when, got, n)
		}
		if big, small := db.LenBigSmall(); big != n || small != 0 {
			t.Fatalf("%s: LenBigSmall() = %d, %d, want %d, 0", when, big, small, n)
		}
	}
	for round := 0; round < 6; round++ {
		b := db.NewBatch()
		for i := 0; i < 8000; i++ {
			// New keys and existing ones; every 50th is a new one put
			// twice in this batch.
			k := key(rng.Intn(40_000))
			if i%50 == 1 {
				k = key(rng.Intn(40_000) + 1_000_000 + round*100_000)
				panicOn(b.Set(k, val(), 0))
			}
			panicOn(b.Set(k, val(), 0))
			live[k] = true
		}
		_, err := b.Commit(false)
		panicOn(err)
		check(fmt.Sprintf("round %d, before flush", round))
		if round%2 == 1 {
			panicOn(db.Sync())
			check(fmt.Sprintf("round %d, after flush", round))
		}
	}
	for k := range live {
		if _, ok, _, _, err := db.Get(k); err != nil || !ok {
			t.Fatalf("key %q missing after the batches (err=%v)", k, err)
		}
	}
}
